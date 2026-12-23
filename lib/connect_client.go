package lib

import (
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtgateservicepb "vitess.io/vitess/go/vt/proto/vtgateservice"

	"github.com/pkg/errors"
	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/planetscale/psdb/auth"
	grpcclient "github.com/planetscale/psdb/core/pool"
	clientoptions "github.com/planetscale/psdb/core/pool/options"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/sqltypes"

	_ "vitess.io/vitess/go/vt/vtctl/grpcvtctlclient"
	_ "vitess.io/vitess/go/vt/vtgate/grpcvtgateconn"
)

type (
	OnResult func(*sqltypes.Result, Operation) error
	OnUpdate func(*UpdatedRow) error
	OnCursor func(*psdbconnect.TableCursor) error
)

type DatabaseLogger interface {
	Info(string) error
	Warning(string) error
}

// BinlogExpirationRecorder is optionally implemented by a DatabaseLogger to
// collect the tables/shards whose cursor was reset because binlogs expired, so
// the caller can raise a single combined Fivetran Warning per sync.
type BinlogExpirationRecorder interface {
	RecordBinlogExpiration(keyspace, table, shard string)
}

// defaultCursorCheckpointInterval is the longest a stream goes without a
// checkpoint while its cursor moves. Fivetran asks for a checkpoint at least
// once an hour. The interval restarts with every stream, and a stream lasts
// one read window (up to maxReadWindow), so it has to be well below that to
// ever pass inside a window.
const defaultCursorCheckpointInterval = 10 * time.Minute

// maxReadWindow is the longest Read lets one stream run before it checks the
// current position again.
const maxReadWindow = time.Hour

// noProgressTimeoutBackoff is the first wait after a read window that timed
// out without progress; it doubles with every such window in a row. A
// variable so that tests don't wait for it.
var noProgressTimeoutBackoff = 10 * time.Second

var (
	cursorCheckpointRows       = 1000
	cursorCheckpointInterval   = defaultCursorCheckpointInterval
	maxConsecutiveSyncTimeouts = 5
)

// ConnectClient is a general purpose interface
// that defines all the data access methods needed for the PlanetScale Fivetran source to function.
type ConnectClient interface {
	CanConnect(ctx context.Context, ps PlanetScaleSource) error
	Read(ctx context.Context, logger DatabaseLogger, ps PlanetScaleSource, tableName string, columns []string, lastKnownPosition *psdbconnect.TableCursor, onResult OnResult, onCursor OnCursor, onUpdate OnUpdate) (*SerializedCursor, error)
	ListShards(ctx context.Context, ps PlanetScaleSource) ([]string, error)
}

func NewConnectClient(mysqlAccess *MysqlClient) ConnectClient {
	return &connectClient{
		Mysql: mysqlAccess,
	}
}

// connectClient is an implementation of the ConnectClient interface defined above.
// It uses the mysql interface provided by PlanetScale for all schema/shard/tablet discovery and
// the grpc API for incrementally syncing rows from PlanetScale.
type connectClient struct {
	clientFn        func(ctx context.Context, ps PlanetScaleSource) (psdbconnect.ConnectClient, error)
	vstreamClientFn func(ctx context.Context, ps PlanetScaleSource) (vstreamClient, error)
	Mysql           *MysqlClient
}

type vstreamClient interface {
	VStream(ctx context.Context, in *vtgatepb.VStreamRequest, opts ...grpc.CallOption) (vtgateservicepb.Vitess_VStreamClient, error)
}

func (p connectClient) ListShards(ctx context.Context, ps PlanetScaleSource) ([]string, error) {
	return (*p.Mysql).GetVitessShards(ctx, ps)
}

func (p connectClient) CanConnect(ctx context.Context, ps PlanetScaleSource) error {
	if *p.Mysql == nil {
		return status.Error(codes.Internal, "Mysql access is uninitialized")
	}

	if err := p.checkEdgePassword(ctx, ps); err != nil {
		return errors.Wrap(err, "Unable to initialize Connect Session")
	}

	return (*p.Mysql).PingContext(ctx, ps)
}

func (p connectClient) checkEdgePassword(ctx context.Context, psc PlanetScaleSource) error {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, fmt.Sprintf("https://%v", psc.Host), nil)
	if err != nil {
		return err
	}

	_, err = http.DefaultClient.Do(req)
	if err != nil {
		return errors.Errorf("The database %q, hosted at %q, is inaccessible from this process", psc.Database, psc.Host)
	}

	return nil
}

// Read streams rows from a table given a starting cursor.
// 1. We will get the latest vgtid for a given table in a shard when a sync session starts.
// 2. This latest vgtid is now the stopping point for this sync session.
// 3. Ask vstream to stream from the last known vgtid
// 4. When we reach the stopping point, read all rows available at this vgtid
// 5. End the stream when (a) a vgtid newer than latest vgtid is encountered or (b) the timeout kicks in.
func (p connectClient) Read(ctx context.Context, logger DatabaseLogger, ps PlanetScaleSource, tableName string, columns []string, lastKnownPosition *psdbconnect.TableCursor, onResult OnResult, onCursor OnCursor, onUpdate OnUpdate) (*SerializedCursor, error) {
	var (
		err                     error
		sErr                    error
		currentSerializedCursor *SerializedCursor
	)

	tabletType := psdbconnect.TabletType_primary
	if ps.UseReplica {
		tabletType = psdbconnect.TabletType_replica
	}

	currentPosition := lastKnownPosition
	readDuration := 1 * time.Minute
	preamble := fmt.Sprintf("[%v:%v shard:%v tabletType:%s] ", ps.Database, tableName, currentPosition.Shard, tabletType)

	// Timeout tracking variables
	consecutiveTimeouts := 0
	const timeoutMultiplier = 2.8
	backoffDuration := noProgressTimeoutBackoff

	// The shard's own column order, when the sync handler checked it (see
	// ShardColumnOrder); otherwise vtgate's information_schema, as before.
	var existingColumns []string
	// leftOut: selected columns the shard did not have when the sync handler
	// read its order (during an Online DDL another shard can have cut over
	// already).
	var leftOut []string
	if order, ok := shardColumnOrderFor(ctx, currentPosition.Shard); ok {
		existingColumns = filterColumnsByOrder(columns, order)
		leftOut = columnsNotIn(columns, existingColumns)
		logger.Info(preamble + "filtering the selected columns against the shard's own column order")
	} else {
		existingColumns, err = p.filterExistingColumns(ctx, ps, tableName, columns)
		if err != nil {
			logger.Info(fmt.Sprintf("%sCouldn't fetch existing columns, falling back to requested columns: %s", preamble, err.Error()))
		}
	}

	logger.Info(fmt.Sprintf("%sFiltering with columns %s", preamble, strings.Join(existingColumns, ",")))
	logger.Info(fmt.Sprintf("%sUsing read timeout: %v", preamble, readDuration))

	// streamColumns is what the VStream filter asks for: existingColumns,
	// except while a TrackedStepOver replays events written before a column
	// was added (see TrackedStepOver). stopAtDDL is set while it does.
	streamColumns := existingColumns
	stopAtDDL := false
	stepOver, canStepOver := TrackedStepOverFrom(ctx)
	if canStepOver && (stepOver.Shard != currentPosition.Shard || stepOver.Cursor == "" ||
		stepOver.Cursor != currentPosition.Position || currentPosition.LastKnownPk != nil) {
		// Not the cursor the schema history scan verified from.
		canStepOver = false
	}
	var (
		// steppedOver: columns already left out once in this Read.
		steppedOver []string
		// cutOversSteppedOver counts reduced streams (one per cut-over).
		cutOversSteppedOver int
		// stepOverErr is vttablet's error that started the reduced stream.
		stepOverErr error
		// reducedStart is the cursor the reduced stream started from. While
		// stopAtDDL is set nothing past it is checkpointed or returned for
		// the caller to keep: the reduced stream leaves columns out, which
		// is only lossless once it reaches the DDL that added them.
		reducedStart *SerializedCursor
	)
	// resumeCursor is the cursor the caller may keep when Read stops early.
	resumeCursor := func() *SerializedCursor {
		if stopAtDDL && reducedStart != nil {
			return reducedStart
		}
		return currentSerializedCursor
	}
	// refuseStepOver ends the read with vttablet's original error, which
	// raises the re-sync Task.
	refuseStepOver := func(why string) (*SerializedCursor, error) {
		logger.Warning(fmt.Sprintf("%snot stepping over the schema change: %s", preamble, why))
		return resumeCursor(), errors.Wrapf(stepOverErr, "PlanetScale VStream cannot continue incremental replication for table %s after a schema change (%s); "+
			"run a Fivetran historical re-sync for this connection to recover", tableName, why)
	}
	// reconnect waits before Read reconnects after err, a transient error
	// (see IsTransientStreamError) during stage. false once the reconnect
	// budget is used up: Read then handles err as before. A done ctx is
	// returned as the error. beforeWait, if set, runs (once Read will
	// reconnect) before the backoff; its error is returned.
	retry := reconnectRetry{policy: defaultStreamReconnect}
	// gaveUp: the shards an earlier Read of this sync gave up reconnecting
	// to (see WithReconnectGiveUps). This Read then does not reconnect to
	// the shard either, until one of its streams makes progress.
	gaveUp := reconnectGiveUpsFrom(ctx)
	reconnect := func(stage string, err error, beforeWait func() error) (bool, error) {
		if gaveUp.has(currentPosition.Keyspace, currentPosition.Shard) {
			logger.Warning(fmt.Sprintf("%snot reconnecting the VStream (%s): an earlier table of this sync used up its reconnects on this shard: %s",
				preamble, stage, streamErrorSummary(err)))
			return false, nil
		}
		delay, ok := retry.next()
		if !ok {
			logger.Warning(fmt.Sprintf("%sgiving up reconnecting the VStream after %d attempt(s) within %v (%s): %s",
				preamble, retry.attempt, retry.policy.budget, stage, streamErrorSummary(err)))
			gaveUp.add(currentPosition.Keyspace, currentPosition.Shard)
			return false, nil
		}
		if beforeWait != nil {
			if bErr := beforeWait(); bErr != nil {
				return false, bErr
			}
		}
		logger.Info(fmt.Sprintf("%stransient VStream error (%s), reconnecting in %v (attempt %d): %s",
			preamble, stage, delay, retry.attempt, streamErrorSummary(err)))
		if sErr := retry.policy.sleep(ctx, delay); sErr != nil {
			return false, sErr
		}
		return true, nil
	}

	// stopBeforeDDL: a schema change on the table reached the stream while
	// the filter leaves a selected column out. If the shard has that column
	// now, this was its cut-over: the rows after it would go out without the
	// column, and the next sync, starting past the cut-over, would not see a
	// schema change to check. The read stops in front of it instead.
	var stopBeforeDDL func() bool
	if len(leftOut) > 0 {
		stopBeforeDDL = func() bool {
			order, oErr := p.ShardColumnOrder(ctx, ps, currentPosition.Keyspace, currentPosition.Shard, tableName)
			if oErr != nil {
				logger.Warning(fmt.Sprintf("%sa schema change reached the stream while column(s) %s are left out, and the shard's column order could not be read (%v)",
					preamble, strings.Join(leftOut, ","), oErr))
				return true
			}
			return len(filterColumnsByOrder(leftOut, order)) > 0
		}
	}

	for {
		logger.Info(preamble + "peeking to see if there's any new rows")
		latestCursorPosition, lcErr := p.getLatestCursorPosition(ctx, currentPosition.Shard, currentPosition.Keyspace, tableName, ps, tabletType)
		if lcErr != nil {
			if ctx.Err() == nil && IsTransientStreamError(lcErr) {
				// For example vtgate restarting: check the position again.
				again, wErr := reconnect("position check", lcErr, nil)
				if wErr != nil {
					return resumeCursor(), wErr
				}
				if again {
					continue
				}
			}
			return currentSerializedCursor, errors.Wrap(lcErr, "Unable to get latest cursor position")
		}

		// The current vgtid is the same as the last synced vgtid, no new rows.
		// A LastKnownPk cursor is still in the historical copy phase and must
		// resume even when the binlog position has not advanced.
		if currentPosition.LastKnownPk == nil && latestCursorPosition == currentPosition.Position {
			if stopAtDDL {
				// Same as a reduced stream that ends at the stop position
				// without a DDL for the table (see below).
				return refuseStepOver("the stream reached the current position without passing the schema change that added the column")
			}
			logger.Info(preamble + "no new rows found, exiting")
			return TableCursorToSerializedCursor(currentPosition)
		}
		logger.Info(fmt.Sprintf(preamble+"new rows found, syncing rows for %v", readDuration))
		logger.Info(fmt.Sprintf(preamble+"syncing rows with cursor [%v]", currentPosition))

		previousPosition := cloneTableCursor(currentPosition)
		previousSerializedCursor := currentSerializedCursor
		// No checkpoints from a reduced stream: Read checkpoints the cursor
		// itself once the stream passed the verified schema change.
		syncOnCursor := onCursor
		if stopAtDDL {
			syncOnCursor = nil
		}
		var copied bool
		streamStarted := retry.policy.now()
		currentPosition, copied, err = p.syncStream(ctx, logger, tableName, streamColumns, stopAtDDL, stopBeforeDDL, currentPosition, latestCursorPosition, ps, tabletType, readDuration, onResult, syncOnCursor, onUpdate)
		madeProgress := tableCursorMadeProgress(previousPosition, currentPosition)
		if tableCursorHasProgress(currentPosition) {
			currentSerializedCursor, sErr = TableCursorToSerializedCursor(currentPosition)
			if sErr != nil {
				// if we failed to serialize here, we should bail.
				return currentSerializedCursor, errors.Wrap(sErr, "unable to serialize current position")
			}
		}
		if ctx.Err() == nil && IsTransientStreamError(err) {
			// Reconnect from the last position the stream received that a
			// stream can resume from (see reconnectPosition). The rewind
			// comes first: it is also the cursor Read returns when it gives
			// up, and only what it keeps counts as progress for the budget.
			// Otherwise a copy that is cut before its first LastKnownPk
			// would start a new budget with every attempt.
			//
			// A reduced stream (stopAtDDL) reconnects as one: same columns,
			// still no checkpoints, and resumeCursor still returns where it
			// started; its rows are re-read if it does not get to the DDL.
			rewound := false
			if resume := reconnectPosition(previousPosition, currentPosition, copied); resume != currentPosition {
				currentPosition, currentSerializedCursor, rewound = resume, previousSerializedCursor, true
			}
			if reconnectMadeProgress(previousPosition, currentPosition) {
				retry.restart()
				gaveUp.remove(currentPosition.Keyspace, currentPosition.Shard)
			} else if !IsVStreamTabletNotFoundError(err, tabletType) {
				// Not vtgate's tablet picker timeout: it takes longer than
				// the budget to fail, without ever having had a stream.
				retry.outlivedBudget(retry.policy.now().Sub(streamStarted))
			}
			again, wErr := reconnect("stream", err, func() error {
				// Checkpoint the progress first, as at the end of a read
				// window that timed out: sync's interval restarts with every
				// stream, and the progress is kept if the reconnects fail.
				// Only a cursor the stream reached and can resume from (not
				// a rewound one). Not on a TrackedStepOver stream.
				if !madeProgress || onCursor == nil || stopAtDDL || rewound {
					return nil
				}
				if cErr := onCursor(currentPosition); cErr != nil {
					return status.Error(codes.Internal, "unable to serialize cursor")
				}
				return nil
			})
			if wErr != nil {
				return resumeCursor(), wErr
			}
			if again {
				continue
			}
		} else {
			// The stream ended without a transient error, such as a read
			// window that timed out: the outage that started the budget is
			// over, with or without progress. Otherwise the time a quiet
			// table spends in later read windows would count against the
			// budget, and an unrelated outage minutes later would find it
			// used up. The shard's give-up is only cleared by progress.
			retry.restart()
			if madeProgress {
				gaveUp.remove(currentPosition.Keyspace, currentPosition.Shard)
			}
		}
		if errors.Is(err, errSchemaChangeAhead) {
			// currentPosition is the cursor in front of the schema change.
			// It is checkpointed here, so that it replaces any checkpoint
			// that already included the change. Not a complete read: the
			// next sync finds the shard's order changed and checks the
			// schema change like any other, from this cursor.
			logger.Warning(fmt.Sprintf("%sthe shard now has column(s) %s, which this read left out: stopping in front of the schema change, with cursor [%v]; the next sync checks it",
				preamble, strings.Join(leftOut, ","), currentPosition))
			if onCursor != nil {
				if cErr := onCursor(currentPosition); cErr != nil {
					return currentSerializedCursor, status.Error(codes.Internal, "unable to serialize cursor")
				}
			}
			return resumeCursor(), ErrReadStoppedEarly
		}
		if errors.Is(err, errPassedSchemaChange) {
			// The reduced stream reached a DDL for the table; currentPosition
			// includes it. Restart there with every column only if the scan
			// verified that range (the DDL's schema version is recorded).
			within, pErr := PositionAtLeast(stepOver.VerifiedTo, currentPosition.Position)
			if pErr != nil || !within {
				return refuseStepOver(fmt.Sprintf("the stream reached a schema change at %s, past the range the schema history check verified (up to %s)", currentPosition.Position, stepOver.VerifiedTo))
			}
			if onCursor != nil {
				if cErr := onCursor(currentPosition); cErr != nil {
					return currentSerializedCursor, status.Error(codes.Internal, "unable to serialize cursor")
				}
			}
			logger.Info(fmt.Sprintf("%spassed the schema change, resuming with columns %s", preamble, strings.Join(existingColumns, ",")))
			streamColumns = existingColumns
			stopAtDDL = false
			reducedStart = nil
			continue
		}
		if stopAtDDL && errors.Is(err, io.EOF) {
			// The reduced stream reached the current position without a DDL
			// for the table: the cut-over that added the column was not seen.
			return refuseStepOver("the stream reached the current position without passing the schema change that added the column")
		}
		if errors.Is(err, errStreamEnded) {
			// vtgate ended the stream (for example while it restarts or
			// drains) before it reached the stop position: keep the cursor,
			// but the shard was not read up to the current position.
			logger.Info(fmt.Sprintf("%sthe stream ended before it reached the current position; stopping with cursor [%v]", preamble, currentPosition))
			return resumeCursor(), ErrReadStoppedEarly
		}
		if err != nil {
			if s, ok := status.FromError(err); ok {
				// if the error is anything other than server timeout, keep going
				if s.Code() != codes.DeadlineExceeded {
					logger.Warning(fmt.Sprintf("%vGot error [%v] with message [%q], returning error with cursor :[%v] after non-timeout error", preamble, s.Code(), err, currentPosition))

					// Check for binlog expiration error and reset cursor for historical sync
					if IsBinlogsExpirationError(err) {
						logger.Warning(fmt.Sprintf("%sBinlogs have expired. Resetting cursor position to trigger historical sync", preamble))
						if recorder, ok := logger.(BinlogExpirationRecorder); ok {
							recorder.RecordBinlogExpiration(currentPosition.Keyspace, tableName, currentPosition.Shard)
						}
						// Reset the cursor position to empty to trigger historical sync on next iteration
						currentPosition.Position = ""
						currentPosition.LastKnownPk = nil
						// The copy reads the current table: every column, and no
						// step-over (the verified cursor is gone).
						streamColumns, stopAtDDL, canStepOver = existingColumns, false, false
						reducedStart = nil

						currentSerializedCursor, sErr = TableCursorToSerializedCursor(currentPosition)
						if sErr != nil {
							return currentSerializedCursor, errors.Wrap(sErr, "unable to serialize reset cursor after binlog expiration")
						}
						currentSerializedCursor.SetBinlogExpirationError(fmt.Sprintf("Binlogs have expired. Cursor reset to trigger historical sync. Original error: %v", err.Error()))

						// Continue with historical sync instead of returning error
						continue
					}

					// The position check above just succeeded on this tablet type, so the
					// tablets are healthy and the saved position is the likely problem.
					if !madeProgress && IsVStreamTabletNotFoundError(err, tabletType) {
						logger.Warning(fmt.Sprintf("%sVStream could not find a usable tablet for the saved position although the position check succeeded; suspecting expired binlogs", preamble))
						return currentSerializedCursor, &SuspectedBinlogExpirationError{
							Keyspace: currentPosition.Keyspace,
							Shard:    currentPosition.Shard,
							Table:    tableName,
							Err:      err,
						}
					}

					// A selected column added after the event being decoded, in a
					// range the schema history scan verified as tracked: leave it
					// out until the stream reaches the cut-over (TrackedStepOver).
					if missing, ok := VStreamMissingFilterColumn(err); ok && canStepOver {
						if reason := p.stepOverRefusal(stepOver, missing, currentPosition.Position, streamColumns, steppedOver, stopAtDDL, cutOversSteppedOver); reason != "" {
							stepOverErr = err
							return refuseStepOver(reason)
						}
						if !stopAtDDL {
							cutOversSteppedOver++
							start, sErr := TableCursorToSerializedCursor(currentPosition)
							if sErr != nil {
								return currentSerializedCursor, errors.Wrap(sErr, "unable to serialize current position")
							}
							reducedStart = start
						}
						stepOverErr = err
						steppedOver = append(steppedOver, missing)
						streamColumns, _ = withoutColumn(streamColumns, missing)
						stopAtDDL = true
						logger.Warning(fmt.Sprintf("%scolumn %s did not exist yet at the saved position (added by a schema change that the schema tracker recorded); "+
							"streaming without it until the stream passes the schema change (schema change %d/%d)", preamble, missing, cutOversSteppedOver, maxTrackedStepOvers))
						continue
					}

					if IsVStreamSchemaIncompatibilityError(err) {
						return currentSerializedCursor, errors.Wrapf(err, "PlanetScale VStream cannot continue incremental replication for table %s after a schema change; run a Fivetran historical re-sync for this connection to recover", tableName)
					}

					return currentSerializedCursor, err
				}

				newReadDuration := time.Duration(float64(readDuration) * timeoutMultiplier)
				readDuration = func() time.Duration {
					if newReadDuration > maxReadWindow {
						return maxReadWindow
					}
					return newReadDuration
				}()

				if madeProgress {
					// Checkpoint the progress of every read window that timed
					// out (sync's own interval restarts with every window), if
					// the cursor can be resumed from (see resumableAfterWindow).
					// Not on a TrackedStepOver stream (see shouldCheckpointCursor).
					if onCursor != nil && !stopAtDDL && resumableAfterWindow(previousPosition, currentPosition, copied) {
						if cErr := onCursor(currentPosition); cErr != nil {
							return resumeCursor(), status.Error(codes.Internal, "unable to serialize cursor")
						}
					}
					if consecutiveTimeouts > 0 {
						logger.Info(fmt.Sprintf("%sTimeout occurred after cursor progress; resetting no-progress timeout counter (was %d)", preamble, consecutiveTimeouts))
					} else {
						logger.Info(fmt.Sprintf("%sTimeout occurred after cursor progress; continuing without incrementing no-progress timeout counter", preamble))
					}
					consecutiveTimeouts = 0
					backoffDuration = noProgressTimeoutBackoff
					logger.Info(fmt.Sprintf("%sIncreased read timeout to: %v", preamble, readDuration))
					continue
				}

				consecutiveTimeouts++
				logger.Info(fmt.Sprintf("%sTimeout occurred without cursor progress (%d/%d consecutive no-progress timeouts)", preamble, consecutiveTimeouts, maxConsecutiveSyncTimeouts))

				if consecutiveTimeouts >= maxConsecutiveSyncTimeouts {
					logger.Info(fmt.Sprintf("%sReached maximum consecutive no-progress timeouts (%d), stopping sync", preamble, maxConsecutiveSyncTimeouts))

					warningMessage := fmt.Sprintf("Timeout occurred while reading table %s after %d consecutive attempts without cursor progress. Stopping sync.", tableName, consecutiveTimeouts)

					if serializer, ok := logger.(interface {
						SendWarningAlert(string) error
					}); ok {
						if err := serializer.SendWarningAlert(warningMessage); err != nil {
							logger.Warning(fmt.Sprintf("Failed to send warning message: %v", err))
							// Still ErrReadStoppedEarly (keep the cursor), but the
							// caller also sees the send failure (for example a
							// broken output stream) and stops the sync.
							return resumeCursor(), fmt.Errorf("%w; sending the warning failed: %w", ErrReadStoppedEarly, err)
						}
					} else {
						// Fallback to regular warning log if serializer doesn't support SendWarningAlert
						logger.Warning(warningMessage)
					}

					return resumeCursor(), ErrReadStoppedEarly
				}

				// Apply exponential backoff only for timeouts that did not move the cursor.
				logger.Info(fmt.Sprintf("%sApplying backoff delay: %v", preamble, backoffDuration))
				backoffTimer := time.NewTimer(backoffDuration)
				select {
				case <-ctx.Done():
					if !backoffTimer.Stop() {
						<-backoffTimer.C
					}
					return currentSerializedCursor, ctx.Err()
				case <-backoffTimer.C:
				}
				backoffDuration = time.Duration(math.Min(float64(backoffDuration)*2, float64(5*time.Minute))) // Cap at 5 minutes

				logger.Info(fmt.Sprintf("%sIncreased read timeout to: %v", preamble, readDuration))
				logger.Info(fmt.Sprintf("%sContinuing with cursor after server timeout without progress (attempt %d/%d)", preamble, consecutiveTimeouts, maxConsecutiveSyncTimeouts))
			} else if errors.Is(err, io.EOF) {
				logger.Info(fmt.Sprintf("%vFinished reading all rows for table [%v]", preamble, tableName))
				return currentSerializedCursor, nil
			} else {
				logger.Warning(fmt.Sprintf(preamble+"non-grpc error [%v]]", err))
				return currentSerializedCursor, err
			}
		}
	}
}

// stepOverRefusal returns why Read must not leave column out of the stream
// that starts at position, or "" if it may (see TrackedStepOver).
func (p connectClient) stepOverRefusal(s TrackedStepOver, column, position string, streamColumns, steppedOver []string, stopAtDDL bool, cutOvers int) string {
	if !s.allows(column) {
		return fmt.Sprintf("column %s is not a nullable column without a default that the schema history check found added on this shard", column)
	}
	for _, c := range steppedOver {
		if strings.EqualFold(c, column) {
			return fmt.Sprintf("column %s was already left out once in this read", column)
		}
	}
	if !stopAtDDL && cutOvers >= maxTrackedStepOvers {
		return fmt.Sprintf("already stepped over %d schema changes in this read", cutOvers)
	}
	reduced, removed := withoutColumn(streamColumns, column)
	if !removed || len(reduced) == 0 {
		return fmt.Sprintf("column %s can't be left out of the stream", column)
	}
	reached, err := PositionAtLeast(position, s.VerifiedTo)
	if err != nil || reached {
		return fmt.Sprintf("the stream is at %s, not before the end of the range the schema history check verified (%s)", position, s.VerifiedTo)
	}
	return ""
}

func (p connectClient) sync(ctx context.Context, logger DatabaseLogger, tableName string, columns []string, stopAtDDL bool, stopBeforeDDL func() bool, tc *psdbconnect.TableCursor, stopPosition string, ps PlanetScaleSource, tabletType psdbconnect.TabletType, readDuration time.Duration, onResult OnResult, onCursor OnCursor, onUpdate OnUpdate) (*psdbconnect.TableCursor, error) {
	tc, _, err := p.syncStream(ctx, logger, tableName, columns, stopAtDDL, stopBeforeDDL, tc, stopPosition, ps, tabletType, readDuration, onResult, onCursor, onUpdate)
	return tc, err
}

// syncStream is sync, and also reports whether the table's historical copy
// completed in this stream (copied): the cursor it returns is then a binlog
// position that a stream can resume from, although the stream started in the
// copy.
func (p connectClient) syncStream(ctx context.Context, logger DatabaseLogger, tableName string, columns []string, stopAtDDL bool, stopBeforeDDL func() bool, tc *psdbconnect.TableCursor, stopPosition string, ps PlanetScaleSource, tabletType psdbconnect.TabletType, readDuration time.Duration, onResult OnResult, onCursor OnCursor, onUpdate OnUpdate) (_ *psdbconnect.TableCursor, copied bool, _ error) {
	ctx, cancel := context.WithTimeout(ctx, readDuration)
	defer cancel()

	var (
		err    error
		client vstreamClient
		close  func()
	)

	preamble := fmt.Sprintf("[%v:%v shard:%v tabletType:%s] ", ps.Database, tableName, tc.Shard, tabletType)

	client, close, err = p.newVStreamClient(ctx, ps)
	if err != nil {
		return tc, copied, err
	}
	defer close()

	syncStartCursor := cloneTableCursor(tc)

	logger.Info(fmt.Sprintf("%sSyncing with cursor position : [%v], using last known PK : %v, stop cursor is : [%v]", preamble, tc.Position, tc.LastKnownPk != nil, stopPosition))

	c, err := client.VStream(ctx, buildVStreamRequest(tableName, columns, tc, tabletType))
	if err != nil {
		return tc, copied, err
	}

	// stop when we've reached the well known stop position for this sync session.
	watchForVgGtidChange := false
	recordsSinceCheckpoint := 0
	lastCheckpoint := time.Now()
	checkpointed := cloneTableCursor(tc)
	// copying: the table's historical copy is not done yet. copyDone: it
	// finished in this stream and has not been checkpointed since.
	copying := tableCursorInCopy(tc)
	copyDone := false
	// copyStart: the latest VGTID of a copy that has no LastKnownPk yet (see
	// below); it becomes the cursor if the copy completes before one.
	var copyStart *psdbconnect.TableCursor
	fieldsByTable := map[string][]*query.Field{}
	// beforeVGTID is the cursor in front of the last VGTID event, kept only
	// for stopBeforeDDL: a DDL's GTID arrives (as a VGTID) just before it.
	var beforeVGTID *psdbconnect.TableCursor
	for {
		res, err := c.Recv()
		if errors.Is(err, io.EOF) {
			// The stream ended (for example vtgate restarting or draining).
			// That only completes the read if the cursor got to the stop
			// position, out of the copy phase.
			if watchForVgGtidChange && tc.LastKnownPk == nil {
				return tc, copied, io.EOF
			}
			return tc, copied, errStreamEnded
		}
		if err != nil {
			return tc, copied, err
		}

		copyCompleted := false
		for _, event := range res.Events {
			var (
				next               *psdbconnect.TableCursor
				eventRecords       int
				eventCopyCompleted bool
			)
			if stopBeforeDDL != nil && !stopAtDDL {
				switch event.Type {
				case binlogdatapb.VEventType_VGTID:
					beforeVGTID = cloneTableCursor(tc)
				case binlogdatapb.VEventType_DDL:
					// Not during a copy: its cursor also carries the last
					// primary key, and a copy reads the table as it is now.
					back := beforeVGTID
					if back == nil {
						back = syncStartCursor
					}
					if tc.LastKnownPk == nil && back.LastKnownPk == nil && back.Position != "" {
						if stopBeforeDDL() {
							logger.Info(fmt.Sprintf("%sDDL event: %q", preamble, event.Statement))
							return back, copied, errSchemaChangeAhead
						}
					}
				}
			}
			next, eventRecords, eventCopyCompleted, err = handleVStreamEvent(tableName, tc, event, fieldsByTable, onResult, onUpdate)
			if err != nil {
				return syncStartCursor, copied, &eventHandlingError{err: err}
			}
			if copying && event.GetType() == binlogdatapb.VEventType_VGTID && tc.GetLastKnownPk() == nil && next.GetLastKnownPk() == nil {
				// vttablet sends the copy's snapshot GTID before the table's
				// first rows (uvstreamer.sendFieldEvent), so this VGTID has no
				// LastKnownPk for the table. As a cursor it would be a binlog
				// position: resuming there (the next read window, a
				// checkpoint, or the end of the stream) would skip the rest
				// of the copy. Keep the cursor until the copy reports progress.
				copyStart, next = next, tc
			}
			if copying && (eventCopyCompleted || copyCompletedByVGTID(event, tc, next)) {
				copying, copyDone, copied = false, true, true
				if eventCopyCompleted && tc.GetLastKnownPk() == nil && copyStart != nil {
					// A copy that never reported a LastKnownPk (an empty
					// table) is done: resume from its last VGTID.
					next = copyStart
				}
			}
			tc = next
			recordsSinceCheckpoint += eventRecords
			copyCompleted = copyCompleted || eventCopyCompleted
			// Log only: a VERSION event is vttablet's insert into
			// _vt.schema_version, which only happens with the schema tracker
			// (track_schema_versions) on; a DDL event is a schema change on this
			// table (for Online DDL, the cut-over RENAME).
			switch event.Type {
			case binlogdatapb.VEventType_VERSION:
				logger.Info(preamble + "VERSION event: the vttablet schema tracker recorded a schema version")
			case binlogdatapb.VEventType_DDL:
				logger.Info(fmt.Sprintf("%sDDL event: %q", preamble, event.Statement))
			}
			if stopAtDDL && event.Type == binlogdatapb.VEventType_DDL {
				// vttablet only sends DDL events for statements that name this
				// table (mustSendDDL); for Online DDL that is the cut-over RENAME.
				// The DDL's GTID arrives (as a VGTID) just before it, so tc
				// already includes it. No checkpoint here: Read checks the
				// position first.
				return tc, copied, errPassedSchemaChange
			}
		}

		// A single VGTID can appear in multiple ordered responses. Once we reach
		// the desired stop VGTID, keep reading while the cursor stays there so all
		// rows for that position are processed, then stop when a newer VGTID arrives.
		watchForVgGtidChange = watchForVgGtidChange || tc.Position == stopPosition

		if onCursor != nil && shouldCheckpointCursor(tc, checkpointed, recordsSinceCheckpoint, lastCheckpoint, stopAtDDL, copying, copyDone) {
			if err := onCursor(tc); err != nil {
				return tc, copied, status.Error(codes.Internal, "unable to serialize cursor")
			}
			recordsSinceCheckpoint = 0
			lastCheckpoint = time.Now()
			checkpointed = cloneTableCursor(tc)
			copyDone = false
		}

		if copyCompleted || (watchForVgGtidChange && tc.LastKnownPk == nil && tc.Position != stopPosition) {
			if onCursor != nil && tableCursorMadeProgress(checkpointed, tc) {
				if err := onCursor(tc); err != nil {
					return tc, copied, status.Error(codes.Internal, "unable to serialize cursor")
				}
			}
			return tc, copied, io.EOF
		}
	}
}

func (p connectClient) newVStreamClient(ctx context.Context, ps PlanetScaleSource) (vstreamClient, func(), error) {
	if p.vstreamClientFn != nil {
		client, err := p.vstreamClientFn(ctx, ps)
		return client, func() {}, err
	}
	if p.clientFn != nil {
		client, err := p.clientFn(ctx, ps)
		if err != nil {
			return nil, func() {}, err
		}
		return connectSyncCompatVStreamClient{client: client}, func() {}, nil
	}

	addr, tlsOption, extra := ps.Host, clientoptions.WithDefaultTLSConfig(), []clientoptions.ClientOption(nil)
	if proxy := vtgateProxyAddr; proxy != "" {
		// Integration tests only (SetVTGateProxyForIntegrationTest): the TCP
		// connection goes to a local proxy that forwards it to ps.Host. TLS
		// still verifies ps.Host, and the requests still name it.
		tlsConfig := clientoptions.DefaultTLSConfig()
		tlsConfig.ServerName = hostWithoutPort(ps.Host)
		addr, tlsOption = proxy, clientoptions.WithTLSConfig(tlsConfig)
		extra = append(extra, clientoptions.WithExtraDialOptions([]grpc.DialOption{grpc.WithAuthority(ps.Host)}))
	}
	conn, err := grpcclient.Dial(
		ctx, addr,
		append([]clientoptions.ClientOption{
			tlsOption,
			clientoptions.WithCompression(true),
			clientoptions.WithConnectionPool(1),
			clientoptions.WithExtraCallOption(
				auth.NewBasicAuth(ps.Username, ps.Password).CallOption(),
			),
		}, extra...)...,
	)
	if err != nil {
		return nil, func() {}, err
	}
	return vtgateservicepb.NewVitessClient(conn), func() { _ = conn.Close() }, nil
}

// vtgateProxyAddr, if set, is a local TCP proxy to vtgate (integration tests
// only, see SetVTGateProxyForIntegrationTest).
var vtgateProxyAddr string

// hostWithoutPort is host's name: "host" for "host:443" or "host".
func hostWithoutPort(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}
	return host
}

type connectSyncCompatVStreamClient struct {
	client psdbconnect.ConnectClient
}

func (c connectSyncCompatVStreamClient) VStream(ctx context.Context, in *vtgatepb.VStreamRequest, opts ...grpc.CallOption) (vtgateservicepb.Vitess_VStreamClient, error) {
	syncReq := syncRequestFromVStreamRequest(in)
	stream, err := c.client.Sync(ctx, syncReq, opts...)
	if err != nil {
		return nil, err
	}
	return &connectSyncCompatVStream{
		tableName: syncReq.TableName,
		stream:    stream,
	}, nil
}

type connectSyncCompatVStream struct {
	tableName string
	stream    psdbconnect.Connect_SyncClient
	grpc.ClientStream
}

func (s *connectSyncCompatVStream) Recv() (*vtgatepb.VStreamResponse, error) {
	res, err := s.stream.Recv()
	if err != nil {
		return nil, err
	}
	return vstreamResponseFromSyncResponse(s.tableName, res), nil
}

func syncRequestFromVStreamRequest(req *vtgatepb.VStreamRequest) *psdbconnect.SyncRequest {
	tableName := tableNameFromVStreamRequest(req)
	return &psdbconnect.SyncRequest{
		TableName:      tableName,
		Cursor:         tableCursorFromVStreamRequest(req, tableName),
		TabletType:     fromVStreamTabletType(req.GetTabletType()),
		IncludeUpdates: true,
		IncludeInserts: true,
		IncludeDeletes: true,
		Columns:        columnsFromVStreamRequest(req),
		Cells:          cellsFromVStreamRequest(req),
	}
}

func tableNameFromVStreamRequest(req *vtgatepb.VStreamRequest) string {
	for _, rule := range req.GetFilter().GetRules() {
		if rule.GetMatch() != "" {
			return rule.GetMatch()
		}
	}
	return ""
}

func tableCursorFromVStreamRequest(req *vtgatepb.VStreamRequest, tableName string) *psdbconnect.TableCursor {
	cursor := &psdbconnect.TableCursor{}
	shardGtids := req.GetVgtid().GetShardGtids()
	if len(shardGtids) == 0 {
		return cursor
	}
	shardGtid := shardGtids[0]
	cursor.Shard = shardGtid.Shard
	cursor.Keyspace = shardGtid.Keyspace
	cursor.Position = shardGtid.Gtid
	cursor.LastKnownPk = lastKnownPKForTable(shardGtid.TablePKs, shardGtid.Keyspace, tableName)
	return cursor
}

func columnsFromVStreamRequest(req *vtgatepb.VStreamRequest) []string {
	for _, rule := range req.GetFilter().GetRules() {
		columns := columnsFromVStreamFilter(rule.GetFilter())
		if columns != nil {
			return columns
		}
	}
	return nil
}

func columnsFromVStreamFilter(filter string) []string {
	upper := strings.ToUpper(filter)
	fromIdx := strings.LastIndex(upper, " FROM ")
	if !strings.HasPrefix(upper, "SELECT ") || fromIdx < len("SELECT ") {
		return nil
	}
	columnList := strings.TrimSpace(filter[len("SELECT "):fromIdx])
	if columnList == "" || columnList == "*" {
		return nil
	}
	parts := strings.Split(columnList, ",")
	columns := make([]string, 0, len(parts))
	for _, part := range parts {
		column := unquoteVStreamIdentifier(strings.TrimSpace(part))
		if column != "" {
			columns = append(columns, column)
		}
	}
	if len(columns) == 0 {
		return nil
	}
	return columns
}

func unquoteVStreamIdentifier(identifier string) string {
	if len(identifier) >= 2 && identifier[0] == '`' && identifier[len(identifier)-1] == '`' {
		return strings.ReplaceAll(identifier[1:len(identifier)-1], "``", "`")
	}
	return identifier
}

func cellsFromVStreamRequest(req *vtgatepb.VStreamRequest) []string {
	cells := req.GetFlags().GetCells()
	if cells == "" {
		return nil
	}
	return strings.Split(cells, ",")
}

func vstreamResponseFromSyncResponse(tableName string, res *psdbconnect.SyncResponse) *vtgatepb.VStreamResponse {
	events := []*binlogdatapb.VEvent{}
	for _, result := range res.GetResult() {
		events = append(events, vstreamRowEventsFromQueryResult(tableName, result, func(row *query.Row) *binlogdatapb.RowChange {
			return &binlogdatapb.RowChange{After: row}
		})...)
	}
	for _, deleted := range res.GetDeletes() {
		events = append(events, vstreamRowEventsFromQueryResult(tableName, deleted.GetResult(), func(row *query.Row) *binlogdatapb.RowChange {
			return &binlogdatapb.RowChange{Before: row}
		})...)
	}
	for _, updated := range res.GetUpdates() {
		events = append(events, vstreamRowEventsFromUpdate(tableName, updated)...)
	}
	if res.GetCursor() != nil {
		events = append(events, vstreamVGtidEventFromCursor(tableName, res.GetCursor()))
	}
	return &vtgatepb.VStreamResponse{Events: events}
}

func vstreamRowEventsFromQueryResult(tableName string, result *query.QueryResult, rowChange func(*query.Row) *binlogdatapb.RowChange) []*binlogdatapb.VEvent {
	if result == nil {
		return nil
	}
	events := []*binlogdatapb.VEvent{}
	if len(result.Fields) > 0 {
		events = append(events, &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_FIELD,
			FieldEvent: &binlogdatapb.FieldEvent{
				TableName: tableName,
				Fields:    result.Fields,
			},
		})
	}
	changes := make([]*binlogdatapb.RowChange, 0, len(result.Rows))
	for _, row := range result.Rows {
		changes = append(changes, rowChange(row))
	}
	if len(changes) > 0 {
		events = append(events, &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_ROW,
			RowEvent: &binlogdatapb.RowEvent{
				TableName:  tableName,
				RowChanges: changes,
			},
		})
	}
	return events
}

func vstreamRowEventsFromUpdate(tableName string, updated *psdbconnect.UpdatedRow) []*binlogdatapb.VEvent {
	if updated == nil || (updated.Before == nil && updated.After == nil) {
		return nil
	}
	fields := updated.GetAfter().GetFields()
	if len(fields) == 0 {
		fields = updated.GetBefore().GetFields()
	}
	events := []*binlogdatapb.VEvent{}
	if len(fields) > 0 {
		events = append(events, &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_FIELD,
			FieldEvent: &binlogdatapb.FieldEvent{
				TableName: tableName,
				Fields:    fields,
			},
		})
	}

	beforeRows := updated.GetBefore().GetRows()
	afterRows := updated.GetAfter().GetRows()
	rowCount := len(beforeRows)
	if len(afterRows) > rowCount {
		rowCount = len(afterRows)
	}
	changes := make([]*binlogdatapb.RowChange, 0, rowCount)
	for i := 0; i < rowCount; i++ {
		change := &binlogdatapb.RowChange{}
		if i < len(beforeRows) {
			change.Before = beforeRows[i]
		}
		if i < len(afterRows) {
			change.After = afterRows[i]
		}
		changes = append(changes, change)
	}
	if len(changes) > 0 {
		events = append(events, &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_ROW,
			RowEvent: &binlogdatapb.RowEvent{
				TableName:  tableName,
				RowChanges: changes,
			},
		})
	}
	return events
}

func vstreamVGtidEventFromCursor(tableName string, cursor *psdbconnect.TableCursor) *binlogdatapb.VEvent {
	shardGtid := &binlogdatapb.ShardGtid{
		Keyspace: cursor.Keyspace,
		Shard:    cursor.Shard,
		Gtid:     cursor.Position,
	}
	if cursor.LastKnownPk != nil {
		shardGtid.TablePKs = []*binlogdatapb.TableLastPK{{
			TableName: tableName,
			Lastpk:    cursor.LastKnownPk,
		}}
	}
	return &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_VGTID,
		Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{shardGtid},
		},
	}
}

func buildVStreamRequest(tableName string, columns []string, tc *psdbconnect.TableCursor, tabletType psdbconnect.TabletType) *vtgatepb.VStreamRequest {
	shardGtid := &binlogdatapb.ShardGtid{
		Keyspace: tc.Keyspace,
		Shard:    tc.Shard,
		Gtid:     tc.Position,
	}
	if tc.LastKnownPk != nil {
		shardGtid.TablePKs = []*binlogdatapb.TableLastPK{{
			TableName: tableName,
			Lastpk:    tc.LastKnownPk,
		}}
	}

	return &vtgatepb.VStreamRequest{
		TabletType: toVStreamTabletType(tabletType),
		Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{shardGtid},
		},
		Filter: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  tableName,
				Filter: "SELECT " + joinVStreamColumns(columns) + " FROM " + quoteVStreamIdentifier(tableName),
			}},
		},
		Flags: &vtgatepb.VStreamFlags{
			MinimizeSkew: true,
			Cells:        "planetscale_operator_default",
		},
	}
}

func toVStreamTabletType(tabletType psdbconnect.TabletType) topodatapb.TabletType {
	switch tabletType {
	case psdbconnect.TabletType_replica:
		return topodatapb.TabletType_REPLICA
	case psdbconnect.TabletType_batch:
		return topodatapb.TabletType_RDONLY
	default:
		return topodatapb.TabletType_PRIMARY
	}
}

func fromVStreamTabletType(tabletType topodatapb.TabletType) psdbconnect.TabletType {
	switch tabletType {
	case topodatapb.TabletType_REPLICA:
		return psdbconnect.TabletType_replica
	case topodatapb.TabletType_RDONLY:
		return psdbconnect.TabletType_batch
	default:
		return psdbconnect.TabletType_primary
	}
}

func joinVStreamColumns(columns []string) string {
	if len(columns) == 0 {
		return "*"
	}
	quoted := make([]string, 0, len(columns))
	for _, column := range columns {
		column = strings.TrimSpace(column)
		if column == "" {
			continue
		}
		quoted = append(quoted, quoteVStreamIdentifier(column))
	}
	if len(quoted) == 0 {
		return "*"
	}
	return strings.Join(quoted, ",")
}

func quoteVStreamIdentifier(identifier string) string {
	return "`" + strings.ReplaceAll(identifier, "`", "``") + "`"
}

func handleVStreamEvent(tableName string, cursor *psdbconnect.TableCursor, event *binlogdatapb.VEvent, fieldsByTable map[string][]*query.Field, onResult OnResult, onUpdate OnUpdate) (*psdbconnect.TableCursor, int, bool, error) {
	switch event.Type {
	case binlogdatapb.VEventType_FIELD:
		if event.FieldEvent != nil {
			cacheVStreamFields(fieldsByTable, event.FieldEvent.TableName, event.FieldEvent.Fields)
		}
	case binlogdatapb.VEventType_ROW:
		count, err := handleVStreamRows(cursor.GetKeyspace(), tableName, event.RowEvent, fieldsByTable, onResult, onUpdate)
		if err != nil {
			return cursor, 0, false, err
		}
		return cursor, count, false, nil
	case binlogdatapb.VEventType_VGTID:
		next, err := tableCursorFromVGtid(cursor, event.Vgtid, tableName)
		return next, 0, false, err
	case binlogdatapb.VEventType_LASTPK:
		next, err := tableCursorFromLastPK(cursor, event.LastPKEvent, tableName)
		return next, 0, false, err
	case binlogdatapb.VEventType_COPY_COMPLETED:
		return cursor, 0, true, nil
	}
	return cursor, 0, false, nil
}

// handleVStreamRows sends the rows of rowEvent if they are tableName's (see
// vstreamEventTable).
func handleVStreamRows(keyspace, tableName string, rowEvent *binlogdatapb.RowEvent, fieldsByTable map[string][]*query.Field, onResult OnResult, onUpdate OnUpdate) (int, error) {
	if rowEvent == nil || vstreamEventTable(keyspace, rowEvent.TableName) != tableName {
		return 0, nil
	}
	fields := vstreamFieldsForTable(fieldsByTable, rowEvent.TableName)
	if len(fields) == 0 {
		return 0, status.Error(codes.Internal, fmt.Sprintf("missing VStream fields for table %s", rowEvent.TableName))
	}
	if vstreamFieldsArePositional(fields) {
		// vttablet could not match the event to a table schema (for example after
		// a column type change) and only knows positions (@1, @2, ...). Nothing
		// would match the column selection, so fail instead of syncing empty rows.
		return 0, fmt.Errorf("cannot determine table columns for %s: event has positional column names only (%s)", tableName, fields[0].Name)
	}

	records := 0
	for _, change := range rowEvent.RowChanges {
		switch {
		case change.After != nil && change.Before == nil:
			if onResult != nil {
				if err := onResult(vstreamRowResult(fields, change.After), OpType_Insert); err != nil {
					return records, rowCallbackError("unable to serialize row", err)
				}
			}
			records++
		case change.After == nil && change.Before != nil:
			if onResult != nil {
				if err := onResult(vstreamRowResult(fields, change.Before), OpType_Delete); err != nil {
					return records, rowCallbackError("unable to serialize row", err)
				}
			}
			records++
		case change.After != nil && change.Before != nil:
			if onUpdate != nil {
				if err := onUpdate(&UpdatedRow{
					Before: vstreamRowResult(fields, change.Before),
					After:  vstreamRowResult(fields, change.After),
				}); err != nil {
					return records, rowCallbackError("unable to serialize update", err)
				}
			}
			records++
		}
	}
	return records, nil
}

// rowCallbackError keeps the cause of a row callback failure. Errors that carry
// a gRPC status (for example a failed Send to Fivetran, or a typed serialization
// error from the handlers package) are wrapped so their code and type survive;
// anything else becomes codes.Internal, as before.
func rowCallbackError(message string, err error) error {
	var grpcErr interface{ GRPCStatus() *status.Status }
	if errors.As(err, &grpcErr) {
		return fmt.Errorf("%s: %w", message, err)
	}
	return status.Error(codes.Internal, fmt.Sprintf("%s: %v", message, err))
}

func vstreamRowResult(fields []*query.Field, row *query.Row) *sqltypes.Result {
	return sqltypes.Proto3ToResult(&query.QueryResult{
		Fields: fields,
		Rows:   []*query.Row{row},
	})
}

func cacheVStreamFields(fieldsByTable map[string][]*query.Field, tableName string, fields []*query.Field) {
	fieldsByTable[tableName] = fields
	fieldsByTable[normalizeVStreamTableName(tableName)] = fields
}

func vstreamFieldsForTable(fieldsByTable map[string][]*query.Field, tableName string) []*query.Field {
	if fields := fieldsByTable[tableName]; len(fields) > 0 {
		return fields
	}
	return fieldsByTable[normalizeVStreamTableName(tableName)]
}

// vstreamEventTable returns the table a VStream event names. vtgate sends
// "keyspace.table"; only that keyspace is taken off, because a table's own
// name may have a dot in it: with normalizeVStreamTableName the rows of
// `a.b` would count as rows of `b`.
func vstreamEventTable(keyspace, eventTableName string) string {
	if keyspace == "" {
		return normalizeVStreamTableName(eventTableName)
	}
	return strings.TrimPrefix(eventTableName, keyspace+".")
}

func normalizeVStreamTableName(tableName string) string {
	if idx := strings.LastIndex(tableName, "."); idx >= 0 {
		return tableName[idx+1:]
	}
	return tableName
}

func tableCursorFromVGtid(cursor *psdbconnect.TableCursor, vgtid *binlogdatapb.VGtid, tableName string) (*psdbconnect.TableCursor, error) {
	if vgtid == nil {
		return cursor, nil
	}
	for _, shardGtid := range vgtid.ShardGtids {
		if shardGtid.Keyspace != cursor.Keyspace || shardGtid.Shard != cursor.Shard {
			continue
		}
		next := cloneTableCursor(cursor)
		if shardGtid.Gtid != "" {
			next.Position = shardGtid.Gtid
		}
		next.LastKnownPk = lastKnownPKForTable(shardGtid.TablePKs, cursor.Keyspace, tableName)
		if err := validateLastKnownPKFields(next.LastKnownPk, tableName); err != nil {
			return cursor, err
		}
		return next, nil
	}
	return cursor, nil
}

func tableCursorFromLastPK(cursor *psdbconnect.TableCursor, event *binlogdatapb.LastPKEvent, tableName string) (*psdbconnect.TableCursor, error) {
	if event == nil || event.TableLastPK == nil || !copyProgressIsForTable(cursor.GetKeyspace(), event.TableLastPK.TableName, tableName) {
		return cursor, nil
	}
	next := cloneTableCursor(cursor)
	if event.Completed {
		next.LastKnownPk = nil
		return next, nil
	}
	next.LastKnownPk = event.TableLastPK.Lastpk
	if err := validateLastKnownPKFields(next.LastKnownPk, tableName); err != nil {
		return cursor, err
	}
	return next, nil
}

// copyProgressIsForTable reports whether the copy progress (a LASTPK event,
// or a cursor's table PKs) named name is tableName's. vtgate sends the plain
// table name there, unlike in row and field events; "keyspace.table" is
// accepted as well. The name is compared as a whole: a table's own name may
// have a dot in it.
func copyProgressIsForTable(keyspace, name, tableName string) bool {
	return name == tableName || (keyspace != "" && name == keyspace+"."+tableName)
}

func lastKnownPKForTable(tablePKs []*binlogdatapb.TableLastPK, keyspace, tableName string) *query.QueryResult {
	for _, tablePK := range tablePKs {
		if tablePK != nil && copyProgressIsForTable(keyspace, tablePK.TableName, tableName) {
			return tablePK.Lastpk
		}
	}
	return nil
}

func validateLastKnownPKFields(lastPK *query.QueryResult, tableName string) error {
	if lastPK == nil || len(lastPK.Fields) > 0 {
		return nil
	}
	return status.Error(codes.Internal, fmt.Sprintf("VStream copy cursor for table %s is missing LastKnownPk field metadata", tableName))
}

func tableCursorHasProgress(tc *psdbconnect.TableCursor) bool {
	return tc != nil && (tc.Position != "" || tc.LastKnownPk != nil)
}

func tableCursorMadeProgress(before, after *psdbconnect.TableCursor) bool {
	if after == nil {
		return false
	}
	if before == nil {
		return tableCursorHasProgress(after)
	}
	return before.Position != after.Position || !proto.Equal(before.LastKnownPk, after.LastKnownPk)
}

// shouldCheckpointCursor reports whether sync checkpoints tc in the middle of
// the stream. tc only moves on a VGTID event (after a transaction's rows) or a
// LASTPK event, so it is always a position the stream can resume from; rows
// sent after it are sent again on resume, as upserts and deletes of the same
// rows. It checkpoints:
//
//   - when the table's historical copy finished (copyDone), so the next sync
//     resumes in the binlog phase instead of copying the table again;
//   - during the copy (tc.LastKnownPk set): every cursorCheckpointRows rows;
//   - during the copy and the binlog phase: once cursorCheckpointInterval has
//     passed since the last checkpoint (Fivetran asks for at least one an
//     hour), also when no rows for the table arrive.
//
// Only when tc moved since the last checkpoint (checkpointed). Never while the
// copy is not done but tc has no LastKnownPk (copying): resuming from such a
// cursor would skip the rest of the copy. Never while a TrackedStepOver stream
// runs without a stepped-over column (stopAtDDL): the next sync must resume
// from the cursor the schema history scan verified.
func shouldCheckpointCursor(tc, checkpointed *psdbconnect.TableCursor, recordsSinceCheckpoint int, lastCheckpoint time.Time, stopAtDDL, copying, copyDone bool) bool {
	if tc == nil || !tableCursorHasProgress(tc) || !tableCursorMadeProgress(checkpointed, tc) || stopAtDDL {
		return false
	}
	if copying && tc.LastKnownPk == nil {
		return false
	}
	if copyDone {
		return true
	}
	if tc.LastKnownPk != nil && recordsSinceCheckpoint > 0 && cursorCheckpointRows > 0 && recordsSinceCheckpoint >= cursorCheckpointRows {
		return true
	}
	return cursorCheckpointInterval > 0 && time.Since(lastCheckpoint) >= cursorCheckpointInterval
}

// copyCompletedByVGTID reports whether event ends the table's copy. vtgate
// does not pass vttablet's LASTPK events on: it merges them into the VGTID it
// sends instead (vstream_manager sendEventsLocked), and removes the table from
// the VGTID's TablePKs when its copy completed. So the copy is done at the
// first VGTID without the table's LastKnownPk after one with it (prev).
func copyCompletedByVGTID(event *binlogdatapb.VEvent, prev, next *psdbconnect.TableCursor) bool {
	return event.GetType() == binlogdatapb.VEventType_VGTID && prev.GetLastKnownPk() != nil && next.GetLastKnownPk() == nil
}

// resumableAfterWindow reports whether a stream can resume from the cursor a
// stream that started at start reached (end): a copy cursor, a binlog position
// of a stream that started in the binlog phase, or the binlog position of a
// stream whose copy completed (copied, see syncStream). A stream that started
// in the copy and ended without a LastKnownPk before its copy completed is
// not: that cursor does not say which rows were copied.
func resumableAfterWindow(start, end *psdbconnect.TableCursor, copied bool) bool {
	if !tableCursorHasProgress(end) {
		return false
	}
	return end.LastKnownPk != nil || !tableCursorInCopy(start) || copied
}

func cloneTableCursor(tc *psdbconnect.TableCursor) *psdbconnect.TableCursor {
	if tc == nil {
		return nil
	}
	return proto.Clone(tc).(*psdbconnect.TableCursor)
}

func (p connectClient) filterExistingColumns(ctx context.Context, ps PlanetScaleSource, tableName string, columns []string) ([]string, error) {
	existingColumns := []string{}
	results, err := (*p.Mysql).GetKeyspaceTableColumns(ctx, ps.Database, tableName)
	if err != nil {
		existingColumns = columns
	} else {
		columnSet := map[string]bool{}
		for _, result := range results {
			columnSet[result.Name] = true
		}

		for _, c := range columns {
			if columnSet[c] {
				existingColumns = append(existingColumns, c)
			}
		}

	}
	return existingColumns, err
}

// ColumnOrderReader is implemented by a ConnectClient that can read a table's
// live column order (table order) when the sync gets to the table. The sync
// handler compares and saves that order rather than the one in the schema
// read at the start of the sync, which can be hours older on a large
// connection: an order read before the table's binlog positions are read is
// never ahead of the cursors, and one read just before is rarely behind them.
type ColumnOrderReader interface {
	ColumnOrder(ctx context.Context, keyspace, tableName string) ([]string, error)
}

var _ ColumnOrderReader = connectClient{}

// ShardColumnOrderReader is implemented by a ConnectClient that can read the
// live column order of a table as one shard has it (see
// MysqlClient.GetShardTableColumnOrder). The sync handler compares every
// shard's saved order with that shard's own live order, because Online DDL
// cuts the shards over independently.
type ShardColumnOrderReader interface {
	ShardColumnOrder(ctx context.Context, ps PlanetScaleSource, keyspace, shard, tableName string) ([]string, error)
}

var _ ShardColumnOrderReader = connectClient{}

// ShardColumnOrder returns every column of the table in table order on one
// shard, or ErrColumnOrderUnavailable.
//
// It is read from the shard's primary, also with UseReplica. The primary has
// every schema change that any replica has: if its order matches the saved
// one, the replica the VStream runs on cannot have applied a column change
// since the cursor either (apart from one that was reverted again). An order
// read from a replica could come from one that is behind the stream's
// replica, and a reorder would then pass the check unseen. The order of an
// unsharded table (ColumnOrder) comes from the primary as well.
func (p connectClient) ShardColumnOrder(ctx context.Context, ps PlanetScaleSource, keyspace, shard, tableName string) ([]string, error) {
	if p.Mysql == nil || *p.Mysql == nil {
		return nil, ErrColumnOrderUnavailable
	}
	return (*p.Mysql).GetShardTableColumnOrder(ctx, keyspace, shard, tableName, psdbconnect.TabletType_primary)
}

// ShardColumnDetailsReader is implemented by a ConnectClient that can read
// SHOW COLUMNS of a table as one shard has it (see
// MysqlClient.GetShardTableColumns).
type ShardColumnDetailsReader interface {
	ShardColumnDetails(ctx context.Context, ps PlanetScaleSource, keyspace, shard, tableName string) ([]ColumnDetail, error)
}

var _ ShardColumnDetailsReader = connectClient{}

// ShardColumnDetails returns SHOW COLUMNS of the table on one shard (of ps's
// tablet type), or ErrColumnOrderUnavailable.
func (p connectClient) ShardColumnDetails(ctx context.Context, ps PlanetScaleSource, keyspace, shard, tableName string) ([]ColumnDetail, error) {
	if p.Mysql == nil || *p.Mysql == nil {
		return nil, ErrColumnOrderUnavailable
	}
	tabletType := psdbconnect.TabletType_primary
	if ps.UseReplica {
		tabletType = psdbconnect.TabletType_replica
	}
	return (*p.Mysql).GetShardTableColumns(ctx, keyspace, shard, tableName, tabletType)
}

// ShardMigrationReader is implemented by a ConnectClient that can read an
// Online DDL migration as one shard has it (see MysqlClient.GetShardMigration).
type ShardMigrationReader interface {
	ShardMigration(ctx context.Context, ps PlanetScaleSource, keyspace, shard, uuid string) (*OnlineDDLMigration, error)
}

var _ ShardMigrationReader = connectClient{}

// ShardMigration returns the shard's row of SHOW VITESS_MIGRATIONS for the
// migration (nil if it has none), read on the shard's primary, or
// ErrColumnOrderUnavailable.
func (p connectClient) ShardMigration(ctx context.Context, ps PlanetScaleSource, keyspace, shard, uuid string) (*OnlineDDLMigration, error) {
	if p.Mysql == nil || *p.Mysql == nil {
		return nil, ErrColumnOrderUnavailable
	}
	return (*p.Mysql).GetShardMigration(ctx, keyspace, shard, uuid)
}

// PrimaryPositionReader is implemented by a ConnectClient that can read a
// shard's current binlog position on its primary. Every tablet of a shard has
// applied a subset of the primary's GTIDs, so a position read from the
// primary after a column order was read (on any tablet) contains every
// schema change that order reflects. The sync handler saves a shard's column
// order only once the shard's cursor contains that position, so the saved
// order is never ahead of the cursor, also with UseReplica (the order and the
// VStream may come from different replicas).
type PrimaryPositionReader interface {
	PrimaryPosition(ctx context.Context, ps PlanetScaleSource, keyspace, shard, tableName string) (string, error)
}

var _ PrimaryPositionReader = connectClient{}

// PrimaryPosition returns the shard's current binlog position on its primary.
func (p connectClient) PrimaryPosition(ctx context.Context, ps PlanetScaleSource, keyspace, shard, tableName string) (string, error) {
	return p.getLatestCursorPosition(ctx, shard, keyspace, tableName, ps, psdbconnect.TabletType_primary)
}

// ErrColumnOrderUnavailable: the client has no MySQL connection to read the
// column order with.
var ErrColumnOrderUnavailable = errors.New("column order is not available")

// ColumnOrder returns every column of the table in table order
// (information_schema ordinal_position), or ErrColumnOrderUnavailable.
func (p connectClient) ColumnOrder(ctx context.Context, keyspace, tableName string) ([]string, error) {
	if p.Mysql == nil || *p.Mysql == nil {
		return nil, ErrColumnOrderUnavailable
	}
	columns, err := (*p.Mysql).GetKeyspaceTableColumns(ctx, keyspace, tableName)
	if err != nil {
		return nil, err
	}
	order := make([]string, 0, len(columns))
	for _, c := range columns {
		order = append(order, c.Name)
	}
	return order, nil
}

func (p connectClient) getLatestCursorPosition(ctx context.Context, shard, keyspace string, tableName string, ps PlanetScaleSource, tabletType psdbconnect.TabletType) (string, error) {
	timeout := 45 * time.Second
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var (
		err    error
		client vstreamClient
		close  func()
	)

	client, close, err = p.newVStreamClient(ctx, ps)
	if err != nil {
		return "", err
	}
	defer close()

	c, err := client.VStream(ctx, buildVStreamRequest(tableName, nil, &psdbconnect.TableCursor{
		Shard:    shard,
		Keyspace: keyspace,
		Position: "current",
	}, tabletType))
	if err != nil {
		return "", err
	}

	for {
		res, err := c.Recv()
		if err != nil {
			return "", err
		}

		position := vgtidPositionForShard(res.GetEvents(), keyspace, shard)
		if position != "" {
			return position, nil
		}
	}
}

func vgtidPositionForShard(events []*binlogdatapb.VEvent, keyspace, shard string) string {
	for _, event := range events {
		if event.GetType() != binlogdatapb.VEventType_VGTID {
			continue
		}
		for _, shardGtid := range event.GetVgtid().GetShardGtids() {
			if shardGtid.Keyspace == keyspace && shardGtid.Shard == shard && shardGtid.Gtid != "" {
				return shardGtid.Gtid
			}
		}
	}
	return ""
}

func IsBinlogsExpirationError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "Cannot replicate because the source purged required binary logs")
}

// tabletNotFoundForVStream matches vtgate's tablet picker giving up, e.g.
//
//	failed to find a REPLICA tablet for VStream in releaf/- within the planetscale_operator_default cell(s): context has expired
var tabletNotFoundForVStream = regexp.MustCompile(`failed to find a ([A-Z]+) tablet for VStream in \S+/\S+ within the .* cell\(s\).*context has expired`)

// IsVStreamTabletNotFoundError reports whether vtgate (Vitess v24+) gave up
// picking a tablet of the requested type for VStream. Vitess ignores a tablet
// that fails with MySQL error 1236/1789 (purged binary logs) or a GTID set
// mismatch; once every tablet is ignored the picker times out with this error
// and the original "purged required binary logs" text is lost. It is only a
// signal of an unusable saved position when a position check against the same
// tablet type succeeded just before, which connectClient.Read guarantees.
func IsVStreamTabletNotFoundError(err error, tabletType psdbconnect.TabletType) bool {
	if err == nil {
		return false
	}
	m := tabletNotFoundForVStream.FindStringSubmatch(err.Error())
	return m != nil && m[1] == toVStreamTabletType(tabletType).String()
}

// SuspectedBinlogExpirationError is returned by Read when VStream cannot find a
// tablet for the saved position although the position check on the same tablet
// type succeeded and no progress was made. The most likely cause is that the
// binlogs for the saved position were purged on every tablet.
type SuspectedBinlogExpirationError struct {
	Keyspace, Shard, Table string
	Err                    error
}

func (e *SuspectedBinlogExpirationError) Error() string {
	return fmt.Sprintf("suspected binlog expiration for %s.%s (shard %s): %v", e.Keyspace, e.Table, e.Shard, e.Err)
}

func (e *SuspectedBinlogExpirationError) Unwrap() error { return e.Err }

// IsShardNotFoundInVGTIDError reports whether VStream refused to start because a
// shard stored in the Fivetran cursor no longer exists in the keyspace, e.g.
// after a reshard, or because older connector versions stored a bogus shard
// name such as "prod_main_sharded/-40" for keyspace "prod_main".
//
// Example (vtgate, FailedPrecondition):
//
//	error starting stream from shard GTID keyspace:"prod_main" shard:"prod_main_sharded/-40" gtid:"current":
//	failed to determine if keyspace prod_main has been resharded:
//	shard provided in VGTID, prod_main_sharded/-40, not found in the prod_main keyspace
func IsShardNotFoundInVGTIDError(err error) bool {
	if err == nil {
		return false
	}
	message := err.Error()
	return strings.Contains(message, "shard provided in VGTID") &&
		strings.Contains(message, "not found in the")
}

func IsVStreamSchemaIncompatibilityError(err error) bool {
	if err == nil {
		return false
	}

	message := err.Error()
	// The binlog event has more columns than the table schema vstreamer has, e.g.
	// events written before a column was dropped (vstreamer.go buildTablePlan).
	if strings.Contains(message, "cannot determine table columns for ") && strings.Contains(message, ": event has ") {
		return true
	}
	// vtgate can rewrap the vttablet error ("persistent error in vstream ...;
	// giving up: target: ...: vttablet: rpc error: code = FailedPrecondition"),
	// so accept either rendering of the FAILED_PRECONDITION code.
	if !strings.Contains(message, "Code: FAILED_PRECONDITION") && !strings.Contains(message, "code = FailedPrecondition") {
		return false
	}
	if !strings.Contains(message, "failed to build table replication plan") {
		return false
	}

	return strings.Contains(message, "cannot use column names in vstream filter") ||
		(strings.Contains(message, "column ") && strings.Contains(message, " not found in table "))
}

// errSchemaChangeAhead: sync stopped in front of a schema change on the
// table, and returned the cursor before it (see stopBeforeDDL in Read).
var errSchemaChangeAhead = errors.New("the vstream reached a schema change that adds a column the filter leaves out")

// columnsNotIn returns the columns that are not in kept, compared without
// case.
func columnsNotIn(columns, kept []string) []string {
	var out []string
	for _, c := range columns {
		if !slices.ContainsFunc(kept, func(k string) bool { return strings.EqualFold(k, c) }) {
			out = append(out, c)
		}
	}
	return out
}

// errStreamEnded: vtgate ended the VStream (io.EOF) before sync reached the
// stop position.
var errStreamEnded = errors.New("the vstream ended before it reached the stop position")

// ErrReadStoppedEarly is returned by Read, with the cursor it reached, when it
// stopped before it reached the position it was meant to reach: it gave up
// after maxConsecutiveSyncTimeouts timeouts without progress (it has already
// sent a Warning), or vtgate ended the stream (io.EOF) early. The caller keeps
// the cursor but must not assume the table was read up to the current
// position.
var ErrReadStoppedEarly = errors.New("read stopped before reaching the current position")

// vstreamFieldsArePositional reports whether fields are the positional names
// vttablet gives the columns of an event it could not match to a table schema:
// exactly @1, @2, ... in order. A quoted column name like `@id` is a real name.
func vstreamFieldsArePositional(fields []*query.Field) bool {
	for i, f := range fields {
		if f.GetName() != "@"+strconv.Itoa(i+1) {
			return false
		}
	}
	return len(fields) > 0
}

// maxVStreamErrorReasonLength caps VStreamErrorReason; Fivetran cuts long
// error messages, so the reason has to fit well inside what survives.
const maxVStreamErrorReasonLength = 400

var (
	vterrorCodePattern = regexp.MustCompile(`Code: [A-Z_]+`)
	gtidSetPattern     = regexp.MustCompile(`\b(MySQL56|MariaDB|FilePos)/(?:[0-9A-Za-z_.:,-]*[0-9A-Za-z])?`)
)

// VStreamErrorReason returns what vttablet said went wrong in a VStream error,
// or "" if the error has no vttablet part. vtgate puts the whole GTID set of
// the saved position in front of the reason ("error starting stream from shard
// GTID ...: persistent error in vstream ...; giving up: target: ...: vttablet:
// rpc error: ... Code: FAILED_PRECONDITION\ncolumn c not found in table t"),
// and that set grows with every primary failover, so a log or error that
// leads with the raw message loses the reason when it is cut. The reason is
// taken from the last vterrors "Code: ..." (or else the last "vttablet: "),
// with any GTID set in it replaced by "<flavor>/…" and its lines joined.
func VStreamErrorReason(err error) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	var reason string
	if locs := vterrorCodePattern.FindAllStringIndex(message, -1); len(locs) > 0 {
		reason = message[locs[len(locs)-1][0]:]
	} else if i := strings.LastIndex(message, "vttablet: "); i >= 0 {
		reason = message[i+len("vttablet: "):]
	} else {
		return ""
	}
	reason = gtidSetPattern.ReplaceAllString(reason, "$1/…")
	var lines []string
	for _, line := range strings.Split(reason, "\n") {
		if line = strings.Join(strings.Fields(line), " "); line != "" {
			lines = append(lines, line)
		}
	}
	if len(lines) == 0 {
		return ""
	}
	reason = lines[0]
	if len(lines) > 1 {
		sep := "; "
		if vterrorCodePattern.FindString(lines[0]) == lines[0] {
			sep = " " // "Code: FAILED_PRECONDITION column c not found in table t; ..."
		}
		reason += sep + strings.Join(lines[1:], "; ")
	}
	if r := []rune(reason); len(r) > maxVStreamErrorReasonLength {
		reason = string(r[:maxVStreamErrorReasonLength]) + "…"
	}
	return reason
}

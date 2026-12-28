package handlers

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/pkg/errors"

	"github.com/planetscale/fivetran-source/lib"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	fivetransdk "github.com/planetscale/fivetran-source/fivetran_sdk.v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"vitess.io/vitess/go/sqltypes"
)

type Sync struct{}

func (s *Sync) Handle(ctx context.Context, psc *lib.PlanetScaleSource, db *lib.ConnectClient, logger Serializer, state *lib.SyncState, schema *fivetransdk.Selection_WithSchema) error {
	if err := s.handle(ctx, psc, db, logger, state, schema); err != nil {
		// Don't tell the customer "No action is needed" on a failing sync. The
		// historical re-sync still recovers on the next sync: either the reset
		// cursor was already checkpointed, or the binlogs are still expired and
		// the cursor is reset (and recorded) again.
		return err
	}
	// Send at most one combined Warning for every table/shard whose cursor was
	// reset because binlogs expired during this sync (no-op if none, or if it
	// was already flushed before raising a Task).
	if fErr := logger.FlushBinlogExpirationWarning(); fErr != nil {
		logger.Severe(fmt.Sprintf("failed to send binlog expiration warning: %v", fErr))
	}
	return nil
}

func (s *Sync) handle(ctx context.Context, psc *lib.PlanetScaleSource, db *lib.ConnectClient, logger Serializer, state *lib.SyncState, schema *fivetransdk.Selection_WithSchema) (retErr error) {
	if state == nil {
		return status.Error(codes.Internal, "syncState cannot be nil")
	}

	if db == nil {
		return status.Error(codes.Internal, "database accessor has not been initialized")
	}
	// One reconnect budget per shard that stays down, not one per table.
	ctx = lib.WithReconnectGiveUps(ctx)
	// A table that fails must not hold up the other tables in the connection:
	// remember the first error/Task, keep syncing the remaining tables, and
	// report it after their progress has been checkpointed.
	var (
		firstErr    error
		pendingTask string
		// outputErr is the first failure to send to Fivetran's output stream
		// (see OutputStreamError). Nothing more can reach Fivetran after it,
		// so the sync ends instead of streaming the remaining tables.
		outputErr error
		// taskSent: pendingTask went out (at the end of the sync).
		taskSent bool
	)
	defer func() {
		// A sync that ends early with an error (a missing stream state, an
		// invalid cursor, a failed Truncate or checkpoint) still sends the
		// Task raised for an earlier table, so the customer is told what to
		// do, unless nothing more can reach Fivetran (its output stream broke
		// or the sync was cancelled).
		if retErr == nil || pendingTask == "" || taskSent || outputErr != nil || ctx.Err() != nil {
			return
		}
		if fErr := logger.FlushBinlogExpirationWarning(); fErr != nil {
			logger.Severe(fmt.Sprintf("failed to send binlog expiration warning: %v", fErr))
		}
		if tErr := logger.SendTask(pendingTask); tErr != nil {
			logger.Severe(fmt.Sprintf("failed to send the pending Task after the sync failed: %v", tErr))
		}
	}()
	noteOutput := func(err error) error {
		var ose *OutputStreamError
		if outputErr == nil && errors.As(err, &ose) {
			outputErr = err
		}
		return err
	}
	// stop reports why the sync must end now, or nil: the sync's context is
	// done (Fivetran cancelled the call or its deadline passed, so every
	// remaining table would fail the same way), or Fivetran's output stream
	// broke.
	stop := func(stateKey string) error {
		if ctxErr := ctx.Err(); ctxErr != nil {
			logger.Severe(fmt.Sprintf("stopping the sync before table %s: %v", stateKey, ctxErr))
			return status.FromContextError(ctxErr).Err()
		}
		if outputErr != nil {
			logger.Severe(fmt.Sprintf("stopping the sync at table %s: sending to Fivetran failed: %v", stateKey, outputErr))
			return outputErr
		}
		return nil
	}
keyspaces:
	for _, ks := range includedKeyspaces(schema) {
		for _, table := range includedTables(ks) {
			stateKey := ks.SchemaName + ":" + table.TableName
			if err := stop(stateKey); err != nil {
				return err
			}
			streamState, ok := state.Keyspaces[ks.SchemaName].Streams[stateKey]
			if !ok {
				return status.Error(codes.Internal, fmt.Sprintf("Unable to read state for stream %v", stateKey))
			}
			onRow := func(res *sqltypes.Result, op lib.Operation) error {
				return noteOutput(logger.Record(res, ks, table, op))
			}

			onUpdate := func(upd *lib.UpdatedRow) error {
				return noteOutput(logger.Update(upd, ks, table))
			}

			// Any change of the column order since the saved cursors (a column
			// added anywhere, dropped, renamed or moved): without the vttablet
			// schema historian the older binlog events would be decoded by
			// position against the current schema. Stream the table only if
			// the schema tracker recorded the change (or the cursors are
			// already past it); otherwise raise the re-sync Task instead of
			// streaming the table.
			// Every shard is checked against its own saved and live order: Online
			// DDL cuts the shards over independently.
			order := checkColumnOrder(ctx, db, logger, psc, ks.SchemaName, table.TableName, streamState)
			// trackedShards: the shards whose schema history scan in this sync
			// found every schema change tracked; stepOverColumns: per changed
			// shard, the selected new columns that may be stepped over if so
			// (see stepOverColumns, read before the scan).
			var (
				trackedShards   map[string]trackedRange
				stepOverColumns map[string][]string
			)
			if orderErr := order.changed; orderErr != nil {
				stepOverColumns = stepOverCandidates(ctx, db, logger, psc, ks.SchemaName, table.TableName, streamState, order, includedColumns(table))
				tracked, failedShard, hErr := verifySchemaHistory(ctx, db, logger, psc, streamState, orderErr, order, includedColumns(table))
				trackedShards = tracked
				if err := stop(stateKey); err != nil {
					// A scan cut short by the cancelled sync proves nothing about
					// the table: no mark, no Task.
					return err
				}
				if hErr == nil {
					if !order.hasUnknownLiveOrder() {
						why := "the saved cursors are already past the schema change"
						if len(tracked) > 0 {
							why = "the schema tracker recorded the schema change, so the older binlog events are decoded with the schema they were written with"
						}
						logger.Info(fmt.Sprintf("table %s: column order changed on shard(s) %s (%s); %s, syncing as usual",
							stateKey, strings.Join(order.changedShards, ","), orderErr.Reason, why))
					}
				} else {
					var incomplete *schemaScanIncompleteError
					if errors.As(hErr, &incomplete) {
						// The scan saved how far it got on the shard's cursor:
						// checkpoint it so the next sync resumes there. The
						// table is not streamed until the scan is done.
						if sErr := noteOutput(logger.State(*state)); sErr != nil {
							return status.Error(codes.Internal, sErr.Error())
						}
						summary := logSkippedTable(logger, stateKey, hErr)
						if firstErr == nil {
							firstErr = status.Error(codes.Internal, fmt.Sprintf("failed to download rows for table : %s , error : %s", table.TableName, summary))
						}
						continue
					}
					var suspected *lib.SuspectedBinlogExpirationError
					if errors.As(hErr, &suspected) && !streamState.Shards[failedShard].HasSuspectedBinlogExpiration() {
						// Same as a Read that fails this way (see below): mark the
						// cursor and fail this sync; the next one raises the Task.
						streamState.Shards[failedShard].SetSuspectedBinlogExpiration()
						if sErr := noteOutput(logger.State(*state)); sErr != nil {
							return status.Error(codes.Internal, sErr.Error())
						}
						summary := logSkippedTable(logger, stateKey, hErr)
						if firstErr == nil {
							firstErr = status.Error(codes.Internal, fmt.Sprintf("failed to download rows for table : %s , error : %s "+
								"(if the next sync fails the same way, a re-sync Task is raised)", table.TableName, summary))
						}
						continue
					}
					summary := logSkippedTable(logger, stateKey, hErr)
					if task := resyncTaskMessage(hErr, ks.SchemaName, table.TableName, failedShard); task != "" {
						if pendingTask == "" {
							pendingTask = task
						}
					} else if firstErr == nil {
						msg := summary
						var uoErr *unknownLiveOrderError
						if errors.As(hErr, &uoErr) {
							msg = hErr.Error()
						}
						firstErr = status.Error(codes.Internal, fmt.Sprintf("failed to download rows for table : %s , error : %s", table.TableName, msg))
					}
					if isConnectionWideError(hErr) {
						logger.Severe(fmt.Sprintf("stopping the sync after table %s: the error affects every table in the connection", stateKey))
						break keyspaces
					}
					continue
				}
			}
			// Skip the table before truncating or reading if any shard's live
			// column order is still unknown (e.g. initial copy, no saved order,
			// copy cursor with LastKnownPk only, or expired binlogs reset above).
			if shard, uErr := unknownShardLiveOrderError(ctx, db, psc, ks.SchemaName, table.TableName, streamState, order); uErr != nil {
				logSkippedTable(logger, stateKey, uErr)
				if task := resyncTaskMessage(uErr, ks.SchemaName, table.TableName, shard); task != "" {
					if pendingTask == "" {
						pendingTask = task
					}
				} else if firstErr == nil {
					firstErr = status.Error(codes.Internal, fmt.Sprintf("failed to download rows for table : %s , error : %s", table.TableName, uErr.Error()))
				}
				continue
			}
			// First pass: check if all shards are at the initial cursor. After
			// the column order check, whose schema history scan can reset a
			// cursor whose binary logs expired: a table whose every shard is
			// copied again must be truncated first, or rows deleted at the
			// source meanwhile would stay in the destination.
			allShardsHaveNoProgress := true
			hasShards := false

			for _, shardState := range streamState.Shards {
				hasShards = true
				tc, err := shardState.SerializedCursorToTableCursor()
				if err != nil {
					return status.Error(codes.Internal, fmt.Sprintf("invalid cursor for stream %v, failed with [%v]", stateKey, err))
				}

				// LastKnownPk is durable historical-copy progress even when Position is empty.
				if tc.Position != "" || tc.LastKnownPk != nil {
					allShardsHaveNoProgress = false
					break // No need to check remaining shards
				}
			}

			// Call truncate before any Read operations only when no shard has durable progress.
			if hasShards && allShardsHaveNoProgress {
				if err := noteOutput(logger.Truncate(ks, table)); err != nil {
					return status.Error(codes.Internal, fmt.Sprintf("failed to truncate table %s, error: %s", table.TableName, err.Error()))
				}
			}

			// Second pass: perform the actual sync for each shard
			// shardsRead: shards of the table already read in this pass.
			shardsRead := 0
			for shardName, shardState := range streamState.Shards {
				// The shard's order was checked before the schema history scan
				// and the earlier shards' reads: a column added on it since
				// would be left out of the filter, and the rows after its
				// cut-over would lose it for good once the cursor moves on.
				if so := order.shards[shardName]; so != nil && so.live != nil && (order.changed != nil || shardsRead > 0) {
					if why := shardColumnOrderMoved(ctx, db, psc, ks.SchemaName, table.TableName, shardName, so.live, len(streamState.Shards) == 1 && shardName == "-"); why != "" {
						summary := logSkippedTable(logger, stateKey, errors.New(why))
						if firstErr == nil {
							firstErr = status.Error(codes.Internal, fmt.Sprintf("failed to download rows for table : %s , error : %s", table.TableName, summary))
						}
						break
					}
				}
				shardsRead++
				// The shard's live column order is saved once the shard's
				// cursor is known not to be behind it (see pendingColumnOrder).
				pending := newPendingColumnOrder(ctx, db, logger, psc, state, ks.SchemaName, table.TableName, shardName, order.shards[shardName])
				onCursor := func(cursor *psdbconnect.TableCursor) error {
					sc, err := lib.TableCursorToSerializedCursor(cursor)
					if err != nil {
						return status.Error(codes.Internal, "unable to serialize table cursor")
					}
					state.Keyspaces[ks.SchemaName].Streams[stateKey].Shards[shardName] = sc
					// Also during a copy that spans several syncs: the order
					// goes out with the first checkpoint that covers it.
					pending.saveIfCovered(state, cursor.Position)
					return noteOutput(logger.State(*state))
				}
				tc, err := shardState.SerializedCursorToTableCursor()
				if err != nil {
					return status.Error(codes.Internal, fmt.Sprintf("invalid cursor for stream %v, failed with [%v]", stateKey, err))
				}

				columns := includedColumns(table)
				readCtx := ctx
				// Read filters the selected columns against the shard's own
				// live order checked above, not vtgate's (from any one shard):
				// during an Online DDL the shards cut over on their own.
				if so := order.shards[shardName]; so != nil && so.live != nil {
					readCtx = lib.WithShardColumnOrder(readCtx, lib.ShardColumnOrder{Shard: shardName, Columns: so.live})
				}
				if r, ok := trackedShards[shardName]; ok {
					stepOver, retry := trackedStepOver(ctx, db, psc, logger, ks.SchemaName, table.TableName, shardName, r, stepOverColumns[shardName])
					cur := state.Keyspaces[ks.SchemaName].Streams[stateKey].Shards[shardName]
					if retry == "" {
						cur.MigrationUnread = false
					}
					if retry != "" && cur.MigrationUnread {
						// The second sync of this cursor that cannot tell: no
						// step-over, so the read decides (the re-sync Task if the
						// new column is not in the older events).
						logger.Info(fmt.Sprintf("table %s:%s shard %s: %s; that is the second sync in a row, so a selected new column will not be stepped over", ks.SchemaName, table.TableName, shardName, retry))
						stepOver, retry = nil, ""
					}
					if retry != "" {
						// Not known yet whether the new column may be stepped
						// over: reading now would end in the re-sync Task.
						// Remembered on the cursor, like a suspected binlog
						// expiration: the next sync does not wait again.
						cur.MigrationUnread = true
						if sErr := noteOutput(logger.State(*state)); sErr != nil {
							return status.Error(codes.Internal, sErr.Error())
						}
						summary := logSkippedTable(logger, stateKey, errors.New(retry))
						if firstErr == nil {
							firstErr = status.Error(codes.Internal, fmt.Sprintf("failed to download rows for table : %s , error : %s "+
								"(if the next sync cannot tell either, the new column is not stepped over)", table.TableName, summary))
						}
						break
					}
					if stepOver != nil {
						readCtx = lib.WithTrackedStepOver(readCtx, *stepOver)
					}
				}
				sc, err := (*db).Read(readCtx, logger, *psc, table.TableName, columns, tc, onRow, onCursor, onUpdate)
				if sErr := stop(stateKey); sErr != nil {
					// Checked before the error is classified: a Read cut short by
					// the cancelled sync can fail with vtgate's "no tablet found",
					// which must not count as suspected binlog expiration.
					return sErr
				}
				readComplete := err == nil
				if errors.Is(err, lib.ErrReadStoppedEarly) {
					// Read gave up after repeated timeouts (it already sent a
					// Warning), or vtgate ended the stream early: keep the cursor
					// it reached, but the shard was not read up to the current
					// position, so its live column order is not saved. A failure
					// to send that Warning is noted, so a broken output stream
					// stops the sync before the next table.
					_ = noteOutput(err)
					err = nil
				}
				var suspected *lib.SuspectedBinlogExpirationError
				if errors.As(err, &suspected) && !shardState.HasSuspectedBinlogExpiration() {
					// Seen once: a tablet that is briefly unavailable (for example during
					// a reparent) can look the same. Remember it on the cursor (Fivetran
					// returns the last checkpoint on the next sync, even after a failed
					// one) and fail this sync normally so Fivetran retries. If the next
					// sync fails the same way, resyncTaskMessage raises the Task.
					// The mark is its own field: it never touches error_code /
					// error_message, which belong to the explicit-expiry reset in lib.Read.
					// It goes on the shard's current cursor, which onCursor may have
					// replaced during this Read.
					state.Keyspaces[ks.SchemaName].Streams[stateKey].Shards[shardName].SetSuspectedBinlogExpiration()
					if sErr := noteOutput(logger.State(*state)); sErr != nil {
						return status.Error(codes.Internal, sErr.Error())
					}
					summary := logSkippedTable(logger, stateKey, err)
					if firstErr == nil {
						firstErr = status.Error(codes.Internal, fmt.Sprintf("failed to download rows for table : %s , error : %s "+
							"(if the next sync fails the same way, a re-sync Task is raised)", table.TableName, summary))
					}
					break
				}
				if err != nil {
					task := resyncTaskMessage(err, ks.SchemaName, table.TableName, shardName)
					if task == "" {
						task = serializationTaskMessage(err, ks.SchemaName, table.TableName, psc.TreatTinyIntAsBoolean)
						var rse *RowSerializationError
						if task != "" && errors.As(err, &rse) {
							// The primary key goes to the connector log only, not the Task.
							logger.Severe(serializationLogMessage(rse, ks.SchemaName, table.TableName))
						}
					}
					summary := logSkippedTable(logger, stateKey, err)
					if task != "" {
						if pendingTask == "" {
							pendingTask = task
						}
					} else if firstErr == nil {
						firstErr = status.Error(codes.Internal, fmt.Sprintf("failed to download rows for table : %s , error : %s", table.TableName, summary))
					}
					if isConnectionWideError(err) {
						logger.Severe(fmt.Sprintf("stopping the sync after table %s: the error affects every table in the connection", stateKey))
						break keyspaces
					}
					break
				}
				if sc != nil {
					// if we get any new state, we assign it here.
					// otherwise, the older state is round-tripped back to Fivetran.
					state.Keyspaces[ks.SchemaName].Streams[stateKey].Shards[shardName] = sc
					if end, cErr := sc.SerializedCursorToTableCursor(); cErr == nil {
						pending.saveIfCovered(state, end.Position)
					}
					if sErr := noteOutput(logger.State(*state)); sErr != nil { // Checkpoint after every shard
						return sErr
					}
				} else if shardState.HasSuspectedBinlogExpiration() {
					// The shard synced fine, so the earlier failure was transient.
					shardState.ClearSuspectedBinlogExpiration()
					if sErr := noteOutput(logger.State(*state)); sErr != nil {
						return sErr
					}
				}
				// Save the shard's live column order once the shard's cursor
				// contains the primary position read after that order, whatever
				// the other shards did (see pendingColumnOrder). An unknown live
				// order is never saved: the shard keeps its saved order and is
				// checked again.
				if cur, cErr := state.Keyspaces[ks.SchemaName].Streams[stateKey].Shards[shardName].SerializedCursorToTableCursor(); cErr == nil {
					pending.saveAfterRead(state, readComplete, cur.Position)
				}
			}
		}
	}
	if sErr := noteOutput(logger.State(*state)); sErr != nil {
		return status.Error(codes.Internal, sErr.Error())
	}
	if pendingTask != "" {
		taskSent = true
		// Fivetran stops the sync on a Task, so it goes out last, after every
		// other table was synced and checkpointed, and after any Warnings.
		if fErr := logger.FlushBinlogExpirationWarning(); fErr != nil {
			logger.Severe(fmt.Sprintf("failed to send binlog expiration warning: %v", fErr))
		}
		if tErr := logger.SendTask(pendingTask); tErr != nil {
			return status.Error(codes.FailedPrecondition, pendingTask)
		}
		return nil
	}
	return firstErr
}

// logSkippedTable logs why a table is skipped for the rest of the sync and
// returns the short form of err used in the sync error. Fivetran cuts long
// messages, and a VStream error leads with the GTID set of the saved position
// (kilobytes on a long-lived database), so the short line leads with the table
// and vttablet's reason (lib.VStreamErrorReason) and the full error, GTIDs
// included, goes in a line of its own.
func logSkippedTable(logger Serializer, stateKey string, err error) string {
	summary := lib.VStreamErrorReason(err)
	if summary == "" {
		summary = err.Error()
	}
	logger.Severe(fmt.Sprintf("skipping table %s for the rest of this sync: %s", stateKey, summary))
	if summary != err.Error() {
		logger.Severe(fmt.Sprintf("full error for table %s: %v", stateKey, err))
	}
	return summary
}

// ColumnOrderChangedError reports that a table's columns are no longer in the
// order saved with its cursors (see lib.ColumnOrderChange). It is only logged;
// the Task text comes from resyncTaskMessage and has no column names.
type ColumnOrderChangedError struct {
	Keyspace string
	Table    string
	Reason   string   // from lib.ColumnOrderChange
	Saved    []string // column order saved with the cursors
	Current  []string // live column order
	// Untracked is set when a shard's binlog has the schema change but no
	// schema version after it (lib.SchemaHistoryUntracked): the keyspace does
	// not run vttablet's schema tracker. Shard and DDL are from that shard.
	Untracked bool
	Shard     string
	DDL       string
}

func (e *ColumnOrderChangedError) Error() string {
	msg := fmt.Sprintf("column order of table %s changed since the last sync (%s), so binlog events from before the change "+
		"would be decoded into the wrong columns; saved order: %s; current order: %s",
		e.Table, e.Reason, strings.Join(e.Saved, ","), strings.Join(e.Current, ","))
	if e.Untracked {
		msg += fmt.Sprintf("; shard %s has the schema change %q with no schema version after it (track_schema_versions is off)", e.Shard, e.DDL)
	}
	return msg
}

// columnOrderCheck is the result of checkColumnOrder for one table.
type columnOrderCheck struct {
	// shards has every shard of the table; nil when the Serializer does not
	// know the source schema of the table (the check is skipped).
	shards map[string]*shardColumnOrder
	// changed is set for the first shard (in shard order) whose live order is
	// not its saved order (lib.ColumnOrderChange), or whose live order could
	// not be read.
	changed *ColumnOrderChangedError
	// changedShards lists every such shard, sorted; only these are scanned.
	changedShards []string
}

// shardColumnOrder is the column order check of one shard.
type shardColumnOrder struct {
	// live is the shard's live column order, saved for the shard once it was
	// read up to the current position; nil when it could not be read.
	live []string
	// err is why live could not be read, when live is nil.
	err error
}

// errUnknownShardColumnOrder is the Reason of a ColumnOrderChangedError for a
// shard whose live column order could not be read: its schema history is still
// scanned (so e.g. a removed shard raises its Task), and the read is skipped
// with a retryable error rather than passed silently.
const errUnknownShardColumnOrder = "the live column order of the shard could not be read"

// errUntrackedScanFinding is the Reason of a ColumnOrderChangedError for a
// shard whose live order matches its saved order again, but whose cursor
// carries an untracked finding of an earlier schema history scan
// (SchemaScanProgress.Untracked): it stays blocked until the cursor is reset.
const errUntrackedScanFinding = "an earlier schema history check of the shard's cursor found a schema change without a schema version"

// checkColumnOrder compares, for every shard of the table, the column order
// saved for that shard (lib.ShardStates.SavedColumnOrder) with the shard's
// own live order,
// if the Serializer knows the source schema (see SourceColumnOrderer).
//
// Online DDL cuts every shard over on its own, so vtgate's answer (from one of
// the shards) does not describe the others. For a table with more than one
// shard the live order of each shard is read with a shard-targeted query
// (lib.ShardColumnOrderReader, INVISIBLE columns included). If that fails the
// shard's live order is unknown: its schema history is still scanned when it
// has a saved binlog position (so e.g. a removed shard still raises its Task),
// the read is skipped with a retryable error, and the order is never saved.
// For an unsharded keyspace (one shard, "-") vtgate's order is that shard's,
// as before. vtgate's order is read again when the sync gets to the table
// (lib.ColumnOrderReader), else taken from the schema read at the start of the
// sync.
//
// Every live order is read before any of the shard's binlog positions, so the
// order saved after the shard's read is never ahead of its cursor. It never
// changes the saved orders: the caller saves a shard's live order once that
// shard's read completed, and keeps the saved orders when it raises the Task,
// so every sync raises it until the connection is re-synced (or
// verifySchemaHistory clears it).
//
// A shard with no durable progress (initial sync, "Resync all data", or a
// cursor reset after binlog expiration) is copied from scratch: it is not
// compared, only its order is recorded.
func checkColumnOrder(ctx context.Context, db *lib.ConnectClient, logger Serializer, psc *lib.PlanetScaleSource, keyspace, table string, streamState lib.ShardStates) columnOrderCheck {
	orderer, ok := logger.(SourceColumnOrderer)
	if !ok {
		return columnOrderCheck{}
	}
	current, ok := orderer.SourceColumnOrder(keyspace, table)
	if !ok {
		return columnOrderCheck{}
	}
	shards := make([]string, 0, len(streamState.Shards))
	for shard := range streamState.Shards {
		shards = append(shards, shard)
	}
	slices.Sort(shards)
	unsharded := len(shards) == 1 && shards[0] == "-"
	// freshErr: the live order of an unsharded table could not be read
	// again. The order from the start of the sync may predate a schema
	// change, so the shard's live order is unknown (the read is skipped with
	// a retryable error), not taken from the start of the sync.
	var freshErr error
	if reader, ok := (*db).(lib.ColumnOrderReader); ok && unsharded {
		fresh, err := reader.ColumnOrder(ctx, keyspace, table)
		switch {
		case err == nil && len(fresh) > 0:
			current = fresh
		case err != nil && !errors.Is(err, lib.ErrColumnOrderUnavailable):
			freshErr = err
			logger.Info(fmt.Sprintf("table %s:%s: could not read the live column order (%v); checking the table's schema history instead", keyspace, table, err))
		}
	}
	shardReader, _ := (*db).(lib.ShardColumnOrderReader)

	check := columnOrderCheck{shards: make(map[string]*shardColumnOrder, len(shards))}
	for _, shard := range shards {
		so := &shardColumnOrder{}
		check.shards[shard] = so
		saved := streamState.SavedColumnOrder(shard)
		if unsharded {
			// Unsharded keyspace: vtgate's order is the one shard's.
			if freshErr == nil {
				so.live = slices.Clone(current)
			} else {
				so.err = freshErr
			}
		} else {
			var err error
			if shardReader == nil {
				err = lib.ErrColumnOrderUnavailable
			} else {
				so.live, err = shardReader.ShardColumnOrder(ctx, *psc, keyspace, shard, table)
			}
			if err != nil || len(so.live) == 0 {
				so.live = nil
				so.err = err
				logger.Info(fmt.Sprintf("table %s:%s shard %s: could not read the shard's live column order (%v); checking the shard's schema history instead", keyspace, table, shard, err))
			}
		}

		tc, err := streamState.Shards[shard].SerializedCursorToTableCursor()
		if err == nil && tc.Position == "" && tc.LastKnownPk == nil {
			continue
		}
		if len(saved) == 0 && so.live != nil {
			continue
		}
		reason := errUnknownShardColumnOrder
		if so.live != nil {
			reason = lib.ColumnOrderChange(saved, so.live)
		}
		if reason == "" {
			if scan := streamState.Shards[shard].SchemaScan; scan != nil && scan.Untracked {
				// An earlier scan of this cursor found a schema change without
				// a schema version: reverting the change (a natural reaction
				// to the Task) does not make the events in between decodable.
				reason = errUntrackedScanFinding
			} else {
				continue
			}
		}
		check.changedShards = append(check.changedShards, shard)
		if check.changed == nil {
			check.changed = &ColumnOrderChangedError{
				Keyspace: keyspace,
				Table:    table,
				Reason:   reason,
				Saved:    slices.Clone(saved),
				Current:  slices.Clone(so.live),
				Shard:    shard,
			}
		}
	}
	return check
}

// shardColumnOrderMoved reads the shard's live column order again, just
// before the shard is read, and returns why the table must be skipped in this
// sync (a plain error, so Fivetran retries and the next sync checks the
// order again), or "" if it is still checked, the order read by
// checkColumnOrder. A client that cannot read it again keeps that order.
func shardColumnOrderMoved(ctx context.Context, db *lib.ConnectClient, psc *lib.PlanetScaleSource, keyspace, table, shard string, checked []string, unsharded bool) string {
	var (
		live []string
		err  error
	)
	switch {
	case unsharded:
		reader, ok := (*db).(lib.ColumnOrderReader)
		if !ok {
			return ""
		}
		live, err = reader.ColumnOrder(ctx, keyspace, table)
	default:
		reader, ok := (*db).(lib.ShardColumnOrderReader)
		if !ok {
			return ""
		}
		live, err = reader.ShardColumnOrder(ctx, *psc, keyspace, shard, table)
	}
	if errors.Is(err, lib.ErrColumnOrderUnavailable) {
		return ""
	}
	if err != nil || len(live) == 0 {
		return fmt.Sprintf("the live column order of shard %s could not be read again before reading it (%v); the next sync checks it again", shard, err)
	}
	if !slices.Equal(live, checked) {
		return fmt.Sprintf("the column order of shard %s changed during this sync (checked: %s; now: %s); the next sync checks it again",
			shard, strings.Join(checked, ","), strings.Join(live, ","))
	}
	return ""
}

// recordShardColumnOrder saves order as the shard's column order (see
// lib.ShardStates.RecordShardColumnOrder).
func recordShardColumnOrder(state *lib.SyncState, keyspace, table, shard string, order []string) {
	stateKey := keyspace + ":" + table
	streamState := state.Keyspaces[keyspace].Streams[stateKey]
	streamState.RecordShardColumnOrder(shard, order)
	state.Keyspaces[keyspace].Streams[stateKey] = streamState
}

// verifySchemaHistory decides what to do about a column order change: it scans
// every given shard (the shards whose order changed, sorted) with a saved
// binlog position (lib.SchemaHistoryScanner, in shard order) and returns a nil
// error when each shard either has no schema change on the table since its
// cursor or has one followed by a schema version, so the historian decodes the
// older events correctly (tracked has the shards that had one). When a shard's
// live column order is unknown, no DDL and tracked verdicts keep their scan
// progress and continue scanning later shards (the caller then skips the table
// with a retryable error), while an untracked verdict restores the prior
// SchemaScan and returns a plain retryable error without raising a Task.
// A shard whose binary logs at the saved position have expired
// gets its cursor reset here, like lib.Read does, so the shard is copied again
// and nothing is decoded from before the change. Otherwise it returns the shard
// that failed and:
//
//   - orderErr with Untracked set for the first shard whose schema change has
//     no schema version after it (Task: enable the tracker, then re-sync),
//     unless that shard only got columns added at the end, none of them
//     selected (see untrackedAppendNotSelected), in exactly one schema change
//     on the table that the scan counted up to the current position: that
//     shard syncs as before;
//   - orderErr unchanged when the client cannot scan, or the scan ran out of
//     time without getting anywhere (Task: re-sync);
//   - a *schemaScanIncompleteError when the scan ran out of time after some
//     progress: that progress is saved on the shard's cursor
//     (SerializedCursor.SchemaScan) and the next sync resumes there;
//   - a *lib.SuspectedBinlogExpirationError when vtgate found no tablet for the
//     saved position (handled like the same error from lib.Read), but not when
//     reading the current position failed (lib.ErrSchemaHistoryPositionCheck);
//   - the scan error, e.g. lib.ErrSchemaHistoryInconclusive (a plain error, so
//     Fivetran retries and the next sync scans again).
//
// tracked has every shard whose verdict was lib.SchemaHistoryTracked, with
// the range the scan verified (see trackedStepOver).
func verifySchemaHistory(ctx context.Context, db *lib.ConnectClient, logger Serializer, psc *lib.PlanetScaleSource, streamState lib.ShardStates, orderErr *ColumnOrderChangedError, order columnOrderCheck, selected []string) (tracked map[string]trackedRange, failedShard string, err error) {
	shards := order.changedShards
	scanner, ok := (*db).(lib.SchemaHistoryScanner)
	if !ok {
		return nil, "", orderErr
	}
	tabletType := psdbconnect.TabletType_primary
	if psc.UseReplica {
		tabletType = psdbconnect.TabletType_replica
	}
	for _, shard := range shards {
		tc, err := streamState.Shards[shard].SerializedCursorToTableCursor()
		if err != nil {
			return nil, shard, status.Error(codes.Internal, fmt.Sprintf("invalid cursor for stream %v:%v, failed with [%v]", orderErr.Keyspace, orderErr.Table, err))
		}
		if tc.Position == "" {
			continue
		}
		resume := streamState.Shards[shard].SchemaScan
		scanFrom := tc.Position
		if resume != nil && resume.Position != "" {
			scanFrom = resume.Position
		}
		history, err := scanner.ScanSchemaHistory(ctx, logger, *psc, orderErr.Table, tc, resume)
		// scanAdvanced: the scan streamed past where it started, so the
		// binary logs at the saved position were there.
		scanAdvanced := history.Progress != nil && history.Progress.Position != scanFrom
		if history.Progress != nil {
			// Saved whatever the outcome: the scan read every event up to
			// Progress.Position, and only this cursor's next scan uses it.
			streamState.Shards[shard].SchemaScan = history.Progress
		}
		switch {
		case errors.Is(err, lib.ErrSchemaHistoryPositionCheck):
			// No tablet for the current position (e.g. during a reparent) is
			// not a sign of expired binlogs at the saved one: a plain error, so
			// Fivetran retries and the next sync scans again.
			return nil, shard, errors.Wrapf(err, "checking the schema history of table %s on shard %s after its column order changed (%s)", orderErr.Table, shard, orderErr.Reason)
		case errors.Is(err, lib.ErrSchemaHistoryUnavailable):
			if uErr := unknownShardOrderError(order, orderErr, shard, err); uErr != nil {
				return nil, shard, uErr
			}
			return nil, shard, orderErr
		case errors.Is(err, lib.ErrSchemaHistoryScanTimeout):
			logger.Severe(fmt.Sprintf("table %s:%s shard %s: %v", orderErr.Keyspace, orderErr.Table, shard, err))
			if history.Progress != nil && (resume == nil || history.Progress.Position != resume.Position) {
				return nil, shard, &schemaScanIncompleteError{Table: orderErr.Table, Shard: shard, Err: err}
			}
			if uErr := unknownShardOrderError(order, orderErr, shard, err); uErr != nil {
				return nil, shard, uErr
			}
			// No progress at all: the next sync would not get further.
			return nil, shard, orderErr
		case lib.IsBinlogsExpirationError(err):
			if rErr := resetExpiredCursor(logger, streamState, shard, tc, orderErr.Table, err); rErr != nil {
				return nil, shard, rErr
			}
			continue
		case lib.IsVStreamTabletNotFoundError(err, tabletType) && !scanAdvanced:
			// Like lib.Read: only before any progress. A tablet lost
			// mid-scan is a plain error (below), so Fivetran retries.
			return nil, shard, &lib.SuspectedBinlogExpirationError{Keyspace: tc.Keyspace, Shard: shard, Table: orderErr.Table, Err: err}
		case err != nil:
			return nil, shard, errors.Wrapf(err, "checking the schema history of table %s on shard %s after its column order changed (%s)", orderErr.Table, shard, orderErr.Reason)
		}
		if history.Verdict == lib.SchemaHistoryUntracked {
			if so := order.shards[shard]; so != nil && so.live == nil {
				// Without the shard's live column order we cannot tell a
				// column change from another untracked DDL (such as an added
				// index). No Task and no finding on the cursor: the next sync
				// checks it again.
				streamState.Shards[shard].SchemaScan = resume
				return nil, shard, unknownLiveOrderMessage(orderErr.Table, shard, so.err, true)
			}
			// Only for a single schema change: the net change of several
			// (for example a column added in the middle, dropped again, and
			// one added at the end) can look like an append while the events
			// between them have another layout. The scan counts every DDL on
			// the table only when it read up to the current position.
			if appended, ok := untrackedAppendNotSelected(streamState.SavedColumnOrder(shard), order.shards[shard], selected); ok && history.Complete && history.DDLCount == 1 {
				suffix := ", syncing as usual"
				if order.hasUnknownLiveOrder() {
					suffix = ""
				}
				logger.Info(fmt.Sprintf("table %s:%s shard %s: column(s) %s added at the end without the schema tracker, none of them selected; "+
					"the older binlog events keep their column names (vttablet cuts the current schema down to each event's columns)%s",
					orderErr.Keyspace, orderErr.Table, shard, strings.Join(appended, ","), suffix))
				// Accepted: the finding must not block the shard once its
				// saved order catches up (see errUntrackedScanFinding).
				streamState.Shards[shard].SchemaScan = nil
				continue
			}
			orderErr.Untracked, orderErr.Shard, orderErr.DDL = true, shard, history.DDL
			return nil, shard, orderErr
		}
		if history.Verdict == lib.SchemaHistoryTracked {
			if tracked == nil {
				tracked = map[string]trackedRange{}
			}
			r := trackedRange{cursor: tc.Position, ddls: history.DDLCount, ddl: history.DDL}
			if history.Progress != nil {
				r.verifiedTo = history.Progress.Position
			}
			tracked[shard] = r
		}
		logger.Info(fmt.Sprintf("table %s:%s shard %s: %s", orderErr.Keyspace, orderErr.Table, shard, history.Verdict))
	}
	return tracked, "", nil
}

// untrackedAppendNotSelected returns the columns added to the shard and true
// when the shard's live order is its saved order with columns added at the
// end only, and none of those columns is selected in Fivetran. Without the
// schema tracker vttablet decodes an older row event against the current
// schema cut down to the event's column count, so the older events keep the
// right column names, and the VStream filter does not ask for the new
// columns: the table syncs as it did before column orders were checked. A
// selected new column still gets the Task: Online DDL fills it for the
// existing rows without row events, so those rows would keep NULL in the
// destination. When in doubt (unknown live order, no saved order, any other
// change) it returns false.
//
// The caller also requires exactly one DDL on the table since the cursor:
// this only compares the saved and live orders.
func untrackedAppendNotSelected(saved []string, so *shardColumnOrder, selected []string) ([]string, bool) {
	if so == nil || len(saved) == 0 || len(so.live) <= len(saved) {
		return nil, false
	}
	for i, c := range saved {
		if !strings.EqualFold(c, so.live[i]) {
			return nil, false
		}
	}
	appended := so.live[len(saved):]
	for _, c := range appended {
		for _, sel := range selected {
			if strings.EqualFold(c, sel) {
				return nil, false
			}
		}
	}
	return slices.Clone(appended), true
}

// trackedRange is the binlog range of one shard that the schema history scan
// of this sync found tracked (lib.SchemaHistoryTracked): from the shard's
// saved cursor to the position the scan read up to ("" if unknown).
type trackedRange struct {
	cursor, verifiedTo string
	// ddls is the number of DDL events on the table in the range.
	ddls int
	// ddl is the statement of the first of them (lib.SchemaHistory.DDL).
	ddl string
}

// stepOverCandidates returns, for every changed shard of the table, the
// selected columns that a tracked step-over may leave out of older binlog
// events (see lib.TrackedStepOver and trackedStepOver). It runs before the
// schema history scan: a later schema change on the table (for example a
// MODIFY that drops the default of the new column) then lands inside the
// scanned range and makes the DDL count more than one, so the column
// definitions read here are those of the one schema change the step-over
// trusts.
//
// Only columns that were plainly added on the shard qualify: the shard's live
// order must keep every column of its saved order (a rename or drop in the
// same change gets the Task: a renamed column has values that the older
// events carry under the old name), the column must be selected, and SHOW
// COLUMNS on the shard must show it nullable, without a default, not
// generated or auto-increment, and not in the primary key
// (lib.ColumnDetail.StepOverBlocker). Online DDL fills a new column for the
// existing rows on the shadow table without row events for the table, so any
// other column would stay NULL in the destination for rows not changed since.
// When in doubt (unknown live order, no saved order, SHOW COLUMNS failing) a
// shard gets nothing.
func stepOverCandidates(ctx context.Context, db *lib.ConnectClient, logger Serializer, psc *lib.PlanetScaleSource, keyspace, table string, streamState lib.ShardStates, order columnOrderCheck, selected []string) map[string][]string {
	var candidates map[string][]string
	for _, shard := range order.changedShards {
		prefix := fmt.Sprintf("table %s:%s shard %s: ", keyspace, table, shard)
		saved := streamState.SavedColumnOrder(shard)
		so := order.shards[shard]
		if len(saved) == 0 || so == nil || so.live == nil {
			continue
		}
		added, onlyAdded := lib.AddedColumns(saved, so.live)
		if !onlyAdded {
			logger.Info(prefix + "the column change also drops or renames a column; a selected new column will not be stepped over")
			continue
		}
		// At the end only (see lib.StepOverDDLBlocker): the saved order must
		// be the start of the live one.
		if len(so.live) < len(saved) || !slices.EqualFunc(saved, so.live[:len(saved)], strings.EqualFold) {
			logger.Info(prefix + "the new column(s) are not at the end of the table; a selected new column will not be stepped over")
			continue
		}
		var wanted []string
		for _, c := range added {
			for _, sel := range selected {
				if strings.EqualFold(c, sel) {
					wanted = append(wanted, c)
					break
				}
			}
		}
		if len(wanted) == 0 {
			continue
		}
		reader, ok := (*db).(lib.ShardColumnDetailsReader)
		if !ok {
			continue
		}
		details, err := reader.ShardColumnDetails(ctx, *psc, keyspace, shard, table)
		if err != nil {
			logger.Info(fmt.Sprintf("%scould not read the shard's column details (%v); a selected new column will not be stepped over", prefix, err))
			continue
		}
		var eligible []string
		for _, c := range wanted {
			blocker := "it is not in SHOW COLUMNS on the shard"
			for _, d := range details {
				if strings.EqualFold(d.Name, c) {
					blocker = d.StepOverBlocker()
					break
				}
			}
			if blocker != "" {
				logger.Info(fmt.Sprintf("%snew column %s will not be stepped over: %s", prefix, c, blocker))
				continue
			}
			eligible = append(eligible, c)
		}
		if len(eligible) > 0 {
			if candidates == nil {
				candidates = map[string][]string{}
			}
			candidates[shard] = eligible
		}
	}
	return candidates
}

// trackedStepOver returns what Read may step over on one shard whose schema
// history scan in this sync found every schema change tracked (see
// lib.TrackedStepOver), or nil to keep the plain behaviour (vttablet's error
// raises the re-sync Task). With the tracker on, vttablet resolves the
// VStream filter against the schema each older event was written with, so a
// selected column added after the saved cursor makes it fail on those events.
// It needs the candidates from stepOverCandidates, a known end of the scanned
// range, and exactly one DDL on the table in that range: with more, the
// column definitions read before the scan may not be those of the change that
// added the column (the second change may have dropped a default after the
// backfill), and the stream would need a step-over per cut-over.
//
// That one DDL must be a plain addition of columns at the end of the table
// (lib.StepOverDDLBlocker). For an Online DDL cut-over, which looks the same
// whatever the migration did, the migration's own statement is read from the
// shard (SHOW VITESS_MIGRATIONS) and held to the same rule; a migration that
// is missing, failed or cancelled gets no step-over, and one that could not
// be read or is not complete yet fails the table for this sync instead
// (migrationStepOverBlocker).
func trackedStepOver(ctx context.Context, db *lib.ConnectClient, psc *lib.PlanetScaleSource, logger Serializer, keyspace, table, shard string, r trackedRange, columns []string) (stepOver *lib.TrackedStepOver, retry string) {
	if len(columns) == 0 || r.cursor == "" || r.verifiedTo == "" {
		return nil, ""
	}
	prefix := fmt.Sprintf("table %s:%s shard %s: ", keyspace, table, shard)
	if r.ddls != 1 {
		logger.Info(fmt.Sprintf("%sthe schema history check saw %d schema changes on the table; a selected new column will not be stepped over", prefix, r.ddls))
		return nil, ""
	}
	// Column names alone cannot tell an added column from a renamed and
	// re-added one: the statement must show a plain addition.
	why, migrationUUID := lib.StepOverDDLBlocker(r.ddl, table)
	if why == "" && migrationUUID != "" {
		if why, retry = migrationStepOverBlocker(ctx, db, psc, keyspace, table, shard, migrationUUID); retry != "" {
			return nil, retry
		}
	}
	if why != "" {
		logger.Info(fmt.Sprintf("%s%s; a selected new column will not be stepped over", prefix, why))
		return nil, ""
	}
	logger.Info(fmt.Sprintf("%snew column(s) %s may be left out of binlog events up to %s, written before the tracked schema change that added them",
		prefix, strings.Join(columns, ","), r.verifiedTo))
	return &lib.TrackedStepOver{Shard: shard, Cursor: r.cursor, VerifiedTo: r.verifiedTo, Columns: slices.Clone(columns)}, ""
}

// migrationStepOverBlocker reads the Online DDL migration whose cut-over the
// schema history scan saw from the shard, and returns why it must not be
// stepped over (lib.StepOverMigrationBlocker), or "". A client that cannot
// read migrations is a blocker too.
//
// retry is set instead when that is not known yet: the read failed (a
// timeout, a reparent of the shard's primary), or the migration is not
// marked complete yet, which the cut-over in the binary log precedes. The
// table then fails this sync with a plain error and the next sync asks
// again; refusing would cost a full re-sync for a column added at the end.
// The caller waits one sync only (SerializedCursor.MigrationUnread). A user
// that may not read migrations is refused at once: that does not go away.
func migrationStepOverBlocker(ctx context.Context, db *lib.ConnectClient, psc *lib.PlanetScaleSource, keyspace, table, shard, uuid string) (why, retry string) {
	reader, ok := (*db).(lib.ShardMigrationReader)
	if !ok {
		return fmt.Sprintf("the Online DDL migration %s of the cut-over cannot be read", uuid), ""
	}
	migration, err := reader.ShardMigration(ctx, *psc, keyspace, shard, uuid)
	if errors.Is(err, lib.ErrColumnOrderUnavailable) {
		return fmt.Sprintf("the Online DDL migration %s of the cut-over cannot be read", uuid), ""
	}
	if errors.Is(err, lib.ErrShardMigrationDenied) {
		return fmt.Sprintf("the connection's user may not read the Online DDL migration %s of the cut-over on shard %s (SHOW VITESS_MIGRATIONS)", uuid, shard), ""
	}
	if errors.Is(err, lib.ErrAmbiguousShardMigration) {
		return fmt.Sprintf("SHOW VITESS_MIGRATIONS returned more than one row for the Online DDL migration %s of the cut-over", uuid), ""
	}
	if err != nil {
		return "", fmt.Sprintf("the Online DDL migration %s of the cut-over on shard %s could not be read (%v); the next sync checks it again", uuid, shard, err)
	}
	if lib.StepOverMigrationPending(migration, uuid, table) {
		return "", fmt.Sprintf("the Online DDL migration %s of the cut-over on shard %s is %s, not complete yet; the next sync checks it again", uuid, shard, strings.ToLower(migration.Status))
	}
	return lib.StepOverMigrationBlocker(migration, uuid, table), ""
}

// pendingColumnOrder is a shard's live column order waiting to be saved.
//
// The order was read (checkColumnOrder) from some tablet of the shard, and
// bound is the shard's primary position read after it
// (lib.PrimaryPositionReader). Every tablet has applied a subset of the
// primary's GTIDs, so every schema change the order reflects is in bound, and
// once the shard's cursor contains bound the order is not ahead of it. That
// holds with UseReplica too, where the order and the VStream can come from
// different replicas (one past a cut-over, the other not), and during a copy
// that spans several syncs: the copy's checkpoints carry its binlog position,
// so the order is saved with the first checkpoint that covers bound instead
// of only after a read that reached the current position.
//
// A client without lib.PrimaryPositionReader keeps the earlier rule: save
// after a read that reached the current position.
type pendingColumnOrder struct {
	keyspace, table, shard string
	order                  []string
	bound                  string
	afterCompleteRead      bool
}

func newPendingColumnOrder(ctx context.Context, db *lib.ConnectClient, logger Serializer, psc *lib.PlanetScaleSource, state *lib.SyncState, keyspace, table, shard string, so *shardColumnOrder) *pendingColumnOrder {
	p := &pendingColumnOrder{keyspace: keyspace, table: table, shard: shard}
	if so == nil || so.live == nil {
		return p
	}
	if own, ok := state.Keyspaces[keyspace].Streams[keyspace+":"+table].ShardColumnOrders[shard]; ok && slices.Equal(own, so.live) {
		return p
	}
	reader, ok := (*db).(lib.PrimaryPositionReader)
	if !ok {
		p.order, p.afterCompleteRead = so.live, true
		return p
	}
	bound, err := reader.PrimaryPosition(ctx, *psc, keyspace, shard, table)
	if err != nil || bound == "" {
		logger.Info(fmt.Sprintf("table %s:%s shard %s: could not read the primary position (%v); the live column order is not saved in this sync", keyspace, table, shard, err))
		return p
	}
	p.order, p.bound = so.live, bound
	return p
}

// saveIfCovered saves the order once position contains bound.
func (p *pendingColumnOrder) saveIfCovered(state *lib.SyncState, position string) {
	if p.order == nil || p.afterCompleteRead || position == "" {
		return
	}
	if ok, err := lib.PositionAtLeast(position, p.bound); err != nil || !ok {
		return
	}
	recordShardColumnOrder(state, p.keyspace, p.table, p.shard, p.order)
	p.order = nil
}

// saveAfterRead is called after a read that ended without an error, with the
// shard's cursor position.
func (p *pendingColumnOrder) saveAfterRead(state *lib.SyncState, readComplete bool, position string) {
	if p.order != nil && p.afterCompleteRead {
		if readComplete {
			recordShardColumnOrder(state, p.keyspace, p.table, p.shard, p.order)
			p.order = nil
		}
		return
	}
	p.saveIfCovered(state, position)
}

// unknownShardOrderError returns a plain error (Fivetran retries) when the
// shard's live column order could not be read (e.g. a SHOW COLUMNS timeout
// during a reparent) and its schema history could not be checked either:
// there may be no schema change at all, so no Task. It returns nil when the
// shard's live order is known.
func unknownShardOrderError(order columnOrderCheck, orderErr *ColumnOrderChangedError, shard string, err error) error {
	if so := order.shards[shard]; so == nil || so.live != nil {
		return nil
	}
	return errors.Wrapf(err, "checking the schema history of table %s on shard %s, whose live column order could not be read", orderErr.Table, shard)
}

type unknownLiveOrderError struct {
	msg string
}

func (e *unknownLiveOrderError) Error() string { return e.msg }

func unknownLiveOrderMessage(table, shard string, cause error, untracked bool) error {
	reason := ""
	if cause != nil {
		reason = fmt.Sprintf(" (%v)", cause)
	}
	if untracked {
		return &unknownLiveOrderError{msg: fmt.Sprintf("the live column order of table %s on shard %s could not be read%s, and its schema history has a schema change without a schema version; "+
			"the next sync checks it again", table, shard, reason)}
	}
	return &unknownLiveOrderError{msg: fmt.Sprintf("the live column order of table %s on shard %s could not be read%s; "+
		"the next sync checks it again", table, shard, reason)}
}

func (c columnOrderCheck) hasUnknownLiveOrder() bool {
	for _, so := range c.shards {
		if so != nil && so.live == nil {
			return true
		}
	}
	return false
}

func unknownShardLiveOrderError(ctx context.Context, db *lib.ConnectClient, psc *lib.PlanetScaleSource, keyspace, table string, streamState lib.ShardStates, order columnOrderCheck) (string, error) {
	if len(order.shards) == 0 {
		return "", nil
	}
	shards := make([]string, 0, len(order.shards))
	for shard := range order.shards {
		shards = append(shards, shard)
	}
	slices.Sort(shards)
	posReader, _ := (*db).(lib.PrimaryPositionReader)
	var firstShard string
	var firstErr error
	for _, shard := range shards {
		so := order.shards[shard]
		if so == nil || so.live != nil {
			continue
		}
		if posReader != nil {
			if sc := streamState.Shards[shard]; sc != nil {
				if tc, err := sc.SerializedCursorToTableCursor(); err == nil && tc.Position == "" {
					if _, err := posReader.PrimaryPosition(ctx, *psc, keyspace, shard, table); err != nil && lib.IsShardNotFoundInVGTIDError(err) {
						return shard, err
					}
				}
			}
		}
		if firstErr == nil {
			firstShard = shard
			firstErr = unknownLiveOrderMessage(table, shard, so.err, false)
		}
	}
	return firstShard, firstErr
}

// schemaScanIncompleteError: the schema history scan of a shard ran out of
// time after some progress, saved on the shard's cursor. The table is skipped
// for this sync with a plain error (no Task): the next sync resumes the scan.
type schemaScanIncompleteError struct {
	Table string
	Shard string
	Err   error
}

func (e *schemaScanIncompleteError) Error() string {
	return fmt.Sprintf("the schema history check of table %s on shard %s has not reached the current binlog position yet (%v); "+
		"the next sync resumes it from where it stopped", e.Table, e.Shard, e.Err)
}

func (e *schemaScanIncompleteError) Unwrap() error { return e.Err }

// resetExpiredCursor resets a shard's cursor whose binary logs have expired,
// the same way lib.Read does: the shard is copied again by the next Read and
// the reset goes into the combined binlog expiration Warning.
func resetExpiredCursor(logger Serializer, streamState lib.ShardStates, shard string, tc *psdbconnect.TableCursor, table string, cause error) error {
	logger.Info(fmt.Sprintf("table %s:%s shard %s: the binary logs at the saved position have expired; resetting the cursor to copy the shard again", tc.Keyspace, table, shard))
	if recorder, ok := logger.(lib.BinlogExpirationRecorder); ok {
		recorder.RecordBinlogExpiration(tc.Keyspace, table, shard)
	}
	sc, err := lib.TableCursorToSerializedCursor(&psdbconnect.TableCursor{Keyspace: tc.Keyspace, Shard: tc.Shard})
	if err != nil {
		return errors.Wrap(err, "unable to serialize reset cursor after binlog expiration")
	}
	sc.SetBinlogExpirationError(fmt.Sprintf("Binlogs have expired. Cursor reset to trigger historical sync. Original error: %v", cause.Error()))
	streamState.Shards[shard] = sc
	return nil
}

// isConnectionWideError reports errors that every other table in the
// connection would hit as well, so the sync stops instead of trying each
// remaining table: credentials rejected by vtgate (Unauthenticated,
// PermissionDenied), or vtgate itself unreachable (Unavailable from the gRPC
// transport). An Unavailable error that vtgate relays from a vttablet (one
// shard without a healthy tablet) is not: other keyspaces or shards may still
// sync. DeadlineExceeded is not either: lib.Read handles timeouts per table.
func isConnectionWideError(err error) bool {
	switch status.Code(err) {
	case codes.Unauthenticated, codes.PermissionDenied:
		return true
	case codes.Unavailable:
		msg := err.Error()
		return strings.Contains(msg, "connection error") && !strings.Contains(msg, "vttablet")
	default:
		return false
	}
}

// resyncTaskMessage returns the customer-facing Fivetran Task text for read
// errors that cannot be recovered without a historical re-sync, or "" if the
// error should keep the existing retry/error behaviour.
//
// Fivetran de-duplicates Tasks and Warnings by message content, so messages
// must only contain values that are stable between retries (no error text,
// GTIDs or timestamps).
func resyncTaskMessage(err error, keyspace, table, shard string) string {
	var (
		suspected  *lib.SuspectedBinlogExpirationError
		orderError *ColumnOrderChangedError
	)
	switch {
	// The masked vtgate form of purged binlogs, seen on a second consecutive
	// sync (the first one only marks the cursor, see handle). The cursor is
	// kept: "Resync all data" truncates and re-copies. The explicit purged-binlog
	// error never gets here: lib.Read resets that table's cursor (#69/#73).
	case errors.As(err, &suspected):
		return fmt.Sprintf("Re-sync required: the PlanetScale binary logs needed to resume table %q in keyspace %q (shard %q) have expired, "+
			"so incremental replication cannot continue from the saved position. "+
			"To fix this, go to the connection's Settings tab in Fivetran and click \"Resync all data\".",
			table, keyspace, shard)
	// The PlanetScale connector only supports connection-level re-syncs in the
	// Fivetran dashboard (https://fivetran.com/docs/connectors/databases/planetscale),
	// so every Task points the customer at "Resync all data".
	case lib.IsShardNotFoundInVGTIDError(err):
		// Cursors are stored per table *and* per shard, so a removed shard affects
		// every table in the keyspace, not just the one that failed first.
		return fmt.Sprintf("Re-sync required: shard %q no longer exists in PlanetScale keyspace %q (for example after a reshard), "+
			"so incremental replication cannot resume for the tables in this keyspace. "+
			"To fix this, go to the connection's Settings tab in Fivetran and click \"Resync all data\".",
			shard, keyspace)
	// A column order change without the schema tracker: the older events can
	// only be decoded correctly once the tracker records schema versions, and
	// those recorded from now on do not cover the events already written, so
	// a re-sync is needed after turning it on.
	// The max age must be 0 (keep every version): the historian needs the
	// newest schema version recorded before a later schema change, which can
	// be far older than the binary log retention, and it drops versions older
	// than the max age (when a newer one loads, and after a vttablet restart),
	// so older events would be decoded with the current schema again.
	case errors.As(err, &orderError) && orderError.Untracked:
		return fmt.Sprintf("Re-sync required: a schema change on table %q in PlanetScale keyspace %q changed its columns "+
			"(a column added, dropped, renamed or moved), and the keyspace does not track "+
			"schema versions, so changes made before the schema change cannot be read with the right column names. "+
			"To fix this, enable the VTTablet parameter track_schema_versions for keyspace %q in PlanetScale (with schema-version-max-age-seconds "+
			"set to 0, so that no schema version is ever purged), then go to the connection's Settings tab in Fivetran and click \"Resync all data\".",
			table, keyspace, keyspace)
	// Any other column order change (the client could not check the schema
	// history) gets the same text: it is the same kind of schema change, and
	// the text must not name columns.
	case lib.IsVStreamSchemaIncompatibilityError(err), errors.As(err, &orderError):
		return fmt.Sprintf("Re-sync required: a schema change on table %q in PlanetScale keyspace %q (for example a column added in the middle "+
			"of the table, or a dropped or renamed column) prevents incremental replication from continuing. "+
			"To fix this, go to the connection's Settings tab in Fivetran and click \"Resync all data\".",
			table, keyspace)
	default:
		return ""
	}
}

func includedKeyspaces(schema *fivetransdk.Selection_WithSchema) []*fivetransdk.SchemaSelection {
	var ks []*fivetransdk.SchemaSelection
	for _, keyspace := range schema.WithSchema.Schemas {
		if keyspace.Included {
			ks = append(ks, keyspace)
		}
	}

	return ks
}

func includedTables(keyspace *fivetransdk.SchemaSelection) []*fivetransdk.TableSelection {
	var ts []*fivetransdk.TableSelection
	for _, table := range keyspace.Tables {
		if table.Included {
			ts = append(ts, table)
		}
	}

	return ts
}

func includedColumns(table *fivetransdk.TableSelection) []string {
	var columns []string
	for column, included := range table.Columns {
		if included {
			columns = append(columns, column)
		}
	}
	return columns
}

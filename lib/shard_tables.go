package lib

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"vitess.io/vitess/go/mysql/replication"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
)

// ShardTable is one table of a ReadShardTables stream.
type ShardTable struct {
	Name string
	// Columns is the VStream filter's column list, already checked against
	// the shard's own column order.
	Columns []string
	// Position is the table's cursor on the shard. It has to be a binlog
	// position: a table that is still being copied is read on its own.
	Position string
	OnResult OnResult
	OnUpdate OnUpdate
}

// OnShardPositions checkpoints the positions of the tables of a
// ReadShardTables stream, by table name. Only tables that moved since the
// last call are in it.
type OnShardPositions func(positions map[string]string) error

// ShardTablesReader is implemented by a ConnectClient that can read several
// tables of one shard in one VStream (see connectClient.ReadShardTables).
type ShardTablesReader interface {
	ReadShardTables(ctx context.Context, logger DatabaseLogger, ps PlanetScaleSource, keyspace, shard string, tables []ShardTable, onPositions OnShardPositions) (map[string]string, error)
}

var _ ShardTablesReader = connectClient{}

var (
	// ErrShardTablesStopped: the shared stream ended before the shard's
	// current position. The positions ReadShardTables returns are where each
	// table got to; reading each table on its own (Read) carries on from there.
	ErrShardTablesStopped = errors.New("the shared VStream stopped before the shard's current position")
	// ErrShardTablesSchemaChange: a DDL for one of the tables is next in the
	// stream. The positions returned are in front of it, so that each table's
	// own Read handles the schema change.
	ErrShardTablesSchemaChange = errors.New("a schema change for one of the tables is next in the shared VStream")
	// ErrShardTablesNotComparable: no table's position is contained in every
	// other table's, so there is no position to start one stream from.
	ErrShardTablesNotComparable = errors.New("the tables' positions on the shard cannot be ordered")
)

// sharedReadWindow is how long one shared stream may run.
var sharedReadWindow = maxReadWindow

// shardTableState is a table's progress in a shared stream.
type shardTableState struct {
	table ShardTable
	// position is the table's cursor: every transaction in it has been sent
	// for the table (now or by an earlier sync).
	position    replication.Position
	positionStr string
	// caughtUp: the stream has passed the table's starting position, so
	// every transaction from here on is new to the table.
	caughtUp bool
	// pending are the table's rows of the transaction being received, while
	// the table is not caught up: whether it has seen the transaction is only
	// known once the transaction ends.
	pending []*binlogdatapb.RowEvent
	// moved: position changed since the last checkpoint.
	moved bool
}

// ReadShardTables reads the binlog of one shard once for several tables,
// where Read would read it once per table. It is for tables in the binlog
// phase only, and it is a fast path: it makes one attempt, and whenever it
// returns an error the caller reads the tables one by one with Read, from the
// positions returned, which has the reconnects, the read windows and the
// schema change handling.
//
// The stream starts at the oldest of the tables' positions. A table whose
// position is ahead of that is sent only the transactions its own position
// does not contain: its rows are held back until the transaction ends (its
// COMMIT, by when its position has arrived), and dropped if the table has it
// already. Once the stream has passed a table's position, its rows are sent
// as they arrive. A table's position only moves when a transaction ends.
//
// It returns each table's position, by table name; they are valid to save
// whatever the error. A nil error means that every table reached the shard's
// position at the time of the call.
func (p connectClient) ReadShardTables(ctx context.Context, logger DatabaseLogger, ps PlanetScaleSource, keyspace, shard string, tables []ShardTable, onPositions OnShardPositions) (map[string]string, error) {
	tabletType := psdbconnect.TabletType_primary
	if ps.UseReplica {
		tabletType = psdbconnect.TabletType_replica
	}
	preamble := fmt.Sprintf("[%v shard:%v tabletType:%s] ", ps.Database, shard, tabletType)

	states, byName, err := newShardTableStates(tables)
	positions := func() map[string]string {
		out := make(map[string]string, len(tables))
		for _, t := range tables {
			out[t.Name] = t.Position
		}
		for _, s := range states {
			out[s.table.Name] = s.positionStr
		}
		return out
	}
	if err != nil {
		return positions(), err
	}
	start, err := oldestShardTablePosition(states)
	if err != nil {
		return positions(), err
	}

	stopStr, err := p.getLatestCursorPosition(ctx, shard, keyspace, tables[0].Name, ps, tabletType)
	if err != nil {
		return positions(), fmt.Errorf("unable to get the shard's current position: %w", err)
	}
	stop, err := replication.DecodePosition(stopStr)
	if err != nil || stop.IsZero() {
		return positions(), fmt.Errorf("%w: the shard's current position %q cannot be decoded", ErrShardTablesStopped, stopStr)
	}
	if start.position.AtLeast(stop) {
		logger.Info(fmt.Sprintf("%sno new transactions for %d tables, the shard is at [%v]", preamble, len(tables), stopStr))
		return positions(), nil
	}

	ctx, cancel := context.WithTimeout(ctx, sharedReadWindow)
	defer cancel()
	client, closeClient, err := p.newVStreamClient(ctx, ps)
	if err != nil {
		return positions(), err
	}
	defer closeClient()

	logger.Info(fmt.Sprintf("%sreading %d tables (%s) in one VStream from [%v], the oldest of their positions, to [%v]",
		preamble, len(tables), strings.Join(shardTableNames(tables), ","), start.positionStr, stopStr))
	c, err := client.VStream(ctx, buildShardTablesRequest(keyspace, shard, start.positionStr, tables, tabletType))
	if err != nil {
		return positions(), err
	}

	checkpoint := func() error {
		if onPositions == nil {
			return nil
		}
		moved := map[string]string{}
		for _, s := range states {
			if s.moved {
				moved[s.table.Name] = s.positionStr
			}
		}
		if len(moved) == 0 {
			return nil
		}
		if err := onPositions(moved); err != nil {
			return &eventHandlingError{err: rowCallbackError("unable to save the tables' positions", err)}
		}
		for _, s := range states {
			s.moved = false
		}
		return nil
	}

	var (
		fieldsByTable  = map[string][]*query.Field{}
		lastCheckpoint = time.Now()
		// streamPosition is the position of the last transaction that ended
		// (the start position before the first one).
		streamPosition = start.position
		// received: a transaction ended in this stream.
		received bool
		// next is the position of the transaction being received, once its
		// position event arrived. The tables only get it when the
		// transaction ends (COMMIT): vttablet sends the position after the
		// transaction's rows, older versions in front of them, and deciding
		// at the COMMIT is right for both.
		next    replication.Position
		nextStr string
		hasNext bool
	)
	for {
		res, err := c.Recv()
		if err != nil {
			// The rows of a transaction that was cut are not covered by any
			// position: a table that was sent them is sent them again.
			if errors.Is(err, io.EOF) {
				err = errStreamEnded
			}
			if cErr := checkpoint(); cErr != nil {
				return positions(), cErr
			}
			return positions(), fmt.Errorf("%w: %w", ErrShardTablesStopped, err)
		}

		for _, event := range res.Events {
			switch event.Type {
			case binlogdatapb.VEventType_FIELD:
				if event.FieldEvent != nil {
					cacheVStreamFields(fieldsByTable, event.FieldEvent.TableName, event.FieldEvent.Fields)
				}
			case binlogdatapb.VEventType_BEGIN, binlogdatapb.VEventType_ROLLBACK:
				// Rows held from a transaction that did not end in a
				// COMMIT are not part of the next one.
				for _, s := range states {
					s.pending = nil
				}
			case binlogdatapb.VEventType_ROW:
				s := byName[vstreamEventTable(keyspace, event.GetRowEvent().GetTableName())]
				if s == nil {
					continue
				}
				if !s.caughtUp {
					s.pending = append(s.pending, event.RowEvent)
					continue
				}
				if _, err := handleVStreamRows(keyspace, s.table.Name, event.RowEvent, fieldsByTable, s.table.OnResult, s.table.OnUpdate); err != nil {
					return positions(), &eventHandlingError{err: err}
				}
			case binlogdatapb.VEventType_VGTID:
				gtid := vgtidPositionForShard([]*binlogdatapb.VEvent{event}, keyspace, shard)
				if gtid == "" {
					continue
				}
				position, err := replication.DecodePosition(gtid)
				if err != nil || position.IsZero() {
					return positions(), fmt.Errorf("%w: position %q in the stream cannot be decoded", ErrShardTablesStopped, gtid)
				}
				// Not the tables' position yet: that is decided when the
				// transaction ends.
				next, nextStr, hasNext = position, gtid, true
			case binlogdatapb.VEventType_COMMIT, binlogdatapb.VEventType_OTHER:
				// The end of a transaction (OTHER: of a statement without
				// one). Its position arrived in front of this event.
				if !hasNext {
					continue
				}
				for _, s := range states {
					if !s.caughtUp {
						// New to the table unless the table's position
						// contains the transaction.
						pending := s.pending
						s.pending = nil
						if !positionHasTransaction(s.position, streamPosition, next) {
							for _, rows := range pending {
								if _, err := handleVStreamRows(keyspace, s.table.Name, rows, fieldsByTable, s.table.OnResult, s.table.OnUpdate); err != nil {
									return positions(), &eventHandlingError{err: err}
								}
							}
						}
						if !next.AtLeast(s.position) {
							// Still behind the table's position (or beside
							// it): the table keeps its own.
							continue
						}
						s.caughtUp = true
					}
					if s.positionStr != nextStr {
						s.position, s.positionStr, s.moved = next, nextStr, true
					}
				}
				streamPosition, received, hasNext = next, true, false
			case binlogdatapb.VEventType_DDL:
				// vttablet only sends the DDLs that name one of the tables.
				// Stop in front of it: the tables' own reads decide what a
				// schema change means for them. The DDL's own position (it
				// arrives just before the DDL) was not given to the tables.
				logger.Info(fmt.Sprintf("%sDDL event: %q; stopping the shared stream in front of it", preamble, event.Statement))
				if cErr := checkpoint(); cErr != nil {
					return positions(), cErr
				}
				return positions(), ErrShardTablesSchemaChange
			}
		}

		done := received && streamPosition.AtLeast(stop)
		if done || (cursorCheckpointInterval > 0 && time.Since(lastCheckpoint) >= cursorCheckpointInterval) {
			if err := checkpoint(); err != nil {
				return positions(), err
			}
			lastCheckpoint = time.Now()
		}
		if done {
			logger.Info(fmt.Sprintf("%sthe shared stream reached the shard's position [%v]", preamble, stopStr))
			return positions(), nil
		}
	}
}

func newShardTableStates(tables []ShardTable) ([]*shardTableState, map[string]*shardTableState, error) {
	if len(tables) == 0 {
		return nil, nil, fmt.Errorf("%w: no tables", ErrShardTablesNotComparable)
	}
	states := make([]*shardTableState, 0, len(tables))
	byName := make(map[string]*shardTableState, len(tables))
	for _, t := range tables {
		if _, dup := byName[t.Name]; dup {
			return nil, nil, fmt.Errorf("%w: table %s is listed twice", ErrShardTablesNotComparable, t.Name)
		}
		position, err := replication.DecodePosition(t.Position)
		if err != nil || position.IsZero() {
			return nil, nil, fmt.Errorf("%w: table %s has no binlog position (%q)", ErrShardTablesNotComparable, t.Name, t.Position)
		}
		s := &shardTableState{table: t, position: position, positionStr: t.Position}
		states = append(states, s)
		byName[t.Name] = s
	}
	return states, byName, nil
}

// oldestShardTablePosition returns the state whose position every other
// table's position contains. The tables at that position are caught up from
// the start.
func oldestShardTablePosition(states []*shardTableState) (*shardTableState, error) {
	oldest := states[0]
	for _, s := range states[1:] {
		if oldest.position.AtLeast(s.position) {
			oldest = s
		}
	}
	for _, s := range states {
		if !s.position.AtLeast(oldest.position) {
			// Without the positions: GTID sets are long.
			return nil, fmt.Errorf("%w: neither of the positions of %s and %s contains the other",
				ErrShardTablesNotComparable, oldest.table.Name, s.table.Name)
		}
		s.caughtUp = oldest.position.AtLeast(s.position)
	}
	return oldest, nil
}

// positionHasTransaction reports whether have contains the transaction that
// moved the stream from prev to cur. With MySQL GTID sets that is exact: the
// GTIDs cur added to prev. Otherwise (an event that added none, or
// position sets of another flavor) it is whether have contains all of cur,
// which can send a table a transaction again but never leaves one out.
func positionHasTransaction(have, prev, cur replication.Position) bool {
	curSet, ok := cur.GTIDSet.(replication.Mysql56GTIDSet)
	prevSet, okPrev := prev.GTIDSet.(replication.Mysql56GTIDSet)
	if ok && okPrev && !prev.IsZero() {
		if added := curSet.Difference(prevSet); !added.Empty() {
			return have.GTIDSet.Contains(added)
		}
	}
	return have.AtLeast(cur)
}

func shardTableNames(tables []ShardTable) []string {
	names := make([]string, 0, len(tables))
	for _, t := range tables {
		names = append(names, t.Name)
	}
	return names
}

func buildShardTablesRequest(keyspace, shard, position string, tables []ShardTable, tabletType psdbconnect.TabletType) *vtgatepb.VStreamRequest {
	req := buildVStreamRequest(tables[0].Name, tables[0].Columns, &psdbconnect.TableCursor{Keyspace: keyspace, Shard: shard, Position: position}, tabletType)
	for _, t := range tables[1:] {
		req.Filter.Rules = append(req.Filter.Rules, &binlogdatapb.Rule{
			Match:  t.Name,
			Filter: "SELECT " + joinVStreamColumns(t.Columns) + " FROM " + quoteVStreamIdentifier(t.Name),
		})
	}
	return req
}

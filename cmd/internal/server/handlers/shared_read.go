package handlers

import (
	"context"
	"fmt"
	"slices"
	"strings"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"vitess.io/vitess/go/sqltypes"

	fivetransdk "github.com/planetscale/fivetran-source/fivetran_sdk.v2"
	"github.com/planetscale/fivetran-source/lib"
)

// sharedTable is a table's part in a shard's shared VStream.
type sharedTable struct {
	table    *fivetransdk.TableSelection
	stateKey string
	columns  []string
	position string
	// live is the shard's column order as checked at the start, and
	// unsharded whether the keyspace is (see shardColumnOrderMoved).
	live      []string
	unsharded bool
}

// readSharedStreams reads, for every shard, the tables that can share one
// VStream (lib.ShardTablesReader), so that the shard's binlog is read once
// instead of once per table. It only moves the cursors in state forward and
// checkpoints them; it never fails the sync. It returns what it read up to
// the shards' positions (sharedReads): a table that is covered by that needs
// no read of its own in this sync. The caller reads every other table on its
// own afterwards, and every other case (a table that is still being copied,
// a schema change, a stream that stopped) is handled there.
//
// A table shares the stream of a shard when its cursor there is a plain
// binlog position, its column order on the shard is known and unchanged
// since the cursor was saved, and the shard has every selected column.
func readSharedStreams(ctx context.Context, psc *lib.PlanetScaleSource, db *lib.ConnectClient, logger Serializer, state *lib.SyncState, schema *fivetransdk.Selection_WithSchema, noteOutput func(error) error, stopped func() bool) sharedReads {
	done := sharedReads{}
	reader, ok := (*db).(lib.ShardTablesReader)
	if !ok {
		return done
	}
	for _, ks := range includedKeyspaces(schema) {
		// The cursors first: they cost nothing to look at, and most syncs
		// that share no stream (one table, tables that are still being
		// copied) are known from them, without reading a column order.
		type candidate struct {
			table       *fivetransdk.TableSelection
			stateKey    string
			streamState lib.ShardStates
			// positions are the shards the table's cursor could share a
			// stream on.
			positions map[string]string
		}
		var candidates []candidate
		perShard := map[string]int{}
		for _, table := range includedTables(ks) {
			stateKey := ks.SchemaName + ":" + table.TableName
			streamState, ok := state.Keyspaces[ks.SchemaName].Streams[stateKey]
			if !ok {
				continue
			}
			positions := map[string]string{}
			for shard, sc := range streamState.Shards {
				if sc == nil || sc.ErrorCode != nil || sc.SuspectedBinlogExpiration || sc.SchemaScan != nil || sc.MigrationUnread {
					continue
				}
				tc, err := sc.SerializedCursorToTableCursor()
				if err != nil || tc.Position == "" || tc.LastKnownPk != nil {
					continue
				}
				positions[shard] = tc.Position
				perShard[shard]++
			}
			if len(positions) > 0 {
				candidates = append(candidates, candidate{table: table, stateKey: stateKey, streamState: streamState, positions: positions})
			}
		}

		byShard := map[string][]sharedTable{}
		for _, c := range candidates {
			// Only a table with company on one of its shards.
			shares := false
			for shard := range c.positions {
				shares = shares || perShard[shard] >= 2
			}
			if !shares {
				continue
			}
			if stopped() {
				return done
			}
			order := checkColumnOrder(ctx, db, logger, psc, ks.SchemaName, c.table.TableName, c.streamState)
			if order.shards == nil || order.changed != nil {
				continue
			}
			columns := includedColumns(c.table)
			for shard, position := range c.positions {
				so := order.shards[shard]
				if so == nil || so.live == nil || !hasEveryColumn(so.live, columns) {
					continue
				}
				byShard[shard] = append(byShard[shard], sharedTable{
					table: c.table, stateKey: c.stateKey, columns: columns, position: position,
					live: so.live, unsharded: len(c.streamState.Shards) == 1 && shard == "-",
				})
			}
		}

		shards := make([]string, 0, len(byShard))
		for shard := range byShard {
			shards = append(shards, shard)
		}
		slices.Sort(shards)
		for _, shard := range shards {
			tables := byShard[shard]
			if len(tables) < 2 {
				continue
			}
			if stopped() {
				return done
			}
			// The column orders were checked for every table before the
			// first stream, and each stream can take a long time. As in the
			// per-table loop, a column added or moved on this shard since
			// would have the older events decoded against the new order, so
			// the order is read again right before the stream. A table whose
			// order moved is left to its own read, which checks it again.
			tables = slices.DeleteFunc(tables, func(t sharedTable) bool {
				why := shardColumnOrderMoved(ctx, db, psc, ks.SchemaName, t.table.TableName, shard, t.live, t.unsharded)
				if why != "" {
					logger.Info(fmt.Sprintf("table %s shard %s: not read in the shared VStream: %s", t.stateKey, shard, why))
				}
				return why != ""
			})
			if len(tables) < 2 || stopped() {
				continue
			}
			if readSharedStream(ctx, reader, psc, logger, state, ks, shard, tables, noteOutput, stopped) {
				for _, t := range tables {
					if done[t.stateKey] == nil {
						done[t.stateKey] = map[string]bool{}
					}
					done[t.stateKey][shard] = true
				}
			}
		}
	}
	return done
}

// sharedReads are the shards of each table (by state key) that a shared
// VStream of this sync read up to the shard's position.
type sharedReads map[string]map[string]bool

// covers reports whether the table needs no read of its own in this sync:
// a shared stream read every one of its shards up to the shard's position.
// What was written since is left to the next sync. A shard without a saved
// column order still gets its own read, which is what saves the order.
func (r sharedReads) covers(stateKey string, streamState lib.ShardStates) bool {
	if len(streamState.Shards) == 0 {
		return false
	}
	for shard := range streamState.Shards {
		if !r[stateKey][shard] || len(streamState.SavedColumnOrder(shard)) == 0 {
			return false
		}
	}
	return true
}

func readSharedStream(ctx context.Context, reader lib.ShardTablesReader, psc *lib.PlanetScaleSource, logger Serializer, state *lib.SyncState, ks *fivetransdk.SchemaSelection, shard string, tables []sharedTable, noteOutput func(error) error, stopped func() bool) bool {
	byName := make(map[string]sharedTable, len(tables))
	request := make([]lib.ShardTable, 0, len(tables))
	for _, t := range tables {
		byName[t.table.TableName] = t
		request = append(request, lib.ShardTable{
			Name:     t.table.TableName,
			Columns:  t.columns,
			Position: t.position,
			OnResult: func(res *sqltypes.Result, op lib.Operation) error {
				return noteOutput(logger.Record(res, ks, t.table, op))
			},
			OnUpdate: func(upd *lib.UpdatedRow) error {
				return noteOutput(logger.Update(upd, ks, t.table))
			},
		})
	}
	// save puts the positions in state and checkpoints it.
	save := func(positions map[string]string) error {
		changed := false
		for name, position := range positions {
			t, ok := byName[name]
			if !ok || position == "" {
				continue
			}
			streams := state.Keyspaces[ks.SchemaName].Streams
			if cur, err := streams[t.stateKey].Shards[shard].SerializedCursorToTableCursor(); err == nil && cur.Position == position {
				continue
			}
			sc, err := lib.TableCursorToSerializedCursor(&psdbconnect.TableCursor{Keyspace: ks.SchemaName, Shard: shard, Position: position})
			if err != nil {
				return err
			}
			streams[t.stateKey].Shards[shard] = sc
			changed = true
		}
		if !changed {
			return nil
		}
		return noteOutput(logger.State(*state))
	}

	positions, err := reader.ReadShardTables(ctx, logger, *psc, ks.SchemaName, shard, request, save)
	if stopped() {
		// The sync is ending (cancelled, or the output stream broke):
		// nothing more can be sent, and no table is read after this.
		return false
	}
	if sErr := save(positions); sErr != nil && err == nil {
		err = sErr
	}
	if err != nil {
		// Not an error of the sync: the tables are read one by one next,
		// from where the shared stream left them.
		reason := lib.VStreamErrorReason(err)
		if reason == "" {
			reason = err.Error()
			if r := []rune(reason); len(r) > 400 {
				reason = string(r[:400]) + "…"
			}
		}
		logger.Info(fmt.Sprintf("keyspace %s shard %s: the shared VStream for %d tables stopped (%s); reading the tables one by one from where it got to",
			ks.SchemaName, shard, len(tables), reason))
	}
	return err == nil
}

// hasEveryColumn reports whether every one of columns is in order.
func hasEveryColumn(order, columns []string) bool {
	for _, c := range columns {
		if !slices.ContainsFunc(order, func(o string) bool { return strings.EqualFold(o, c) }) {
			return false
		}
	}
	return true
}

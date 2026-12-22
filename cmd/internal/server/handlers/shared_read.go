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
}

// readSharedStreams reads, for every shard, the tables that can share one
// VStream (lib.ShardTablesReader), so that the shard's binlog is read once
// instead of once per table. It only moves the cursors in state forward and
// checkpoints them; it never fails the sync. The caller reads every table on
// its own afterwards: a table the shared stream brought up to date has
// nothing left to read, and every other case (a table that is still being
// copied, a schema change, a stream that stopped) is handled there.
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
		byShard := map[string][]sharedTable{}
		for _, table := range includedTables(ks) {
			if stopped() {
				return done
			}
			stateKey := ks.SchemaName + ":" + table.TableName
			streamState, ok := state.Keyspaces[ks.SchemaName].Streams[stateKey]
			if !ok {
				continue
			}
			order := checkColumnOrder(ctx, db, logger, psc, ks.SchemaName, table.TableName, streamState)
			if order.shards == nil || order.changed != nil {
				continue
			}
			columns := includedColumns(table)
			for shard, sc := range streamState.Shards {
				so := order.shards[shard]
				if so == nil || so.live == nil || !hasEveryColumn(so.live, columns) {
					continue
				}
				if sc == nil || sc.ErrorCode != nil || sc.SuspectedBinlogExpiration || sc.SchemaScan != nil || sc.MigrationUnread {
					continue
				}
				tc, err := sc.SerializedCursorToTableCursor()
				if err != nil || tc.Position == "" || tc.LastKnownPk != nil {
					continue
				}
				byShard[shard] = append(byShard[shard], sharedTable{table: table, stateKey: stateKey, columns: columns, position: tc.Position})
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
			if readSharedStream(ctx, reader, psc, logger, state, ks, shard, tables, noteOutput) {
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

func readSharedStream(ctx context.Context, reader lib.ShardTablesReader, psc *lib.PlanetScaleSource, logger Serializer, state *lib.SyncState, ks *fivetransdk.SchemaSelection, shard string, tables []sharedTable, noteOutput func(error) error) bool {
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

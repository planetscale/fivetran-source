package handlers

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/planetscale/fivetran-source/lib"
)

// sharedReadClient is a test ConnectClient that can also read the tables of
// a shard in one stream. calls records the tables and positions of each.
type sharedReadClient struct {
	*lib.TestConnectClient
	calls []sharedReadCall
	fn    func(call sharedReadCall, tables []lib.ShardTable, onPositions lib.OnShardPositions) (map[string]string, error)
}

type sharedReadCall struct {
	keyspace, shard string
	// tables is "name@position [columns]" per table, sorted.
	tables []string
}

func (c *sharedReadClient) ReadShardTables(ctx context.Context, logger lib.DatabaseLogger, ps lib.PlanetScaleSource, keyspace, shard string, tables []lib.ShardTable, onPositions lib.OnShardPositions) (map[string]string, error) {
	call := sharedReadCall{keyspace: keyspace, shard: shard}
	for _, t := range tables {
		columns := slices.Clone(t.Columns)
		slices.Sort(columns)
		call.tables = append(call.tables, t.Name+"@"+t.Position+" "+join(columns))
	}
	slices.Sort(call.tables)
	c.calls = append(c.calls, call)
	return c.fn(call, tables, onPositions)
}

// newSharedReadClient reads every shard's live column order as id,a,b.
func newSharedReadClient(reads *[]string) *sharedReadClient {
	return &sharedReadClient{TestConnectClient: &lib.TestConnectClient{
		ReadFn: readFromCursorFn(reads),
		ShardColumnOrderFn: func(ctx context.Context, ps lib.PlanetScaleSource, keyspace, shard, tableName string) ([]string, error) {
			return []string{"id", "a", "b"}, nil
		},
	}}
}

func join(s []string) string {
	out := "["
	for i, v := range s {
		if i > 0 {
			out += ","
		}
		out += v
	}
	return out + "]"
}

// readFromCursorFn is a Read that finds nothing new: it records the cursor
// it was given ("table/shard@position") and returns no new cursor.
func readFromCursorFn(reads *[]string) lib.ReadFunc {
	return func(ctx context.Context, logger lib.DatabaseLogger, ps lib.PlanetScaleSource, tableName string, columns []string,
		cur *psdbconnect.TableCursor, onResult lib.OnResult, onCursor lib.OnCursor, onUpdate lib.OnUpdate,
	) (*lib.SerializedCursor, error) {
		*reads = append(*reads, tableName+"/"+cur.Shard+"@"+cur.Position)
		return nil, nil
	}
}

func sharedReadLogger(tables ...string) *orderedTestLogger {
	tl := &orderedTestLogger{testLogger: &testLogger{}, columns: map[string][]string{}}
	for _, table := range tables {
		tl.columns["SalesDB:"+table] = []string{"id", "a", "b"}
	}
	return tl
}

const (
	sharedOld = "MySQL56/5e3ac1c2-0000-1111-2222-333344445555:1-10"
	sharedMid = "MySQL56/5e3ac1c2-0000-1111-2222-333344445555:1-15"
	sharedNew = "MySQL56/5e3ac1c2-0000-1111-2222-333344445555:1-20"
)

// The tables of a shard that are in the binlog phase are read in one shared
// stream first. A table whose every shard was read that way gets no read
// of its own in this sync.
func TestSharedStreamReadsTheTablesOfAShardTogether(t *testing.T) {
	order := []string{"id", "a", "b"}
	state := &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{
		"SalesDB": {Streams: map[string]lib.ShardStates{
			"SalesDB:customers": streamWithProgress(t, order, map[string]string{"-80": sharedOld, "80-": sharedOld}),
			"SalesDB:orders":    streamWithProgress(t, order, map[string]string{"-80": sharedMid, "80-": sharedOld}),
		}},
	}}
	var reads []string
	db := newSharedReadClient(&reads)
	db.fn = func(call sharedReadCall, tables []lib.ShardTable, onPositions lib.OnShardPositions) (map[string]string, error) {
		out := map[string]string{}
		for _, table := range tables {
			out[table.Name] = sharedNew
		}
		return out, onPositions(out)
	}
	tl := sharedReadLogger("customers", "orders")
	var client lib.ConnectClient = db
	require.NoError(t, (&Sync{}).Handle(context.Background(), &lib.PlanetScaleSource{}, &client, tl, state, columnOrderSelection("customers", "orders")))

	assert.Equal(t, []sharedReadCall{
		{keyspace: "SalesDB", shard: "-80", tables: []string{"customers@" + sharedOld + " [b,id]", "orders@" + sharedMid + " [b,id]"}},
		{keyspace: "SalesDB", shard: "80-", tables: []string{"customers@" + sharedOld + " [b,id]", "orders@" + sharedOld + " [b,id]"}},
	}, db.calls)
	assert.Empty(t, reads, "the shared streams read every shard of both tables: no read per table")
	for _, stream := range []string{"SalesDB:customers", "SalesDB:orders"} {
		for _, shard := range []string{"-80", "80-"} {
			assert.Equal(t, sharedNew, lastPosition(t, tl.states, stream, shard))
		}
	}
	assert.Empty(t, tl.tasks)
}

// A table is only left without a read of its own when the shared streams
// read every one of its shards up to the shard's position.
func TestSharedStreamThatStopsOnOneShardLeavesTheTablesToTheTableReads(t *testing.T) {
	order := []string{"id", "a", "b"}
	state := &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{
		"SalesDB": {Streams: map[string]lib.ShardStates{
			"SalesDB:customers": streamWithProgress(t, order, map[string]string{"-80": sharedOld, "80-": sharedOld}),
			"SalesDB:orders":    streamWithProgress(t, order, map[string]string{"-80": sharedOld, "80-": sharedOld}),
		}},
	}}
	var reads []string
	db := newSharedReadClient(&reads)
	db.fn = func(call sharedReadCall, tables []lib.ShardTable, onPositions lib.OnShardPositions) (map[string]string, error) {
		if call.shard == "80-" {
			return nil, lib.ErrShardTablesStopped
		}
		out := map[string]string{}
		for _, table := range tables {
			out[table.Name] = sharedNew
		}
		return out, onPositions(out)
	}
	tl := sharedReadLogger("customers", "orders")
	var client lib.ConnectClient = db
	require.NoError(t, (&Sync{}).Handle(context.Background(), &lib.PlanetScaleSource{}, &client, tl, state, columnOrderSelection("customers", "orders")))

	slices.Sort(reads)
	assert.Equal(t, []string{
		"customers/-80@" + sharedNew, "customers/80-@" + sharedOld,
		"orders/-80@" + sharedNew, "orders/80-@" + sharedOld,
	}, reads)
}

// The column orders are checked before the first shared stream, and a stream
// can take long. A table whose column order on a later shard changed in the
// meantime is not read in that shard's shared stream.
func TestSharedStreamLeavesOutATableWhoseColumnOrderMovedDuringAnEarlierStream(t *testing.T) {
	order := []string{"id", "a", "b"}
	positions := map[string]string{"-80": sharedOld, "80-": sharedOld}
	state := &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{
		"SalesDB": {Streams: map[string]lib.ShardStates{
			"SalesDB:customers": streamWithProgress(t, order, positions),
			"SalesDB:orders":    streamWithProgress(t, order, positions),
			"SalesDB:refunds":   streamWithProgress(t, order, positions),
		}},
	}}
	var reads []string
	db := newSharedReadClient(&reads)
	cutOver := false
	db.ShardColumnOrderFn = func(ctx context.Context, ps lib.PlanetScaleSource, keyspace, shard, tableName string) ([]string, error) {
		if cutOver && shard == "80-" && tableName == "orders" {
			return []string{"id", "b", "a"}, nil
		}
		return order, nil
	}
	db.fn = func(call sharedReadCall, tables []lib.ShardTable, onPositions lib.OnShardPositions) (map[string]string, error) {
		// The migration of orders cuts over on 80- while -80 is read.
		cutOver = true
		out := map[string]string{}
		for _, table := range tables {
			out[table.Name] = sharedNew
		}
		return out, onPositions(out)
	}
	tl := sharedReadLogger("customers", "orders", "refunds")
	var client lib.ConnectClient = db
	_ = (&Sync{}).Handle(context.Background(), &lib.PlanetScaleSource{}, &client, tl, state, columnOrderSelection("customers", "orders", "refunds"))

	assert.Equal(t, []sharedReadCall{
		{keyspace: "SalesDB", shard: "-80", tables: []string{"customers@" + sharedOld + " [b,id]", "orders@" + sharedOld + " [b,id]", "refunds@" + sharedOld + " [b,id]"}},
		{keyspace: "SalesDB", shard: "80-", tables: []string{"customers@" + sharedOld + " [b,id]", "refunds@" + sharedOld + " [b,id]"}},
	}, db.calls)
	assert.Equal(t, sharedOld, lastPosition(t, tl.states, "SalesDB:orders", "80-"), "orders was not moved on 80-")
	assert.True(t, slices.ContainsFunc(tl.infos, func(s string) bool {
		return strings.HasPrefix(s, "table SalesDB:orders shard 80-: not read in the shared VStream: the column order of shard 80- changed during this sync")
	}), "%v", tl.infos)
}

// The order is read again right before every shared stream, the first one
// too: the check of the first table is old by the time the last one is done.
func TestSharedStreamLeavesOutATableWhoseColumnOrderMovedBeforeTheFirstStream(t *testing.T) {
	order := []string{"id", "a", "b"}
	positions := map[string]string{"-80": sharedOld, "80-": sharedOld}
	state := &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{
		"SalesDB": {Streams: map[string]lib.ShardStates{
			"SalesDB:customers": streamWithProgress(t, order, positions),
			"SalesDB:orders":    streamWithProgress(t, order, positions),
			"SalesDB:refunds":   streamWithProgress(t, order, positions),
		}},
	}}
	var reads []string
	db := newSharedReadClient(&reads)
	ordersReads := 0
	db.ShardColumnOrderFn = func(ctx context.Context, ps lib.PlanetScaleSource, keyspace, shard, tableName string) ([]string, error) {
		if shard == "-80" && tableName == "orders" {
			// The migration of orders cuts over on -80 after its first check.
			if ordersReads++; ordersReads > 1 {
				return []string{"id", "b", "a"}, nil
			}
		}
		return order, nil
	}
	db.fn = func(call sharedReadCall, tables []lib.ShardTable, onPositions lib.OnShardPositions) (map[string]string, error) {
		out := map[string]string{}
		for _, table := range tables {
			out[table.Name] = sharedNew
		}
		return out, onPositions(out)
	}
	tl := sharedReadLogger("customers", "orders", "refunds")
	var client lib.ConnectClient = db
	_ = (&Sync{}).Handle(context.Background(), &lib.PlanetScaleSource{}, &client, tl, state, columnOrderSelection("customers", "orders", "refunds"))

	require.Len(t, db.calls, 2)
	assert.Equal(t, sharedReadCall{keyspace: "SalesDB", shard: "-80", tables: []string{"customers@" + sharedOld + " [b,id]", "refunds@" + sharedOld + " [b,id]"}}, db.calls[0])
	assert.Equal(t, sharedOld, lastPosition(t, tl.states, "SalesDB:orders", "-80"), "orders was not moved on -80")
}

// A sync that cannot share a stream reads no column order for it: the
// cursors are looked at first.
func TestSharedStreamReadsNoColumnOrdersWhenNoTablesCanShare(t *testing.T) {
	order := []string{"id", "a", "b"}
	copying := func() lib.ShardStates {
		ss, err := (&lib.PlanetScaleSource{}).GetInitialState("SalesDB", []string{"-80", "80-"})
		require.NoError(t, err)
		return ss
	}
	binlog := func() lib.ShardStates {
		return streamWithProgress(t, order, map[string]string{"-80": sharedOld, "80-": sharedOld})
	}
	for name, streams := range map[string]func() map[string]lib.ShardStates{
		"one table": func() map[string]lib.ShardStates {
			return map[string]lib.ShardStates{"SalesDB:customers": binlog()}
		},
		"tables that are still to be copied": func() map[string]lib.ShardStates {
			return map[string]lib.ShardStates{"SalesDB:customers": copying(), "SalesDB:orders": copying()}
		},
		"one table in the binlog phase, one to be copied": func() map[string]lib.ShardStates {
			return map[string]lib.ShardStates{"SalesDB:customers": binlog(), "SalesDB:orders": copying()}
		},
	} {
		t.Run(name, func(t *testing.T) {
			// orderReads counts the column order reads of a sync with a
			// client that can (shared) or cannot share streams.
			orderReads := func(shared bool) int {
				n := 0
				var reads []string
				db := newSharedReadClient(&reads)
				db.ShardColumnOrderFn = func(ctx context.Context, ps lib.PlanetScaleSource, keyspace, shard, tableName string) ([]string, error) {
					n++
					return order, nil
				}
				var client lib.ConnectClient = db
				if !shared {
					client = db.TestConnectClient
				}
				var tables []string
				st := streams()
				for key := range st {
					tables = append(tables, strings.TrimPrefix(key, "SalesDB:"))
				}
				slices.Sort(tables)
				state := &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{"SalesDB": {Streams: st}}}
				_ = (&Sync{}).Handle(context.Background(), &lib.PlanetScaleSource{}, &client, sharedReadLogger(tables...), state, columnOrderSelection(tables...))
				assert.Empty(t, db.calls)
				return n
			}
			without := orderReads(false)
			require.NotZero(t, without)
			assert.Equal(t, without, orderReads(true))
		})
	}
}

// When the sync is ending (cancelled here; a broken output stream is the
// same), the shared stream's positions are not sent any more and it is not
// logged as a stream that stopped: no table is read after it.
func TestSharedStreamCutByTheEndOfTheSyncSavesAndLogsNothing(t *testing.T) {
	order := []string{"id", "a", "b"}
	state := &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{
		"SalesDB": {Streams: map[string]lib.ShardStates{
			"SalesDB:customers": streamWithProgress(t, order, map[string]string{"-": sharedOld}),
			"SalesDB:orders":    streamWithProgress(t, order, map[string]string{"-": sharedOld}),
		}},
	}}
	var reads []string
	db := newSharedReadClient(&reads)
	ctx, cancel := context.WithCancel(context.Background())
	db.fn = func(call sharedReadCall, tables []lib.ShardTable, onPositions lib.OnShardPositions) (map[string]string, error) {
		cancel()
		return map[string]string{"customers": sharedMid, "orders": sharedMid}, context.Canceled
	}
	tl := sharedReadLogger("customers", "orders")
	var client lib.ConnectClient = db
	_ = (&Sync{}).Handle(ctx, &lib.PlanetScaleSource{}, &client, tl, state, columnOrderSelection("customers", "orders"))

	assert.Empty(t, reads)
	assert.Empty(t, tl.states)
	assert.False(t, slices.ContainsFunc(tl.infos, func(s string) bool { return strings.Contains(s, "the shared VStream for") }), "%v", tl.infos)
}

// A shard's column order is saved by the table's own read, so a table that
// has none saved yet is still read on its own after the shared stream.
func TestSharedStreamLeavesATableWithoutASavedColumnOrderToItsOwnRead(t *testing.T) {
	order := []string{"id", "a", "b"}
	state := &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{
		"SalesDB": {Streams: map[string]lib.ShardStates{
			"SalesDB:customers": streamWithProgress(t, order, map[string]string{"-": sharedOld}),
			"SalesDB:orders":    streamWithProgress(t, nil, map[string]string{"-": sharedOld}),
		}},
	}}
	var reads []string
	db := newSharedReadClient(&reads)
	db.fn = func(call sharedReadCall, tables []lib.ShardTable, onPositions lib.OnShardPositions) (map[string]string, error) {
		out := map[string]string{}
		for _, table := range tables {
			out[table.Name] = sharedNew
		}
		return out, onPositions(out)
	}
	tl := sharedReadLogger("customers", "orders")
	var client lib.ConnectClient = db
	require.NoError(t, (&Sync{}).Handle(context.Background(), &lib.PlanetScaleSource{}, &client, tl, state, columnOrderSelection("customers", "orders")))

	require.Len(t, db.calls, 1)
	assert.Equal(t, []string{"orders/-@" + sharedNew}, reads)
}

// A shared stream that stops is not an error of the sync: the positions it
// reached are saved and the tables are read one by one from there.
func TestSharedStreamThatStopsLeavesTheRestToTheTableReads(t *testing.T) {
	order := []string{"id", "a", "b"}
	state := &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{
		"SalesDB": {Streams: map[string]lib.ShardStates{
			"SalesDB:customers": streamWithProgress(t, order, map[string]string{"-": sharedOld}),
			"SalesDB:orders":    streamWithProgress(t, order, map[string]string{"-": sharedOld}),
		}},
	}}
	var reads []string
	db := newSharedReadClient(&reads)
	db.fn = func(call sharedReadCall, tables []lib.ShardTable, onPositions lib.OnShardPositions) (map[string]string, error) {
		// No checkpoint: the positions only come back with the error.
		return map[string]string{"customers": sharedMid, "orders": sharedOld}, lib.ErrShardTablesStopped
	}
	tl := sharedReadLogger("customers", "orders")
	var client lib.ConnectClient = db
	require.NoError(t, (&Sync{}).Handle(context.Background(), &lib.PlanetScaleSource{}, &client, tl, state, columnOrderSelection("customers", "orders")))

	slices.Sort(reads)
	assert.Equal(t, []string{"customers/-@" + sharedMid, "orders/-@" + sharedOld}, reads)
	assert.Equal(t, sharedMid, lastPosition(t, tl.states, "SalesDB:customers", "-"))
	assert.Equal(t, sharedOld, lastPosition(t, tl.states, "SalesDB:orders", "-"))
	assert.Empty(t, tl.tasks)
	assert.Empty(t, tl.severes)
	require.NotEmpty(t, tl.infos)
	assert.True(t, slices.ContainsFunc(tl.infos, func(s string) bool {
		return s == "keyspace SalesDB shard -: the shared VStream for 2 tables stopped ("+lib.ErrShardTablesStopped.Error()+"); reading the tables one by one from where it got to"
	}), "%v", tl.infos)
}

// Only tables with a plain binlog cursor and an unchanged column order share
// a stream, and one such table alone does not need one.
func TestSharedStreamLeavesOutTablesThatNeedTheirOwnRead(t *testing.T) {
	order := []string{"id", "a", "b"}
	copying := func() lib.ShardStates {
		ss, err := (&lib.PlanetScaleSource{}).GetInitialState("SalesDB", []string{"-"})
		require.NoError(t, err)
		return ss
	}
	suspected := streamWithProgress(t, order, map[string]string{"-": sharedOld})
	suspected.Shards["-"].SetSuspectedBinlogExpiration()
	unread := streamWithProgress(t, order, map[string]string{"-": sharedOld})
	unread.Shards["-"].MigrationUnread = true
	// A copy that an earlier sync started: a position and a primary key.
	resumed := streamWithProgress(t, order, map[string]string{"-": sharedOld})
	resumedCursor, err := lib.TableCursorToSerializedCursor(&psdbconnect.TableCursor{Keyspace: "SalesDB", Shard: "-", Position: sharedOld, LastKnownPk: testLastKnownPK("42")})
	require.NoError(t, err)
	resumed.Shards["-"] = resumedCursor
	expired := streamWithProgress(t, order, map[string]string{"-": sharedOld})
	expired.Shards["-"].SetBinlogExpirationError("the binlogs were purged")
	scanning := streamWithProgress(t, order, map[string]string{"-": sharedOld})
	scanning.Shards["-"].SchemaScan = &lib.SchemaScanProgress{Position: sharedOld}

	tests := []struct {
		name   string
		other  lib.ShardStates
		shared bool
	}{
		{"another table in the binlog phase", streamWithProgress(t, order, map[string]string{"-": sharedMid}), true},
		{"a table that is still to be copied", copying(), false},
		{"a table whose column order changed", streamWithProgress(t, []string{"id", "b", "a"}, map[string]string{"-": sharedOld}), false},
		{"a table with no saved column order", streamWithProgress(t, nil, map[string]string{"-": sharedOld}), true},
		{"a table with a suspected binlog expiration", suspected, false},
		{"a table with an unread migration", unread, false},
		{"a table whose copy was started by an earlier sync", resumed, false},
		{"a table with a binlog expiration error", expired, false},
		{"a table with a schema history scan under way", scanning, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{
				"SalesDB": {Streams: map[string]lib.ShardStates{
					"SalesDB:customers": streamWithProgress(t, order, map[string]string{"-": sharedOld}),
					"SalesDB:orders":    tt.other,
				}},
			}}
			var reads []string
			db := newSharedReadClient(&reads)
			db.fn = func(call sharedReadCall, tables []lib.ShardTable, onPositions lib.OnShardPositions) (map[string]string, error) {
				return nil, errors.New("stopped")
			}
			tl := sharedReadLogger("customers", "orders")
			var client lib.ConnectClient = db
			_ = (&Sync{}).Handle(context.Background(), &lib.PlanetScaleSource{}, &client, tl, state, columnOrderSelection("customers", "orders"))
			assert.Equal(t, tt.shared, len(db.calls) == 1, "%v", db.calls)
		})
	}
}

// A selected column the shard does not have (yet) keeps the table out of the
// shared stream: its own Read knows how to leave the column out.
func TestSharedStreamLeavesOutATableWithAColumnTheShardLacks(t *testing.T) {
	order := []string{"id", "a"}
	state := &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{
		"SalesDB": {Streams: map[string]lib.ShardStates{
			"SalesDB:customers": streamWithProgress(t, order, map[string]string{"-": sharedOld}),
			"SalesDB:orders":    streamWithProgress(t, order, map[string]string{"-": sharedOld}),
		}},
	}}
	var reads []string
	db := newSharedReadClient(&reads)
	tl := &orderedTestLogger{testLogger: &testLogger{}, columns: map[string][]string{"SalesDB:customers": order, "SalesDB:orders": order}}
	var client lib.ConnectClient = db
	// columnOrderSelection selects id and b; neither table has b.
	require.NoError(t, (&Sync{}).Handle(context.Background(), &lib.PlanetScaleSource{}, &client, tl, state, columnOrderSelection("customers", "orders")))
	assert.Empty(t, db.calls)
	assert.Len(t, reads, 2)
}

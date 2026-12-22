//go:build integration

package handlers

import (
	"context"
	"fmt"
	"strings"
	"testing"

	fivetransdk "github.com/planetscale/fivetran-source/fivetran_sdk.v2"
	"github.com/planetscale/fivetran-source/lib"
)

// infoCapturingSerializer keeps the Info lines of a sync.
type infoCapturingSerializer struct {
	*schemaAwareSerializer
	infos []string
}

func (s *infoCapturingSerializer) Info(msg string) error {
	s.infos = append(s.infos, msg)
	return s.schemaAwareSerializer.Info(msg)
}

// sharedStreamLines returns the Info lines of the shared VStream.
func sharedStreamLines(infos []string) (started, reached, stopped []string) {
	for _, m := range infos {
		switch {
		case strings.Contains(m, "in one VStream from"):
			started = append(started, m)
		case strings.Contains(m, "the shared stream reached the shard's position"):
			reached = append(reached, m)
		case strings.Contains(m, "the shared VStream for"):
			stopped = append(stopped, m)
		}
	}
	return started, reached, stopped
}

// runIntegrationSyncTables syncs tables (all with columns) in one sync and
// returns what was sent, the new state and the sync's Info lines. A table
// that is not in state yet starts from its initial state.
func runIntegrationSyncTables(t *testing.T, psc lib.PlanetScaleSource, tables, columns []string, state *lib.SyncState) (*integrationSender, *lib.SyncState, []string) {
	t.Helper()

	mysqlClient, err := lib.NewMySQL(&psc)
	if err != nil {
		t.Fatalf("create mysql client: %v", err)
	}
	defer mysqlClient.Close()

	connectClient := lib.NewConnectClient(&mysqlClient)
	schemaBuilder := NewSchemaBuilder(psc.TreatTinyIntAsBoolean)
	if err := mysqlClient.BuildSchema(context.Background(), psc, schemaBuilder); err != nil {
		t.Fatalf("build schema: %v", err)
	}
	sourceSchema, err := schemaBuilder.(*FiveTranSchemaBuilder).BuildUpdateResponse()
	if err != nil {
		t.Fatalf("build update schema: %v", err)
	}

	if state == nil {
		state = &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{}}
	}
	if _, ok := state.Keyspaces[psc.Database]; !ok {
		state.Keyspaces[psc.Database] = lib.KeyspaceState{Streams: map[string]lib.ShardStates{}}
	}
	selectedColumns := map[string]bool{}
	for _, column := range columns {
		selectedColumns[column] = true
	}
	var selections []*fivetransdk.TableSelection
	for _, tableName := range tables {
		selections = append(selections, &fivetransdk.TableSelection{TableName: tableName, Included: true, Columns: selectedColumns})
		if _, ok := state.Keyspaces[psc.Database].Streams[psc.Database+":"+tableName]; ok {
			continue
		}
		shards, err := connectClient.ListShards(context.Background(), psc)
		if err != nil {
			t.Fatalf("list shards: %v", err)
		}
		shardState, err := psc.GetInitialState(psc.Database, shards)
		if err != nil {
			t.Fatalf("build initial state: %v", err)
		}
		state.Keyspaces[psc.Database].Streams[psc.Database+":"+tableName] = shardState
	}
	selection := &fivetransdk.Selection_WithSchema{
		WithSchema: &fivetransdk.TablesWithSchema{
			Schemas: []*fivetransdk.SchemaSelection{{SchemaName: psc.Database, Included: true, Tables: selections}},
		},
	}

	sender := &integrationSender{}
	serializer, ok := NewSchemaAwareSerializer(sender, "integration", psc.TreatTinyIntAsBoolean, sourceSchema.SchemaList, sourceSchema.EnumsAndSets).(*schemaAwareSerializer)
	if !ok {
		t.Fatalf("NewSchemaAwareSerializer did not return a *schemaAwareSerializer")
	}
	logger := &infoCapturingSerializer{schemaAwareSerializer: serializer}
	if err := (&Sync{}).Handle(context.Background(), &psc, &connectClient, logger, state, selection); err != nil {
		t.Fatalf("run sync of %v: %v", tables, err)
	}
	if checkpoint, ok := sender.latestState(t); ok {
		state = checkpoint
	}
	return sender, state, logger.infos
}

// Two tables in the binlog phase are read in one VStream, also when one of
// them is ahead of the other: the table that is ahead is not sent what it
// already has.
func TestIntegrationSharedStreamTwoTables(t *testing.T) {
	psc := loadIntegrationSource(t)
	ctx := context.Background()
	base := integrationTableName(t)
	tableA, tableB := base+"_a", base+"_b"
	both := []string{tableA, tableB}
	columns := []string{"id", "name", "qty"}

	db := openIntegrationSQL(t, psc)
	t.Cleanup(func() {
		for _, tableName := range both {
			if _, err := db.ExecContext(context.Background(), "drop table if exists "+quoteIdent(tableName)); err != nil {
				t.Logf("drop integration table %s: %v", tableName, err)
			}
		}
		_ = db.Close()
	})
	for _, tableName := range both {
		mustExec(t, ctx, db, fmt.Sprintf(`
			create table %s (
				id bigint primary key,
				name varchar(64) not null,
				qty int not null
			)`, quoteIdent(tableName)))
		mustExec(t, ctx, db, fmt.Sprintf("insert into %s (id, name, qty) values (1, 'one', 10), (2, 'two', 20)", quoteIdent(tableName)))
	}

	models := map[string]map[int64]map[string]any{tableA: {}, tableB: {}}
	apply := func(sender *integrationSender, tables ...string) {
		t.Helper()
		for _, tableName := range tables {
			applyIntegrationRecords(t, models[tableName], sender.recordsForTable(tableName))
		}
	}
	want := func(rows map[int64]int64) map[int64]map[string]any {
		names := map[int64]string{1: "one", 2: "two", 3: "three", 4: "four", 5: "five"}
		out := map[int64]map[string]any{}
		for id, qty := range rows {
			out[id] = map[string]any{"id": id, "name": names[id], "qty": qty}
		}
		return out
	}

	// 1. The initial sync copies both tables: nothing to share.
	first, state, infos := runIntegrationSyncTables(t, psc, both, columns, nil)
	apply(first, both...)
	started, _, _ := sharedStreamLines(infos)
	if len(started) != 0 {
		t.Fatalf("the initial copy must not use a shared stream: %v", started)
	}
	for _, tableName := range both {
		assertIntegrationRows(t, models[tableName], want(map[int64]int64{1: 10, 2: 20}))
	}

	// 2. Both tables in the binlog phase, changes on both: one shared stream.
	for _, tableName := range both {
		mustExec(t, ctx, db, fmt.Sprintf("update %s set qty = 11 where id = 1", quoteIdent(tableName)))
		mustExec(t, ctx, db, fmt.Sprintf("insert into %s (id, name, qty) values (3, 'three', 30)", quoteIdent(tableName)))
	}
	mustExec(t, ctx, db, fmt.Sprintf("delete from %s where id = 2", quoteIdent(tableB)))
	second, state, infos := runIntegrationSyncTables(t, psc, both, columns, state)
	apply(second, both...)
	started, reached, stopped := sharedStreamLines(infos)
	if len(started) != 1 || len(reached) != 1 || len(stopped) != 0 {
		t.Fatalf("want one shared stream that reached the shard's position; started %v, reached %v, stopped %v", started, reached, stopped)
	}
	assertIntegrationRows(t, models[tableA], want(map[int64]int64{1: 11, 2: 20, 3: 30}))
	assertIntegrationRows(t, models[tableB], want(map[int64]int64{1: 11, 3: 30}))

	// 3. Only table A is synced, so that it gets ahead of table B.
	for _, tableName := range both {
		mustExec(t, ctx, db, fmt.Sprintf("insert into %s (id, name, qty) values (4, 'four', 40)", quoteIdent(tableName)))
	}
	third, state, _ := runIntegrationSyncTables(t, psc, []string{tableA}, columns, state)
	apply(third, tableA)

	// 4. Both again: the stream starts at table B's position. Table A is
	// sent the new change only, not the one it has from step 3.
	for _, tableName := range both {
		mustExec(t, ctx, db, fmt.Sprintf("insert into %s (id, name, qty) values (5, 'five', 50)", quoteIdent(tableName)))
	}
	fourth, _, infos := runIntegrationSyncTables(t, psc, both, columns, state)
	apply(fourth, both...)
	started, reached, stopped = sharedStreamLines(infos)
	if len(started) != 1 || len(reached) != 1 || len(stopped) != 0 {
		t.Fatalf("want one shared stream that reached the shard's position; started %v, reached %v, stopped %v", started, reached, stopped)
	}
	// Exactly one record: with the change from step 3 sent again it would be two.
	assertIntegrationRecordCount(t, fourth.recordsForTable(tableA), 1)
	assertIntegrationRows(t, models[tableA], want(map[int64]int64{1: 11, 2: 20, 3: 30, 4: 40, 5: 50}))
	assertIntegrationRows(t, models[tableB], want(map[int64]int64{1: 11, 3: 30, 4: 40, 5: 50}))
}

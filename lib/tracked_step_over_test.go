package lib

import (
	"context"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/pkg/errors"
	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtgateservicepb "vitess.io/vitess/go/vt/proto/vtgateservice"
)

const stepOverUUID = "3e11fa47-71ca-11e1-9e33-c80aa9429562"

// sp is a binlog position of the step-over tests: GTIDs 1-n of one server.
func sp(n int) string { return fmt.Sprintf("MySQL56/%s:1-%d", stepOverUUID, n) }

func spCursor(n int) *psdbconnect.TableCursor {
	return &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: sp(n)}
}

func stepOverMissingColumn(column string) error {
	return status.Error(codes.FailedPrecondition, `persistent error in vstream for connect-test/- on tablet zone1-0000000101; giving up: `+
		`vttablet: rpc error: code = FailedPrecondition desc = failed to build table replication plan for table customers: `+
		`column `+column+` not found in table customers`)
}

var (
	soOldFields = sqltypes.MakeTestFields("id|name", "int64|varbinary")
	soNewFields = sqltypes.MakeTestFields("id|name|added_col", "int64|varbinary|varbinary")
	soOldRow    = sqltypes.ResultToProto3(sqltypes.MakeTestResult(soOldFields, "1|first")).Rows[0]
	soNewRow    = sqltypes.ResultToProto3(sqltypes.MakeTestResult(soNewFields, "2|second|new")).Rows[0]
)

func soRows(fields []*query.Field, row *query.Row) *binlogdatapb.VEvent {
	return &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "connect-test.customers", RowChanges: []*binlogdatapb.RowChange{{After: row}}}}
}

func soFields(fields []*query.Field) *binlogdatapb.VEvent {
	return &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "connect-test.customers", Fields: fields}}
}

func soVGTID(n int) *binlogdatapb.VEvent {
	return vstreamVGtidEventFromCursor("customers", spCursor(n))
}

func soDDL() *binlogdatapb.VEvent {
	return &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_DDL, Statement: "RENAME TABLE `customers` TO `_vt_hld_x_`, `_vt_vrp_y_` TO `customers`, `_vt_hld_x_` TO `_vt_vrp_y_`"}
}

func soErrStream(err error) *vstreamClientMock {
	return &vstreamClientMock{recvFn: func() (*vtgatepb.VStreamResponse, error) { return nil, err }}
}

func soEvents(events ...*binlogdatapb.VEvent) *vtgatepb.VStreamResponse {
	return &vtgatepb.VStreamResponse{Events: events}
}

// soRead runs Read from position 10 with the current position at stop, the
// VStreams given in order (after that, a stream that fails the test), and
// the columns id, name, added_col (all selected).
type soResult struct {
	filters, starts []string
	rows            []*sqltypes.Result
	checkpoints     []string
	cursor          string
	err             error
}

func soRead(t *testing.T, ctx context.Context, stop int, columns []string, streams ...*vstreamClientMock) soResult {
	t.Helper()
	return soReadStops(t, ctx, func() int { return stop }, columns, streams...)
}

// soReadStops is soRead with the current position asked from stop each time
// Read looks it up.
func soReadStops(t *testing.T, ctx context.Context, stop func() int, columns []string, streams ...*vstreamClientMock) soResult {
	t.Helper()
	return soReadOrder(t, ctx, stop, columns, nil, streams...)
}

// soReadOrder is soReadStops with the answer to a shard-targeted read of the
// table's column order (nil: not available).
func soReadOrder(t *testing.T, ctx context.Context, stop func() int, columns []string, order func() ([]string, error), streams ...*vstreamClientMock) soResult {
	t.Helper()
	return soReadFrom(t, ctx, spCursor(10), stop, columns, order, streams...)
}

// soReadFrom is soReadOrder from the cursor start.
func soReadFrom(t *testing.T, ctx context.Context, start *psdbconnect.TableCursor, stop func() int, columns []string, order func() ([]string, error), streams ...*vstreamClientMock) soResult {
	t.Helper()
	var r soResult
	ped := connectClient{}
	vc := &vstreamConnectionMock{
		vstreamFn: func(ctx context.Context, in *vtgatepb.VStreamRequest, opts ...grpc.CallOption) (vtgateservicepb.Vitess_VStreamClient, error) {
			gtid := in.Vgtid.ShardGtids[0].Gtid
			if gtid == "current" {
				return &vstreamClientMock{responses: []*vtgatepb.VStreamResponse{soEvents(soVGTID(stop()))}}, nil
			}
			r.filters = append(r.filters, in.Filter.Rules[0].Filter)
			r.starts = append(r.starts, gtid)
			if len(r.filters) > len(streams) {
				t.Fatalf("unexpected VStream %d from %s with %s", len(r.filters), gtid, in.Filter.Rules[0].Filter)
			}
			return streams[len(r.filters)-1], nil
		},
	}
	ped.vstreamClientFn = func(ctx context.Context, ps PlanetScaleSource) (vstreamClient, error) { return vc, nil }
	mysqlClient := NewTestMysqlClient(func(ctx context.Context, keyspaceName string, tableName string) ([]MysqlColumn, error) {
		var cols []MysqlColumn
		for _, c := range columns {
			cols = append(cols, MysqlColumn{Name: c, Type: "varchar(64)", IsPrimaryKey: c == "id"})
		}
		return cols, nil
	})
	if order != nil {
		mysqlClient.(*TestMysqlClient).GetShardTableColumnOrderFn = func(ctx context.Context, keyspaceName, shard, tableName string, tabletType psdbconnect.TabletType) ([]string, error) {
			return order()
		}
	}
	ped.Mysql = &mysqlClient
	sc, err := ped.Read(ctx, &dbLogger{}, PlanetScaleSource{Database: "connect-test"}, "customers", columns, start,
		func(res *sqltypes.Result, _ Operation) error {
			r.rows = append(r.rows, res)
			return nil
		},
		func(cursor *psdbconnect.TableCursor) error {
			r.checkpoints = append(r.checkpoints, cursor.Position)
			return nil
		}, nil)
	r.err = err
	if sc != nil {
		if tc, err := sc.SerializedCursorToTableCursor(); err == nil {
			r.cursor = tc.Position
		}
	}
	return r
}

func soCtx(verifiedTo int, columns ...string) context.Context {
	if len(columns) == 0 {
		columns = []string{"added_col"}
	}
	return WithTrackedStepOver(context.Background(), TrackedStepOver{Shard: "-", Cursor: sp(10), VerifiedTo: sp(verifiedTo), Columns: columns})
}

var (
	soAll     = []string{"id", "name", "added_col"}
	soFull    = "SELECT `id`,`name`,`added_col` FROM `customers`"
	soReduced = "SELECT `id`,`name` FROM `customers`"
)

// The reduced stream: an old-layout write, then the cut-over at position ddl.
func soReducedToDDL(ddl int) *vstreamClientMock {
	return &vstreamClientMock{responses: []*vtgatepb.VStreamResponse{
		soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(11)),
		soEvents(soVGTID(ddl), soDDL()),
		// Must not be read: a write after the cut-over.
		soEvents(soFields(soNewFields), soRows(soNewFields, soNewRow)),
	}}
}

func soFullToStop(stop int) *vstreamClientMock {
	return &vstreamClientMock{responses: []*vtgatepb.VStreamResponse{
		soEvents(soFields(soNewFields), soRows(soNewFields, soNewRow), soVGTID(stop)),
		soEvents(soVGTID(stop + 1)),
	}}
}

func fieldNamesOf(fields []*query.Field) []string {
	names := make([]string, 0, len(fields))
	for _, f := range fields {
		names = append(names, f.Name)
	}
	return names
}

// Tracked range up to 20, cut-over at 15: the column is left out until the
// cut-over, the cursor is checkpointed there, and the stream restarts there
// with every column.
func TestRead_TrackedStepOverWithinVerifiedRange(t *testing.T) {
	r := soRead(
		t, soCtx(20), 25, soAll,
		soErrStream(stepOverMissingColumn("added_col")),
		soReducedToDDL(15),
		soFullToStop(25),
	)
	assert.NoError(t, r.err)
	assert.Equal(t, []string{soFull, soReduced, soFull}, r.filters)
	assert.Equal(t, []string{sp(10), sp(10), sp(15)}, r.starts)
	if assert.Len(t, r.rows, 2) {
		assert.Equal(t, []string{"id", "name"}, fieldNamesOf(r.rows[0].Fields))
		assert.Equal(t, []string{"id", "name", "added_col"}, fieldNamesOf(r.rows[1].Fields))
	}
	assert.Contains(t, r.checkpoints, sp(15))
	assert.Equal(t, sp(26), r.cursor)
}

// Each guard keeps the plain behaviour: vttablet's error, which raises the
// re-sync Task, and no stream after the refusal.
func TestRead_TrackedStepOverGuards(t *testing.T) {
	other := func(mod func(*TrackedStepOver)) context.Context {
		s := TrackedStepOver{Shard: "-", Cursor: sp(10), VerifiedTo: sp(20), Columns: []string{"added_col"}}
		mod(&s)
		return WithTrackedStepOver(context.Background(), s)
	}
	for _, tc := range []struct {
		name    string
		ctx     context.Context
		missing string
		streams int // VStreams expected (after the first failing one)
	}{
		{name: "no tracked verdict", ctx: context.Background(), missing: "added_col"},
		{name: "another shard", ctx: other(func(s *TrackedStepOver) { s.Shard = "-80" }), missing: "added_col"},
		{name: "another cursor", ctx: other(func(s *TrackedStepOver) { s.Cursor = sp(9) }), missing: "added_col"},
		{name: "column not cleared", ctx: soCtx(20), missing: "name"},
		{name: "cursor at the end of the verified range", ctx: soCtx(10), missing: "added_col"},
		{name: "cursor past the verified range", ctx: soCtx(8), missing: "added_col"},
		{name: "undecodable verified position", ctx: other(func(s *TrackedStepOver) { s.VerifiedTo = "garbage" }), missing: "added_col"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := soRead(t, tc.ctx, 25, soAll, soErrStream(stepOverMissingColumn(tc.missing)))
			assert.Error(t, r.err)
			assert.True(t, IsVStreamSchemaIncompatibilityError(r.err), r.err)
			assert.Equal(t, []string{soFull}, r.filters)
		})
	}
}

// A cut-over past the verified range was not checked by the scan: the Task,
// and the cursor is not checkpointed at the unverified DDL.
func TestRead_TrackedStepOverRefusesDDLPastVerifiedRange(t *testing.T) {
	r := soRead(
		t, soCtx(14), 25, soAll,
		soErrStream(stepOverMissingColumn("added_col")),
		soReducedToDDL(15),
	)
	assert.Error(t, r.err)
	assert.True(t, IsVStreamSchemaIncompatibilityError(r.err), r.err)
	assert.Equal(t, []string{soFull, soReduced}, r.filters)
	assert.NotContains(t, r.checkpoints, sp(15))
}

// A reduced stream that gets to the current position without the cut-over
// never saw the schema change that added the column: the Task.
func TestRead_TrackedStepOverRefusesWithoutDDL(t *testing.T) {
	r := soRead(
		t, soCtx(30), 25, soAll,
		soErrStream(stepOverMissingColumn("added_col")),
		&vstreamClientMock{responses: []*vtgatepb.VStreamResponse{
			soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(25)),
			soEvents(soVGTID(26)),
		}},
	)
	assert.Error(t, r.err)
	assert.True(t, IsVStreamSchemaIncompatibilityError(r.err), r.err)
	assert.Equal(t, []string{soFull, soReduced}, r.filters)
}

// The same column missing again after the cut-over (vttablet still decodes
// with the schema from before it) is not stepped over twice.
func TestRead_TrackedStepOverRefusesSameColumnTwice(t *testing.T) {
	r := soRead(
		t, soCtx(20), 25, soAll,
		soErrStream(stepOverMissingColumn("added_col")),
		soReducedToDDL(15),
		soErrStream(stepOverMissingColumn("added_col")),
	)
	assert.Error(t, r.err)
	assert.True(t, IsVStreamSchemaIncompatibilityError(r.err), r.err)
	assert.Equal(t, []string{soFull, soReduced, soFull}, r.filters)
	// The rows before the cut-over were synced and the cut-over checkpointed.
	assert.Contains(t, r.checkpoints, sp(15))
}

// Cut-overs are counted, not columns: one cut-over adding two columns is one
// step-over; a second cut-over past maxTrackedStepOvers is refused.
func TestRead_TrackedStepOverCountsCutOvers(t *testing.T) {
	cols := []string{"id", "name", "a", "b"}
	ctx := WithTrackedStepOver(context.Background(), TrackedStepOver{Shard: "-", Cursor: sp(10), VerifiedTo: sp(20), Columns: []string{"a", "b"}})

	t.Run("two columns in one cut-over", func(t *testing.T) {
		defer func(prev int) { maxTrackedStepOvers = prev }(maxTrackedStepOvers)
		maxTrackedStepOvers = 1
		r := soRead(
			t, ctx, 25, cols,
			soErrStream(stepOverMissingColumn("a")),
			soErrStream(stepOverMissingColumn("b")),
			soReducedToDDL(15),
			soFullToStop(25),
		)
		assert.NoError(t, r.err)
		assert.Equal(t, []string{
			"SELECT `id`,`name`,`a`,`b` FROM `customers`",
			"SELECT `id`,`name`,`b` FROM `customers`",
			"SELECT `id`,`name` FROM `customers`",
			"SELECT `id`,`name`,`a`,`b` FROM `customers`",
		}, r.filters)
	})
	t.Run("second cut-over over the bound", func(t *testing.T) {
		defer func(prev int) { maxTrackedStepOvers = prev }(maxTrackedStepOvers)
		maxTrackedStepOvers = 1
		r := soRead(
			t, ctx, 25, cols,
			soErrStream(stepOverMissingColumn("a")),
			soReducedToDDL(15),
			soErrStream(stepOverMissingColumn("b")),
		)
		assert.Error(t, r.err)
		assert.True(t, IsVStreamSchemaIncompatibilityError(r.err), r.err)
		assert.Len(t, r.filters, 3)
	})
	t.Run("second cut-over within the bound", func(t *testing.T) {
		defer func(prev int) { maxTrackedStepOvers = prev }(maxTrackedStepOvers)
		maxTrackedStepOvers = 2
		r := soRead(
			t, ctx, 25, cols,
			soErrStream(stepOverMissingColumn("a")),
			soReducedToDDL(15),
			soErrStream(stepOverMissingColumn("b")),
			&vstreamClientMock{responses: []*vtgatepb.VStreamResponse{soEvents(soVGTID(18), soDDL())}},
			soFullToStop(25),
		)
		assert.NoError(t, r.err)
		assert.Equal(t, []string{sp(10), sp(10), sp(15), sp(15), sp(18)}, r.starts)
	})
}

// Binary logs that expire during the reduced stream: the copy reads every
// column, with no step-over.
func TestRead_TrackedStepOverResetOnBinlogExpiration(t *testing.T) {
	expired := status.Error(codes.Unknown, "Cannot replicate because the source purged required binary logs. Replicate the missing transactions from elsewhere, or provision a new replica from backup.")
	if !IsBinlogsExpirationError(expired) {
		t.Skip("expiration error text not recognised")
	}
	r := soRead(
		t, soCtx(20), 25, soAll,
		soErrStream(stepOverMissingColumn("added_col")),
		soErrStream(expired),
		&vstreamClientMock{responses: []*vtgatepb.VStreamResponse{
			soEvents(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COPY_COMPLETED}),
		}},
	)
	assert.Equal(t, []string{soFull, soReduced, soFull}, r.filters)
	assert.Equal(t, "", r.starts[2])
}

func TestVStreamMissingFilterColumn(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		column string
		ok     bool
	}{
		{name: "vttablet error", err: stepOverMissingColumn("added_col"), column: "added_col", ok: true},
		{name: "quoted column name", err: fmt.Errorf("failed to build table replication plan for table t1: column `sel``ect` not found in table t1"), column: "sel`ect", ok: true},
		{name: "positional fields", err: fmt.Errorf("failed to build table replication plan for table t1: cannot use column names in vstream filter")},
		{name: "unrelated error", err: fmt.Errorf("column x not found in table t1")},
		{name: "nil"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			column, ok := VStreamMissingFilterColumn(tc.err)
			assert.Equal(t, tc.ok, ok)
			assert.Equal(t, tc.column, column)
		})
	}
}

func TestColumnDetailStepOverBlocker(t *testing.T) {
	def := "0"
	for _, tc := range []struct {
		name    string
		detail  ColumnDetail
		blocked bool
	}{
		{name: "nullable, no default", detail: ColumnDetail{Name: "c", Nullable: true}},
		{name: "invisible", detail: ColumnDetail{Name: "c", Nullable: true, Extra: "INVISIBLE"}},
		{name: "not null", detail: ColumnDetail{Name: "c"}, blocked: true},
		{name: "default", detail: ColumnDetail{Name: "c", Nullable: true, Default: &def}, blocked: true},
		{name: "virtual generated", detail: ColumnDetail{Name: "c", Nullable: true, Extra: "VIRTUAL GENERATED"}, blocked: true},
		{name: "stored generated", detail: ColumnDetail{Name: "c", Nullable: true, Extra: "STORED GENERATED"}, blocked: true},
		{name: "auto increment", detail: ColumnDetail{Name: "c", Nullable: true, Extra: "auto_increment"}, blocked: true},
		{name: "primary key", detail: ColumnDetail{Name: "c", Nullable: true, Key: "PRI"}, blocked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.blocked, tc.detail.StepOverBlocker() != "")
		})
	}
}

func TestAddedColumns(t *testing.T) {
	added, only := AddedColumns([]string{"id", "name"}, []string{"id", "c", "NAME", "d"})
	assert.True(t, only)
	assert.Equal(t, []string{"c", "d"}, added)
	_, only = AddedColumns([]string{"id", "name"}, []string{"id", "full_name"})
	assert.False(t, only, "rename")
	_, only = AddedColumns([]string{"id", "name"}, []string{"id"})
	assert.False(t, only, "drop")
}

func TestPositionAtLeastGTIDSets(t *testing.T) {
	ok, err := PositionAtLeast(sp(20), sp(15))
	assert.NoError(t, err)
	assert.True(t, ok)
	ok, err = PositionAtLeast(sp(15), sp(20))
	assert.NoError(t, err)
	assert.False(t, ok)
	_, err = PositionAtLeast("", sp(20))
	assert.Error(t, err)
	_, err = PositionAtLeast("garbage", sp(20))
	assert.Error(t, err)
}

// Thread r4792170343: column names alone can't tell an added column from a
// renamed and re-added one, so the step-over also needs the statement to
// show a plain addition, at the end of the table. An Online DDL cut-over
// only names its migration: the caller checks that one's statement.
func TestStepOverDDLBlocker(t *testing.T) {
	const vrp = "_vt_vrp_6ace8bcef73211ea87e9f875a4d24e90_20200915120410_"
	const hld = "_vt_hld_6ace8bcef73211ea87e9f875a4d24e90_20200915120410_"
	const uuid = "6ace8bce_f732_11ea_87e9_f875a4d24e90"
	cutOver := "RENAME TABLE `t` TO `" + hld + "`, `" + vrp + "` TO `t`, `" + hld + "` TO `" + vrp + "`"
	for name, tc := range map[string]struct {
		ddl   string
		allow bool
		uuid  string
	}{
		"online ddl cut-over":                 {cutOver, true, uuid},
		"plain swap of the migration's table": {"RENAME TABLE `t` TO `" + hld + "`, `" + vrp + "` TO `t`", true, uuid},
		"direct add column":                   {"ALTER TABLE `t` ADD COLUMN `c` INT NULL", true, ""},
		"direct add columns":                  {"alter table t add column c int null, add column d varchar(10) null", true, ""},
		"direct add, instant":                 {"ALTER TABLE t ADD COLUMN c INT NULL, ALGORITHM=INSTANT", true, ""},
		"direct add, algorithm and lock":      {"ALTER TABLE t ADD COLUMN c INT NULL, ALGORITHM=INPLACE, LOCK=NONE", true, ""},
		"direct add after a column":           {"alter table t add column c int null, add column d varchar(10) null after id", false, ""},
		"direct add first":                    {"ALTER TABLE t ADD COLUMN c INT NULL FIRST", false, ""},
		"algorithm only":                      {"ALTER TABLE t ALGORITHM=INSTANT", false, ""},
		"add column and index":                {"ALTER TABLE t ADD COLUMN c INT NULL, ADD INDEX idx_c (c)", false, ""},
		"rename and re-add":                   {"ALTER TABLE t RENAME COLUMN a TO b, ADD COLUMN a INT NULL", false, ""},
		"change column":                       {"ALTER TABLE t CHANGE COLUMN a b INT NULL", false, ""},
		"modify column":                       {"ALTER TABLE t MODIFY COLUMN a BIGINT NULL", false, ""},
		"drop column":                         {"ALTER TABLE t DROP COLUMN a, ADD COLUMN b INT NULL", false, ""},
		"alter of another table":              {"ALTER TABLE u ADD COLUMN c INT NULL", false, ""},
		"several statements":                  {"ALTER TABLE t ADD COLUMN c INT NULL; ALTER TABLE t RENAME COLUMN a TO b", false, ""},
		"unparseable":                         {"ALTER TABLE t ADD COLUMN", false, ""},
		"no statement":                        {"", false, ""},
		"rename table that is not a cut-over": {"RENAME TABLE `t_old` TO `t`", false, ""},
		"pt-osc style swap":                   {"RENAME TABLE `t` TO `_t_old`, `_t_new` TO `t`", false, ""},
		"gh-ost style swap":                   {"RENAME TABLE `t` TO `_t_del`, `_t_gho` TO `t`", false, ""},
		"online ddl table name before v20":    {"RENAME TABLE `t` TO `" + hld + "`, `_6ace8bce_f732_11ea_87e9_f875a4d24e90_20200915120410_vrepl` TO `t`", false, ""},
		"a held table swapped in":             {"RENAME TABLE `t` TO `" + vrp + "`, `" + hld + "` TO `t`", false, ""},
		"cut-over that also names a table":    {"RENAME TABLE `t` TO `other`, `" + vrp + "` TO `t`", false, ""},
		"cut-over of another table":           {"RENAME TABLE `u` TO `" + hld + "`, `" + vrp + "` TO `u`", false, ""},
	} {
		t.Run(name, func(t *testing.T) {
			why, got := StepOverDDLBlocker(tc.ddl, "t")
			if tc.allow {
				assert.Empty(t, why)
			} else {
				assert.NotEmpty(t, why)
			}
			assert.Equal(t, tc.uuid, got)
		})
	}
}

// The cut-over of an Online DDL migration looks the same whatever the
// migration did, so its own statement decides: only columns added at the
// end, by this migration, on this table, completed.
func TestStepOverMigrationBlocker(t *testing.T) {
	const uuid = "6ace8bce_f732_11ea_87e9_f875a4d24e90"
	m := func(mod func(*OnlineDDLMigration)) *OnlineDDLMigration {
		migration := &OnlineDDLMigration{UUID: uuid, Table: "t", Statement: "alter table t add column c int", Status: "complete"}
		if mod != nil {
			mod(migration)
		}
		return migration
	}
	statement := func(sql string) *OnlineDDLMigration {
		return m(func(o *OnlineDDLMigration) { o.Statement = sql })
	}
	for name, tc := range map[string]struct {
		migration *OnlineDDLMigration
		allow     bool
	}{
		"add column":                 {m(nil), true},
		"add columns":                {statement("ALTER TABLE `t` ADD COLUMN `c` int, ADD COLUMN `d` varchar(10)"), true},
		"add column, algorithm":      {statement("alter table t add column c int, algorithm = instant"), true},
		"status in upper case":       {m(func(o *OnlineDDLMigration) { o.Status = "COMPLETE" }), true},
		"no migration":               {nil, false},
		"another migration":          {m(func(o *OnlineDDLMigration) { o.UUID = "00000000_f732_11ea_87e9_f875a4d24e90" }), false},
		"another table":              {m(func(o *OnlineDDLMigration) { o.Table = "u" }), false},
		"running":                    {m(func(o *OnlineDDLMigration) { o.Status = "running" }), false},
		"failed":                     {m(func(o *OnlineDDLMigration) { o.Status = "failed" }), false},
		"no statement":               {statement(""), false},
		"change column and re-add":   {statement("alter table t change column a b int, add column a int"), false},
		"rename column and re-add":   {statement("alter table t rename column a to b, add column a int"), false},
		"add column after":           {statement("alter table t add column c int after a"), false},
		"add column first":           {statement("alter table t add column c int first"), false},
		"add column and index":       {statement("alter table t add column c int, add key idx_c (c)"), false},
		"add index only":             {statement("alter table t add key idx_b (b)"), false},
		"modify column":              {statement("alter table t modify column a bigint"), false},
		"drop column":                {statement("alter table t drop column a"), false},
		"statement of another table": {statement("alter table u add column c int"), false},
		"revert":                     {statement("revert vitess_migration '88e39fc4_f55e_5ad4_a197_d52d4af5c6c0'"), false},
		"create table":               {statement("create table t (id int primary key)"), false},
		"several statements":         {statement("alter table t add column c int; alter table t drop column a"), false},
		"unparseable":                {statement("alter table t add column"), false},
	} {
		t.Run(name, func(t *testing.T) {
			why := StepOverMigrationBlocker(tc.migration, uuid, "t")
			if tc.allow {
				assert.Empty(t, why)
			} else {
				assert.NotEmpty(t, why)
			}
		})
	}
}

// Thread r4792170134: a reduced stream checkpoints nothing, also not at the
// stop position before it ends without the cut-over, and the refused read
// hands back the cursor the reduced stream started from.
func TestRead_TrackedStepOverReducedStreamDoesNotCheckpoint(t *testing.T) {
	r := soRead(
		t, soCtx(30), 25, soAll,
		soErrStream(stepOverMissingColumn("added_col")),
		&vstreamClientMock{responses: []*vtgatepb.VStreamResponse{
			soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(25)),
			soEvents(soVGTID(26)),
		}},
	)
	assert.Error(t, r.err)
	for _, c := range r.checkpoints {
		assert.Equal(t, sp(10), c, "no checkpoint past the reduced stream's start")
	}
	assert.Equal(t, sp(10), r.cursor)
}

// A reduced stream that vtgate ends early stops the read (ErrReadStoppedEarly)
// with the cursor the reduced stream started from, not where it got to.
func TestRead_TrackedStepOverEarlyStopKeepsStartCursor(t *testing.T) {
	// With the reconnect budget used up (stream_reconnect_test.go has the reconnects).
	withoutReconnects(t)
	r := soRead(
		t, soCtx(30), 25, soAll,
		soErrStream(stepOverMissingColumn("added_col")),
		&vstreamClientMock{responses: []*vtgatepb.VStreamResponse{
			soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(12)),
		}},
	)
	assert.ErrorIs(t, r.err, ErrReadStoppedEarly)
	assert.Empty(t, r.checkpoints)
	assert.Equal(t, sp(10), r.cursor)
}

// A reduced stream that times out after some progress goes round Read's loop
// again. If the current position is then the cursor's own (with UseReplica
// it can come from a replica that is behind), Read has "no new rows" while
// still leaving the column out: that is a refused step-over (re-sync Task)
// with the cursor the reduced stream started from, not a finished read.
func TestRead_TrackedStepOverRefusedWhenNoNewRowsInReducedStream(t *testing.T) {
	stops := []int{25, 12}
	stop := func() int {
		next := stops[0]
		if len(stops) > 1 {
			stops = stops[1:]
		}
		return next
	}
	sent := false
	r := soReadStops(
		t, soCtx(30), stop, soAll,
		soErrStream(stepOverMissingColumn("added_col")),
		&vstreamClientMock{recvFn: func() (*vtgatepb.VStreamResponse, error) {
			if !sent {
				sent = true
				return soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(12)), nil
			}
			return nil, status.Error(codes.DeadlineExceeded, "server deadline")
		}},
	)
	assert.Error(t, r.err)
	assert.True(t, IsVStreamSchemaIncompatibilityError(r.err), r.err)
	assert.NotErrorIs(t, r.err, ErrReadStoppedEarly)
	assert.Equal(t, []string{soFull, soReduced}, r.filters)
	assert.Empty(t, r.checkpoints)
	assert.Equal(t, sp(10), r.cursor)
}

// Thread r4792170514: only @1, @2, ... in order are vttablet's positional
// names; a real column named like `@id` is not.
func TestVStreamFieldsArePositional(t *testing.T) {
	assert.True(t, vstreamFieldsArePositional(sqltypes.MakeTestFields("@1|@2", "int64|int64")))
	assert.False(t, vstreamFieldsArePositional(sqltypes.MakeTestFields("@id|@name", "int64|varchar")))
	assert.False(t, vstreamFieldsArePositional(sqltypes.MakeTestFields("@2|@1", "int64|int64")))
	assert.False(t, vstreamFieldsArePositional(nil))
}

// Vitess's schema.IsOnlineDDLUUID takes [0-f], which is every character from
// "0" to "f": punctuation and upper-case letters too. The UUID goes into a
// query, so only the form SHOW VITESS_MIGRATIONS prints is taken.
func TestIsOnlineDDLMigrationUUID(t *testing.T) {
	for uuid, want := range map[string]bool{
		"6ace8bce_f732_11ea_87e9_f875a4d24e90":  true,
		"00000000_0000_0000_0000_000000000000":  true,
		"6ACE8BCE_F732_11EA_87E9_F875A4D24E90":  false,
		"6ace8bce-f732-11ea-87e9-f875a4d24e90":  false,
		"6ace8bcef73211ea87e9f875a4d24e90":      false,
		"6ace8bce_f732_11ea_87e9_f875a4d24e9":   false,
		"6ace8bce_f732_11ea_87e9_f875a4d24e900": false,
		"6ace8bc\\_f732_11ea_87e9_f875a4d24e90": false,
		"6ace8bc;_f732_11ea_87e9_f875a4d24e90":  false,
		"6ace8bc`_f732_11ea_87e9_f875a4d24e90":  false,
		"6ace8bc=_f732_11ea_87e9_f875a4d24e90":  false,
		"6ace8bc'_f732_11ea_87e9_f875a4d24e90":  false,
		"6ace8bcg_f732_11ea_87e9_f875a4d24e90":  false,
		"":                                      false,
	} {
		assert.Equal(t, want, IsOnlineDDLMigrationUUID(uuid), uuid)
	}
}

// A cut-over whose swapped-in table name has such a character where the UUID
// is expected is not taken for an Online DDL cut-over.
func TestStepOverDDLBlockerRefusesAnOddUUID(t *testing.T) {
	ddl := "RENAME TABLE `t` TO `_vt_hld_6ace8bcef73211ea87e9f875a4d24e90_20200915120410_`, `_vt_vrp_6ACE8BCEf73211ea87e9f875a4d24e90_20200915120410_` TO `t`"
	why, uuid := StepOverDDLBlocker(ddl, "t")
	assert.NotEmpty(t, why)
	assert.Empty(t, uuid)
}

func TestStepOverMigrationPending(t *testing.T) {
	const uuid = "6ace8bce_f732_11ea_87e9_f875a4d24e90"
	m := func(status string) *OnlineDDLMigration {
		return &OnlineDDLMigration{UUID: uuid, Table: "t", Statement: "alter table t add column c int", Status: status}
	}
	for _, status := range []string{"requested", "queued", "ready", "running", "RUNNING"} {
		assert.True(t, StepOverMigrationPending(m(status), uuid, "t"), status)
	}
	for _, status := range []string{"complete", "failed", "cancelled", ""} {
		assert.False(t, StepOverMigrationPending(m(status), uuid, "t"), status)
	}
	assert.False(t, StepOverMigrationPending(nil, uuid, "t"))
	assert.False(t, StepOverMigrationPending(m("running"), "00000000_f732_11ea_87e9_f875a4d24e90", "t"), "another migration")
	assert.False(t, StepOverMigrationPending(m("running"), uuid, "u"), "another table")
}

// SHOW VITESS_MIGRATIONS LIKE can return more than the migration asked for:
// only its row on the shard counts, and two such rows are an error.
func TestPickShardMigration(t *testing.T) {
	const uuid = "6ace8bce_f732_11ea_87e9_f875a4d24e90"
	row := func(shard, uuid, table string) shardMigrationRow {
		return shardMigrationRow{shard: shard, migration: OnlineDDLMigration{UUID: uuid, Table: table, Status: "complete"}}
	}
	t.Run("the row of the migration on the shard", func(t *testing.T) {
		got, err := pickShardMigration([]shardMigrationRow{
			row("80-", uuid, "other_shard"),
			row("-80", "6ace8bceXf732_11ea_87e9_f875a4d24e90", "wildcard_match"),
			row("-80", uuid, "t"),
		}, "-80", uuid)
		assert.NoError(t, err)
		if assert.NotNil(t, got) {
			assert.Equal(t, "t", got.Table)
		}
	})
	t.Run("only another shard's row", func(t *testing.T) {
		got, err := pickShardMigration([]shardMigrationRow{row("80-", uuid, "t")}, "-80", uuid)
		assert.NoError(t, err)
		assert.Nil(t, got)
	})
	t.Run("no rows", func(t *testing.T) {
		got, err := pickShardMigration(nil, "-80", uuid)
		assert.NoError(t, err)
		assert.Nil(t, got)
	})
	t.Run("two rows for the migration on the shard", func(t *testing.T) {
		got, err := pickShardMigration([]shardMigrationRow{row("-80", uuid, "t"), row("-80", uuid, "t")}, "-80", uuid)
		assert.ErrorIs(t, err, ErrAmbiguousShardMigration)
		assert.Nil(t, got)
	})
}

// A shard that had not cut over when the sync handler read its order: the
// selected new column is left out of its filter. The streams below are that
// shard's: an old-layout write, a DDL on the table at position 12, and what
// follows it.
func soLeftOutCtx() context.Context {
	return WithShardColumnOrder(context.Background(), ShardColumnOrder{Shard: "-", Columns: []string{"id", "name"}})
}

func soStreamWithDDLAt12(after ...*vtgatepb.VStreamResponse) *vstreamClientMock {
	return &vstreamClientMock{responses: append([]*vtgatepb.VStreamResponse{
		soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(11)),
		soEvents(soVGTID(12), soDDL()),
	}, after...)}
}

// The shard cuts over while it is read. The rows after the cut-over would go
// out without the new column, and the next sync would start past the
// cut-over with nothing to check: the read stops in front of the DDL, with
// the cursor before it, so the next sync checks the schema change.
func TestRead_StopsInFrontOfACutOverThatAddsALeftOutColumn(t *testing.T) {
	asked := 0
	r := soReadOrder(
		t, soLeftOutCtx(), func() int { return 20 }, soAll,
		func() ([]string, error) { asked++; return soAll, nil },
		// Must not be read: a write after the cut-over.
		soStreamWithDDLAt12(soEvents(soFields(soNewFields), soRows(soNewFields, soNewRow), soVGTID(20))),
	)
	assert.ErrorIs(t, r.err, ErrReadStoppedEarly)
	assert.Equal(t, []string{soReduced}, r.filters)
	assert.Equal(t, 1, asked)
	assert.Len(t, r.rows, 1, "only the write before the cut-over")
	assert.Equal(t, sp(11), r.cursor, "the cursor in front of the DDL")
	if assert.NotEmpty(t, r.checkpoints) {
		assert.Equal(t, sp(11), r.checkpoints[len(r.checkpoints)-1], "the last checkpoint is in front of the DDL")
	}
}

// The shard's order can't be read at the DDL: the read stops as well, it
// cannot tell that the DDL did not add the column.
func TestRead_StopsInFrontOfADDLWhenTheOrderCannotBeRead(t *testing.T) {
	r := soReadOrder(
		t, soLeftOutCtx(), func() int { return 20 }, soAll,
		func() ([]string, error) { return nil, errors.New("shard target not available") },
		soStreamWithDDLAt12(soEvents(soFields(soNewFields), soRows(soNewFields, soNewRow), soVGTID(20))),
	)
	assert.ErrorIs(t, r.err, ErrReadStoppedEarly)
	assert.Len(t, r.rows, 1)
	assert.Equal(t, sp(11), r.cursor)
}

// Another schema change on the table (an index, say) while the shard still
// lacks the column: nothing is lost, the read goes on. Stopping here would
// stop every later sync in front of the same DDL.
func TestRead_ADDLThatDoesNotAddTheLeftOutColumnIsReadThrough(t *testing.T) {
	asked := 0
	r := soReadOrder(
		t, soLeftOutCtx(), func() int { return 20 }, soAll,
		func() ([]string, error) { asked++; return []string{"id", "name"}, nil },
		soStreamWithDDLAt12(
			soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(20)),
			soEvents(soVGTID(21)),
		),
	)
	assert.NoError(t, r.err)
	assert.Equal(t, 1, asked)
	assert.Len(t, r.rows, 2)
	assert.NotEqual(t, sp(11), r.cursor)
}

// No selected column is left out: a DDL on the table is read through as
// before, and the shard's order is not asked for.
func TestRead_ADDLIsReadThroughWhenNoColumnIsLeftOut(t *testing.T) {
	asked := 0
	ctx := WithShardColumnOrder(context.Background(), ShardColumnOrder{Shard: "-", Columns: []string{"id", "name"}})
	r := soReadOrder(
		t, ctx, func() int { return 20 }, []string{"id", "name"},
		func() ([]string, error) { asked++; return soAll, nil },
		soStreamWithDDLAt12(
			soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(20)),
			soEvents(soVGTID(21)),
		),
	)
	assert.NoError(t, r.err)
	assert.Zero(t, asked)
	assert.Len(t, r.rows, 2)
}

// A DDL that reaches a copy: the read does not stop there. A copy cursor also
// carries the last primary key, and a copy reads the table as it is now, so
// the shard's order is not asked for and the copy runs to its end. That holds
// when the cursor on either side of the DDL's VGTID is a copy cursor.
func TestRead_ADDLDuringACopyIsReadThroughWithAColumnLeftOut(t *testing.T) {
	copyCursor := func(n int) *psdbconnect.TableCursor {
		tc := spCursor(n)
		tc.LastKnownPk = testLastKnownPK("42")
		return tc
	}
	copyVGTID := func(n int) *binlogdatapb.VEvent { return vstreamVGtidEventFromCursor("customers", copyCursor(n)) }
	for _, c := range []struct {
		name          string
		start         *psdbconnect.TableCursor
		before, atDDL *binlogdatapb.VEvent
	}{
		{"in the middle of the copy", copyCursor(10), copyVGTID(11), copyVGTID(12)},
		{"the DDL's VGTID is the first without a primary key", copyCursor(10), copyVGTID(11), soVGTID(12)},
		{"the DDL's VGTID is the first with a primary key", spCursor(10), soVGTID(11), copyVGTID(12)},
	} {
		t.Run(c.name, func(t *testing.T) {
			asked := 0
			r := soReadFrom(
				t, soLeftOutCtx(), c.start, func() int { return 20 }, soAll,
				func() ([]string, error) { asked++; return soAll, nil },
				&vstreamClientMock{responses: []*vtgatepb.VStreamResponse{
					soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), c.before),
					soEvents(c.atDDL, soDDL()),
					soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(20)),
					soEvents(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COPY_COMPLETED}),
				}},
			)
			assert.NoError(t, r.err)
			assert.Zero(t, asked, "the shard's order is not read during a copy")
			assert.Len(t, r.rows, 2, "the rows on both sides of the DDL")
			assert.Equal(t, sp(20), r.cursor)
		})
	}
}

// A reduced stream (tracked step-over of added_col) while another selected
// column is left out as well: its DDL is the step-over's, which restarts with
// the full filter from the DDL's position. It is not also a stop in front of
// the DDL, whose checkpoint would be a position inside the reduced stream.
func TestRead_ADDLInAReducedStreamIsTheStepOversWithAColumnLeftOut(t *testing.T) {
	columns := []string{"id", "name", "added_col", "other_col"}
	ctx := WithShardColumnOrder(soCtx(30), ShardColumnOrder{Shard: "-", Columns: soAll})
	asked := 0
	r := soReadOrder(
		t, ctx, func() int { return 20 }, columns,
		func() ([]string, error) { asked++; return columns, nil },
		soErrStream(stepOverMissingColumn("added_col")),
		soReducedToDDL(12),
		soFullToStop(20),
	)
	assert.NoError(t, r.err)
	assert.Equal(t, []string{soFull, soReduced, soFull}, r.filters)
	assert.Equal(t, []string{sp(10), sp(10), sp(12)}, r.starts, "the full stream restarts at the DDL")
	assert.Zero(t, asked, "the shard's order is not read in a reduced stream")
	assert.NotContains(t, r.checkpoints, sp(11), "no checkpoint inside the reduced stream")
	assert.Len(t, r.rows, 2)
}

// Access denied is the connection's user, not a passing error.
func TestIsAccessDenied(t *testing.T) {
	for _, n := range []uint16{1044, 1045, 1142, 1227} {
		assert.True(t, isAccessDenied(errors.Wrap(&mysql.MySQLError{Number: n, Message: "denied"}, "query")), n)
	}
	assert.False(t, isAccessDenied(&mysql.MySQLError{Number: 1105, Message: "online DDL is disabled"}))
	assert.False(t, isAccessDenied(errors.New("access denied")))
	assert.False(t, isAccessDenied(context.DeadlineExceeded))
}

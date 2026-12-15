//go:build integration

package handlers

// End-to-end schema change matrix.
//
// For every case the test creates a table, syncs it together with a shared
// bystander table, writes rows, applies the case's schema change as Vitess
// Online DDL, writes more rows and resumes from the saved state with every
// live column selected (as Fivetran does when it auto-includes new columns).
// It then checks the outcome: the table synced with every value under the
// right column name, or the expected re-sync Task was raised with the table's
// cursor left where it was. The bystander table must sync in every case.
//
// It only runs with E2E=1 (make test-e2e). Connection: PS_INTEGRATION_CONFIG
// or DATABASE_* (see doc/integration-tests.md). With E2E_PS_* set (below) and
// no connection given, the test creates a branch password with pscale for the
// run and deletes it afterwards, so pscale's own authentication is all it
// needs (in CI: a service token from the PlanetScale OIDC trust).
//
//	E2E_KEYSPACE   keyspace to run in (default: DATABASE_NAME)
//	E2E_TRACKER    on: the keyspace has the vttablet parameter
//	               track_schema_versions on (default: off)
//	E2E_CASES      comma-separated case names (default: all)
//
// Schema changes:
//   - E2E_PS_ORG, E2E_PS_DATABASE and E2E_PS_BRANCH set: every schema change
//     (create, alter, drop and the VSchema entries) goes through a deploy
//     request from a short-lived dev branch into that branch, using the pscale
//     CLI (logged in, or PLANETSCALE_SERVICE_TOKEN_ID and
//     PLANETSCALE_SERVICE_TOKEN). For branches with safe migrations on.
//   - otherwise: direct DDL on the connection, each ALTER with
//     ddl_strategy 'vitess' (needs a branch without safe migrations).
//
// Every value is derived from its column name and the row's number (a=1000+n,
// b=2000+n, ...), so a value that arrives under the wrong column name is
// detected.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	fivetransdk "github.com/planetscale/fivetran-source/fivetran_sdk.v2"
	"github.com/planetscale/fivetran-source/lib"
	"google.golang.org/protobuf/proto"
)

type e2eOutcome int

const (
	// e2eSynced: the table syncs, with every value under the right name.
	e2eSynced e2eOutcome = iota
	// e2eTrackerTask: the Task that asks to enable track_schema_versions.
	e2eTrackerTask
	// e2eResyncTask: the plain re-sync Task.
	e2eResyncTask
)

func (o e2eOutcome) String() string {
	return [...]string{"synced", "enable-tracking Task", "re-sync Task"}[o]
}

// e2eTrackerTaskMarker is in the Task raised for a column change on a
// keyspace that does not track schema versions.
const e2eTrackerTaskMarker = "enable the VTTablet parameter track_schema_versions"

const e2eVindexName = "fs_e2e_hash"

type e2eStep struct {
	// ddl is one ALTER, applied as one Online DDL; %s is the table name.
	ddl string
	// after is the table's column order once the ALTER has cut over.
	after []string
}

type e2eCase struct {
	name  string
	steps []e2eStep
	// newColumns must have a value in rows inserted after the last cut-over;
	// goneColumns must not be in them.
	newColumns, goneColumns []string
	// trackerOff and trackerOn are the expected outcomes without and with
	// track_schema_versions on the keyspace.
	trackerOff, trackerOn e2eOutcome
	// directOnly cases need direct Online DDL (no deploy requests, so a
	// branch with safe migrations off); they are left out otherwise.
	directOnly bool
}

var e2eBaseColumns = []string{"id", "label", "a", "b", "c"}

const e2eCreateTable = "create table %s (id bigint not null, label varchar(50) not null, a int not null, b int not null, c int not null, primary key (id), key idx_c (c))"

// e2eColumnBase gives every value column its own range.
var e2eColumnBase = map[string]int{
	"a": 1000, "b": 2000, "c": 3000,
	"newcol": 9000, "newcol1": 9100, "newcol2": 9200, "nn_col": 9300,
	"c_renamed": 9400,
}

var e2eCases = []e2eCase{
	{
		name:       "add_end",
		steps:      []e2eStep{{"alter table %s add column newcol int null", []string{"id", "label", "a", "b", "c", "newcol"}}},
		newColumns: []string{"newcol"},
		trackerOff: e2eTrackerTask, trackerOn: e2eSynced,
	},
	{
		// The existing rows get the default without row events, so the new
		// column is never stepped over.
		name:       "add_not_null_default",
		steps:      []e2eStep{{"alter table %s add column nn_col int not null default 7", []string{"id", "label", "a", "b", "c", "nn_col"}}},
		newColumns: []string{"nn_col"},
		trackerOff: e2eTrackerTask, trackerOn: e2eResyncTask,
	},
	{
		// A new column is only stepped over at the end of the table: here
		// vttablet's error for the selected new column gives the re-sync Task.
		name:       "add_after",
		steps:      []e2eStep{{"alter table %s add column newcol int null after a", []string{"id", "label", "a", "newcol", "b", "c"}}},
		newColumns: []string{"newcol"},
		trackerOff: e2eTrackerTask, trackerOn: e2eResyncTask,
	},
	{
		name:       "add_first",
		steps:      []e2eStep{{"alter table %s add column newcol int null first", []string{"newcol", "id", "label", "a", "b", "c"}}},
		newColumns: []string{"newcol"},
		trackerOff: e2eTrackerTask, trackerOn: e2eResyncTask,
	},
	{
		// A rename plus a new column under the old name, in one ALTER run as
		// Online DDL outside a deploy request (a deploy request can't express
		// it): the old values of c move to c_renamed. The renamed column ends
		// up last and the cut-over looks like any other, so by names and
		// positions it is a column added at the end: only the migration's
		// statement shows the rename, and has to refuse the step-over.
		name:       "rename_readd",
		directOnly: true,
		steps:      []e2eStep{{"alter table %s change column c c_renamed int null, add column c int null after b", []string{"id", "label", "a", "b", "c", "c_renamed"}}},
		newColumns: []string{"c_renamed"},
		trackerOff: e2eTrackerTask, trackerOn: e2eResyncTask,
	},
	{
		// Same types on both sides of the move: without a check the old
		// rows arrive with b and c swapped and no error.
		name:       "reorder",
		steps:      []e2eStep{{"alter table %s modify column c int not null after a", []string{"id", "label", "a", "c", "b"}}},
		trackerOff: e2eTrackerTask, trackerOn: e2eSynced,
	},
	{
		// Without the tracker vttablet rejects the schema history scan's
		// stream on a row event from before the drop, before it reaches the
		// DDL; the scan counts that as untracked.
		name:        "drop",
		steps:       []e2eStep{{"alter table %s drop column c", []string{"id", "label", "a", "b"}}},
		goneColumns: []string{"c"},
		trackerOff:  e2eTrackerTask, trackerOn: e2eSynced,
	},
	{
		// The column order does not change; vttablet refuses the stream.
		name:       "type_incompatible",
		steps:      []e2eStep{{"alter table %s modify column a varchar(50) not null", e2eBaseColumns}},
		trackerOff: e2eResyncTask, trackerOn: e2eSynced,
	},
	{
		name:  "widen_int",
		steps: []e2eStep{{"alter table %s modify column a bigint not null", e2eBaseColumns}},
	},
	{
		name:  "widen_varchar",
		steps: []e2eStep{{"alter table %s modify column label varchar(255) not null", e2eBaseColumns}},
	},
	{
		name:  "index_add",
		steps: []e2eStep{{"alter table %s add index idx_b (b)", e2eBaseColumns}},
	},
	{
		name:  "index_drop",
		steps: []e2eStep{{"alter table %s drop index idx_c", e2eBaseColumns}},
	},
	{
		// Two schema changes between two syncs: a new column is only stepped
		// over when it is the only schema change on the table in the range.
		name: "two_ddls",
		steps: []e2eStep{
			{"alter table %s add column newcol1 int null", []string{"id", "label", "a", "b", "c", "newcol1"}},
			{"alter table %s add column newcol2 varchar(50) null", []string{"id", "label", "a", "b", "c", "newcol1", "newcol2"}},
		},
		newColumns: []string{"newcol1", "newcol2"},
		trackerOff: e2eTrackerTask, trackerOn: e2eResyncTask,
	},
}

func TestE2ESchemaChanges(t *testing.T) {
	if os.Getenv("E2E") == "" {
		t.Skip("set E2E=1 (make test-e2e) to run the end-to-end schema change matrix")
	}
	deploys := e2eDeployTarget(t)
	psc := e2eSource(t, deploys)
	if keyspace := os.Getenv("E2E_KEYSPACE"); keyspace != "" {
		psc.Database = keyspace
	}
	trackerOn := e2eTrackerOn(t)
	cases := e2eSelectedCases(t)
	if deploys != nil {
		cases = slices.DeleteFunc(cases, func(c e2eCase) bool {
			if c.directOnly {
				t.Logf("case %s needs direct Online DDL; left out with deploy requests", c.name)
			}
			return c.directOnly
		})
	}
	ctx := context.Background()

	mysqlClient, err := lib.NewMySQL(&psc)
	if err != nil {
		t.Fatalf("create mysql client: %v", err)
	}
	shards, err := mysqlClient.GetVitessShards(ctx, psc)
	mysqlClient.Close()
	if err != nil || len(shards) == 0 {
		t.Fatalf("get shards for %s: %v (shards %v)", psc.Database, err, shards)
	}
	t.Logf("keyspace %s, shards %v, track_schema_versions expected %v, %d case(s)", psc.Database, shards, trackerOn, len(cases))

	db := openIntegrationSQL(t, psc)
	t.Cleanup(func() { _ = db.Close() })

	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	e := &e2eRun{
		psc: psc, db: db, shards: shards, trackerOn: trackerOn,
		other: "fs_e2e_other_" + run,
	}
	e.changer = &e2eSchemaChanger{db: db, keyspace: psc.Database, shards: shards, deploys: deploys}

	tables := []string{e.other}
	for _, c := range cases {
		tables = append(tables, e2eCaseTable(c, run))
	}
	t.Cleanup(func() { e.changer.dropTables(t, tables) })
	e.changer.createTables(t, tables)
	for _, table := range tables {
		e.waitColumns(t, table, e2eBaseColumns)
	}

	if !trackerOn {
		// Without the tracker no VERSION event ever follows a schema change.
		// Shorten the grace it gets (2m) and the wait for it at the current
		// position (30s), so a resume can tell at once that the change was
		// not recorded.
		t.Cleanup(lib.SetSchemaHistoryTimings(5*time.Second, 20*time.Second))
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { e.runCase(t, c, e2eCaseTable(c, run)) })
	}
}

type e2eRun struct {
	psc       lib.PlanetScaleSource
	db        *sql.DB
	shards    []string
	trackerOn bool
	changer   *e2eSchemaChanger
	// other is the bystander table, shared by all cases.
	other string
	// n numbers every row written in this run, in both tables.
	n int
}

func e2eCaseTable(c e2eCase, run string) string { return "fs_e2e_" + c.name + "_" + run }

func e2eTrackerOn(t *testing.T) bool {
	t.Helper()
	switch strings.ToLower(strings.TrimSpace(os.Getenv("E2E_TRACKER"))) {
	case "", "off", "0", "false":
		return false
	case "on", "1", "true":
		return true
	}
	t.Fatalf("E2E_TRACKER must be on or off, got %q", os.Getenv("E2E_TRACKER"))
	return false
}

func e2eSelectedCases(t *testing.T) []e2eCase {
	t.Helper()
	list := strings.TrimSpace(os.Getenv("E2E_CASES"))
	if list == "" {
		return e2eCases
	}
	var selected []e2eCase
	for _, name := range strings.Split(list, ",") {
		name = strings.TrimSpace(name)
		i := slices.IndexFunc(e2eCases, func(c e2eCase) bool { return c.name == name })
		if i < 0 {
			t.Fatalf("E2E_CASES: unknown case %q", name)
		}
		selected = append(selected, e2eCases[i])
	}
	return selected
}

func (e *e2eRun) runCase(t *testing.T, c e2eCase, table string) {
	ctx := context.Background()
	want := c.trackerOff
	if e.trackerOn {
		want = c.trackerOn
	}
	columns := e2eBaseColumns

	first, second := e.insert(t, table, columns, "init"), e.insert(t, table, columns, "init")
	e.insert(t, e.other, e2eBaseColumns, "init")

	initial, state, err := e2eSync(t, ctx, e.psc, []e2eTable{{table, columns}, {e.other, e2eBaseColumns}}, nil)
	if err != nil {
		t.Fatalf("initial sync: %v", err)
	}
	if tasks := initial.tasks(); len(tasks) != 0 {
		t.Fatalf("initial sync raised a Task: %q", tasks)
	}

	// Everything from here on is behind the saved cursor.
	var wantLabels, wantOther, postInserts []string
	wantLabels = append(wantLabels, e.insert(t, table, columns, "pre").label, e.insert(t, table, columns, "pre").label)
	wantLabels = append(wantLabels, e.relabel(t, table, first, "pre"))
	// Every shard needs a change from before the schema change. A shard
	// without one has nothing older than the change to decode: it reads
	// through, while the table still gets its Task from another shard.
	for extra := 0; !e.everyShardHasLabel(t, table, "pre-%"); extra++ {
		if extra == 32 {
			t.Fatalf("no row on every shard of %s after %d more inserts", table, extra)
		}
		wantLabels = append(wantLabels, e.insert(t, table, columns, "pre").label)
	}
	wantOther = append(wantOther, e.insert(t, e.other, e2eBaseColumns, "pre").label)

	for i, step := range c.steps {
		e.changer.alter(t, fmt.Sprintf("%s-%d", c.name, i+1), fmt.Sprintf(step.ddl, quoteIdent(table)))
		e.waitColumns(t, table, step.after)
		columns = step.after
		if i < len(c.steps)-1 {
			wantLabels = append(wantLabels, e.insert(t, table, columns, "mid").label)
		}
	}

	for range 2 {
		label := e.insert(t, table, columns, "post").label
		wantLabels, postInserts = append(wantLabels, label), append(postInserts, label)
	}
	wantLabels = append(wantLabels, e.relabel(t, table, second, "post"))
	wantOther = append(wantOther, e.insert(t, e.other, e2eBaseColumns, "post").label)

	before := integrationStateTableCursors(t, state, e.psc.Database, table)
	tables := []e2eTable{{table, columns}, {e.other, e2eBaseColumns}}
	resume, state, err := e2eSync(t, ctx, e.psc, tables, state)
	if err != nil {
		t.Fatalf("resume failed without a Task (want %s): %v", want, err)
	}

	records := resume.recordsForTable(table)
	if mislabelled := e2eMislabelled(records); len(mislabelled) > 0 {
		t.Errorf("values arrived under the wrong column name: %s", strings.Join(mislabelled, " "))
	}
	if missing := e2eMissingLabels(resume.recordsForTable(e.other), wantOther); len(missing) > 0 {
		t.Errorf("the bystander table %s was blocked: rows %v did not arrive", e.other, missing)
	}

	tasks := resume.tasks()
	if len(tasks) > 0 {
		if want == e2eSynced {
			t.Fatalf("want the table to sync, got Task(s) %q", tasks)
		}
		if len(tasks) != 1 {
			t.Fatalf("want exactly one Task, got %d: %q", len(tasks), tasks)
		}
		for _, part := range []string{"Re-sync required", table, "Resync all data"} {
			if !strings.Contains(tasks[0], part) {
				t.Errorf("the Task does not contain %q: %q", part, tasks[0])
			}
		}
		tracker := strings.Contains(tasks[0], e2eTrackerTaskMarker)
		if (want == e2eTrackerTask && !tracker) || (want == e2eResyncTask && tracker) {
			t.Errorf("want the %s, got %q", want, tasks[0])
		}
		if len(records) != 0 {
			t.Errorf("want no rows for the table next to its Task, got %d", len(records))
		}
		after := integrationStateTableCursors(t, state, e.psc.Database, table)
		for shard, cursor := range before {
			if !proto.Equal(cursor, after[shard]) {
				t.Errorf("the cursor of shard %s moved although the table got a Task: before %v, after %v", shard, cursor, after[shard])
			}
		}
		return
	}

	if want != e2eSynced {
		t.Fatalf("want %s, but the table synced %d row(s) without a Task", want, len(records))
	}
	if missing := e2eMissingLabels(records, wantLabels); len(missing) > 0 {
		t.Errorf("rows %v did not arrive", missing)
	}
	for _, record := range records {
		label, _ := integrationValue(record.Data["label"]).(string)
		if !slices.Contains(postInserts, label) {
			continue
		}
		for _, column := range c.newColumns {
			if value, ok := record.Data[column]; !ok || integrationValue(value) == nil {
				t.Errorf("row %s, inserted after the cut-over, has no value for new column %s", label, column)
			}
		}
		for _, column := range c.goneColumns {
			if _, ok := record.Data[column]; ok {
				t.Errorf("row %s, inserted after the cut-over, still has dropped column %s", label, column)
			}
		}
	}

	// The cursor is past the schema change and the new column order is saved:
	// the next sync has nothing to do for the table.
	idle, _, err := e2eSync(t, ctx, e.psc, tables, state)
	if err != nil {
		t.Fatalf("sync after the resume: %v", err)
	}
	if tasks := idle.tasks(); len(tasks) != 0 {
		t.Errorf("sync after the resume raised Task(s) %q", tasks)
	}
	if n := idle.recordCountForTable(table); n != 0 {
		t.Errorf("sync after the resume sent %d row(s) for the table again", n)
	}
}

type e2eRow struct {
	id    int
	label string
}

// insert writes one row with a value for every column in columns.
func (e *e2eRun) insert(t *testing.T, table string, columns []string, phase string) e2eRow {
	t.Helper()
	e.n++
	row := e2eRow{id: e.n, label: fmt.Sprintf("%s-%d", phase, e.n)}
	values := make([]string, len(columns))
	quoted := make([]string, len(columns))
	for i, column := range columns {
		quoted[i] = quoteIdent(column)
		switch column {
		case "id":
			values[i] = strconv.Itoa(row.id)
		case "label":
			values[i] = "'" + row.label + "'"
		default:
			values[i] = strconv.Itoa(e2eColumnBase[column] + row.id)
		}
	}
	e2eExecRetry(t, e.db, fmt.Sprintf("insert into %s (%s) values (%s)", quoteIdent(table), strings.Join(quoted, ", "), strings.Join(values, ", ")))
	return row
}

// relabel updates the row's label, keeping its number, and returns the label.
func (e *e2eRun) relabel(t *testing.T, table string, row e2eRow, phase string) string {
	t.Helper()
	label := fmt.Sprintf("%s-%d", phase, row.id)
	e2eExecRetry(t, e.db, fmt.Sprintf("update %s set label = '%s' where id = %d", quoteIdent(table), label, row.id))
	return label
}

// waitColumns waits until every shard has want as the table's column order.
// everyShardHasLabel reports whether every shard holds a row of the table
// whose label matches the pattern. An unsharded keyspace has one shard, so
// any row written there counts.
func (e *e2eRun) everyShardHasLabel(t *testing.T, table, pattern string) bool {
	t.Helper()
	if len(e.shards) < 2 {
		return true
	}
	ctx := context.Background()
	conn, err := e.db.Conn(ctx)
	if err != nil {
		t.Fatalf("shard connection: %v", err)
	}
	// The connection is left on a shard, so it must not go back to the pool.
	defer conn.Raw(func(any) error { return driver.ErrBadConn })
	for _, shard := range e.shards {
		if _, err := conn.ExecContext(ctx, "use "+quoteIdent(e.psc.Database+":"+shard)); err != nil {
			t.Fatalf("use shard %s: %v", shard, err)
		}
		var rows int
		query := fmt.Sprintf("select count(*) from %s where label like '%s'", quoteIdent(table), pattern)
		if err := conn.QueryRowContext(ctx, query).Scan(&rows); err != nil {
			t.Fatalf("count rows on shard %s: %v", shard, err)
		}
		if rows == 0 {
			return false
		}
	}
	return true
}

func (e *e2eRun) waitColumns(t *testing.T, table string, want []string) {
	t.Helper()
	ctx := context.Background()
	mysqlClient, err := lib.NewMySQL(&e.psc)
	if err != nil {
		t.Fatalf("create mysql client: %v", err)
	}
	defer mysqlClient.Close()
	tabletType := psdbconnect.TabletType_primary
	if e.psc.UseReplica {
		tabletType = psdbconnect.TabletType_replica
	}
	equal := func(got []string) bool {
		return slices.EqualFunc(got, want, strings.EqualFold)
	}
	for _, shard := range e.shards {
		deadline := time.Now().Add(3 * time.Minute)
		for {
			var got []string
			var err error
			if len(e.shards) > 1 {
				got, err = mysqlClient.GetShardTableColumnOrder(ctx, e.psc.Database, shard, table, tabletType)
			} else {
				got, err = e2eColumnOrder(ctx, e.db, e.psc.Database, table)
			}
			if err == nil && equal(got) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("table %s shard %s: columns %v (err %v), want %v", table, shard, got, err, want)
			}
			time.Sleep(2 * time.Second)
		}
	}
}

func e2eColumnOrder(ctx context.Context, db *sql.DB, keyspace, table string) ([]string, error) {
	rows, err := db.QueryContext(ctx, "select column_name from information_schema.columns where table_schema = ? and table_name = ? order by ordinal_position", keyspace, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var columns []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return nil, err
		}
		columns = append(columns, column)
	}
	return columns, rows.Err()
}

// e2eExecRetry retries for a minute, for a vtgate that has not picked up a
// new table, column or VSchema entry yet.
func e2eExecRetry(t *testing.T, db *sql.DB, stmt string) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		_, err := db.ExecContext(context.Background(), stmt)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("exec query %q: %v", stmt, err)
		}
		time.Sleep(2 * time.Second)
	}
}

var e2eLabelPattern = regexp.MustCompile(`^(?:init|pre|mid|post)-(\d+)$`)

// e2eMislabelled lists the values that are not the ones written for their
// column name and row number.
func e2eMislabelled(records []*fivetransdk.Record) []string {
	var mislabelled []string
	for _, record := range records {
		label, _ := integrationValue(record.Data["label"]).(string)
		m := e2eLabelPattern.FindStringSubmatch(label)
		if m == nil {
			continue
		}
		n, _ := strconv.Atoi(m[1])
		for column, value := range record.Data {
			base, ok := e2eColumnBase[column]
			got := integrationValue(value)
			if !ok || got == nil {
				continue
			}
			if want := strconv.Itoa(base + n); fmt.Sprint(got) != want {
				mislabelled = append(mislabelled, fmt.Sprintf("%s.%s=%v(want %s)", label, column, got, want))
			}
		}
	}
	slices.Sort(mislabelled)
	return mislabelled
}

func e2eMissingLabels(records []*fivetransdk.Record, want []string) []string {
	seen := map[string]bool{}
	for _, record := range records {
		if label, ok := integrationValue(record.Data["label"]).(string); ok {
			seen[label] = true
		}
	}
	var missing []string
	for _, label := range want {
		if !seen[label] {
			missing = append(missing, label)
		}
	}
	return missing
}

type e2eTable struct {
	name    string
	columns []string
}

// e2eSync runs one sync of tables through the production Sync.Handle, like
// runIntegrationSyncWithSender but for several tables, and returns the latest
// checkpointed state.
func e2eSync(t *testing.T, ctx context.Context, psc lib.PlanetScaleSource, tables []e2eTable, state *lib.SyncState) (*integrationSender, *lib.SyncState, error) {
	t.Helper()

	mysqlClient, err := lib.NewMySQL(&psc)
	if err != nil {
		t.Fatalf("create mysql client: %v", err)
	}
	defer mysqlClient.Close()

	connectClient := lib.NewConnectClient(&mysqlClient)
	schemaBuilder := NewSchemaBuilder(psc.TreatTinyIntAsBoolean)
	if err := mysqlClient.BuildSchema(ctx, psc, schemaBuilder); err != nil {
		t.Fatalf("build schema: %v", err)
	}
	sourceSchema, err := schemaBuilder.(*FiveTranSchemaBuilder).BuildUpdateResponse()
	if err != nil {
		t.Fatalf("build update schema: %v", err)
	}

	if state == nil {
		shards, err := connectClient.ListShards(ctx, psc)
		if err != nil {
			t.Fatalf("list shards: %v", err)
		}
		streams := map[string]lib.ShardStates{}
		for _, table := range tables {
			shardState, err := psc.GetInitialState(psc.Database, shards)
			if err != nil {
				t.Fatalf("build initial state: %v", err)
			}
			streams[psc.Database+":"+table.name] = shardState
		}
		state = &lib.SyncState{Keyspaces: map[string]lib.KeyspaceState{psc.Database: {Streams: streams}}}
	}

	selected := make([]*fivetransdk.TableSelection, len(tables))
	for i, table := range tables {
		columns := map[string]bool{}
		for _, column := range table.columns {
			columns[column] = true
		}
		selected[i] = &fivetransdk.TableSelection{TableName: table.name, Included: true, Columns: columns}
	}
	selection := &fivetransdk.Selection_WithSchema{
		WithSchema: &fivetransdk.TablesWithSchema{
			Schemas: []*fivetransdk.SchemaSelection{{SchemaName: psc.Database, Included: true, Tables: selected}},
		},
	}

	sender := &integrationSender{}
	logger := NewSchemaAwareSerializer(sender, "e2e", psc.TreatTinyIntAsBoolean, sourceSchema.SchemaList, sourceSchema.EnumsAndSets)
	err = (&Sync{}).Handle(ctx, &psc, &connectClient, logger, state, selection)
	if checkpoint, ok := sender.latestState(t); ok {
		state = checkpoint
	}
	return sender, state, err
}

// e2eSchemaChanger applies the schema changes of a run: through deploy
// requests when deploys is set, else with direct DDL.
type e2eSchemaChanger struct {
	db       *sql.DB
	keyspace string
	shards   []string
	deploys  *e2eDeploys
}

func (s *e2eSchemaChanger) sharded() bool { return len(s.shards) > 1 }

func (s *e2eSchemaChanger) createTables(t *testing.T, tables []string) {
	t.Helper()
	if s.deploys != nil {
		// The placeholder table stays after the run: a deploy request that
		// would leave the database without any table is rejected ("refusing
		// to apply an empty schema"), which is what the cleanup would do in
		// a database that has nothing but this test's tables.
		stmts := []string{"create table if not exists " + quoteIdent(e2ePlaceholderTable) + " (id bigint not null primary key)"}
		for _, table := range tables {
			stmts = append(stmts, fmt.Sprintf(e2eCreateTable, quoteIdent(table)))
		}
		var edit func(map[string]any)
		if s.sharded() {
			edit = func(vschema map[string]any) {
				e2eVSchemaAdd(vschema, append([]string{e2ePlaceholderTable}, tables...))
			}
		}
		if err := s.deploys.deploy(t, "setup", strings.Join(stmts, ";\n"), s.keyspace, edit); err != nil {
			t.Fatalf("setup deploy request: %v", err)
		}
		return
	}
	ctx := context.Background()
	for _, table := range tables {
		mustExec(t, ctx, s.db, fmt.Sprintf(e2eCreateTable, quoteIdent(table)))
		if s.sharded() {
			mustExec(t, ctx, s.db, fmt.Sprintf("alter vschema on %s add vindex hash(id) using hash", quoteQualifiedIdent(s.keyspace, table)))
		}
	}
}

// alter applies one ALTER as Vitess Online DDL and waits for the cut-over.
func (s *e2eSchemaChanger) alter(t *testing.T, name, stmt string) {
	t.Helper()
	if s.deploys != nil {
		if err := s.deploys.deploy(t, name, stmt, s.keyspace, nil); err != nil {
			t.Fatalf("deploy request for %q: %v", stmt, err)
		}
		return
	}
	uuid := e2eOnlineDDL(t, s.db, stmt, len(s.shards))
	t.Logf("online DDL %s complete on %d shard(s): %s", uuid, len(s.shards), stmt)
}

func (s *e2eSchemaChanger) dropTables(t *testing.T, tables []string) {
	if s.deploys != nil {
		stmts := make([]string, len(tables))
		for i, table := range tables {
			stmts[i] = "drop table if exists " + quoteIdent(table)
		}
		var edit func(map[string]any)
		if s.sharded() {
			edit = func(vschema map[string]any) { e2eVSchemaRemove(vschema, tables) }
		}
		if err := s.deploys.deploy(t, "cleanup", strings.Join(stmts, ";\n"), s.keyspace, edit); err != nil {
			t.Errorf("cleanup deploy request: %v (drop the fs_e2e_ tables and their VSchema entries by hand)", err)
		}
		return
	}
	ctx := context.Background()
	for _, table := range tables {
		if s.sharded() {
			if _, err := s.db.ExecContext(ctx, fmt.Sprintf("alter vschema on %s drop vindex hash", quoteQualifiedIdent(s.keyspace, table))); err != nil {
				t.Logf("drop vschema vindex for %s.%s: %v", s.keyspace, table, err)
			}
		}
		if _, err := s.db.ExecContext(ctx, "drop table if exists "+quoteIdent(table)); err != nil {
			t.Logf("drop table %s: %v", table, err)
		}
	}
}

// e2eOnlineDDL runs stmt with ddl_strategy 'vitess' on one connection and
// waits for the migration to complete on all shardCount shards.
func e2eOnlineDDL(t *testing.T, db *sql.DB, stmt string, shardCount int) string {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "set @@ddl_strategy='vitess'"); err != nil {
		t.Fatalf("this branch does not allow ddl_strategy (safe migrations on?): %v; set E2E_PS_ORG, E2E_PS_DATABASE and E2E_PS_BRANCH to use deploy requests", err)
	}
	var uuid string
	if err := conn.QueryRowContext(ctx, stmt).Scan(&uuid); err != nil {
		t.Fatalf("submit online DDL %q: %v", stmt, err)
	}
	deadline := time.Now().Add(10 * time.Minute)
	for time.Now().Before(deadline) {
		statuses := e2eMigrationStatuses(t, conn, uuid)
		complete := 0
		for shard, status := range statuses {
			switch status {
			case "complete":
				complete++
			case "failed", "cancelled":
				t.Fatalf("online DDL %s ended %s on shard %s", uuid, status, shard)
			}
		}
		if complete == shardCount && len(statuses) == shardCount {
			return uuid
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("online DDL %s did not complete on all %d shards in time", uuid, shardCount)
	return ""
}

func e2eMigrationStatuses(t *testing.T, conn *sql.Conn, uuid string) map[string]string {
	t.Helper()
	rows, err := conn.QueryContext(context.Background(), fmt.Sprintf("show vitess_migrations like '%s'", uuid))
	if err != nil {
		t.Fatalf("show vitess_migrations: %v", err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns: %v", err)
	}
	statuses := map[string]string{}
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		shard, status := "", ""
		for i, column := range columns {
			switch strings.ToLower(column) {
			case "shard":
				shard = values[i].String
			case "migration_status":
				status = values[i].String
			}
		}
		statuses[shard] = status
	}
	return statuses
}

// e2eDeploys runs schema changes as deploy requests with the pscale CLI.
type e2eDeploys struct {
	org, database, branch string
}

// e2eSource returns the connection for the run: the integration credentials
// when they are set, and otherwise, with a deploy request target, a password
// created with pscale on the target branch for this run (deleted afterwards).
func e2eSource(t *testing.T, deploys *e2eDeploys) lib.PlanetScaleSource {
	t.Helper()
	if deploys == nil || os.Getenv("PS_INTEGRATION_CONFIG") != "" || os.Getenv("DATABASE_HOST") != "" {
		return loadIntegrationSource(t)
	}
	ctx := context.Background()
	name := "fs-e2e-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	out, err := deploys.pscale(ctx, "", "password", "create", deploys.database, deploys.branch, name, "--role", "admin", "--ttl", "4h", "--format", "json")
	if err != nil {
		t.Fatalf("create a branch password for the run: %v", err)
	}
	// pscale prints the API's password object.
	var created struct {
		ID       string `json:"id"`
		Username string `json:"username"`
		Password string `json:"plain_text"`
		Host     string `json:"access_host_url"`
	}
	err = json.Unmarshal(out, &created)
	if created.Password != "" && os.Getenv("GITHUB_ACTIONS") == "true" {
		// Keep the password out of the job log.
		fmt.Printf("::add-mask::%s\n", created.Password)
	}
	if created.ID != "" {
		t.Cleanup(func() {
			if _, err := deploys.pscale(context.Background(), "", "password", "delete", deploys.database, deploys.branch, created.ID, "--force"); err != nil {
				t.Logf("delete branch password %s (%s): %v (it expires after 4h)", name, created.ID, err)
			}
		})
	}
	if err != nil || created.ID == "" || created.Username == "" || created.Password == "" || created.Host == "" {
		t.Fatalf("could not read the new branch password %s from pscale (%v); delete it by hand if it was created", name, err)
	}
	t.Logf("using branch password %s on %s/%s, created for this run", name, deploys.database, deploys.branch)
	return lib.PlanetScaleSource{
		Host:                  created.Host,
		Database:              deploys.database,
		Username:              created.Username,
		Password:              created.Password,
		TreatTinyIntAsBoolean: true,
	}
}

// e2eDeployTarget returns the deploy request target when E2E_PS_ORG,
// E2E_PS_DATABASE and E2E_PS_BRANCH are set, and nil otherwise.
func e2eDeployTarget(t *testing.T) *e2eDeploys {
	t.Helper()
	org, database, branch := os.Getenv("E2E_PS_ORG"), os.Getenv("E2E_PS_DATABASE"), os.Getenv("E2E_PS_BRANCH")
	if org == "" && database == "" && branch == "" {
		return nil
	}
	if org == "" || database == "" || branch == "" {
		t.Fatalf("set all of E2E_PS_ORG, E2E_PS_DATABASE and E2E_PS_BRANCH, or none")
	}
	for _, tool := range []string{"pscale", "mysql"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("E2E_PS_* is set but %s is not in PATH (pscale shell needs mysql): %v", tool, err)
		}
	}
	t.Logf("schema changes go through deploy requests into %s/%s", database, branch)
	return &e2eDeploys{org: org, database: database, branch: branch}
}

func (d *e2eDeploys) pscale(ctx context.Context, stdin string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "pscale", append(args, "--org", d.org)...)
	cmd.Env = append(os.Environ(), "PSCALE_ALLOW_NONINTERACTIVE_SHELL=1")
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		return out, fmt.Errorf("pscale %s: %w: %s", strings.Join(args[:min(2, len(args))], " "), err, strings.TrimSpace(string(out)))
	}
	return out, nil
}

// deploy branches off the base branch, runs stmt there in keyspace, applies
// editVSchema to the keyspace's VSchema when set, and deploys the change into
// the base branch, waiting for the cut-over. The dev branch is deleted after.
func (d *e2eDeploys) deploy(t *testing.T, name, stmt, keyspace string, editVSchema func(map[string]any)) error {
	t.Helper()
	ctx := context.Background()
	br := strings.ReplaceAll(fmt.Sprintf("fs-e2e-%s-%s", name, strconv.FormatInt(time.Now().UnixNano(), 36)), "_", "-")
	t.Logf("deploy %s: creating branch %s from %s", name, br, d.branch)
	if _, err := d.pscale(ctx, "", "branch", "create", d.database, br, "--from", d.branch, "--wait"); err != nil {
		return err
	}
	defer func() {
		// Right after the cut-over (and after skip-revert) the deployment is
		// still closing, and the branch can't be deleted until it has.
		var err error
		for attempt := 0; attempt < 30; attempt++ {
			if _, err = d.pscale(context.Background(), "", "branch", "delete", d.database, br, "--force"); err == nil {
				return
			}
			if !strings.Contains(err.Error(), "deployment is in progress") {
				break
			}
			time.Sleep(10 * time.Second)
		}
		t.Errorf("delete branch %s: %v (delete it by hand)", br, err)
	}()
	if _, err := d.pscale(ctx, fmt.Sprintf("USE %s;\n%s;\n", quoteIdent(keyspace), stmt), "shell", d.database, br); err != nil {
		return err
	}
	if editVSchema != nil {
		if err := d.editVSchema(t, ctx, br, keyspace, editVSchema); err != nil {
			return err
		}
	}
	out, err := d.pscaleSnapshotRetry(t, ctx, br, "deploy-request", "create", d.database, br, "--into", d.branch, "--enable-auto-apply", "--format", "json")
	if err != nil {
		return err
	}
	var created struct {
		Number int `json:"number"`
	}
	if err := json.Unmarshal(out, &created); err != nil || created.Number == 0 {
		return fmt.Errorf("could not read the deploy request number: %v: %s", err, strings.TrimSpace(string(out)))
	}
	number := strconv.Itoa(created.Number)
	t.Logf("deploy %s: deploy request #%s", name, number)
	deployed, applied := false, false
	deadline := time.Now().Add(30 * time.Minute)
	for {
		state := "unknown"
		if out, err := d.pscale(ctx, "", "deploy-request", "show", d.database, number, "--format", "json"); err == nil {
			var shown struct {
				DeploymentState string `json:"deployment_state"`
				Deployment      struct {
					State string `json:"state"`
				} `json:"deployment"`
			}
			if json.Unmarshal(out, &shown) == nil {
				state = shown.DeploymentState
				if state == "" {
					state = shown.Deployment.State
				}
			}
		}
		switch state {
		case "ready":
			if !deployed {
				if _, err := d.pscale(ctx, "", "deploy-request", "deploy", d.database, number); err != nil {
					return err
				}
				deployed = true
			}
		case "pending_cutover":
			if !applied {
				if _, err := d.pscale(ctx, "", "deploy-request", "apply", d.database, number); err != nil {
					return err
				}
				applied = true
			}
		case "complete", "complete_pending_revert":
			t.Logf("deploy %s: #%s %s", name, number, state)
			if state == "complete_pending_revert" {
				if _, err := d.pscale(ctx, "", "deploy-request", "skip-revert", d.database, number); err != nil {
					t.Logf("skip-revert #%s: %v (harmless)", number, err)
				}
			}
			return nil
		case "no_changes", "error", "failed", "cancelled", "complete_error", "complete_revert", "complete_revert_error":
			return fmt.Errorf("deploy request #%s ended in state %s", number, state)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("deploy request #%s still %s after 30m", number, state)
		}
		time.Sleep(10 * time.Second)
	}
}

func (d *e2eDeploys) editVSchema(t *testing.T, ctx context.Context, br, keyspace string, edit func(map[string]any)) error {
	t.Helper()
	out, err := d.pscaleSnapshotRetry(t, ctx, br, "keyspace", "vschema", "show", d.database, br, keyspace, "--format", "json")
	if err != nil {
		return err
	}
	var wrapper struct {
		Raw string `json:"raw"`
	}
	if err := json.Unmarshal(out, &wrapper); err != nil {
		return fmt.Errorf("parse vschema show: %w", err)
	}
	vschema := map[string]any{}
	if err := json.Unmarshal([]byte(wrapper.Raw), &vschema); err != nil {
		return fmt.Errorf("parse vschema: %w", err)
	}
	if vschema["sharded"] != true {
		return errors.New("the keyspace VSchema is not sharded; refusing to edit it")
	}
	edit(vschema)
	data, err := json.Marshal(vschema)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp("", "fs-e2e-vschema-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	_, err = d.pscaleSnapshotRetry(t, ctx, br, "keyspace", "vschema", "update", d.database, br, keyspace, "--vschema", f.Name())
	return err
}

// pscaleSnapshotRetry waits until branch br has finished its schema snapshot
// (schema_ready) and runs pscale, retrying for up to 15 minutes while
// PlanetScale reports a snapshot or schema refresh in progress. A fresh dev
// branch, and one that just ran DDL, takes a new snapshot, and VSchema updates
// and deploy requests are refused until it is done.
func (d *e2eDeploys) pscaleSnapshotRetry(t *testing.T, ctx context.Context, br string, args ...string) ([]byte, error) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Minute)
	for {
		d.waitSchemaReady(t, ctx, br, deadline)
		out, err := d.pscale(ctx, "", args...)
		if err == nil {
			// vschema show can answer with exit 0 and a schema_refreshing body.
			if !e2eSnapshotBusy(string(out)) {
				return out, nil
			}
			err = fmt.Errorf("pscale %s: %s", strings.Join(args[:min(2, len(args))], " "), strings.TrimSpace(string(out)))
		}
		if !e2eSnapshotBusy(err.Error()) || time.Now().After(deadline) {
			return out, err
		}
		t.Logf("branch %s: schema snapshot in progress, retrying pscale %s", br, strings.Join(args[:min(3, len(args))], " "))
		time.Sleep(10 * time.Second)
	}
}

func (d *e2eDeploys) waitSchemaReady(t *testing.T, ctx context.Context, br string, deadline time.Time) {
	t.Helper()
	for {
		if out, err := d.pscale(ctx, "", "branch", "show", d.database, br, "--format", "json"); err == nil {
			var info struct {
				Ready       bool `json:"ready"`
				SchemaReady bool `json:"schema_ready"`
			}
			if json.Unmarshal(out, &info) == nil && info.Ready && info.SchemaReady {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Logf("branch %s: schema_ready still false, trying anyway", br)
			return
		}
		time.Sleep(10 * time.Second)
	}
}

func e2eSnapshotBusy(msg string) bool {
	msg = strings.ToLower(msg)
	return strings.Contains(msg, "snapshot is in progress") || strings.Contains(msg, "schema_refreshing") || strings.Contains(msg, "schema refreshing")
}

// e2ePlaceholderTable is created by the setup deploy request and never
// dropped, so the cleanup deploy request can't leave the database empty.
const e2ePlaceholderTable = "fs_e2e_placeholder"

func e2eVSchemaAdd(vschema map[string]any, tables []string) {
	vindexes, _ := vschema["vindexes"].(map[string]any)
	if vindexes == nil {
		vindexes = map[string]any{}
	}
	if _, ok := vindexes[e2eVindexName]; !ok {
		vindexes[e2eVindexName] = map[string]any{"type": "hash"}
	}
	vschema["vindexes"] = vindexes
	entries, _ := vschema["tables"].(map[string]any)
	if entries == nil {
		entries = map[string]any{}
	}
	for _, table := range tables {
		entries[table] = map[string]any{"column_vindexes": []any{map[string]any{"column": "id", "name": e2eVindexName}}}
	}
	vschema["tables"] = entries
}

// e2eVSchemaRemove drops the tables' entries, and the test vindex when no
// other table uses it.
func e2eVSchemaRemove(vschema map[string]any, tables []string) {
	entries, _ := vschema["tables"].(map[string]any)
	for _, table := range tables {
		delete(entries, table)
	}
	used := false
	for _, entry := range entries {
		data, _ := json.Marshal(entry)
		if strings.Contains(string(data), `"`+e2eVindexName+`"`) {
			used = true
		}
	}
	if vindexes, _ := vschema["vindexes"].(map[string]any); vindexes != nil && !used {
		delete(vindexes, e2eVindexName)
	}
}

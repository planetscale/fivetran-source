package lib

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/pkg/errors"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sqlparser"
)

// TrackedStepOver lets Read leave columns out of the VStream filter while it
// replays one shard's binlog events written before those columns were added,
// in a range that the schema history scan verified as tracked
// (SchemaHistoryTracked).
//
// With track_schema_versions on, vttablet's historian decodes an older row
// event with the table's schema at the event's position (the schema version
// recorded at the position of each DDL), and resolves the VStream filter's
// column names against that schema. A column added by a later schema change
// is not in it, so vttablet fails with "column c not found in table t" (see
// VStreamMissingFilterColumn), and the generic re-sync Task would follow. The
// older events never had that column, so leaving it out loses nothing, and
// the other columns are matched by name, not position.
//
// Read only uses it when every condition holds:
//   - the read starts on Shard at Cursor, the cursor the scan started from,
//     out of the copy phase;
//   - vttablet reports a column in Columns (the caller only lists columns
//     added on this shard since the saved column order, with no rename or
//     drop in the same change, nullable, without a default, not generated,
//     not auto-increment and not part of the primary key, so every existing
//     row has NULL in it and nothing was backfilled without row events);
//   - the stream position is still before VerifiedTo;
//   - each column is left out at most once, and at most maxTrackedStepOvers
//     cut-overs are stepped over per Read.
//
// The reduced stream then stops at the first DDL event for the table (the
// Online DDL cut-over) and restarts there with every column. The schema
// tracker records each version at its DDL's position, and the scan saw that
// VERSION event before VerifiedTo, so it is in _vt.schema_version: Vitess v24
// reloads the historian when a stream starts, and older versions use the
// current schema past the last version they loaded. Should vttablet still
// report the same column after the cut-over, it is not left out again. A DDL
// past VerifiedTo, or a reduced stream that ends without one, is not
// something the scan verified: Read returns the original vttablet error
// (re-sync Task).
type TrackedStepOver struct {
	Shard      string
	Cursor     string
	VerifiedTo string
	Columns    []string
}

type trackedStepOverKey struct{}

// WithTrackedStepOver returns a context in which Read may step over the
// column additions described by s (see TrackedStepOver).
func WithTrackedStepOver(ctx context.Context, s TrackedStepOver) context.Context {
	return context.WithValue(ctx, trackedStepOverKey{}, s)
}

// TrackedStepOverFrom returns the TrackedStepOver of ctx, if any.
func TrackedStepOverFrom(ctx context.Context) (TrackedStepOver, bool) {
	s, ok := ctx.Value(trackedStepOverKey{}).(TrackedStepOver)
	return s, ok
}

func (s TrackedStepOver) allows(column string) bool {
	for _, c := range s.Columns {
		if strings.EqualFold(c, column) {
			return true
		}
	}
	return false
}

// maxTrackedStepOvers bounds how many cut-overs one Read steps over. Each
// cut-over may add several columns (vttablet reports them one at a time), but
// it counts once. The handler only offers a step-over when the scan saw
// exactly one DDL on the table, so one is enough.
var maxTrackedStepOvers = 1

// errPassedSchemaChange ends a sync that streamed with a reduced column list
// at the first DDL event for the table; Read then decides whether to restart
// there with every column.
var errPassedSchemaChange = errors.New("vstream reached a schema change for the table")

// PositionAtLeast reports whether binlog position a contains b (GTID sets).
// Positions that can't be decoded are an error: callers then take the safe
// path (no step-over, no saved column order, the scan's timers).
func PositionAtLeast(a, b string) (bool, error) {
	pa, err := replication.DecodePosition(a)
	if err != nil {
		return false, errors.Wrapf(err, "decoding binlog position %q", a)
	}
	pb, err := replication.DecodePosition(b)
	if err != nil {
		return false, errors.Wrapf(err, "decoding binlog position %q", b)
	}
	if pa.IsZero() || pb.IsZero() {
		return false, fmt.Errorf("empty binlog position (%q, %q)", a, b)
	}
	return pa.AtLeast(pb), nil
}

var vstreamMissingColumnPattern = regexp.MustCompile("column (`(?:[^`]|``)+`|[^\\s`]+) not found in table ")

// VStreamMissingFilterColumn returns the column that vttablet could not find
// when it built the replication plan for an event, e.g.
//
//	failed to build table replication plan for table t: column c not found in table t
//
// With the schema tracker on, this happens when the VStream filter names a
// column that was added after the event was written.
func VStreamMissingFilterColumn(err error) (string, bool) {
	if err == nil {
		return "", false
	}
	message := err.Error()
	if !strings.Contains(message, "failed to build table replication plan") {
		return "", false
	}
	m := vstreamMissingColumnPattern.FindStringSubmatch(message)
	if m == nil {
		return "", false
	}
	column := m[1]
	if strings.HasPrefix(column, "`") {
		column = strings.ReplaceAll(column[1:len(column)-1], "``", "`")
	}
	return column, true
}

// withoutColumn returns columns without column (case-insensitive, like MySQL
// column names) and whether it was there.
func withoutColumn(columns []string, column string) ([]string, bool) {
	reduced := make([]string, 0, len(columns))
	removed := false
	for _, c := range columns {
		if strings.EqualFold(strings.TrimSpace(c), column) {
			removed = true
			continue
		}
		reduced = append(reduced, c)
	}
	return reduced, removed
}

// ColumnDetail is one row of SHOW COLUMNS.
type ColumnDetail struct {
	Name     string
	Nullable bool
	// Default is nil when the column has no default (or DEFAULT NULL).
	Default *string
	Key     string
	Extra   string
}

// StepOverBlocker returns why the column, added by a schema change, must not
// be left out of older binlog events, or "" if it may. Online DDL fills a new
// column for the existing rows on the shadow table, which produces no row
// events for the table, so leaving it out is only lossless when every
// existing row has NULL in it.
func (c ColumnDetail) StepOverBlocker() string {
	extra := strings.TrimSpace(strings.ReplaceAll(strings.ToUpper(c.Extra), "INVISIBLE", ""))
	switch {
	case !c.Nullable:
		return "it is NOT NULL, so existing rows got a value"
	case c.Default != nil:
		return "it has a default, so existing rows got a value"
	case extra != "":
		return fmt.Sprintf("it is %s, so existing rows got a value", strings.ToLower(extra))
	case strings.EqualFold(c.Key, "PRI"):
		return "it is part of the primary key"
	default:
		return ""
	}
}

// AddedColumns returns the columns of current that are not in saved, in
// current's order, and whether every column of saved is still in current
// (case-insensitive). A change that also drops or renames a column is not a
// plain addition: a renamed column keeps its values, which the older events
// carry under the old name.
func AddedColumns(saved, current []string) (added []string, onlyAdded bool) {
	in := func(list []string, name string) bool {
		for _, c := range list {
			if strings.EqualFold(c, name) {
				return true
			}
		}
		return false
	}
	for _, c := range saved {
		if !in(current, c) {
			return nil, false
		}
	}
	for _, c := range current {
		if !in(saved, c) {
			added = append(added, c)
		}
	}
	return added, true
}

// ddlParser parses the schema change a schema history scan saw
// (StepOverDDLBlocker) and the statement of an Online DDL migration
// (StepOverMigrationBlocker).
var ddlParser = sqlparser.NewTestParser()

// OnlineDDLMigration is one shard's row of SHOW VITESS_MIGRATIONS for a
// migration: what the migration ran, on which table, and how it ended.
type OnlineDDLMigration struct {
	UUID      string
	Table     string
	Statement string
	Status    string
}

// StepOverDDLBlocker returns why the schema change ddl, the one DDL event on
// table that the schema history scan saw (SchemaHistory.DDL), must not be
// stepped over, or "" if it may. Column names alone cannot tell a column
// added from one renamed and re-added (RENAME COLUMN a TO b, ADD COLUMN a
// turns [id,a] into [id,b,a] with the old values in b), so the statement
// itself has to show a plain addition at the end of the table:
//
//   - a direct ALTER TABLE on table that only adds columns at the end
//     (addColumnsAtEndBlocker);
//   - the cut-over of a Vitess Online DDL migration (a RENAME TABLE that
//     swaps the migration's _vt_vrp_<uuid>_<timestamp>_ table in as table).
//     The cut-over looks the same whatever the migration did (a CHANGE
//     COLUMN rename copies the old values to the new name), so for a
//     cut-over migrationUUID is set and the caller must also pass the
//     migration's own statement through StepOverMigrationBlocker.
//
// Anything else (a rename, CHANGE or MODIFY COLUMN, a drop, any other alter
// option, several statements, a statement that does not parse fully, or no
// statement at all) is refused, and the read raises the re-sync Task.
func StepOverDDLBlocker(ddl, table string) (why, migrationUUID string) {
	ddl = strings.TrimSpace(ddl)
	if ddl == "" {
		return "the schema history check has no statement for the schema change", ""
	}
	pieces, err := ddlParser.SplitStatementToPieces(ddl)
	if err != nil || len(pieces) != 1 {
		return "the schema change is not a single statement", ""
	}
	stmt, err := ddlParser.Parse(pieces[0])
	if err != nil {
		return "the schema change statement could not be parsed", ""
	}
	switch s := stmt.(type) {
	case *sqlparser.RenameTable:
		uuid, ok := onlineDDLCutOverUUID(s, table)
		if !ok {
			return "the schema change is a RENAME TABLE that is not a Vitess Online DDL cut-over", ""
		}
		return "", uuid
	case *sqlparser.AlterTable:
		return addColumnsAtEndBlocker(s, table), ""
	default:
		return "the schema change is neither an ALTER TABLE nor a Vitess Online DDL cut-over", ""
	}
}

// StepOverMigrationBlocker returns why the Online DDL migration uuid, whose
// cut-over on table the schema history scan saw, must not be stepped over,
// or "" if it may: m (its row of SHOW VITESS_MIGRATIONS on the shard, nil if
// there is none) must be that migration, on table, complete, and its
// statement an ALTER TABLE that only adds columns at the end
// (addColumnsAtEndBlocker). A revert, a migration that also adds an index,
// or one that cannot be read is refused.
func StepOverMigrationBlocker(m *OnlineDDLMigration, uuid, table string) string {
	if m == nil {
		return fmt.Sprintf("the Online DDL migration %s of the cut-over is not in SHOW VITESS_MIGRATIONS", uuid)
	}
	if m.UUID != uuid {
		return fmt.Sprintf("SHOW VITESS_MIGRATIONS returned migration %s for the cut-over of migration %s", m.UUID, uuid)
	}
	if m.Table != table {
		return fmt.Sprintf("the Online DDL migration %s is on table %s", uuid, m.Table)
	}
	if !strings.EqualFold(m.Status, "complete") {
		return fmt.Sprintf("the Online DDL migration %s is %s, not complete", uuid, m.Status)
	}
	statement := strings.TrimSpace(m.Statement)
	if statement == "" {
		return fmt.Sprintf("the Online DDL migration %s has no statement", uuid)
	}
	pieces, err := ddlParser.SplitStatementToPieces(statement)
	if err != nil || len(pieces) != 1 {
		return fmt.Sprintf("the statement of the Online DDL migration %s is not a single statement", uuid)
	}
	stmt, err := ddlParser.Parse(pieces[0])
	if err != nil {
		return fmt.Sprintf("the statement of the Online DDL migration %s could not be parsed", uuid)
	}
	alter, ok := stmt.(*sqlparser.AlterTable)
	if !ok {
		return fmt.Sprintf("the Online DDL migration %s is not an ALTER TABLE", uuid)
	}
	if why := addColumnsAtEndBlocker(alter, table); why != "" {
		return fmt.Sprintf("the Online DDL migration %s: %s", uuid, why)
	}
	return ""
}

// addColumnsAtEndBlocker returns why the ALTER TABLE is not a plain addition
// of columns at the end of table, or "". Every option must be an ADD COLUMN
// without FIRST or AFTER; ALGORITHM and LOCK only say how MySQL runs it.
//
// At the end only: a column added mid-table shifts the positions of the
// columns after it. When the schema tracker was turned on after the saved
// cursor, vttablet has no schema for the older events and decodes them by
// position against the current one: with the new column at the end the
// names stay right, mid-table they would not, and stepping over would hide
// vttablet's error (the re-sync Task) that otherwise repairs those rows.
func addColumnsAtEndBlocker(s *sqlparser.AlterTable, table string) string {
	if !s.FullyParsed {
		return "the schema change statement could not be parsed"
	}
	if s.Table.Name.String() != table {
		return "the schema change is an ALTER TABLE of another table"
	}
	if s.PartitionSpec != nil || s.PartitionOption != nil {
		return "the schema change is not only ADD COLUMN"
	}
	added := 0
	for _, o := range s.AlterOptions {
		switch o := o.(type) {
		case *sqlparser.AddColumns:
			if o.First || o.After != nil {
				return "the schema change adds a column that is not at the end of the table (FIRST or AFTER)"
			}
			added++
		case sqlparser.AlgorithmValue, *sqlparser.LockOption:
		default:
			return "the schema change is not only ADD COLUMN"
		}
	}
	if added == 0 {
		return "the schema change is not only ADD COLUMN"
	}
	return ""
}

// onlineDDLCutOverUUID returns the UUID (in the form SHOW VITESS_MIGRATIONS
// has it, a0638f6b_ec7b_11ea_9bf8_000d3a9b8a9a) of the Vitess Online DDL
// migration whose cut-over on table r is: exactly one pair renames the
// migration's table (_vt_vrp_<uuid>_<timestamp>_) to table, and every other
// table it names is table or a Vitess internal table (_vt_<hint>_<uuid>_
// <timestamp>_). Shadow tables of other tools (gh-ost, pt-online-schema-
// change) and Online DDL table names from before Vitess v20 are not.
func onlineDDLCutOverUUID(r *sqlparser.RenameTable, table string) (string, bool) {
	uuid := ""
	for _, pair := range r.TablePairs {
		from, to := pair.FromTable.Name.String(), pair.ToTable.Name.String()
		if to == table {
			isInternal, hint, condensed, _, err := schema.AnalyzeInternalTableName(from)
			if err != nil || !isInternal || hint != "vrp" || len(condensed) != 32 || uuid != "" {
				return "", false
			}
			uuid = strings.Join([]string{condensed[0:8], condensed[8:12], condensed[12:16], condensed[16:20], condensed[20:32]}, "_")
			continue
		}
		for _, name := range []string{from, to} {
			if name == table {
				continue
			}
			if isInternal, _, _, _, err := schema.AnalyzeInternalTableName(name); err != nil || !isInternal {
				return "", false
			}
		}
	}
	if !IsOnlineDDLMigrationUUID(uuid) {
		return "", false
	}
	return uuid, true
}

// onlineDDLMigrationUUID is the form of an Online DDL migration UUID in
// SHOW VITESS_MIGRATIONS: lower-case hexadecimal digits in groups of 8, 4, 4,
// 4 and 12, joined by underscores.
var onlineDDLMigrationUUID = regexp.MustCompile(`^[0-9a-f]{8}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{12}$`)

// IsOnlineDDLMigrationUUID reports whether uuid has the form of an Online DDL
// migration UUID. It is stricter than Vitess's schema.IsOnlineDDLUUID, whose
// character class [0-f] also takes punctuation and upper-case letters.
func IsOnlineDDLMigrationUUID(uuid string) bool {
	return onlineDDLMigrationUUID.MatchString(uuid)
}

// StepOverMigrationPending reports whether the Online DDL migration uuid on
// table is not finished yet. The cut-over reaches the binary log before the
// migration is marked complete, so a sync can see it in between: the next
// sync asks again, where a migration in any other state is refused for good
// (StepOverMigrationBlocker).
func StepOverMigrationPending(m *OnlineDDLMigration, uuid, table string) bool {
	if m == nil || m.UUID != uuid || m.Table != table {
		return false
	}
	switch strings.ToLower(m.Status) {
	case "requested", "queued", "ready", "running":
		return true
	}
	return false
}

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
// (StepOverDDLBlocker).
var ddlParser = sqlparser.NewTestParser()

// StepOverDDLBlocker returns why the schema change ddl, the one DDL event on
// table that the schema history scan saw (SchemaHistory.DDL), must not be
// stepped over, or "" if it may. Column names alone cannot tell a column
// added from one renamed and re-added (RENAME COLUMN a TO b, ADD COLUMN a
// turns [id,a] into [id,b,a] with the old values in b), so the statement
// itself has to show a plain addition:
//
//   - the cut-over of a Vitess Online DDL migration (a RENAME TABLE that
//     swaps a Vitess internal table in as table): PlanetScale deploy requests
//     refuse RENAME COLUMN, so its columns are matched by name;
//   - a direct ALTER TABLE on table whose every option is ADD COLUMN.
//
// Anything else (a rename, CHANGE or MODIFY COLUMN, a drop, any other alter
// option, several statements, a statement that does not parse fully, or no
// statement at all) is refused, and the read raises the re-sync Task.
func StepOverDDLBlocker(ddl, table string) string {
	ddl = strings.TrimSpace(ddl)
	if ddl == "" {
		return "the schema history check has no statement for the schema change"
	}
	pieces, err := ddlParser.SplitStatementToPieces(ddl)
	if err != nil || len(pieces) != 1 {
		return "the schema change is not a single statement"
	}
	stmt, err := ddlParser.Parse(pieces[0])
	if err != nil {
		return "the schema change statement could not be parsed"
	}
	switch s := stmt.(type) {
	case *sqlparser.RenameTable:
		if isOnlineDDLCutOver(s, table) {
			return ""
		}
		return "the schema change is a RENAME TABLE that is not a Vitess Online DDL cut-over"
	case *sqlparser.AlterTable:
		if !s.FullyParsed {
			return "the schema change statement could not be parsed"
		}
		if s.Table.Name.String() != table {
			return "the schema change is an ALTER TABLE of another table"
		}
		if s.PartitionSpec != nil || s.PartitionOption != nil || len(s.AlterOptions) == 0 {
			return "the schema change is not only ADD COLUMN"
		}
		for _, o := range s.AlterOptions {
			if _, ok := o.(*sqlparser.AddColumns); !ok {
				return "the schema change is not only ADD COLUMN"
			}
		}
		return ""
	default:
		return "the schema change is neither an ALTER TABLE nor a Vitess Online DDL cut-over"
	}
}

// isOnlineDDLCutOver reports whether r is the cut-over of a Vitess Online
// DDL migration on table: exactly one pair renames a Vitess internal table
// (e.g. _vt_vrp_<uuid>_<timestamp>_) to table, and every other table it
// names is table or a Vitess internal table.
func isOnlineDDLCutOver(r *sqlparser.RenameTable, table string) bool {
	swappedIn := 0
	for _, pair := range r.TablePairs {
		from, to := pair.FromTable.Name.String(), pair.ToTable.Name.String()
		if to == table {
			if !isVitessInternalTable(from) {
				return false
			}
			swappedIn++
			continue
		}
		for _, name := range []string{from, to} {
			if name != table && !isVitessInternalTable(name) {
				return false
			}
		}
	}
	return swappedIn == 1
}

// ptOSCTableName matches the shadow tables of pt-online-schema-change, which
// Vitess also counts as internal but which is not a deploy request.
var ptOSCTableName = regexp.MustCompile(`^_.+_(old|new)$`)

func isVitessInternalTable(name string) bool {
	return schema.IsInternalOperationTableName(name) && !ptOSCTableName.MatchString(name)
}

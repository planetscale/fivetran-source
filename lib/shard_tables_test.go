package lib

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtgateservicepb "vitess.io/vitess/go/vt/proto/vtgateservice"
)

// stResult is what a ReadShardTables test saw.
type stResult struct {
	positions map[string]string
	err       error
	// rows are the ids sent per table, in order.
	rows map[string][]string
	// requests are the VStreams opened (not the position check).
	requests []*vtgatepb.VStreamRequest
	// checkpoints are the onPositions calls.
	checkpoints []map[string]string
	log         []string
}

// stTable is a table of the test keyspace at sp(n).
func stTable(name string, n int) ShardTable {
	return ShardTable{Name: name, Columns: []string{"id", "name"}, Position: sp(n)}
}

// stRead runs ReadShardTables for tables against one stream; stop is the
// shard's current position.
func stRead(t *testing.T, tables []ShardTable, stop string, stream *vstreamClientMock) stResult {
	t.Helper()
	r := stResult{rows: map[string][]string{}}
	for i := range tables {
		name := tables[i].Name
		if tables[i].OnResult == nil {
			tables[i].OnResult = func(res *sqltypes.Result, _ Operation) error {
				r.rows[name] = append(r.rows[name], res.Rows[0][0].ToString())
				return nil
			}
		}
	}
	vc := &vstreamConnectionMock{
		vstreamFn: func(ctx context.Context, in *vtgatepb.VStreamRequest, opts ...grpc.CallOption) (vtgateservicepb.Vitess_VStreamClient, error) {
			if in.Vgtid.ShardGtids[0].Gtid == "current" {
				return &vstreamClientMock{responses: []*vtgatepb.VStreamResponse{soEvents(stVGTID(stop))}}, nil
			}
			r.requests = append(r.requests, in)
			if len(r.requests) > 1 || stream == nil {
				t.Fatalf("unexpected VStream %d from %q", len(r.requests), in.Vgtid.ShardGtids[0].Gtid)
			}
			return stream, nil
		},
	}
	ped := connectClient{}
	ped.vstreamClientFn = func(ctx context.Context, ps PlanetScaleSource) (vstreamClient, error) { return vc, nil }
	dbl := &dbLogger{}
	r.positions, r.err = ped.ReadShardTables(context.Background(), dbl, PlanetScaleSource{Database: "connect-test"}, "connect-test", "-", tables,
		func(positions map[string]string) error {
			r.checkpoints = append(r.checkpoints, positions)
			return nil
		})
	for _, m := range dbl.messages {
		r.log = append(r.log, m.message)
	}
	return r
}

func stVGTID(position string) *binlogdatapb.VEvent {
	return vstreamVGtidEventFromCursor("", &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: position})
}

func stFields(table string) *binlogdatapb.VEvent {
	return &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "connect-test." + table, Fields: soOldFields}}
}

func stRow(table string, id int) *binlogdatapb.VEvent {
	row := sqltypes.ResultToProto3(sqltypes.MakeTestResult(soOldFields, fmt.Sprintf("%d|row", id))).Rows[0]
	return &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "connect-test." + table, RowChanges: []*binlogdatapb.RowChange{{After: row}}}}
}

func stEvent(eventType binlogdatapb.VEventType) *binlogdatapb.VEvent {
	return &binlogdatapb.VEvent{Type: eventType}
}

// stStamp puts transaction n's GTID on its events, as vttablet does: the
// bare GTID, without the flavor.
func stStamp(n int, events ...*binlogdatapb.VEvent) []*binlogdatapb.VEvent {
	for _, event := range events {
		event.EventGtid = fmt.Sprintf("%s:%d", stepOverUUID, n)
	}
	return events
}

// stTxn is a transaction as vtgate sends it: BEGIN, the rows, the position
// and the COMMIT.
func stTxn(n int, rows ...*binlogdatapb.VEvent) *vtgatepb.VStreamResponse {
	events := append([]*binlogdatapb.VEvent{stEvent(binlogdatapb.VEventType_BEGIN)}, stStamp(n, rows...)...)
	return soEvents(append(events, soVGTID(n), stEvent(binlogdatapb.VEventType_COMMIT))...)
}

// stOldTxn is a transaction with its position in front, as older vttablets
// sent it.
func stOldTxn(n int, rows ...*binlogdatapb.VEvent) *vtgatepb.VStreamResponse {
	events := append([]*binlogdatapb.VEvent{soVGTID(n), stEvent(binlogdatapb.VEventType_BEGIN)}, stStamp(n, rows...)...)
	return soEvents(append(events, stEvent(binlogdatapb.VEventType_COMMIT))...)
}

func TestReadShardTables_OneStreamForTablesAtTheSamePosition(t *testing.T) {
	r := stRead(t, []ShardTable{stTable("customers", 10), stTable("orders", 10)}, sp(12), rcStream(
		nil,
		soEvents(stFields("customers"), stFields("orders")),
		stTxn(11, stRow("customers", 1), stRow("orders", 2)),
		stTxn(12, stRow("orders", 3)),
	))
	require.NoError(t, r.err)
	assert.Equal(t, map[string][]string{"customers": {"1"}, "orders": {"2", "3"}}, r.rows)
	assert.Equal(t, []map[string]string{{"customers": sp(12), "orders": sp(12)}}, r.checkpoints)
	assert.Equal(t, map[string]string{"customers": sp(12), "orders": sp(12)}, r.positions)

	require.Len(t, r.requests, 1)
	req := r.requests[0]
	assert.Equal(t, sp(10), req.Vgtid.ShardGtids[0].Gtid)
	assert.Empty(t, req.Vgtid.ShardGtids[0].TablePKs)
	require.Len(t, req.Filter.Rules, 2)
	assert.Equal(t, "customers", req.Filter.Rules[0].Match)
	assert.Equal(t, "SELECT `id`,`name` FROM `customers`", req.Filter.Rules[0].Filter)
	assert.Equal(t, "orders", req.Filter.Rules[1].Match)
	assert.Equal(t, "SELECT `id`,`name` FROM `orders`", req.Filter.Rules[1].Filter)

	require.NotEmpty(t, r.checkpoints)
	assert.Equal(t, map[string]string{"customers": sp(12), "orders": sp(12)}, r.checkpoints[len(r.checkpoints)-1])
}

// The stream starts at the oldest position. A table that is ahead of it is
// only sent the transactions its own position does not contain.
func TestReadShardTables_ATableAheadIsNotSentWhatItHas(t *testing.T) {
	r := stRead(t, []ShardTable{stTable("customers", 12), stTable("orders", 10)}, sp(13), rcStream(
		nil,
		soEvents(stFields("customers"), stFields("orders")),
		stTxn(11, stRow("customers", 1), stRow("orders", 1)),
		stTxn(12, stRow("customers", 2), stRow("orders", 2)),
		stTxn(13, stRow("customers", 3), stRow("orders", 3)),
	))
	require.NoError(t, r.err)
	assert.Equal(t, sp(10), r.requests[0].Vgtid.ShardGtids[0].Gtid)
	assert.Equal(t, map[string][]string{"customers": {"3"}, "orders": {"1", "2", "3"}}, r.rows)
	assert.Equal(t, map[string]string{"customers": sp(13), "orders": sp(13)}, r.positions)
}

// A table's position does not have to be a prefix of the binlog as this
// tablet has it: what it is sent is decided per transaction.
func TestReadShardTables_ATableIsSentATransactionItsPositionDoesNotContain(t *testing.T) {
	// customers has transaction 12 but not 11.
	customers := ShardTable{Name: "customers", Columns: []string{"id", "name"}, Position: fmt.Sprintf("MySQL56/%s:1-10:12", stepOverUUID)}
	r := stRead(t, []ShardTable{customers, stTable("orders", 10)}, sp(13), rcStream(
		nil,
		soEvents(stFields("customers"), stFields("orders")),
		stTxn(11, stRow("customers", 1)),
		stTxn(12, stRow("customers", 2)),
		stTxn(13, stRow("customers", 3)),
	))
	require.NoError(t, r.err)
	assert.Equal(t, []string{"1", "3"}, r.rows["customers"])
	assert.Equal(t, map[string]string{"customers": sp(13), "orders": sp(13)}, r.positions)
}

// Each transaction is decided on its own.
func TestReadShardTables_EachTransactionATableLacksIsSentOnce(t *testing.T) {
	// customers has transaction 13 but neither 11 nor 12.
	customers := ShardTable{Name: "customers", Columns: []string{"id", "name"}, Position: fmt.Sprintf("MySQL56/%s:1-10:13", stepOverUUID)}
	r := stRead(t, []ShardTable{customers, stTable("orders", 10)}, sp(14), rcStream(
		nil,
		soEvents(stFields("customers"), stFields("orders")),
		stTxn(11, stRow("customers", 1)),
		stTxn(12, stRow("customers", 2)),
		stTxn(13, stRow("customers", 3)),
		stTxn(14, stRow("customers", 4)),
	))
	require.NoError(t, r.err)
	assert.Equal(t, []string{"1", "2", "4"}, r.rows["customers"])
	assert.Equal(t, map[string]string{"customers": sp(14), "orders": sp(14)}, r.positions)
}

// The position of a transaction may also come in front of its rows: what a
// table is sent, and its position, are decided when the transaction ends.
func TestReadShardTables_APositionInFrontOfItsRowsIsTheSameTransaction(t *testing.T) {
	r := stRead(t, []ShardTable{stTable("customers", 12), stTable("orders", 10)}, sp(13), rcStream(
		nil,
		soEvents(stFields("customers"), stFields("orders")),
		stOldTxn(11, stRow("customers", 1), stRow("orders", 1)),
		stOldTxn(12, stRow("customers", 2), stRow("orders", 2)),
		stOldTxn(13, stRow("customers", 3), stRow("orders", 3)),
	))
	require.NoError(t, r.err)
	assert.Equal(t, map[string][]string{"customers": {"3"}, "orders": {"1", "2", "3"}}, r.rows)
	assert.Equal(t, map[string]string{"customers": sp(13), "orders": sp(13)}, r.positions)
}

// A transaction that was cut does not move any table: its position may have
// arrived, but not all of its rows.
func TestReadShardTables_ACutTransactionMovesNoTable(t *testing.T) {
	for name, cut := range map[string]*vtgatepb.VStreamResponse{
		"position after the rows":       soEvents(stEvent(binlogdatapb.VEventType_BEGIN), stRow("orders", 2), soVGTID(12)),
		"position in front of the rows": soEvents(soVGTID(12), stEvent(binlogdatapb.VEventType_BEGIN), stRow("orders", 2)),
		// Not cut, but nothing new either: a COMMIT without a position.
		"a COMMIT without a position": soEvents(stEvent(binlogdatapb.VEventType_BEGIN), stEvent(binlogdatapb.VEventType_COMMIT)),
	} {
		t.Run(name, func(t *testing.T) {
			r := stRead(t, []ShardTable{stTable("customers", 10), stTable("orders", 10)}, sp(20), rcStream(
				nil,
				soEvents(stFields("customers"), stFields("orders")),
				stTxn(11, stRow("orders", 1)),
				cut,
			))
			require.ErrorIs(t, r.err, ErrShardTablesStopped)
			assert.Equal(t, map[string]string{"customers": sp(11), "orders": sp(11)}, r.positions)
		})
	}
}

// A table keeps its own position until the stream has passed it.
func TestReadShardTables_ATableAheadKeepsItsPositionWhenTheStreamStopsBehindIt(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	r := stRead(t, []ShardTable{stTable("customers", 12), stTable("orders", 10)}, sp(20), rcStream(
		unavailable,
		soEvents(stFields("customers"), stFields("orders")),
		stTxn(11, stRow("customers", 1), stRow("orders", 1)),
	))
	require.ErrorIs(t, r.err, ErrShardTablesStopped)
	assert.True(t, IsTransientStreamError(r.err), "the cause is kept: %v", r.err)
	assert.Equal(t, map[string][]string{"orders": {"1"}}, r.rows)
	assert.Equal(t, map[string]string{"customers": sp(12), "orders": sp(11)}, r.positions)
	assert.Equal(t, []map[string]string{{"orders": sp(11)}}, r.checkpoints, "only the table that moved")
}

// A transaction that is cut moves no table. What a table that is ahead was
// sent of it is decided per row: the rows of a transaction it has are not
// sent, and those of one it lacks are sent again by the next read.
func TestReadShardTables_ACutTransactionIsDecidedPerRowForATableThatIsAhead(t *testing.T) {
	for n, want := range map[int][]string{11: nil, 13: {"1"}} {
		// customers has transactions up to 12.
		cut := append([]*binlogdatapb.VEvent{stEvent(binlogdatapb.VEventType_BEGIN)}, stStamp(n, stRow("customers", 1))...)
		r := stRead(t, []ShardTable{stTable("customers", 12), stTable("orders", 10)}, sp(20), rcStream(
			nil,
			soEvents(stFields("customers"), stFields("orders")),
			soEvents(append(cut, soVGTID(n))...),
		))
		require.ErrorIs(t, r.err, ErrShardTablesStopped)
		assert.ErrorIs(t, r.err, errStreamEnded)
		assert.Equal(t, want, r.rows["customers"], "transaction %d", n)
		assert.Equal(t, map[string]string{"customers": sp(12), "orders": sp(10)}, r.positions)
		assert.Empty(t, r.checkpoints)
	}
}

// Without the transaction's GTID on a row, whether a table that is ahead has
// the row already cannot be told when it arrives. The stream stops: the row
// is not sent, no rows are held, and no position moves for the transaction.
func TestReadShardTables_ARowWithoutAUsableGTIDForATableThatIsAheadStopsTheStream(t *testing.T) {
	for name, eventGTID := range map[string]string{
		"no GTID":                "",
		"not a GTID":             "garbage",
		"the GTID with a flavor": "MySQL56/" + stepOverUUID + ":12",
	} {
		t.Run(name, func(t *testing.T) {
			row := stRow("customers", 2)
			row.EventGtid = eventGTID
			r := stRead(t, []ShardTable{stTable("customers", 15), stTable("orders", 10)}, sp(20), rcStream(
				nil,
				soEvents(stFields("customers"), stFields("orders")),
				stTxn(11, stRow("orders", 1), stRow("customers", 1)),
				soEvents(stEvent(binlogdatapb.VEventType_BEGIN), row, soVGTID(12), stEvent(binlogdatapb.VEventType_COMMIT)),
				stTxn(13, stRow("orders", 3)),
			))
			require.ErrorIs(t, r.err, ErrShardTablesStopped)
			assert.Contains(t, r.err.Error(), "a row of table customers, which is ahead of the stream, has no usable transaction GTID")
			assert.Equal(t, map[string][]string{"orders": {"1"}}, r.rows)
			assert.Equal(t, map[string]string{"customers": sp(15), "orders": sp(11)}, r.positions)
			assert.Equal(t, []map[string]string{{"orders": sp(11)}}, r.checkpoints)
		})
	}
}

// A table the stream has caught up with needs no GTID on its rows: every
// row is new to it.
func TestReadShardTables_RowsWithoutAGTIDAreSentToTablesThatAreNotAhead(t *testing.T) {
	row := stRow("customers", 1)
	r := stRead(t, []ShardTable{stTable("customers", 10), stTable("orders", 10)}, sp(11), rcStream(
		nil,
		soEvents(stFields("customers"), stFields("orders")),
		soEvents(stEvent(binlogdatapb.VEventType_BEGIN), row, soVGTID(11), stEvent(binlogdatapb.VEventType_COMMIT)),
	))
	require.NoError(t, r.err)
	assert.Equal(t, []string{"1"}, r.rows["customers"])
}

// A DDL's position arrives just before it: the shared stream stops in front
// of that position, for every table.
func TestReadShardTables_StopsInFrontOfADDL(t *testing.T) {
	r := stRead(t, []ShardTable{stTable("customers", 10), stTable("orders", 10)}, sp(20), rcStream(
		nil,
		soEvents(stFields("customers"), stFields("orders")),
		stTxn(11, stRow("customers", 1)),
		soEvents(soVGTID(12), soDDL()),
		stTxn(13, stRow("customers", 2)),
	))
	require.ErrorIs(t, r.err, ErrShardTablesSchemaChange)
	assert.Equal(t, map[string][]string{"customers": {"1"}}, r.rows)
	assert.Equal(t, map[string]string{"customers": sp(11), "orders": sp(11)}, r.positions)
	require.NotEmpty(t, r.checkpoints)
	assert.Equal(t, map[string]string{"customers": sp(11), "orders": sp(11)}, r.checkpoints[len(r.checkpoints)-1])
}

// The DDL's position can also be the shard's current position: the stream
// must not end as complete before it saw the DDL.
func TestReadShardTables_ADDLAtTheStopPositionIsNotPassed(t *testing.T) {
	r := stRead(t, []ShardTable{stTable("customers", 10), stTable("orders", 10)}, sp(12), rcStream(
		nil,
		stTxn(11),
		soEvents(soVGTID(12), soDDL()),
	))
	require.ErrorIs(t, r.err, ErrShardTablesSchemaChange)
	assert.Equal(t, map[string]string{"customers": sp(11), "orders": sp(11)}, r.positions)
}

func TestReadShardTables_NothingNewOpensNoStream(t *testing.T) {
	r := stRead(t, []ShardTable{stTable("customers", 12), stTable("orders", 12)}, sp(12), nil)
	require.NoError(t, r.err)
	assert.Empty(t, r.requests)
	assert.Equal(t, map[string]string{"customers": sp(12), "orders": sp(12)}, r.positions)
	assert.Empty(t, r.checkpoints)
}

func TestReadShardTables_PositionsThatCannotBeOrderedOpenNoStream(t *testing.T) {
	other := ShardTable{Name: "orders", Columns: []string{"id"}, Position: "MySQL56/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1-5"}
	r := stRead(t, []ShardTable{stTable("customers", 10), other}, sp(12), nil)
	require.ErrorIs(t, r.err, ErrShardTablesNotComparable)
	assert.Empty(t, r.requests)
	assert.Equal(t, map[string]string{"customers": sp(10), "orders": other.Position}, r.positions)

	for name, tables := range map[string][]ShardTable{
		"no tables":            nil,
		"a table twice":        {stTable("customers", 10), stTable("customers", 10)},
		"a table in the copy":  {stTable("customers", 10), {Name: "orders", Position: ""}},
		"an unreadable cursor": {stTable("customers", 10), {Name: "orders", Position: "not a position"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := stRead(t, tables, sp(12), nil)
			require.ErrorIs(t, r.err, ErrShardTablesNotComparable)
			assert.Empty(t, r.requests)
		})
	}
}

// A failed Send to Fivetran is not a stream error: the caller must not go on
// to read the tables one by one.
func TestReadShardTables_ARowCallbackErrorIsNotAStreamError(t *testing.T) {
	sendFailed := status.Error(codes.Unavailable, errTransportClosing)
	customers := stTable("customers", 10)
	customers.OnResult = func(*sqltypes.Result, Operation) error { return sendFailed }
	r := stRead(t, []ShardTable{customers, stTable("orders", 10)}, sp(12), rcStream(
		nil,
		soEvents(stFields("customers"), stFields("orders")),
		stTxn(11, stRow("customers", 1)),
	))
	require.Error(t, r.err)
	var handling *eventHandlingError
	require.True(t, errors.As(r.err, &handling), "%v", r.err)
	assert.NotErrorIs(t, r.err, ErrShardTablesStopped)
	assert.False(t, IsTransientStreamError(r.err))
	assert.Equal(t, map[string]string{"customers": sp(10), "orders": sp(10)}, r.positions)
}

// An update for a table that is ahead is sent as an update.
func TestReadShardTables_AnUpdateForATableThatIsAheadIsSentAsAnUpdate(t *testing.T) {
	var updates []string
	// customers has transaction 12 but not 11.
	customers := ShardTable{
		Name: "customers", Columns: []string{"id", "name"}, Position: fmt.Sprintf("MySQL56/%s:1-10:12", stepOverUUID),
		OnUpdate: func(upd *UpdatedRow) error {
			updates = append(updates, upd.Before.Rows[0][0].ToString()+">"+upd.After.Rows[0][0].ToString())
			return nil
		},
	}
	update := func(id int) *binlogdatapb.VEvent {
		event := stRow("customers", id)
		event.RowEvent.RowChanges[0].Before = event.RowEvent.RowChanges[0].After
		return event
	}
	r := stRead(t, []ShardTable{customers, stTable("orders", 10)}, sp(12), rcStream(
		nil,
		soEvents(stFields("customers"), stFields("orders")),
		stTxn(11, update(1)),
		stTxn(12, update(2)),
	))
	require.NoError(t, r.err)
	assert.Equal(t, []string{"1>1"}, updates)
}

// A table's own name can have a dot in it: its rows are its own, not those
// of the table named after the last dot.
func TestReadShardTables_ATableNameWithADotGetsItsOwnRows(t *testing.T) {
	r := stRead(t, []ShardTable{stTable("a.b", 10), stTable("b", 10)}, sp(12), rcStream(
		nil,
		soEvents(stFields("a.b"), stFields("b")),
		stTxn(11, stRow("a.b", 1), stRow("b", 2)),
		stTxn(12, stRow("a.b", 3)),
	))
	require.NoError(t, r.err)
	assert.Equal(t, map[string][]string{"a.b": {"1", "3"}, "b": {"2"}}, r.rows)
}

func TestHandleVStreamRows_OnlyTheKeyspaceIsTakenOffTheTableName(t *testing.T) {
	fieldsByTable := map[string][]*query.Field{}
	cacheVStreamFields(fieldsByTable, "ks.a.b", soOldFields)
	event := stRow("x", 1).RowEvent
	event.TableName = "ks.a.b"
	for table, want := range map[string]int{"a.b": 1, "b": 0} {
		sent := 0
		n, err := handleVStreamRows("ks", table, event, fieldsByTable, func(*sqltypes.Result, Operation) error {
			sent++
			return nil
		}, nil)
		require.NoError(t, err)
		assert.Equal(t, want, n, table)
		assert.Equal(t, want, sent, table)
	}
}

// With UseReplica the shared stream reads from a replica, as Read does.
func TestReadShardTables_UseReplicaReadsFromAReplica(t *testing.T) {
	for useReplica, want := range map[bool]topodatapb.TabletType{false: topodatapb.TabletType_PRIMARY, true: topodatapb.TabletType_REPLICA} {
		var got []topodatapb.TabletType
		vc := &vstreamConnectionMock{
			vstreamFn: func(ctx context.Context, in *vtgatepb.VStreamRequest, opts ...grpc.CallOption) (vtgateservicepb.Vitess_VStreamClient, error) {
				got = append(got, in.TabletType)
				if in.Vgtid.ShardGtids[0].Gtid == "current" {
					return &vstreamClientMock{responses: []*vtgatepb.VStreamResponse{soEvents(stVGTID(sp(11)))}}, nil
				}
				return rcStream(nil, stTxn(11)), nil
			},
		}
		ped := connectClient{}
		ped.vstreamClientFn = func(ctx context.Context, ps PlanetScaleSource) (vstreamClient, error) { return vc, nil }
		_, err := ped.ReadShardTables(context.Background(), &dbLogger{}, PlanetScaleSource{Database: "connect-test", UseReplica: useReplica}, "connect-test", "-",
			[]ShardTable{stTable("customers", 10), stTable("orders", 10)}, nil)
		require.NoError(t, err)
		assert.Equal(t, []topodatapb.TabletType{want, want}, got, "the position check and the stream, UseReplica %v", useReplica)
	}
}

// The positions are checkpointed while the stream runs, not only at its end.
func TestReadShardTables_CheckpointsWhileTheStreamRuns(t *testing.T) {
	withCheckpointSettings(t, 0, time.Nanosecond)
	r := stRead(t, []ShardTable{stTable("customers", 10), stTable("orders", 10)}, sp(13), rcStream(
		nil,
		soEvents(stFields("customers"), stFields("orders")),
		stTxn(11, stRow("customers", 1)),
		stTxn(12, stRow("orders", 2)),
		stTxn(13, stRow("orders", 3)),
	))
	require.NoError(t, r.err)
	both := func(n int) map[string]string { return map[string]string{"customers": sp(n), "orders": sp(n)} }
	assert.Equal(t, []map[string]string{both(11), both(12), both(13)}, r.checkpoints)
}

// OTHER ends a statement that has no transaction: its position counts.
func TestReadShardTables_AnOtherEventMovesThePositions(t *testing.T) {
	r := stRead(t, []ShardTable{stTable("customers", 10), stTable("orders", 10)}, sp(12), rcStream(
		nil,
		soEvents(stFields("customers"), stFields("orders")),
		stTxn(11, stRow("customers", 1)),
		soEvents(soVGTID(12), stEvent(binlogdatapb.VEventType_OTHER)),
	))
	require.NoError(t, r.err)
	assert.Equal(t, map[string]string{"customers": sp(12), "orders": sp(12)}, r.positions)
}

// The copy progress of a table is matched by its whole name too: `a.b` has
// its own, and it is not `b`'s.
func TestCopyProgressIsMatchedByTheWholeTableName(t *testing.T) {
	lastPK := sqltypes.ResultToProto3(sqltypes.MakeTestResult(sqltypes.MakeTestFields("id", "int64"), "7"))
	cursor := &psdbconnect.TableCursor{Keyspace: "ks", Shard: "-", Position: sp(10)}
	for _, tt := range []struct {
		eventTable, table string
		want              bool
	}{
		{"a.b", "a.b", true},
		{"ks.a.b", "a.b", true},
		{"a.b", "b", false},
		{"ks.a.b", "b", false},
		{"b", "b", true},
		{"ks.b", "b", true},
	} {
		name := tt.eventTable + " for " + tt.table
		next, err := tableCursorFromLastPK(cursor, &binlogdatapb.LastPKEvent{TableLastPK: &binlogdatapb.TableLastPK{TableName: tt.eventTable, Lastpk: lastPK}}, tt.table)
		require.NoError(t, err, name)
		assert.Equal(t, tt.want, next.LastKnownPk != nil, name)

		got := lastKnownPKForTable([]*binlogdatapb.TableLastPK{{TableName: tt.eventTable, Lastpk: lastPK}}, "ks", tt.table)
		assert.Equal(t, tt.want, got != nil, name)
	}
}

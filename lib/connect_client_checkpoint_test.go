package lib

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtgateservicepb "vitess.io/vitess/go/vt/proto/vtgateservice"
)

func withCheckpointSettings(t *testing.T, rows int, interval time.Duration) {
	t.Helper()
	originalRows, originalInterval := cursorCheckpointRows, cursorCheckpointInterval
	cursorCheckpointRows, cursorCheckpointInterval = rows, interval
	t.Cleanup(func() {
		cursorCheckpointRows, cursorCheckpointInterval = originalRows, originalInterval
	})
}

func TestShouldCheckpointCursor(t *testing.T) {
	withCheckpointSettings(t, 1000, defaultCursorCheckpointInterval)
	start := &psdbconnect.TableCursor{Shard: "-", Keyspace: "ks", Position: "A"}
	moved := &psdbconnect.TableCursor{Shard: "-", Keyspace: "ks", Position: "B"}
	copying := &psdbconnect.TableCursor{Shard: "-", Keyspace: "ks", Position: "A", LastKnownPk: testLastKnownPK("5")}
	empty := &psdbconnect.TableCursor{Shard: "-", Keyspace: "ks"}
	recent := time.Now()
	old := time.Now().Add(-61 * time.Minute)

	tests := []struct {
		name             string
		tc, checkpointed *psdbconnect.TableCursor
		records          int
		last             time.Time
		stopAtDDL        bool
		inCopy, copyDone bool
		want             bool
	}{
		{"nil cursor", nil, start, 0, old, false, false, false, false},
		{"no progress at all", empty, empty, 5000, old, false, true, false, false},
		{"cursor unchanged since the last checkpoint", start, start, 5000, old, false, false, false, false},
		{"binlog phase within the hour", moved, start, 5000, recent, false, false, false, false},
		{"binlog phase after an hour", moved, start, 0, old, false, false, false, true},
		{"binlog phase on a step-over stream", moved, start, 5000, old, true, false, false, false},
		{"copy finished", moved, copying, 0, recent, false, false, true, true},
		{"copy finished on a step-over stream", moved, copying, 0, recent, true, false, true, false},
		{"copy below the row threshold within the hour", copying, start, 10, recent, false, true, false, false},
		{"copy at the row threshold", copying, start, 1000, recent, false, true, false, true},
		{"copy after an hour without rows for the table", copying, start, 0, old, false, true, false, true},
		{"copy not done, cursor without LastKnownPk", moved, start, 5000, old, false, true, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, shouldCheckpointCursor(tt.tc, tt.checkpointed, tt.records, tt.last, tt.stopAtDDL, tt.inCopy, tt.copyDone))
		})
	}
}

func TestResumableAfterWindow(t *testing.T) {
	binlog := &psdbconnect.TableCursor{Shard: "-", Keyspace: "ks", Position: "A"}
	moved := &psdbconnect.TableCursor{Shard: "-", Keyspace: "ks", Position: "B"}
	copying := &psdbconnect.TableCursor{Shard: "-", Keyspace: "ks", Position: "A", LastKnownPk: testLastKnownPK("5")}
	empty := &psdbconnect.TableCursor{Shard: "-", Keyspace: "ks"}
	assert.True(t, resumableAfterWindow(binlog, moved, false), "binlog window")
	assert.True(t, resumableAfterWindow(empty, copying, false), "copy window with a LastKnownPk")
	assert.False(t, resumableAfterWindow(empty, moved, false), "copy window ended without a LastKnownPk")
	assert.False(t, resumableAfterWindow(copying, moved, false), "copy window ended without a LastKnownPk")
	assert.False(t, resumableAfterWindow(binlog, empty, false), "no progress")
	assert.True(t, resumableAfterWindow(empty, moved, true), "the copy completed in the window")
	assert.True(t, resumableAfterWindow(copying, moved, true), "the copy completed in the window")
	assert.False(t, resumableAfterWindow(empty, empty, true), "no progress")
}

// The interval checkpoint restarts with every stream, and a stream lasts one
// read window at most: the default has to pass well inside the longest
// window, or it never fires and the only checkpoint is the one at the end of
// the window, which is later than Fivetran's hour.
func TestDefaultCheckpointIntervalFitsInsideTheLongestReadWindow(t *testing.T) {
	assert.Equal(t, defaultCursorCheckpointInterval, cursorCheckpointInterval)
	assert.Positive(t, defaultCursorCheckpointInterval)
	assert.LessOrEqual(t, 2*defaultCursorCheckpointInterval, maxReadWindow)
}

func replicationVGTID(position string) *binlogdatapb.VEvent {
	return vstreamVGtidEventFromCursor("customers", &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: position})
}

func runReplicationSync(t *testing.T, stopAtDDL bool, events ...[]*binlogdatapb.VEvent) ([]*psdbconnect.TableCursor, *psdbconnect.TableCursor, error) {
	t.Helper()
	testFields := sqltypes.MakeTestFields("id|name", "int64|varbinary")
	rows := sqltypes.ResultToProto3(sqltypes.MakeTestResult(testFields, "1|first")).Rows
	responses := []*vtgatepb.VStreamResponse{{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "connect-test.customers", Fields: testFields}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "connect-test.customers", RowChanges: []*binlogdatapb.RowChange{{After: rows[0]}}}},
	}}}
	for _, e := range events {
		responses = append(responses, &vtgatepb.VStreamResponse{Events: e})
	}
	vc := &vstreamConnectionMock{
		vstreamFn: func(ctx context.Context, in *vtgatepb.VStreamRequest, opts ...grpc.CallOption) (vtgateservicepb.Vitess_VStreamClient, error) {
			return &vstreamClientMock{responses: responses}, nil
		},
	}
	ped := connectClient{vstreamClientFn: func(ctx context.Context, ps PlanetScaleSource) (vstreamClient, error) { return vc, nil }}
	var checkpoints []*psdbconnect.TableCursor
	start := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: "START_GTID"}
	tc, err := ped.sync(context.Background(), &dbLogger{}, "customers", []string{"id", "name"}, stopAtDDL, nil, start, "STOP_GTID",
		PlanetScaleSource{Database: "connect-test"}, psdbconnect.TabletType_primary, time.Minute,
		func(*sqltypes.Result, Operation) error { return nil },
		func(c *psdbconnect.TableCursor) error {
			checkpoints = append(checkpoints, cloneTableCursor(c))
			return nil
		}, nil)
	return checkpoints, tc, err
}

func positions(cursors []*psdbconnect.TableCursor) []string {
	var out []string
	for _, c := range cursors {
		out = append(out, c.Position)
	}
	return out
}

// The binlog phase checkpoints once the interval (an hour, shortened here)
// has passed, so a long incremental read is not left without a checkpoint
// until it ends.
func TestSync_CheckpointsVGTIDProgressAfterInterval(t *testing.T) {
	withCheckpointSettings(t, 1000, time.Nanosecond)
	checkpoints, tc, err := runReplicationSync(
		t, false,
		[]*binlogdatapb.VEvent{replicationVGTID("MID_GTID")},
		[]*binlogdatapb.VEvent{replicationVGTID("MID_GTID")},
		[]*binlogdatapb.VEvent{replicationVGTID("STOP_GTID")},
		[]*binlogdatapb.VEvent{replicationVGTID("AFTER_STOP_GTID")},
	)
	assert.True(t, errors.Is(err, io.EOF))
	assert.Equal(t, "AFTER_STOP_GTID", tc.Position)
	// Once per position: an unchanged cursor is not checkpointed again.
	assert.Equal(t, []string{"MID_GTID", "STOP_GTID", "AFTER_STOP_GTID"}, positions(checkpoints))
}

// A TrackedStepOver stream (stopAtDDL) is never checkpointed before it passes
// the schema change: the next sync must resume from the verified cursor.
func TestSync_NoIntervalCheckpointOnStepOverStream(t *testing.T) {
	withCheckpointSettings(t, 1000, time.Nanosecond)
	checkpoints, tc, err := runReplicationSync(
		t, true,
		[]*binlogdatapb.VEvent{replicationVGTID("MID_GTID")},
		[]*binlogdatapb.VEvent{replicationVGTID("DDL_GTID"), {Type: binlogdatapb.VEventType_DDL, Statement: "alter table customers add column c int"}},
	)
	assert.True(t, errors.Is(err, errPassedSchemaChange))
	assert.Equal(t, "DDL_GTID", tc.Position)
	assert.Empty(t, checkpoints)
}

// Every read window that times out after progress is checkpointed: the
// windows grow up to an hour each and sync's own interval restarts with each.
func TestRead_CheckpointsEachProgressingTimeoutWindow(t *testing.T) {
	withCheckpointSettings(t, 1000, defaultCursorCheckpointInterval)
	ped := connectClient{}
	getKeyspaceTableColumnsFunc := func(ctx context.Context, keyspaceName string, tableName string) ([]MysqlColumn, error) {
		return []MysqlColumn{{Name: "id", Type: "bigint", IsPrimaryKey: true}}, nil
	}
	mysqlClient := NewTestMysqlClient(getKeyspaceTableColumnsFunc)
	ped.Mysql = &mysqlClient

	stopCursor := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: "STOP_GTID"}
	afterStopCursor := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: "AFTER_STOP_GTID"}
	testFields := sqltypes.MakeTestFields("id|name", "int64|varbinary")
	const windows = 3
	attempts := 0
	cc := clientConnectionMock{
		syncFn: func(ctx context.Context, in *psdbconnect.SyncRequest, opts ...grpc.CallOption) (psdbconnect.Connect_SyncClient, error) {
			if in.Cursor.Position == "current" {
				return &connectSyncClientMock{syncResponses: []*psdbconnect.SyncResponse{{Cursor: stopCursor}}}, nil
			}
			attempts++
			if attempts <= windows {
				lastPK := fmt.Sprintf("%d", attempts)
				sent := false
				return &connectSyncClientMock{recvFn: func() (*psdbconnect.SyncResponse, error) {
					if !sent {
						sent = true
						return &psdbconnect.SyncResponse{
							Result: []*query.QueryResult{sqltypes.ResultToProto3(sqltypes.MakeTestResult(testFields, lastPK+"|copied"))},
							Cursor: &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: "COPY_GTID", LastKnownPk: testLastKnownPK(lastPK)},
						}, nil
					}
					return nil, status.Error(codes.DeadlineExceeded, "server deadline")
				}}, nil
			}
			return &connectSyncClientMock{syncResponses: []*psdbconnect.SyncResponse{{Cursor: stopCursor}, {Cursor: afterStopCursor}}}, nil
		},
	}
	ped.clientFn = func(ctx context.Context, ps PlanetScaleSource) (psdbconnect.ConnectClient, error) { return &cc, nil }

	var checkpoints []*psdbconnect.TableCursor
	sc, err := ped.Read(context.Background(), &dbLogger{}, PlanetScaleSource{Database: "connect-test"}, "customers", []string{"id"},
		&psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"},
		func(*sqltypes.Result, Operation) error { return nil },
		func(c *psdbconnect.TableCursor) error {
			checkpoints = append(checkpoints, cloneTableCursor(c))
			return nil
		}, nil)
	assert.NoError(t, err)
	assert.NotNil(t, sc)
	// One per window, then the end of the copy and the end of the stream.
	if assert.Len(t, checkpoints, windows+2) {
		for i := 0; i < windows; i++ {
			assert.True(t, proto.Equal(testLastKnownPK(fmt.Sprintf("%d", i+1)), checkpoints[i].LastKnownPk), "window %d", i+1)
		}
		assert.Equal(t, stopCursor.Position, checkpoints[windows].Position)
		assert.Nil(t, checkpoints[windows].LastKnownPk)
		assert.Equal(t, afterStopCursor.Position, checkpoints[windows+1].Position)
		assert.Nil(t, checkpoints[windows+1].LastKnownPk)
	}
}

func copyVGTID(position, lastPK string) *binlogdatapb.VEvent {
	return vstreamVGtidEventFromCursor("customers", &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: position, LastKnownPk: testLastKnownPK(lastPK)})
}

func runCopySync(t *testing.T, events ...[]*binlogdatapb.VEvent) ([]*psdbconnect.TableCursor, error) {
	t.Helper()
	var responses []*vtgatepb.VStreamResponse
	for _, e := range events {
		responses = append(responses, &vtgatepb.VStreamResponse{Events: e})
	}
	vc := &vstreamConnectionMock{
		vstreamFn: func(ctx context.Context, in *vtgatepb.VStreamRequest, opts ...grpc.CallOption) (vtgateservicepb.Vitess_VStreamClient, error) {
			return &vstreamClientMock{responses: responses}, nil
		},
	}
	ped := connectClient{vstreamClientFn: func(ctx context.Context, ps PlanetScaleSource) (vstreamClient, error) { return vc, nil }}
	var checkpoints []*psdbconnect.TableCursor
	_, err := ped.sync(context.Background(), &dbLogger{}, "customers", []string{"id", "name"}, false, nil,
		&psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}, "STOP_GTID",
		PlanetScaleSource{Database: "connect-test"}, psdbconnect.TabletType_primary, time.Minute,
		func(*sqltypes.Result, Operation) error { return nil },
		func(c *psdbconnect.TableCursor) error {
			checkpoints = append(checkpoints, cloneTableCursor(c))
			return nil
		}, nil)
	return checkpoints, err
}

// The end of the table's copy is checkpointed right away, also when the
// stream goes on in the binlog phase, and not checkpointed again at the
// stream's end if the cursor did not move. vtgate signals it with the first
// VGTID whose TablePKs no longer has the table (it merges vttablet's completed
// LASTPK into that VGTID).
func TestSync_CheckpointsWhenTheCopyCompletes(t *testing.T) {
	withCheckpointSettings(t, 1000, defaultCursorCheckpointInterval)
	checkpoints, err := runCopySync(
		t,
		[]*binlogdatapb.VEvent{copyVGTID("COPY_GTID", "2")},
		[]*binlogdatapb.VEvent{replicationVGTID("COPY_DONE_GTID")},
		[]*binlogdatapb.VEvent{replicationVGTID("STOP_GTID")},
		[]*binlogdatapb.VEvent{replicationVGTID("AFTER_STOP_GTID")},
	)
	assert.True(t, errors.Is(err, io.EOF))
	if assert.Len(t, checkpoints, 2) {
		assert.Equal(t, "COPY_DONE_GTID", checkpoints[0].Position)
		assert.Nil(t, checkpoints[0].LastKnownPk)
		assert.Equal(t, "AFTER_STOP_GTID", checkpoints[1].Position)
	}
}

// COPY_COMPLETED ends the stream with one checkpoint of the final cursor.
func TestSync_CopyCompletedCheckpointsOnce(t *testing.T) {
	withCheckpointSettings(t, 1000, defaultCursorCheckpointInterval)
	checkpoints, err := runCopySync(
		t,
		[]*binlogdatapb.VEvent{copyVGTID("COPY_GTID", "2")},
		[]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_COPY_COMPLETED}, replicationVGTID("AFTER_COPY_GTID")},
	)
	assert.True(t, errors.Is(err, io.EOF))
	if assert.Len(t, checkpoints, 1) {
		assert.Equal(t, "AFTER_COPY_GTID", checkpoints[0].Position)
		assert.Nil(t, checkpoints[0].LastKnownPk)
	}
}

// During the copy, a VGTID without the table's LastKnownPk (before its first
// LASTPK) is never checkpointed, even after the interval: the next sync would
// skip the rest of the copy.
func TestSync_NoCheckpointOfCopyCursorWithoutLastKnownPK(t *testing.T) {
	withCheckpointSettings(t, 1000, time.Nanosecond)
	checkpoints, err := runCopySync(
		t,
		[]*binlogdatapb.VEvent{replicationVGTID("SNAPSHOT_GTID")},
		[]*binlogdatapb.VEvent{copyVGTID("COPY_GTID", "2")},
	)
	assert.Error(t, err)
	if assert.Len(t, checkpoints, 1) {
		assert.Equal(t, "COPY_GTID", checkpoints[0].Position)
		assert.NotNil(t, checkpoints[0].LastKnownPk)
	}
}

// A reduced TrackedStepOver stream whose read window times out after progress
// is not checkpointed at the end of the window, nor by the hourly interval:
// nothing between the reduced stream's start and the cut-over is saved.
func TestRead_TrackedStepOverTimeoutWindowDoesNotCheckpoint(t *testing.T) {
	withCheckpointSettings(t, 1000, time.Nanosecond)
	sent := 0
	reducedThenTimeout := &vstreamClientMock{recvFn: func() (*vtgatepb.VStreamResponse, error) {
		sent++
		switch sent {
		case 1:
			return soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(12)), nil
		case 2:
			return soEvents(soVGTID(13)), nil
		}
		return nil, status.Error(codes.DeadlineExceeded, "server deadline")
	}}
	r := soRead(
		t, soCtx(20), 18, soAll,
		soErrStream(stepOverMissingColumn("added_col")),
		reducedThenTimeout,
		soReducedToDDL(15),
		soFullToStop(18),
	)
	assert.NoError(t, r.err)
	for _, c := range r.checkpoints {
		assert.NotContains(t, []string{sp(11), sp(12), sp(13)}, c, "checkpoint inside the reduced stream")
	}
	assert.Contains(t, r.checkpoints, sp(15), "the cut-over is checkpointed once passed")
}

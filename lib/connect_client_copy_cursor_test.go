package lib

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtgateservicepb "vitess.io/vitess/go/vt/proto/vtgateservice"
)

// copyStartVGTID is the VGTID vtgate sends when vttablet starts copying a
// table (uvstreamer.sendFieldEvent: BEGIN, FIELD, then the snapshot GTID),
// before the first LASTPK: its TablePKs has no entry for the table yet.
func copyStartVGTID(position string) *binlogdatapb.VEvent {
	return &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{ShardGtids: []*binlogdatapb.ShardGtid{{
		Keyspace: "connect-test", Shard: "-", Gtid: position,
	}}}}
}

func copyFieldEvent() *binlogdatapb.VEvent {
	return &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{
		TableName: "connect-test.customers", Fields: sqltypes.MakeTestFields("id|name", "int64|varbinary"),
	}}
}

type copySyncResult struct {
	cursor      *psdbconnect.TableCursor
	checkpoints []*psdbconnect.TableCursor
	err         error
}

func runFreshCopySync(t *testing.T, stop string, recv func(n int) (*vtgatepb.VStreamResponse, error)) copySyncResult {
	t.Helper()
	n := 0
	vc := &vstreamConnectionMock{
		vstreamFn: func(ctx context.Context, in *vtgatepb.VStreamRequest, opts ...grpc.CallOption) (vtgateservicepb.Vitess_VStreamClient, error) {
			return &vstreamClientMock{recvFn: func() (*vtgatepb.VStreamResponse, error) {
				n++
				return recv(n)
			}}, nil
		},
	}
	ped := connectClient{vstreamClientFn: func(ctx context.Context, ps PlanetScaleSource) (vstreamClient, error) { return vc, nil }}
	var r copySyncResult
	r.cursor, r.err = ped.sync(context.Background(), &dbLogger{}, "customers", []string{"id", "name"}, false, nil,
		&psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}, stop,
		PlanetScaleSource{Database: "connect-test"}, psdbconnect.TabletType_primary, time.Minute,
		func(*sqltypes.Result, Operation) error { return nil },
		func(c *psdbconnect.TableCursor) error {
			r.checkpoints = append(r.checkpoints, cloneTableCursor(c))
			return nil
		}, nil)
	return r
}

func assertNoCopyCursorWithoutLastKnownPK(t *testing.T, cursors ...*psdbconnect.TableCursor) {
	t.Helper()
	for _, c := range cursors {
		if c != nil && c.Position != "" {
			assert.NotNil(t, c.LastKnownPk, "copy cursor at %s without LastKnownPk: resuming there would skip the rest of the copy", c.Position)
		}
	}
}

// A read window that ends (here: times out) after the copy started but before
// its first LASTPK hands back the cursor it started from, not the snapshot
// position without a LastKnownPk: the next window would stream the binlog
// from there and never copy the table.
func TestSync_CopyStartVGTIDIsNotACursor(t *testing.T) {
	r := runFreshCopySync(t, "STOP_GTID", func(n int) (*vtgatepb.VStreamResponse, error) {
		if n == 1 {
			return &vtgatepb.VStreamResponse{Events: []*binlogdatapb.VEvent{copyFieldEvent(), copyStartVGTID("SNAPSHOT_GTID")}}, nil
		}
		return nil, status.Error(codes.DeadlineExceeded, "server deadline")
	})
	assert.Equal(t, codes.DeadlineExceeded, status.Code(r.err))
	assert.Empty(t, r.cursor.Position)
	assert.Nil(t, r.cursor.LastKnownPk)
	assert.Empty(t, r.checkpoints)
}

// The copy's snapshot position can be the stop position (no writes since the
// peek). The end-of-stream check must not take a later VGTID without the
// table's LastKnownPk for the end of the read: that saved (and returned) a
// copy cursor without LastKnownPk, so the rest of the copy was skipped.
func TestSync_EndOfStreamDoesNotSaveCopyCursorWithoutLastKnownPK(t *testing.T) {
	r := runFreshCopySync(t, "SNAPSHOT_GTID", func(n int) (*vtgatepb.VStreamResponse, error) {
		switch n {
		case 1:
			return &vtgatepb.VStreamResponse{Events: []*binlogdatapb.VEvent{copyFieldEvent(), copyStartVGTID("SNAPSHOT_GTID")}}, nil
		case 2:
			return &vtgatepb.VStreamResponse{Events: []*binlogdatapb.VEvent{copyFieldEvent(), copyStartVGTID("LATER_GTID")}}, nil
		}
		return nil, io.EOF
	})
	assert.False(t, errors.Is(r.err, io.EOF), "the read must not count as complete: %v", r.err)
	assertNoCopyCursorWithoutLastKnownPK(t, append(r.checkpoints, r.cursor)...)
}

// Once the copy made progress, the VGTIDs carry the table's LastKnownPk and
// the cursor moves with them as before.
func TestSync_CopyCursorMovesOnceItHasALastKnownPK(t *testing.T) {
	withCheckpointSettings(t, 1, defaultCursorCheckpointInterval)
	rows := sqltypes.ResultToProto3(sqltypes.MakeTestResult(sqltypes.MakeTestFields("id|name", "int64|varbinary"), "1|first")).Rows
	r := runFreshCopySync(t, "STOP_GTID", func(n int) (*vtgatepb.VStreamResponse, error) {
		switch n {
		case 1:
			return &vtgatepb.VStreamResponse{Events: []*binlogdatapb.VEvent{copyFieldEvent(), copyStartVGTID("SNAPSHOT_GTID")}}, nil
		case 2:
			return &vtgatepb.VStreamResponse{Events: []*binlogdatapb.VEvent{
				{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "connect-test.customers", RowChanges: []*binlogdatapb.RowChange{{After: rows[0]}}}},
				copyVGTID("SNAPSHOT_GTID", "1"),
			}}, nil
		}
		return nil, status.Error(codes.DeadlineExceeded, "server deadline")
	})
	assert.Equal(t, "SNAPSHOT_GTID", r.cursor.Position)
	assert.NotNil(t, r.cursor.LastKnownPk)
	if assert.Len(t, r.checkpoints, 1) {
		assert.NotNil(t, r.checkpoints[0].LastKnownPk)
	}
}

// An empty table: the copy sends its snapshot VGTID and COPY_COMPLETED but no
// LastKnownPk. Its last VGTID is the cursor the stream ends with.
func TestSync_EmptyTableCopyEndsAtItsLastVGTID(t *testing.T) {
	r := runFreshCopySync(t, "STOP_GTID", func(n int) (*vtgatepb.VStreamResponse, error) {
		switch n {
		case 1:
			return &vtgatepb.VStreamResponse{Events: []*binlogdatapb.VEvent{copyFieldEvent(), copyStartVGTID("SNAPSHOT_GTID")}}, nil
		case 2:
			return &vtgatepb.VStreamResponse{Events: []*binlogdatapb.VEvent{copyStartVGTID("SNAPSHOT_GTID"), {Type: binlogdatapb.VEventType_COPY_COMPLETED}}}, nil
		}
		return nil, io.EOF
	})
	assert.True(t, errors.Is(r.err, io.EOF))
	assert.Equal(t, "SNAPSHOT_GTID", r.cursor.Position)
	assert.Nil(t, r.cursor.LastKnownPk)
	if assert.Len(t, r.checkpoints, 1) {
		assert.Equal(t, "SNAPSHOT_GTID", r.checkpoints[0].Position)
	}
}

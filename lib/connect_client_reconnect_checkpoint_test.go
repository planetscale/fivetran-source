package lib

import (
	"context"
	"testing"
	"time"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
)

func rcPositions(cursors []*psdbconnect.TableCursor) []string {
	var out []string
	for _, c := range cursors {
		out = append(out, c.Position)
	}
	return out
}

func TestRead_ReconnectCheckpointsTheProgressBeforeTheBackoff(t *testing.T) {
	withStreamReconnect(t, time.Minute)
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	r := rcRead(
		t, context.Background(), spCursor(10), 20, nil,
		rcStream(unavailable, soEvents(soVGTID(12))),
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	// sync's own checkpoints restart with each stream: the reconnect
	// checkpoints the progress (12) itself.
	assert.Equal(t, []string{sp(12), sp(21)}, rcPositions(r.checkpoints))
}

func TestRead_ReconnectProgressIsKeptWhenTheBudgetRunsOut(t *testing.T) {
	clock := withStreamReconnect(t, 5*time.Second)
	var checkpointsAtSleep [][]string
	var r rcResult
	clock.onSleep = func(int) error {
		checkpointsAtSleep = append(checkpointsAtSleep, rcPositions(r.checkpoints))
		return nil
	}
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	rcReadInto(
		t, &r, context.Background(), spCursor(10), 20, nil,
		rcStream(unavailable, soEvents(soFields(soOldFields), rcRow(1), soVGTID(12))),
		soErrStream(unavailable),
		soErrStream(unavailable),
	)
	// Read fails as before (the caller does not keep its cursor), but the
	// progress was checkpointed before the first backoff.
	assert.Equal(t, codes.Unavailable, status.Code(r.err))
	assert.Equal(t, []string{sp(12)}, rcPositions(r.checkpoints), "once: no new checkpoint without progress")
	assert.Equal(t, [][]string{{sp(12)}, {sp(12)}}, checkpointsAtSleep, "before the first backoff")
	assert.Equal(t, []time.Duration{time.Second, 2 * time.Second}, clock.sleeps)
}

func TestRead_ReconnectDuringAFreshCopyNeverCheckpointsABinlogPosition(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	fresh := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	r := rcRead(
		t, context.Background(), fresh, 20, nil,
		// The copy's snapshot GTID, then vtgate goes away before any row.
		rcStream(unavailable, soEvents(rcCopyVGTID(15, ""), soFields(soOldFields))),
		// Again, after two rows with a LastKnownPk.
		rcStream(unavailable, soEvents(rcCopyVGTID(16, ""), soFields(soOldFields), rcRow(1), rcRow(2), rcCopyVGTID(16, "2"))),
		rcStream(
			nil,
			soEvents(soFields(soOldFields), rcRow(3), rcCopyVGTID(16, "3")),
			soEvents(rcCopyVGTID(16, "")),
			soEvents(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COPY_COMPLETED}),
		),
	)
	require.NoError(t, r.err)
	assert.Equal(t, []time.Duration{time.Second, time.Second}, clock.sleeps, "the second stream made progress")
	require.Len(t, r.requests, 3)
	assert.Equal(t, "", r.requests[1].gtid, "the copy starts again, not a binlog stream from the snapshot GTID")
	assert.Equal(t, "", r.requests[1].lastPK)
	assert.Equal(t, sp(16), r.requests[2].gtid)
	assert.Equal(t, "2", r.requests[2].lastPK)
	for _, c := range r.checkpoints {
		if c.LastKnownPk == nil {
			assert.Equal(t, sp(16), c.Position, "only the completed copy's position is checkpointed without a LastKnownPk")
		}
	}
	require.NotEmpty(t, r.checkpoints)
	assert.Equal(t, "2", string(r.checkpoints[0].LastKnownPk.Rows[0].Values), "the reconnect checkpoints the copy's progress")
	last := r.checkpoints[len(r.checkpoints)-1]
	assert.Equal(t, sp(16), last.Position)
	assert.Nil(t, last.LastKnownPk)
}

// The copy completed (vtgate's VGTID without the table's LastKnownPk) but the
// stream failed before COPY_COMPLETED: sync checkpointed the completed copy,
// and the reconnect resumes from that position in the binlog. It does not go
// back into the copy, which would move the saved state behind the checkpoint.
func TestRead_ReconnectAfterTheCopyCompletedResumesInTheBinlog(t *testing.T) {
	withStreamReconnect(t, time.Minute)
	copyAt := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: sp(15), LastKnownPk: testLastKnownPK("2")}
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	r := rcRead(
		t, context.Background(), copyAt, 20, nil,
		rcStream(unavailable, soEvents(soFields(soOldFields), rcRow(3), rcCopyVGTID(15, "3")), soEvents(rcCopyVGTID(15, ""))),
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	require.Len(t, r.requests, 2)
	assert.Equal(t, rcRequest{gtid: sp(15), lastPK: "", filter: r.requests[0].filter}, r.requests[1], "the binlog from the completed copy's position")
	require.NotEmpty(t, r.checkpoints)
	assert.Equal(t, 1, r.rows, "the copy's tail is not read again")
	for _, c := range r.checkpoints {
		assert.Nil(t, c.LastKnownPk, "no checkpoint goes back into the copy")
	}
	assert.Equal(t, sp(15), r.checkpoints[0].Position, "sync checkpointed the completed copy")
	assert.Equal(t, sp(21), r.cursor.Position)
}

// The same for a Read that started the copy itself: going back to where the
// stream started would copy the whole table again at a new snapshot, without
// a truncate, so a row deleted between the two snapshots would stay in the
// destination.
func TestRead_ReconnectAfterAFreshCopyCompletedDoesNotCopyTheTableAgain(t *testing.T) {
	withStreamReconnect(t, time.Minute)
	fresh := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	r := rcRead(
		t, context.Background(), fresh, 20, nil,
		rcStream(unavailable,
			soEvents(rcCopyVGTID(15, ""), soFields(soOldFields), rcRow(1), rcRow(2), rcCopyVGTID(15, "2")),
			soEvents(rcCopyVGTID(15, ""))),
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	require.Len(t, r.requests, 2)
	assert.Equal(t, rcRequest{gtid: sp(15), lastPK: "", filter: r.requests[0].filter}, r.requests[1], "not a new copy")
	assert.Equal(t, 2, r.rows)
	assert.Equal(t, sp(21), r.cursor.Position)
}

// A copy that is cut while it still has rows to copy goes on from its last
// LastKnownPk, as before.
func TestRead_ReconnectBeforeTheCopyCompletedResumesTheCopy(t *testing.T) {
	withStreamReconnect(t, time.Minute)
	fresh := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	r := rcRead(
		t, context.Background(), fresh, 20, nil,
		rcStream(unavailable, soEvents(rcCopyVGTID(15, ""), soFields(soOldFields), rcRow(1), rcRow(2), rcCopyVGTID(15, "2"))),
		rcStream(nil,
			soEvents(soFields(soOldFields), rcRow(3), rcCopyVGTID(15, "3")),
			soEvents(rcCopyVGTID(15, "")),
			soEvents(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COPY_COMPLETED})),
	)
	require.NoError(t, r.err)
	require.Len(t, r.requests, 2)
	assert.Equal(t, rcRequest{gtid: sp(15), lastPK: "2", filter: r.requests[0].filter}, r.requests[1])
	assert.Equal(t, 3, r.rows)
}

// A read window in which the copy completed, and that then times out further
// on in the binlog: the position it reached is checkpointed like that of any
// other window, and the next window goes on from it.
func TestRead_AWindowThatCompletedTheCopyCheckpointsWhereItGotTo(t *testing.T) {
	withStreamReconnect(t, time.Minute)
	copyAt := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: sp(15), LastKnownPk: testLastKnownPK("2")}
	r := rcRead(
		t, context.Background(), copyAt, 20, nil,
		rcStream(status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
			soEvents(soFields(soOldFields), rcRow(3), rcCopyVGTID(15, "3")),
			soEvents(rcCopyVGTID(15, "")),
			soEvents(soVGTID(17))),
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	require.Len(t, r.requests, 2)
	assert.Equal(t, rcRequest{gtid: sp(17), lastPK: "", filter: r.requests[0].filter}, r.requests[1])
	var positions []string
	for _, c := range r.checkpoints {
		positions = append(positions, c.Position)
	}
	assert.Contains(t, positions, sp(17), "the window's end")
}

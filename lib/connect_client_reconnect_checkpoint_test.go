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
// stream failed before COPY_COMPLETED: sync already checkpointed the
// completed copy, while the reconnect resumes from where the stream started
// (reconnectPosition is conservative), re-reading the copy's tail.
func TestRead_ReconnectAfterTheCopyCompletedReReadsItsTail(t *testing.T) {
	withStreamReconnect(t, time.Minute)
	copyAt := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: sp(15), LastKnownPk: testLastKnownPK("2")}
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	r := rcRead(
		t, context.Background(), copyAt, 20, nil,
		rcStream(unavailable, soEvents(soFields(soOldFields), rcRow(3), rcCopyVGTID(15, "3")), soEvents(rcCopyVGTID(15, ""))),
		rcStream(
			nil,
			soEvents(soFields(soOldFields), rcRow(3), rcCopyVGTID(15, "3")),
			soEvents(rcCopyVGTID(15, "")),
			soEvents(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COPY_COMPLETED}),
		),
	)
	require.NoError(t, r.err)
	require.Len(t, r.requests, 2)
	assert.Equal(t, "2", r.requests[1].lastPK)
	require.NotEmpty(t, r.checkpoints)
	assert.Nil(t, r.checkpoints[0].LastKnownPk, "sync checkpointed the completed copy")
	assert.Equal(t, sp(15), r.checkpoints[0].Position)
}

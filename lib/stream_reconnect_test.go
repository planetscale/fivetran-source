package lib

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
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
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtgateservicepb "vitess.io/vitess/go/vt/proto/vtgateservice"
)

// fakeReconnectClock replaces the reconnect policy's clock and sleep for one
// test: a sleep only moves the clock.
type fakeReconnectClock struct {
	now    time.Time
	sleeps []time.Duration
	// onSleep, if set, runs before each sleep (n counts from 1); an error
	// is returned by the sleep.
	onSleep func(n int) error
}

func withStreamReconnect(t *testing.T, budget time.Duration) *fakeReconnectClock {
	t.Helper()
	saved := defaultStreamReconnect
	t.Cleanup(func() { defaultStreamReconnect = saved })
	clock := &fakeReconnectClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	defaultStreamReconnect = streamReconnect{
		initialBackoff: time.Second,
		maxBackoff:     4 * time.Second,
		budget:         budget,
		now:            func() time.Time { return clock.now },
		sleep: func(ctx context.Context, d time.Duration) error {
			clock.sleeps = append(clock.sleeps, d)
			if clock.onSleep != nil {
				if err := clock.onSleep(len(clock.sleeps)); err != nil {
					return err
				}
			}
			clock.now = clock.now.Add(d)
			return ctx.Err()
		},
	}
	return clock
}

// withoutReconnects is Read once its reconnect budget is used up, which is
// how it behaved before reconnects existed.
func withoutReconnects(t *testing.T) *fakeReconnectClock {
	return withStreamReconnect(t, 0)
}

const (
	errTransportClosing = "error reading from server: transport is closing"
	errVtgateRestarting = `connection error: desc = "transport: Error while dialing: dial tcp 10.0.0.1:15991: connect: connection refused"`
	// vtgate after three Unavailable errors from a vttablet it can't reach.
	errTabletGivingUp = "persistent error in vstream for connect-test/- on tablet zone1-0000000101; giving up: " +
		`vttablet: rpc error: code = Unavailable desc = connection error: desc = "transport: Error while dialing: dial tcp 10.0.0.3:15999: connect: connection refused"`
	// vtgate passes a vttablet's CLUSTER_EVENT on without retrying it.
	errTabletShuttingDown = "error in vstream for connect-test/- on tablet zone1-0000000101: " +
		"vttablet: rpc error: code = Code(17) desc = operation not allowed in state SHUTTING_DOWN"
)

func TestIsTransientStreamError(t *testing.T) {
	transient := []error{
		status.Error(codes.Unavailable, errTransportClosing),
		status.Error(codes.Unavailable, errVtgateRestarting),
		status.Error(codes.Unavailable, "error reading from server: read tcp 10.0.0.2:4321->10.0.0.1:443: read: connection reset by peer"),
		status.Error(codes.Unavailable, "the connection is draining"),
		status.Error(codes.Unavailable, errTabletGivingUp),
		status.Error(codeClusterEvent, errTabletShuttingDown),
		status.Error(codeClusterEvent, "error in vstream for connect-test/- on tablet zone1-0000000101: operation not allowed in state NOT_SERVING"),
		status.Error(codes.Canceled, vstreamReplicaNotFoundErrorMessage),
		status.Error(codes.Unknown, vstreamReplicaNotFoundErrorMessage),
		errStreamEnded,
		fmt.Errorf("wrapped: %w", status.Error(codes.Unavailable, errTransportClosing)),
		// grpc-go when the HTTP/2 stream is closed or reset without gRPC's
		// trailers (see TestGRPCErrorsForACutStreamAreTransient).
		status.Error(codes.Internal, io.ErrUnexpectedEOF.Error()),
		fmt.Errorf("wrapped: %w", status.Error(codes.Internal, "unexpected EOF")),
		status.Error(codes.Internal, "server closed the stream without sending trailers"),
		status.Error(codes.Internal, "stream terminated by RST_STREAM with error code: INTERNAL_ERROR"),
	}
	for _, err := range transient {
		assert.True(t, IsTransientStreamError(err), "%v", err)
	}

	permanent := []error{
		nil,
		io.EOF,
		errPassedSchemaChange,
		context.Canceled,
		context.DeadlineExceeded,
		errors.New("transport is closing"), // not a gRPC status
		status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
		status.Error(codes.Canceled, "context canceled"),
		status.Error(codes.Unknown, "vstream ended unexpectedly"),
		status.Error(codes.Internal, "unable to serialize cursor"),
		status.Error(codes.InvalidArgument, "invalid VGTID"),
		status.Error(codes.Unauthenticated, "invalid credentials"),
		status.Error(codes.PermissionDenied, "access denied"),
		status.Error(codes.FailedPrecondition, "Cannot replicate because the source purged required binary logs"),
		status.Error(codes.Unavailable, "Cannot replicate because the source purged required binary logs"),
		status.Error(codes.FailedPrecondition, vstreamColumnNotFoundErrorMessage),
		stepOverMissingColumn("added_col"),
		status.Error(codes.Unknown, "shard -80 not found in vgtid"),
		status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: dial tcp: lookup db.example.com: no such host"`),
		status.Error(codes.Unavailable, `connection error: desc = "transport: authentication handshake failed: tls: failed to verify certificate: x509: certificate signed by unknown authority"`),
		// One case per text in permanentStreamErrorText, each without the
		// other texts, and one that only matches when case is ignored.
		status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: x509: failed to load system roots and no roots provided"`),
		status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: remote error: tls: handshake failure"`),
		status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: the server's certificate is not trusted"`),
		status.Error(codes.Unavailable, `connection error: desc = "transport: authentication handshake failed: EOF"`),
		status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: dial tcp: lookup db.example.com: No Such Host"`),
		io.ErrUnexpectedEOF, // not a gRPC status
		status.Error(codes.Internal, "stream terminated by RST_STREAM with error code: PROTOCOL_ERROR"),
		status.Error(codes.Unknown, "unexpected EOF"),
		status.Error(codes.Unknown, "server closed the stream without sending trailers"),
		&eventHandlingError{err: status.Error(codes.Internal, "unexpected EOF")},
		// A failed Send to Fivetran from a row callback.
		&eventHandlingError{err: rowCallbackError("unable to serialize row", status.Error(codes.Unavailable, errTransportClosing))},
	}
	for _, err := range permanent {
		assert.False(t, IsTransientStreamError(err), "%v", err)
	}
}

func TestStreamErrorSummary(t *testing.T) {
	gtids := "MySQL56/e1a2b3c4-0000-1111-2222-333344445555:1-123456,f6a7b8c9-0000-1111-2222-333344445555:1-99"
	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "a stream vtgate ended early",
			err:  fmt.Errorf("read: %w", errStreamEnded),
			want: "vtgate ended the stream before the current position",
		},
		{
			name: "the vttablet part of the error, when it has one",
			err:  status.Error(codeClusterEvent, errTabletShuttingDown),
			want: "rpc error: code = Code(17) desc = operation not allowed in state SHUTTING_DOWN",
		},
		{
			name: "the gRPC code and message otherwise",
			err:  status.Error(codes.Unavailable, errTransportClosing),
			want: "Unavailable: " + errTransportClosing,
		},
		{
			name: "no GTID set",
			err:  status.Error(codes.Unavailable, "error starting stream from shard GTID "+gtids+": transport is closing"),
			want: "Unavailable: error starting stream from shard GTID MySQL56/…: transport is closing",
		},
		{
			name: "one line",
			err:  status.Error(codes.Unavailable, "error reading from server:\n\t transport   is closing"),
			want: "Unavailable: error reading from server: transport is closing",
		},
		{
			name: "cut to the maximum length",
			err:  status.Error(codes.Unavailable, strings.Repeat("é", maxVStreamErrorReasonLength+100)),
			want: "Unavailable: " + strings.Repeat("é", maxVStreamErrorReasonLength) + "…",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, streamErrorSummary(tt.err))
		})
	}
}

func TestEventHandlingErrorKeepsCause(t *testing.T) {
	typed := &testGRPCError{code: codes.InvalidArgument}
	err := &eventHandlingError{err: fmt.Errorf("decode: %w", typed)}
	var got *testGRPCError
	assert.True(t, errors.As(err, &got))
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	assert.Equal(t, "decode: typed failure", err.Error())
}

func TestReconnectRetryBackoffAndBudget(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	r := reconnectRetry{policy: defaultStreamReconnect}
	var delays []time.Duration
	for {
		d, ok := r.next()
		if !ok {
			break
		}
		delays = append(delays, d)
		clock.now = clock.now.Add(d)
	}
	assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second}, delays[:4])
	var total time.Duration
	for _, d := range delays {
		total += d
	}
	assert.LessOrEqual(t, total, time.Minute)
	assert.Greater(t, total+4*time.Second, time.Minute, "uses the budget")

	r.restart()
	d, ok := r.next()
	assert.True(t, ok)
	assert.Equal(t, time.Second, d, "a new budget after progress")
}

func TestReconnectPosition(t *testing.T) {
	pk := testLastKnownPK("7")
	fresh := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}
	binlog := spCursor(10)
	copyAt := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: sp(12), LastKnownPk: pk}

	assert.Equal(t, spCursor(12), reconnectPosition(binlog, spCursor(12), false), "binlog: where the stream got to")
	assert.Equal(t, binlog, reconnectPosition(binlog, nil, false))
	assert.Equal(t, copyAt, reconnectPosition(fresh, copyAt, false), "copy: with the LastKnownPk")
	assert.Equal(t, fresh, reconnectPosition(fresh, spCursor(12), false), "a fresh copy never resumes as a binlog stream")
	assert.Equal(t, copyAt, reconnectPosition(copyAt, spCursor(15), false), "a copy cursor never loses its LastKnownPk")
	assert.Equal(t, fresh, reconnectPosition(fresh, fresh, false))
	// The copy completed in the stream: its position is a binlog cursor.
	assert.Equal(t, spCursor(12), reconnectPosition(fresh, spCursor(12), true), "a fresh copy that completed")
	assert.Equal(t, spCursor(15), reconnectPosition(copyAt, spCursor(15), true), "a resumed copy that completed")
	assert.Equal(t, fresh, reconnectPosition(fresh, fresh, true), "no progress")
}

// rcRequest is one VStream Read opened (not the position checks).
type rcRequest struct {
	gtid   string
	lastPK string // the LastKnownPk value sent, "" if none
	filter string
}

type rcResult struct {
	requests    []rcRequest
	peeks       int
	checkpoints []*psdbconnect.TableCursor
	rows        int
	cursor      *psdbconnect.TableCursor
	err         error
	log         []string
}

// rcRead runs Read on customers (id, name) from start, with the current
// position at stop. peekErr, if set, can fail the n-th position check (from
// 1). The VStreams are given in order; one more fails the test.
func rcRead(t *testing.T, ctx context.Context, start *psdbconnect.TableCursor, stop int, peekErr func(n int) error, streams ...*vstreamClientMock) rcResult {
	t.Helper()
	var r rcResult
	rcReadInto(t, &r, ctx, start, stop, peekErr, streams...)
	return r
}

// rcReadInto is rcRead recording into r, which the test can read while Read
// runs (for example from a sleep).
func rcReadInto(t *testing.T, r *rcResult, ctx context.Context, start *psdbconnect.TableCursor, stop int, peekErr func(n int) error, streams ...*vstreamClientMock) {
	t.Helper()
	ped := connectClient{}
	vc := &vstreamConnectionMock{
		vstreamFn: func(ctx context.Context, in *vtgatepb.VStreamRequest, opts ...grpc.CallOption) (vtgateservicepb.Vitess_VStreamClient, error) {
			sg := in.Vgtid.ShardGtids[0]
			if sg.Gtid == "current" {
				r.peeks++
				if peekErr != nil {
					if err := peekErr(r.peeks); err != nil {
						return nil, err
					}
				}
				return &vstreamClientMock{responses: []*vtgatepb.VStreamResponse{soEvents(soVGTID(stop))}}, nil
			}
			req := rcRequest{gtid: sg.Gtid, filter: in.Filter.Rules[0].Filter}
			if len(sg.TablePKs) > 0 {
				req.lastPK = string(sg.TablePKs[0].Lastpk.Rows[0].Values)
			}
			r.requests = append(r.requests, req)
			if len(r.requests) > len(streams) {
				t.Fatalf("unexpected VStream %d from %q (last PK %q)", len(r.requests), req.gtid, req.lastPK)
			}
			return streams[len(r.requests)-1], nil
		},
	}
	ped.vstreamClientFn = func(ctx context.Context, ps PlanetScaleSource) (vstreamClient, error) { return vc, nil }
	mysqlClient := NewTestMysqlClient(func(ctx context.Context, keyspaceName string, tableName string) ([]MysqlColumn, error) {
		return []MysqlColumn{{Name: "id", Type: "bigint", IsPrimaryKey: true}, {Name: "name", Type: "varchar(64)"}}, nil
	})
	ped.Mysql = &mysqlClient
	dbl := &dbLogger{}
	sc, err := ped.Read(ctx, dbl, PlanetScaleSource{Database: "connect-test"}, "customers", []string{"id", "name"}, start,
		func(*sqltypes.Result, Operation) error {
			r.rows++
			return nil
		},
		func(tc *psdbconnect.TableCursor) error {
			r.checkpoints = append(r.checkpoints, cloneTableCursor(tc))
			return nil
		}, nil)
	r.err = err
	if sc != nil {
		tc, cErr := sc.SerializedCursorToTableCursor()
		require.NoError(t, cErr)
		r.cursor = tc
	}
	for _, m := range dbl.messages {
		r.log = append(r.log, m.message)
	}
}

// rcStream sends responses, then fails with err (nil: io.EOF).
func rcStream(err error, responses ...*vtgatepb.VStreamResponse) *vstreamClientMock {
	i := 0
	return &vstreamClientMock{recvFn: func() (*vtgatepb.VStreamResponse, error) {
		if i < len(responses) {
			i++
			return responses[i-1], nil
		}
		if err == nil {
			return nil, io.EOF
		}
		return nil, err
	}}
}

func rcCopyVGTID(n int, pk string) *binlogdatapb.VEvent {
	c := spCursor(n)
	if pk != "" {
		c.LastKnownPk = testLastKnownPK(pk)
	}
	return vstreamVGtidEventFromCursor("customers", c)
}

func rcRow(id int) *binlogdatapb.VEvent {
	return soRows(soOldFields, sqltypes.ResultToProto3(sqltypes.MakeTestResult(soOldFields, fmt.Sprintf("%d|row", id))).Rows[0])
}

func reconnectLogs(log []string) []string {
	var out []string
	for _, m := range log {
		if strings.Contains(m, "reconnect") {
			out = append(out, m)
		}
	}
	return out
}

func TestRead_ReconnectsAfterATransientErrorFromTheLastPosition(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	transportClosing := status.Error(codes.Unavailable, errTransportClosing)
	r := rcRead(
		t, context.Background(), spCursor(10), 20, nil,
		rcStream(transportClosing, soEvents(soFields(soOldFields), rcRow(1), soVGTID(12))),
		rcStream(nil, soEvents(soFields(soOldFields), rcRow(2), soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	assert.Equal(t, []rcRequest{{gtid: sp(10), filter: r.requests[0].filter}, {gtid: sp(12), filter: r.requests[0].filter}}, r.requests)
	assert.Equal(t, sp(21), r.cursor.Position)
	assert.Equal(t, 2, r.rows)
	assert.Equal(t, []time.Duration{time.Second}, clock.sleeps)
	assert.Equal(t, 2, r.peeks, "the reconnect checks the position again")

	logs := reconnectLogs(r.log)
	require.Len(t, logs, 1)
	assert.Contains(t, logs[0], "reconnecting in 1s (attempt 1)")
	assert.Contains(t, logs[0], "transport is closing")
	assert.NotContains(t, logs[0], "MySQL56/", "no GTID sets in the short line")
}

// A long VStream whose HTTP/2 stream is closed in the middle of a message:
// grpc-go returns Internal "unexpected EOF", not Unavailable.
func TestRead_ReconnectsAfterTheStreamIsCutInTheMiddleOfAMessage(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	cut := status.Error(codes.Internal, io.ErrUnexpectedEOF.Error())
	r := rcRead(
		t, context.Background(), spCursor(10), 20, nil,
		rcStream(cut, soEvents(soFields(soOldFields), rcRow(1), soVGTID(12))),
		rcStream(nil, soEvents(soFields(soOldFields), rcRow(2), soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	assert.Equal(t, []string{sp(10), sp(12)}, []string{r.requests[0].gtid, r.requests[1].gtid})
	assert.Equal(t, sp(21), r.cursor.Position)
	assert.Equal(t, 2, r.rows)
	assert.Equal(t, []time.Duration{time.Second}, clock.sleeps)

	logs := reconnectLogs(r.log)
	require.Len(t, logs, 1)
	assert.Contains(t, logs[0], "Internal: unexpected EOF")
}

func TestRead_ReconnectsWhileTheTabletRestarts(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	shuttingDown := status.Error(codeClusterEvent, errTabletShuttingDown)
	r := rcRead(
		t, context.Background(), spCursor(10), 20, nil,
		rcStream(shuttingDown, soEvents(soVGTID(12))),
		soErrStream(shuttingDown),
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	assert.Equal(t, []string{sp(10), sp(12), sp(12)}, []string{r.requests[0].gtid, r.requests[1].gtid, r.requests[2].gtid})
	assert.Equal(t, []time.Duration{time.Second, 2 * time.Second}, clock.sleeps)
	assert.Equal(t, sp(21), r.cursor.Position)
}

func TestRead_ReconnectsWhenVtgateEndsTheStreamEarly(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	r := rcRead(
		t, context.Background(), spCursor(10), 20, nil,
		rcStream(nil, soEvents(soVGTID(13))), // clean EOF before the stop position
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	assert.Equal(t, sp(13), r.requests[1].gtid)
	assert.Equal(t, sp(21), r.cursor.Position)
	assert.Equal(t, []time.Duration{time.Second}, clock.sleeps)
}

func TestRead_ReconnectsAfterATransientPositionCheckError(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	r := rcRead(
		t, context.Background(), spCursor(10), 20,
		func(n int) error {
			if n <= 2 {
				return status.Error(codes.Unavailable, errVtgateRestarting)
			}
			return nil
		},
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	assert.Equal(t, 3, r.peeks)
	assert.Equal(t, []time.Duration{time.Second, 2 * time.Second}, clock.sleeps)
	assert.Equal(t, sp(21), r.cursor.Position)
}

func TestRead_ReconnectBudgetExhaustedFailsAsBefore(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	unavailable := status.Error(codes.Unavailable, errTabletGivingUp)
	var streams []*vstreamClientMock
	for i := 0; i < 30; i++ {
		streams = append(streams, soErrStream(unavailable))
	}
	r := rcRead(t, context.Background(), spCursor(10), 20, nil, streams...)

	require.Error(t, r.err)
	assert.Equal(t, codes.Unavailable, status.Code(r.err))
	assert.Equal(t, unavailable, r.err, "the error as before")
	var suspected *SuspectedBinlogExpirationError
	assert.False(t, errors.As(r.err, &suspected))
	require.NotNil(t, r.cursor)
	assert.Equal(t, sp(10), r.cursor.Position, "no progress: the start cursor, as before")
	assert.Empty(t, r.checkpoints)

	var total time.Duration
	for _, d := range clock.sleeps {
		total += d
	}
	assert.LessOrEqual(t, total, time.Minute)
	assert.Len(t, r.requests, len(clock.sleeps)+1, "one stream per attempt, then the original one")
	for _, req := range r.requests {
		assert.Equal(t, sp(10), req.gtid)
	}
	logs := reconnectLogs(r.log)
	assert.Contains(t, logs[len(logs)-1], fmt.Sprintf("giving up reconnecting the VStream after %d attempt(s) within 1m0s", len(clock.sleeps)))
}

func TestRead_ReconnectBudgetResetsAfterProgress(t *testing.T) {
	clock := withStreamReconnect(t, 10*time.Second)
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	r := rcRead(
		t, context.Background(), spCursor(10), 20, nil,
		soErrStream(unavailable),                     // 1s
		soErrStream(unavailable),                     // 2s
		rcStream(unavailable, soEvents(soVGTID(12))), // progress: 1s again
		soErrStream(unavailable),                     // 2s
		soErrStream(unavailable),                     // 4s
		rcStream(unavailable, soEvents(soVGTID(14))), // progress: 1s
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, time.Second, 2 * time.Second, 4 * time.Second, time.Second}, clock.sleeps)
	var starts []string
	for _, req := range r.requests {
		starts = append(starts, req.gtid)
	}
	assert.Equal(t, []string{sp(10), sp(10), sp(10), sp(12), sp(12), sp(12), sp(14)}, starts)
	// Without the reset the 10s budget would be used up after 1+2+1+2+4s.
}

// Progress in a read window that ends in its timeout (not a transient error)
// starts a new budget as well.
func TestRead_ReconnectBudgetResetsAfterAProgressingReadWindow(t *testing.T) {
	clock := withStreamReconnect(t, 4*time.Second)
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	r := rcRead(
		t, context.Background(), spCursor(10), 20, nil,
		soErrStream(unavailable), // 1s
		soErrStream(unavailable), // 2s
		rcStream(status.Error(codes.DeadlineExceeded, "context deadline exceeded"), soEvents(soVGTID(12))),
		soErrStream(unavailable), // 1s again; 4s would be past the budget
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, time.Second}, clock.sleeps)
}

// A read window that times out without progress starts a new budget too:
// the reconnects before it worked, and the time a quiet table then spends
// in its read windows is not part of that outage.
func TestRead_ReconnectBudgetResetsAfterAReadWindowWithoutProgress(t *testing.T) {
	clock := withStreamReconnect(t, 4*time.Second)
	savedBackoff := noProgressTimeoutBackoff
	noProgressTimeoutBackoff = time.Millisecond
	t.Cleanup(func() { noProgressTimeoutBackoff = savedBackoff })
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	timedOut := status.Error(codes.DeadlineExceeded, "context deadline exceeded")
	r := rcRead(
		t, context.Background(), spCursor(10), 20, nil,
		soErrStream(unavailable), // 1s
		soErrStream(unavailable), // 2s
		soErrStream(timedOut),    // a quiet read window, nothing received
		soErrStream(unavailable), // 1s again; 4s would be past the budget
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, time.Second}, clock.sleeps)
	assert.Len(t, r.requests, 5)
}

// A stream that ran for longer than the budget before it failed starts a new
// budget: the reconnect that opened it worked. Read windows grow to an hour,
// so that can happen inside one window, without progress.
func TestRead_ReconnectBudgetRestartsAfterAStreamThatOutlivedIt(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	// quiet is a stream that receives nothing for five minutes, then fails.
	quiet := func() *vstreamClientMock {
		return &vstreamClientMock{recvFn: func() (*vtgatepb.VStreamResponse, error) {
			clock.now = clock.now.Add(5 * time.Minute)
			return nil, unavailable
		}}
	}
	r := rcRead(
		t, context.Background(), spCursor(10), 20, nil,
		soErrStream(unavailable), // 1s
		quiet(),                  // 1s again: a new outage
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, r.err)
	assert.Equal(t, []time.Duration{time.Second, time.Second}, clock.sleeps)

	// Attempts that hang for longer than the budget before they fail look
	// the same, so only maxOutlivedBudgets of them in a row count.
	clock.sleeps = nil
	var hanging []*vstreamClientMock
	for i := 0; i < 10; i++ {
		hanging = append(hanging, quiet())
	}
	r = rcRead(t, context.Background(), spCursor(10), 20, nil, hanging...)
	assert.Equal(t, unavailable, r.err)
	assert.Len(t, clock.sleeps, 1+maxOutlivedBudgets)
	assert.Len(t, r.requests, 2+maxOutlivedBudgets)

	// Progress shows that the streams do work, so the count starts over.
	clock.sleeps = nil
	streams := []*vstreamClientMock{soErrStream(unavailable)}
	for i := 0; i < maxOutlivedBudgets; i++ {
		streams = append(streams, quiet())
	}
	streams = append(
		streams,
		rcStream(unavailable, soEvents(soVGTID(12))), // progress
		quiet(), // counts as a new outage again
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	r = rcRead(t, context.Background(), spCursor(10), 20, nil, streams...)
	require.NoError(t, r.err)
	assert.Len(t, clock.sleeps, 3+maxOutlivedBudgets)
}

// A read window without progress starts a new budget, but it does not clear
// the shard's give-up: only progress shows that the shard is back.
func TestRead_ReconnectGiveUpSurvivesAReadWindowWithoutProgress(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	savedBackoff := noProgressTimeoutBackoff
	noProgressTimeoutBackoff = time.Millisecond
	t.Cleanup(func() { noProgressTimeoutBackoff = savedBackoff })
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	ctx := WithReconnectGiveUps(context.Background())
	reconnectGiveUpsFrom(ctx).add("connect-test", "-")

	r := rcRead(
		t, ctx, spCursor(10), 20, nil,
		soErrStream(status.Error(codes.DeadlineExceeded, "context deadline exceeded")),
		soErrStream(unavailable),
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	assert.Equal(t, unavailable, r.err)
	assert.Empty(t, clock.sleeps, "no reconnect on a shard that was given up")
	assert.Len(t, r.requests, 2)
}

func TestRead_NonTransientErrorsAreNotRetried(t *testing.T) {
	for _, err := range []error{
		status.Error(codes.Unknown, "vstream ended unexpectedly"),
		status.Error(codes.Internal, "boom"),
		status.Error(codes.InvalidArgument, "bad request"),
		status.Error(codes.FailedPrecondition, vstreamColumnNotFoundErrorMessage),
		status.Error(codes.Unknown, "shard -80 not found in vgtid"),
		status.Error(codes.Unauthenticated, "bad credentials"),
	} {
		t.Run(err.Error(), func(t *testing.T) {
			clock := withStreamReconnect(t, time.Minute)
			r := rcRead(t, context.Background(), spCursor(10), 20, nil, soErrStream(err))
			assert.Error(t, r.err)
			assert.Equal(t, status.Code(err), status.Code(r.err))
			assert.Empty(t, clock.sleeps)
			assert.Len(t, r.requests, 1)
			assert.Empty(t, reconnectLogs(r.log))
		})
	}
}

func TestRead_FivetranSendErrorsAreNotRetried(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	ped := connectClient{}
	vc := &vstreamConnectionMock{
		vstreamFn: func(ctx context.Context, in *vtgatepb.VStreamRequest, opts ...grpc.CallOption) (vtgateservicepb.Vitess_VStreamClient, error) {
			if in.Vgtid.ShardGtids[0].Gtid == "current" {
				return &vstreamClientMock{responses: []*vtgatepb.VStreamResponse{soEvents(soVGTID(20))}}, nil
			}
			return rcStream(nil, soEvents(soFields(soOldFields), rcRow(1), soVGTID(12))), nil
		},
	}
	ped.vstreamClientFn = func(ctx context.Context, ps PlanetScaleSource) (vstreamClient, error) { return vc, nil }
	mysqlClient := NewTestMysqlClient(func(ctx context.Context, keyspaceName string, tableName string) ([]MysqlColumn, error) {
		return []MysqlColumn{{Name: "id", Type: "bigint", IsPrimaryKey: true}, {Name: "name", Type: "varchar(64)"}}, nil
	})
	ped.Mysql = &mysqlClient
	sendErr := status.Error(codes.Unavailable, errTransportClosing)
	_, err := ped.Read(context.Background(), &dbLogger{}, PlanetScaleSource{Database: "connect-test"}, "customers", []string{"id", "name"}, spCursor(10),
		func(*sqltypes.Result, Operation) error { return sendErr },
		func(*psdbconnect.TableCursor) error { return nil }, nil)
	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.Empty(t, clock.sleeps)
	assert.Equal(t, 2, vc.vstreamFnInvokedCount, "one position check and one stream")
}

func TestRead_ContextCancelledDuringReconnectBackoff(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock.onSleep = func(int) error {
		cancel()
		return nil
	}
	r := rcRead(
		t, ctx, spCursor(10), 20, nil,
		rcStream(status.Error(codes.Unavailable, errTransportClosing), soEvents(soVGTID(12))),
	)
	assert.ErrorIs(t, r.err, context.Canceled)
	assert.Len(t, clock.sleeps, 1)
	assert.Len(t, r.requests, 1, "no reconnect after the cancel")
	require.NotNil(t, r.cursor)
	assert.Equal(t, sp(12), r.cursor.Position, "the position the stream got to")
}

func TestRead_NoReconnectOnceTheSyncIsCancelled(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	r := rcRead(
		t, ctx, spCursor(10), 20, nil,
		&vstreamClientMock{recvFn: func() (*vtgatepb.VStreamResponse, error) {
			cancel()
			return nil, status.Error(codes.Unavailable, errTransportClosing)
		}},
	)
	assert.Error(t, r.err)
	assert.Empty(t, clock.sleeps)
	assert.Len(t, r.requests, 1)
}

func TestRead_ReconnectResumesTheCopyWithItsLastKnownPK(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	fresh := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}
	r := rcRead(
		t, context.Background(), fresh, 20, nil,
		rcStream(status.Error(codes.Unavailable, errTransportClosing),
			soEvents(soFields(soOldFields), rcRow(1), rcRow(2), rcCopyVGTID(15, "2"))),
		rcStream(
			nil,
			soEvents(soFields(soOldFields), rcRow(3), rcCopyVGTID(15, "3")),
			soEvents(rcCopyVGTID(15, "")), // vtgate: the copy is done
			soEvents(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COPY_COMPLETED}),
		),
	)
	require.NoError(t, r.err)
	assert.Equal(t, []time.Duration{time.Second}, clock.sleeps)
	require.Len(t, r.requests, 2)
	assert.Equal(t, "", r.requests[0].gtid)
	assert.Equal(t, "", r.requests[0].lastPK)
	assert.Equal(t, sp(15), r.requests[1].gtid)
	assert.Equal(t, "2", r.requests[1].lastPK, "the copy resumes after the last row it confirmed")
	assert.Equal(t, 3, r.rows)
}

func TestRead_ReconnectNeverResumesAFreshCopyAsABinlogStream(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	fresh := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}
	r := rcRead(
		t, context.Background(), fresh, 20, nil,
		// vttablet sends the copy's snapshot GTID before the first rows.
		rcStream(status.Error(codes.Unavailable, errTransportClosing),
			soEvents(rcCopyVGTID(15, ""), soFields(soOldFields))),
		rcStream(
			nil,
			soEvents(rcCopyVGTID(15, ""), soFields(soOldFields), rcRow(1), rcCopyVGTID(15, "1")),
			soEvents(rcCopyVGTID(15, "")),
			soEvents(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COPY_COMPLETED}),
		),
	)
	require.NoError(t, r.err)
	assert.Equal(t, []time.Duration{time.Second}, clock.sleeps)
	require.Len(t, r.requests, 2)
	assert.Equal(t, rcRequest{gtid: "", lastPK: "", filter: r.requests[0].filter}, r.requests[1], "the copy starts again")
	assert.Equal(t, 1, r.rows)
}

func TestRead_ReconnectRewindClearsSnapshotCursorWhenNextStreamEndsEarly(t *testing.T) {
	clock := withStreamReconnect(t, 2*time.Second)
	fresh := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}
	r := rcRead(
		t, context.Background(), fresh, 20, nil,
		// vttablet sends the copy's snapshot GTID before the first rows, then
		// the stream drops. Reconnect rewinds both currentPosition and
		// currentSerializedCursor.
		rcStream(status.Error(codes.Unavailable, errTransportClosing),
			soEvents(rcCopyVGTID(15, ""), soFields(soOldFields))),
		// The next stream ends immediately with no progress and uses up the
		// reconnect budget: Read stops early without returning the snapshot
		// cursor, which would otherwise turn the next sync into a binlog
		// stream without copying the table.
		rcStream(nil),
	)
	assert.ErrorIs(t, r.err, ErrReadStoppedEarly)
	assert.Equal(t, []time.Duration{time.Second}, clock.sleeps)
	require.Len(t, r.requests, 2)
	assert.Equal(t, rcRequest{gtid: "", lastPK: "", filter: r.requests[0].filter}, r.requests[1], "the copy starts again")
	assert.Nil(t, r.cursor, "rewound copy must not return the snapshot cursor")
}

// A fresh copy that is cut after the snapshot VGTID and before its first
// LastKnownPk, every time: the cursor moved in each stream, but the reconnect
// starts the copy again, so nothing was kept. That is not progress: the
// budget runs out, and Read gives up with the cursor it started from.
func TestRead_ReconnectBudgetIsNotResetByACopyThatStartsAgain(t *testing.T) {
	fresh := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}
	cut := func(err error) []*vstreamClientMock {
		var streams []*vstreamClientMock
		for i := 0; i < 40; i++ {
			streams = append(streams, rcStream(err, soEvents(rcCopyVGTID(15, ""), soFields(soOldFields), rcRow(1))))
		}
		return streams
	}
	t.Run("the stream fails", func(t *testing.T) {
		clock := withStreamReconnect(t, 10*time.Second)
		unavailable := status.Error(codes.Unavailable, errTransportClosing)
		r := rcRead(t, context.Background(), fresh, 20, nil, cut(unavailable)...)
		assert.Equal(t, unavailable, r.err, "the error as before")
		assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}, clock.sleeps)
		require.Len(t, r.requests, 4)
		for _, req := range r.requests {
			assert.Equal(t, rcRequest{gtid: "", lastPK: "", filter: req.filter}, req, "the copy starts again")
		}
		assert.Nil(t, r.cursor, "not the snapshot cursor")
		logs := reconnectLogs(r.log)
		assert.Contains(t, logs[len(logs)-1], "giving up reconnecting the VStream after 3 attempt(s)")
	})
	// vtgate ends every stream cleanly: Read stops early, and the handler
	// keeps the cursor it returns. The snapshot cursor would make the next
	// sync stream the binlog without copying the table.
	t.Run("the stream ends cleanly", func(t *testing.T) {
		clock := withStreamReconnect(t, 10*time.Second)
		r := rcRead(t, context.Background(), fresh, 20, nil, cut(nil)...)
		assert.ErrorIs(t, r.err, ErrReadStoppedEarly)
		assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}, clock.sleeps)
		require.Len(t, r.requests, 4)
		assert.Nil(t, r.cursor, "not the snapshot cursor")
		assert.Empty(t, r.checkpoints)
	})
}

// A resumed copy whose streams only catch up with the binlog before they
// fail: the position moves, the LastKnownPk does not. The reconnect keeps the
// position, but no row was copied, so the budget is not reset.
func TestRead_ReconnectBudgetIsNotResetByACopyThatOnlyCatchesUp(t *testing.T) {
	clock := withStreamReconnect(t, 10*time.Second)
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	copyAt := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: sp(15), LastKnownPk: testLastKnownPK("2")}
	var streams []*vstreamClientMock
	for i := 0; i < 40; i++ {
		streams = append(streams, rcStream(unavailable, soEvents(rcCopyVGTID(16+i, "2"))))
	}
	r := rcRead(t, context.Background(), copyAt, 90, nil, streams...)
	assert.Equal(t, unavailable, r.err)
	assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}, clock.sleeps)
	require.Len(t, r.requests, 4)
	assert.Equal(t, rcRequest{gtid: sp(18), lastPK: "2", filter: r.requests[0].filter}, r.requests[3], "the position the streams reached is kept")
	require.NotNil(t, r.cursor)
	assert.Equal(t, sp(19), r.cursor.Position)
	assert.NotNil(t, r.cursor.LastKnownPk)
}

// A copy that reports a new LastKnownPk before each failure does make
// progress: the budget starts again.
func TestRead_ReconnectBudgetResetsWhenTheCopyMoves(t *testing.T) {
	clock := withStreamReconnect(t, 4*time.Second)
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	fresh := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}
	r := rcRead(
		t, context.Background(), fresh, 20, nil,
		rcStream(unavailable, soEvents(rcCopyVGTID(15, ""), soFields(soOldFields), rcRow(1), rcCopyVGTID(15, "1"))),
		rcStream(unavailable, soEvents(soFields(soOldFields), rcRow(2), rcCopyVGTID(15, "2"))),
		rcStream(unavailable, soEvents(soFields(soOldFields), rcRow(3), rcCopyVGTID(15, "3"))),
		rcStream(unavailable, soEvents(soFields(soOldFields), rcRow(4), rcCopyVGTID(15, "4"))),
		rcStream(nil, soEvents(rcCopyVGTID(15, "")), soEvents(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COPY_COMPLETED})),
	)
	require.NoError(t, r.err)
	// Without the reset the 4s budget would be used up after 1+2s.
	assert.Equal(t, []time.Duration{time.Second, time.Second, time.Second, time.Second}, clock.sleeps)
	assert.Equal(t, "4", r.requests[4].lastPK)
}

func TestReconnectMadeProgress(t *testing.T) {
	fresh := &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test"}
	copyCursor := func(n int, pk string) *psdbconnect.TableCursor {
		return &psdbconnect.TableCursor{Shard: "-", Keyspace: "connect-test", Position: sp(n), LastKnownPk: testLastKnownPK(pk)}
	}
	assert.True(t, reconnectMadeProgress(spCursor(10), spCursor(12)), "binlog: a new position")
	assert.False(t, reconnectMadeProgress(spCursor(10), spCursor(10)))
	assert.False(t, reconnectMadeProgress(fresh, fresh), "a fresh copy that starts again")
	assert.True(t, reconnectMadeProgress(fresh, copyCursor(15, "1")), "a fresh copy with its first LastKnownPk")
	assert.True(t, reconnectMadeProgress(copyCursor(15, "1"), copyCursor(15, "2")))
	assert.False(t, reconnectMadeProgress(copyCursor(15, "1"), copyCursor(16, "1")), "copy: the position alone is the catch-up")
	assert.False(t, reconnectMadeProgress(copyCursor(15, "1"), copyCursor(15, "1")))
}

// A shard that stays down: the first table of the sync uses up its reconnect
// budget, the later ones on that shard do not wait out their own. A stream
// that makes progress on the shard gives the tables after it a budget again.
func TestRead_ReconnectGiveUpIsRememberedForTheShardInOneSync(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, errTabletGivingUp)
	down := func() []*vstreamClientMock {
		var streams []*vstreamClientMock
		for i := 0; i < 10; i++ {
			streams = append(streams, soErrStream(unavailable))
		}
		return streams
	}
	clock := withStreamReconnect(t, 10*time.Second)
	ctx := WithReconnectGiveUps(context.Background())

	first := rcRead(t, ctx, spCursor(10), 20, nil, down()...)
	assert.Equal(t, unavailable, first.err)
	assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}, clock.sleeps)

	clock.sleeps = nil
	second := rcRead(t, ctx, spCursor(10), 20, nil, down()...)
	assert.Equal(t, unavailable, second.err, "the error as before reconnects existed")
	assert.Empty(t, clock.sleeps, "no reconnects for the next table on the shard")
	assert.Len(t, second.requests, 1)
	logs := reconnectLogs(second.log)
	if assert.NotEmpty(t, logs) {
		assert.Contains(t, logs[len(logs)-1], "not reconnecting the VStream (stream): an earlier table of this sync used up its reconnects on this shard")
	}
	require.NotNil(t, second.cursor)
	assert.Equal(t, sp(10), second.cursor.Position)

	// The position check fails the same way.
	peeks := rcRead(t, ctx, spCursor(10), 20, func(int) error { return unavailable })
	assert.Error(t, peeks.err)
	assert.Empty(t, clock.sleeps)
	assert.Equal(t, 1, peeks.peeks)

	// The shard is back: a table is read to the end, and the one after it
	// has a budget again.
	read := rcRead(t, ctx, spCursor(10), 20, nil, rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))))
	require.NoError(t, read.err)
	after := rcRead(
		t, ctx, spCursor(10), 20, nil,
		soErrStream(unavailable),
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, after.err)
	assert.Equal(t, []time.Duration{time.Second}, clock.sleeps, "a budget again")

	// Down again, and back with a stream that moves before it fails.
	clock.sleeps = nil
	again := rcRead(t, ctx, spCursor(10), 20, nil, down()...)
	assert.Equal(t, unavailable, again.err)
	assert.Len(t, clock.sleeps, 3)
	clock.sleeps = nil
	back := rcRead(
		t, ctx, spCursor(10), 20, nil,
		rcStream(unavailable, soEvents(soVGTID(12))),
		rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
	)
	require.NoError(t, back.err)
	assert.Equal(t, []time.Duration{time.Second}, clock.sleeps, "a budget again")

	// Another sync (or a caller without the context) starts with a budget.
	clock.sleeps = nil
	other := rcRead(t, context.Background(), spCursor(10), 20, nil, down()...)
	assert.Equal(t, unavailable, other.err)
	assert.Len(t, clock.sleeps, 3)
}

func TestReconnectGiveUps(t *testing.T) {
	var none *reconnectGiveUps
	none.add("ks", "-80")
	none.remove("ks", "-80")
	assert.False(t, none.has("ks", "-80"), "no memory without WithReconnectGiveUps")
	assert.Nil(t, reconnectGiveUpsFrom(context.Background()))

	ctx := WithReconnectGiveUps(context.Background())
	g := reconnectGiveUpsFrom(ctx)
	g.add("ks", "-80")
	assert.True(t, g.has("ks", "-80"))
	assert.False(t, g.has("ks", "80-"), "another shard")
	assert.False(t, g.has("other", "-80"), "another keyspace")
	g.remove("ks", "-80")
	assert.False(t, g.has("ks", "-80"))

	derived, cancel := context.WithCancel(ctx)
	defer cancel()
	assert.True(t, SameReconnectGiveUps(ctx, derived))
	assert.False(t, SameReconnectGiveUps(ctx, WithReconnectGiveUps(context.Background())))
	assert.False(t, SameReconnectGiveUps(context.Background(), context.Background()))
}

func TestRead_TabletPickerTimeoutIsRetriedThenSuspected(t *testing.T) {
	// rcRead reads from the primary.
	picker := status.Error(codes.Canceled, strings.Replace(vstreamReplicaNotFoundErrorMessage, "REPLICA", "PRIMARY", 1))
	t.Run("the tablets come back", func(t *testing.T) {
		clock := withStreamReconnect(t, time.Minute)
		r := rcRead(
			t, context.Background(), spCursor(10), 20, nil,
			soErrStream(picker),
			soErrStream(picker),
			rcStream(nil, soEvents(soVGTID(20)), soEvents(soVGTID(21))),
		)
		require.NoError(t, r.err)
		assert.Equal(t, []time.Duration{time.Second, 2 * time.Second}, clock.sleeps)
		assert.Equal(t, sp(21), r.cursor.Position)
	})
	t.Run("the budget is used up", func(t *testing.T) {
		clock := withStreamReconnect(t, 10*time.Second)
		var streams []*vstreamClientMock
		for i := 0; i < 10; i++ {
			streams = append(streams, soErrStream(picker))
		}
		r := rcRead(t, context.Background(), spCursor(10), 20, nil, streams...)
		// After the budget, as before: no progress after a position check
		// that succeeded is suspected binlog expiry (marked once; a Task
		// only if the next sync fails the same way).
		var suspected *SuspectedBinlogExpirationError
		assert.True(t, errors.As(r.err, &suspected), "got %v", r.err)
		assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}, clock.sleeps)
		assert.Len(t, r.requests, 4)
	})
	// vtgate waits for a tablet for longer than the budget before it
	// returns the error. Such an attempt never had a stream, so it does not
	// count as one that outlived the budget.
	t.Run("the picker takes longer than the budget", func(t *testing.T) {
		clock := withStreamReconnect(t, time.Minute)
		var streams []*vstreamClientMock
		for i := 0; i < 10; i++ {
			streams = append(streams, &vstreamClientMock{recvFn: func() (*vtgatepb.VStreamResponse, error) {
				clock.now = clock.now.Add(90 * time.Second)
				return nil, picker
			}})
		}
		r := rcRead(t, context.Background(), spCursor(10), 20, nil, streams...)
		var suspected *SuspectedBinlogExpirationError
		assert.True(t, errors.As(r.err, &suspected), "got %v", r.err)
		assert.Equal(t, []time.Duration{time.Second}, clock.sleeps)
		assert.Len(t, r.requests, 2)
	})
}

func TestRead_TrackedStepOverReducedStreamReconnectsWithoutCheckpoints(t *testing.T) {
	clock := withStreamReconnect(t, time.Minute)
	r := soRead(
		t, soCtx(30), 25, soAll,
		soErrStream(stepOverMissingColumn("added_col")),
		// The reduced stream (id, name): vtgate restarts mid-way.
		&vstreamClientMock{recvFn: rcStream(status.Error(codes.Unavailable, errTransportClosing),
			soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(12))).recvFn},
		// It reconnects as a reduced stream from where it got to.
		&vstreamClientMock{responses: []*vtgatepb.VStreamResponse{
			soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(14)),
			soEvents(soDDL(), soVGTID(15)),
		}},
		// Past the schema change: every column again.
		&vstreamClientMock{responses: []*vtgatepb.VStreamResponse{
			soEvents(soFields(soNewFields), soRows(soNewFields, soNewRow), soVGTID(25)),
			soEvents(soVGTID(26)),
		}},
	)
	require.NoError(t, r.err)
	assert.Equal(t, []time.Duration{time.Second}, clock.sleeps)
	assert.Equal(t, []string{sp(10), sp(10), sp(12), sp(14)}, r.starts)
	assert.Equal(t, r.filters[1], r.filters[2], "still the reduced filter")
	assert.NotContains(t, r.filters[2], "added_col")
	assert.Contains(t, r.filters[3], "added_col")
	// None from the reduced stream (12): Read's own at the DDL (14), then
	// the full stream's.
	assert.Equal(t, []string{sp(14), sp(26)}, r.checkpoints)
}

func TestRead_TrackedStepOverReducedStreamBudgetExhaustedKeepsStartCursor(t *testing.T) {
	withStreamReconnect(t, 2*time.Second)
	unavailable := status.Error(codes.Unavailable, errTransportClosing)
	r := soRead(
		t, soCtx(30), 25, soAll,
		soErrStream(stepOverMissingColumn("added_col")),
		&vstreamClientMock{recvFn: rcStream(unavailable, soEvents(soFields(soOldFields), soRows(soOldFields, soOldRow), soVGTID(12))).recvFn},
		soErrStream(unavailable),
	)
	assert.Equal(t, codes.Unavailable, status.Code(r.err))
	assert.Empty(t, r.checkpoints)
	// The reduced stream progressed (a new budget), then one reconnect fits.
	assert.Equal(t, []string{sp(10), sp(10), sp(12)}, r.starts)
}

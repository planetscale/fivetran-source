package lib

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// codeClusterEvent is Vitess's CLUSTER_EVENT code as a gRPC code (vterrors
// passes Vitess codes on as gRPC codes): "a cluster operation might be in
// effect", for example a vttablet that is shutting down or not serving yet
// ("operation not allowed in state SHUTTING_DOWN").
const codeClusterEvent = codes.Code(vtrpcpb.Code_CLUSTER_EVENT)

// streamReconnect is how Read reconnects a VStream after a transient error
// (see IsTransientStreamError): after a backoff that starts at initialBackoff
// and doubles up to maxBackoff, for at most budget after the first transient
// error of an outage. Progress starts a new budget, and so does a stream that
// ended without a transient error or that ran for longer than the budget
// (see reconnectRetry.restart and outlivedBudget). Once the budget is used
// up Read fails the way it did before reconnects existed. Tests replace now
// and sleep.
type streamReconnect struct {
	initialBackoff time.Duration
	maxBackoff     time.Duration
	budget         time.Duration
	now            func() time.Time
	// sleep waits for d, or returns ctx.Err() if ctx is done first.
	sleep func(ctx context.Context, d time.Duration) error
}

var defaultStreamReconnect = streamReconnect{
	initialBackoff: time.Second,
	maxBackoff:     4 * time.Second,
	budget:         time.Minute,
	now:            time.Now,
	sleep:          sleepContext,
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// reconnectRetry tracks the reconnects of one Read.
type reconnectRetry struct {
	policy streamReconnect
	// started is the time of the first transient error since the last
	// restart (see restart); zero if there was none.
	started time.Time
	// attempt counts the reconnects since then.
	attempt int
	// outlived counts the budgets started by outlivedBudget since the last
	// restart.
	outlived int
}

// maxOutlivedBudgets caps the new budgets a Read gets from streams that ran
// for longer than the budget before they failed, without any progress in
// between (see outlivedBudget).
const maxOutlivedBudgets = 3

// restart starts a new budget. Read does so when a reconnect kept progress,
// and when a stream ended without a transient error: the reconnects before
// it worked, so a later error is a new outage, with its own budget.
func (r *reconnectRetry) restart() {
	r.started, r.attempt, r.outlived = time.Time{}, 0, 0
}

// outlivedBudget starts a new budget when the stream that just failed with a
// transient error had run for at least the budget: the reconnect that opened
// it worked, so this is a new outage. Read windows grow to an hour, so a
// stream can recover, stay quiet for minutes and be cut again in the same
// window, without progress and without ending in between.
//
// An attempt that hangs for that long before it fails looks the same, so it
// only counts maxOutlivedBudgets times in a row: after that the budget is
// only started again by restart.
func (r *reconnectRetry) outlivedBudget(ran time.Duration) {
	if r.started.IsZero() || ran < r.policy.budget || r.outlived >= maxOutlivedBudgets {
		return
	}
	r.started, r.attempt = time.Time{}, 0
	r.outlived++
}

// next returns the backoff before the next reconnect, or false once that
// reconnect would end past the budget.
func (r *reconnectRetry) next() (time.Duration, bool) {
	now := r.policy.now()
	if r.started.IsZero() {
		r.started = now
	}
	delay := r.policy.initialBackoff
	for i := 0; i < r.attempt && delay < r.policy.maxBackoff; i++ {
		delay *= 2
	}
	if delay > r.policy.maxBackoff {
		delay = r.policy.maxBackoff
	}
	if now.Sub(r.started)+delay > r.policy.budget {
		return 0, false
	}
	r.attempt++
	return delay, true
}

// eventHandlingError is an error from handling a VStream event (decoding a
// row, or a callback that sends to Fivetran), not from the VStream itself.
// It keeps the cause's message, type and gRPC code; it only tells
// IsTransientStreamError that the error did not come from vtgate (a failed
// Send to Fivetran can be Unavailable "transport is closing" as well).
type eventHandlingError struct{ err error }

func (e *eventHandlingError) Error() string { return e.err.Error() }
func (e *eventHandlingError) Unwrap() error { return e.err }

// permanentStreamErrorText marks Unavailable errors that a reconnect does not
// fix: vtgate's address can't be resolved, or TLS fails.
var permanentStreamErrorText = []string{
	"no such host",
	"x509:",
	"tls:",
	"certificate",
	"authentication handshake failed",
}

// cutStreamErrorText marks the Internal errors grpc-go returns for an HTTP/2
// stream that was closed or reset without gRPC's trailers (see
// IsTransientStreamError).
var cutStreamErrorText = []string{
	io.ErrUnexpectedEOF.Error(),
	"server closed the stream without sending trailers",
	"stream terminated by RST_STREAM with error code: INTERNAL_ERROR",
}

// IsTransientStreamError reports whether err, from opening or reading a
// VStream (or the position check), is one a reconnect from the last position
// the stream received is expected to fix within a minute:
//
//   - codes.Unavailable: the gRPC transport to vtgate failed ("transport is
//     closing", "error reading from server", "connection reset by peer",
//     "connection refused" while a vtgate pod restarts, "the connection is
//     draining"), or vtgate gave up on a vttablet that was Unavailable (for
//     example restarting) after its own retries: vstream_manager keeps the
//     vttablet's code when it returns "persistent error in vstream ... giving
//     up". Except when vtgate's host can't be resolved or TLS fails.
//   - CLUSTER_EVENT (codeClusterEvent): the vttablet is shutting down or not
//     serving yet, as during a rollout or a reparent. vtgate does not retry
//     it (discovery.ShouldRetryTabletError only retries FAILED_PRECONDITION
//     and UNAVAILABLE) and returns "error in vstream ... on tablet ...".
//   - vtgate's tablet picker timing out ("failed to find a ... tablet for
//     VStream ... context has expired", codes.Canceled), as it does while the
//     shard's tablets restart. It is also how purged binary logs show up (see
//     IsVStreamTabletNotFoundError), so Read only reconnects within the budget
//     and then handles it as before.
//   - errStreamEnded: vtgate ended the stream cleanly before the stop
//     position (a vtgate draining for a rollout).
//   - codes.Internal with one of cutStreamErrorText: the HTTP/2 stream of a
//     long VStream was closed without gRPC's trailers, as a proxy or load
//     balancer on the way does. grpc-go reports that as Internal, not
//     Unavailable: "unexpected EOF" when the cut is inside a message,
//     "server closed the stream without sending trailers" when it is between
//     two messages (or inside a message's header), and "stream terminated by
//     RST_STREAM with error code: INTERNAL_ERROR" when the stream is reset.
//     A message that was cut is dropped; the reconnect resumes from the last
//     position received.
//
// Anything else is not: the read window's own DeadlineExceeded (Read has its
// timeout handling), Canceled and DeadlineExceeded of the sync, Unknown (for
// example "vstream ended unexpectedly", which can hide anything),
// FailedPrecondition (purged binary logs, schema incompatibility), shard not
// found, InvalidArgument, any other Internal, authentication errors, and
// errors from handling events (eventHandlingError).
func IsTransientStreamError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errStreamEnded) {
		return true
	}
	var handling *eventHandlingError
	if errors.As(err, &handling) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if IsBinlogsExpirationError(err) || IsShardNotFoundInVGTIDError(err) || IsVStreamSchemaIncompatibilityError(err) {
		return false
	}
	s, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch s.Code() {
	case codeClusterEvent:
		return true
	case codes.Unavailable:
		msg := strings.ToLower(err.Error())
		for _, text := range permanentStreamErrorText {
			if strings.Contains(msg, text) {
				return false
			}
		}
		return true
	case codes.Internal:
		for _, text := range cutStreamErrorText {
			if strings.Contains(s.Message(), text) {
				return true
			}
		}
		return false
	case codes.Canceled, codes.Unknown:
		return tabletNotFoundForVStream.MatchString(err.Error())
	default:
		return false
	}
}

// streamErrorSummary is a short, GTID-free description of a transient error
// for the reconnect log lines.
func streamErrorSummary(err error) string {
	if errors.Is(err, errStreamEnded) {
		return "vtgate ended the stream before the current position"
	}
	if reason := VStreamErrorReason(err); reason != "" {
		return reason
	}
	s := status.Convert(err)
	msg := gtidSetPattern.ReplaceAllString(strings.Join(strings.Fields(s.Message()), " "), "$1/…")
	if r := []rune(msg); len(r) > maxVStreamErrorReasonLength {
		msg = string(r[:maxVStreamErrorReasonLength]) + "…"
	}
	return fmt.Sprintf("%s: %s", s.Code(), msg)
}

// reconnectMadeProgress reports whether a stream that started at start left
// the reconnect something to keep: resume is reconnectPosition's cursor.
// During the copy only a new LastKnownPk counts. The position alone also
// moves while the copy catches up with the binlog, without a row copied.
func reconnectMadeProgress(start, resume *psdbconnect.TableCursor) bool {
	if tableCursorInCopy(start) && resume.GetLastKnownPk() != nil {
		return !proto.Equal(start.GetLastKnownPk(), resume.GetLastKnownPk())
	}
	return tableCursorMadeProgress(start, resume)
}

// reconnectGiveUps are the shards a Read of this sync gave up reconnecting
// to. The reconnect budget is per Read, and a shard that is down for longer
// than the budget is down for every table: without this, each of them would
// wait out its own budget before it is skipped.
type reconnectGiveUps struct {
	mu     sync.Mutex
	shards map[string]struct{}
}

type reconnectGiveUpsKey struct{}

// WithReconnectGiveUps returns a context for one sync: once a Read gives up
// reconnecting to a shard, the later Reads with this context do not reconnect
// to that shard (they fail as they did before reconnects existed), until a
// stream on it makes progress again.
func WithReconnectGiveUps(ctx context.Context) context.Context {
	return context.WithValue(ctx, reconnectGiveUpsKey{}, &reconnectGiveUps{shards: map[string]struct{}{}})
}

// reconnectGiveUpsFrom returns the sync's give-ups, nil (no memory between
// Reads) without WithReconnectGiveUps.
func reconnectGiveUpsFrom(ctx context.Context) *reconnectGiveUps {
	g, _ := ctx.Value(reconnectGiveUpsKey{}).(*reconnectGiveUps)
	return g
}

func (g *reconnectGiveUps) has(keyspace, shard string) bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	_, ok := g.shards[keyspace+"/"+shard]
	return ok
}

func (g *reconnectGiveUps) add(keyspace, shard string) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.shards[keyspace+"/"+shard] = struct{}{}
}

func (g *reconnectGiveUps) remove(keyspace, shard string) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.shards, keyspace+"/"+shard)
}

// tableCursorInCopy reports whether a stream that starts at tc copies the
// table first: no position yet, or a copy cursor (LastKnownPk).
func tableCursorInCopy(tc *psdbconnect.TableCursor) bool {
	return tc == nil || tc.Position == "" || tc.LastKnownPk != nil
}

// reconnectPosition is the cursor a reconnect resumes from: the last one the
// stream received (syncStream returns it), with the LastKnownPk during the
// copy, and the binlog position once the copy completed in this stream
// (copied), which is the cursor sync checkpointed then. Except a cursor that
// would turn a copy into a binlog stream: during a copy a cursor without a
// LastKnownPk does not say which rows were copied (sync keeps the copy's
// snapshot GTID out of the cursor, see sync), so the reconnect then starts
// again where this stream started. The same rule as the checkpoint at the
// end of a read window (resumableAfterWindow).
func reconnectPosition(start, reached *psdbconnect.TableCursor, copied bool) *psdbconnect.TableCursor {
	if resumableAfterWindow(start, reached, copied) {
		return reached
	}
	return start
}

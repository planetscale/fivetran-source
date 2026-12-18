package lib

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
// error since the stream last made progress. Once the budget is used up Read
// fails the way it did before reconnects existed. Tests replace now and sleep.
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
	// started is the time of the first transient error since the stream
	// last made progress; zero if there was none.
	started time.Time
	// attempt counts the reconnects since then.
	attempt int
}

// progressed starts a new budget: the stream moved since the last error.
func (r *reconnectRetry) progressed() {
	r.started, r.attempt = time.Time{}, 0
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
//
// Anything else is not: the read window's own DeadlineExceeded (Read has its
// timeout handling), Canceled and DeadlineExceeded of the sync, Unknown (for
// example "vstream ended unexpectedly", which can hide anything),
// FailedPrecondition (purged binary logs, schema incompatibility), shard not
// found, InvalidArgument, Internal, authentication errors, and errors from
// handling events (eventHandlingError).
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

// tableCursorInCopy reports whether a stream that starts at tc copies the
// table first: no position yet, or a copy cursor (LastKnownPk).
func tableCursorInCopy(tc *psdbconnect.TableCursor) bool {
	return tc == nil || tc.Position == "" || tc.LastKnownPk != nil
}

// reconnectPosition is the cursor a reconnect resumes from: the last one the
// stream received (sync returns it), with the LastKnownPk during the copy.
// Except a cursor that would turn a copy into a binlog stream: during a copy
// a cursor without a LastKnownPk does not say which rows were copied (sync
// keeps the copy's snapshot GTID out of the cursor, see sync), so the
// reconnect then starts again where this stream started. The same rule as
// the checkpoint at the end of a read window (resumableAfterWindow).
func reconnectPosition(start, reached *psdbconnect.TableCursor) *psdbconnect.TableCursor {
	if resumableAfterWindow(start, reached) {
		return reached
	}
	return start
}

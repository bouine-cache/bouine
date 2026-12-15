package origin

import (
	"context"
	"time"

	"github.com/valyala/fasthttp"
)

// Hedged fetch mechanics for PoolFastClient: the primary fires immediately
// and, if incomplete after the hedge delay, a duplicate fires against the
// same pool; the first response wins, the loser is aborted and reaped. Both
// attempts run the pool's normal fetch path (selection, rewrite, metrics,
// passive health) — a hedge doubles origin traffic on slow requests
// (connect.hedge_timeout). Idempotent methods only; SSE-intent requests
// fetch singly (the stream client's idle deadlines make the body open-ended).

// isIdempotent returns true for methods safe to hedge: the second attempt is
// a re-execution of the request, which must not have visible side effects.
func isIdempotent(method string) bool {
	return method == fasthttp.MethodGet ||
		method == fasthttp.MethodHead ||
		method == fasthttp.MethodOptions
}

// hedgingAllowed reports whether a request may be hedged: idempotent
// method and not an SSE-intent fetch (which would double an open-ended stream).
func hedgingAllowed(req *fasthttp.Request, streamClient *fasthttp.Client) bool {
	if !isIdempotent(string(req.Header.Method())) {
		return false
	}
	if streamClient != nil && isSSERequest(req) {
		return false
	}
	return true
}

// doHedged runs fire twice, hedge seconds apart, returning the first
// outcome. Primary completes within delay → its result wins immediately
// (even an error: the hedge has not fired). Still in flight after delay →
// the duplicate fires, the first completion wins, and an error winner
// waits for the other attempt (an error that raced a still-successful
// duplicate must not fail the caller); cancel aborts only the LOSING
// attempt after both outcomes are in. ctx cancellation → the attempts
// observe it through fn's transport; the loser is reaped either way.
// fire must be safe to call twice and must not read caller-owned objects
// from the attempt goroutine — the loser may still be inside fire when the
// caller regains and releases its request. The channel is buffered with
// capacity 2 so the loser always delivers and exits: no goroutine leak, no
// use-after-release of pooled fasthttp objects.
func doHedged(
	ctx context.Context,
	delay time.Duration,
	fire func(attemptCtx context.Context) error,
) error {
	_, err := doHedgedResponse(ctx, delay, func(aCtx context.Context) (any, error) {
		return nil, fire(aCtx)
	})
	return err
}

// doHedgedResponse is doHedged carrying a per-attempt payload (the pooled
// winning response). The winner is returned to the caller; the loser's
// unconsumed response stays buffered and is garbage-collected with the
// channel — fasthttp responses are pool-backed but Go-collected, so an
// unreaped loser costs pool slack, not a leak. cancel aborts the losing
// attempt's transport where the fetch is ctx-aware; the absolute-deadline
// path aborts at the kernel deadline, so the loser's goroutine may linger
// until then — bounded, not leaked.
//
//nolint:contextcheck // the DoDeadline path passes nil ctx by contract; hedging there is bounded by the per-attempt kernel deadline
func doHedgedResponse[T any](
	ctx context.Context,
	delay time.Duration,
	fire func(attemptCtx context.Context) (T, error),
) (T, error) {
	// The DoDeadline path has no context; hedging there is bounded by the
	// per-attempt kernel deadline instead of a cancelable parent.
	if ctx == nil {
		ctx = context.TODO()
	}
	attemptCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	resCh := make(chan attemptResult[T], 2)

	go func() { resCh <- runAttempt(attemptCtx, fire) }()

	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case res := <-resCh:
		return res.val, res.err
	case <-timer.C:
		go func() { resCh <- runAttempt(attemptCtx, fire) }()
	}

	first := <-resCh
	cancel()
	if first.err == nil {
		// The first attempt won. The loser's goroutine is aborted by the
		// cancel where the transport observes ctx; the DoDeadline path aborts
		// at the kernel deadline only, so the loser may linger until its own
		// deadline — released late, not leaked. Never wait for the loser: a
		// winner must return immediately (that is the entire point of hedging).
		return first.val, nil
	}
	second := <-resCh
	if second.err == nil {
		// The hedge won; the first attempt's failure carried no response
		// (released on its error path).
		return second.val, nil
	}
	return first.val, first.err
}

// attemptResult is one attempt's outcome; val owns pooled resources until
// the caller reaps or consumes it.
type attemptResult[T any] struct {
	val T
	err error
}

// runAttempt wraps fire so both attempts deliver exactly one result.
func runAttempt[T any](aCtx context.Context, fire func(context.Context) (T, error)) attemptResult[T] {
	val, err := fire(aCtx)
	return attemptResult[T]{val: val, err: err}
}

package api

import (
	"errors"
	"time"
)

// ErrDirectFetchShape is returned by DirectFetcher when the origin response's
// head proves the fetch unservable by the direct shape contract (unknown or
// over-cap Content-Length, transfer encoding, event-stream content type): the
// fetch completed to the head, the caller declines and the ordinary path
// re-fetches.
var ErrDirectFetchShape = errors.New("direct fetch: unservable response shape")

// ErrDirectFetchUnsupported is returned by DirectFetcher implementations that
// cannot serve a request raw (e.g. a hedge-configured pool); the caller falls
// back to the ordinary fetch client.
var ErrDirectFetchUnsupported = errors.New("direct fetch: unsupported for this pool")

// ErrDirectFetchExotic is returned when the origin's response head is
// well-formed HTTP but its status (600-999) is outside the range the direct
// paths serve. The direct miss declines so the slow path's own fetch serves
// the status line verbatim; the direct revalidation keeps it as the fetch
// error, where the slow path's >= 500 stale gates own it.
var ErrDirectFetchExotic = errors.New("direct fetch: exotic response status")

// DirectFetchRequest is one raw origin fetch: a complete request head minus
// the request line and the Host line (the implementation owns both — it knows
// the dialed target and the preserve-host policy), bounded by an absolute
// deadline. Head holds zero or more complete header lines, each \r\n-
// terminated; the implementation writes request line, Host line, Head, then
// the final \r\n. Body holds the request body bytes (framed by Head's own
// Content-Length line) written after the head — nil for bodyless requests.
//
// Own marks a fetch the caller cannot re-issue (a non-idempotent request):
// the stale-idle retry applies only to idempotent methods (GET, HEAD, PUT,
// QUERY — the ordinary client's retry set; a POST or DELETE is never
// re-sent), and unservable response shapes are read tolerantly instead of
// declined — a chunked body is decoded and a close-framed body read to EOF,
// both bounded by MaxBody (over-cap and malformed framing still error, with
// the connection closed).
type DirectFetchRequest struct {
	Deadline time.Time
	Host     string
	Path     string
	Query    string
	Method   string
	Head     []byte
	Body     []byte
	MaxBody  int
	Own      bool
}

// DirectFetchResult is the completed raw fetch. Head holds the response header
// lines raw (no status line), each \r\n-terminated — the caller applies its own
// skip set on the lines. Body is at most the declared Content-Length bytes
// (truncation delivers what arrived, matching the ordinary path); CloseConn
// reports the origin's connection-close token.
type DirectFetchResult struct {
	Head      []byte
	Body      []byte
	Status    int
	CloseConn bool
	// Delay is the fetch's wall time (dispatch to completed head/body), the
	// raw analogue of the ordinary client's measured fetch delay — the
	// direct miss path feeds it into the corrected-age computation
	// (RFC 9111 §4.2.3).
	Delay time.Duration
}

// DirectFetcher performs the raw direct fetch for the h1 fast path's bypass
// shape; implemented by the origin layer over the pool (target selection,
// passive health, and per-target metrics recorded exactly like the ordinary
// fetch client). Implementations must not retain Head or Host past the call.
//
// Unstable.
type DirectFetcher interface {
	DoDirectFetch(fr DirectFetchRequest) (*DirectFetchResult, error)
}

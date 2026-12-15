package transport

import (
	"context"
	"time"

	"github.com/valyala/fasthttp"
)

// Client wraps fasthttp.Client for outbound HTTP (origin, peer, health,
// broadcast). It adds context-aware cancellation via [Client.Do].
//
// Unstable.
type Client struct {
	*fasthttp.Client
}

// NewClient creates a transport Client from a raw fasthttp.Client.
// The caller is responsible for configuring TLS, connection pool
// limits, and timeouts on the fasthttp.Client before wrapping it.
func NewClient(fc *fasthttp.Client) *Client {
	if fc == nil {
		fc = &fasthttp.Client{}
	}
	return &Client{Client: fc}
}

// defaultDoTimeout is used when the context has no deadline; it matches the
// cache handler's defaultFetchTimeout (60s). Callers needing a different
// timeout should pass a context with a deadline.
const defaultDoTimeout = 60 * time.Second

// Do performs an HTTP request with context-aware cancellation; req and resp
// are fasthttp pooled objects — the caller acquires and releases them.
// A deadline in ctx selects DoDeadline (no goroutine overhead); a deadline-
// less ctx uses DoTimeout with the 60s default, avoiding a goroutine that
// would race the caller's pool release of req/resp. An already-done ctx
// returns ctx.Err() without sending. Cancellation without a deadline should
// carry a deadline: AGENTS.md §11 requires cancellation within 10ms, which
// implies one exists.
func (c *Client) Do(ctx context.Context, req *fasthttp.Request, resp *fasthttp.Response) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if deadline, ok := ctx.Deadline(); ok {
		return c.DoDeadline(req, resp, deadline)
	}

	return c.DoTimeout(req, resp, defaultDoTimeout)
}

// DoTimeout performs an HTTP request with a fixed timeout — a convenience
// wrapper for callers needing a per-call timeout independent of context.
func (c *Client) DoTimeout(req *fasthttp.Request, resp *fasthttp.Response, timeout time.Duration) error {
	return c.Client.DoTimeout(req, resp, timeout)
}

// PipelineDo performs an HTTP request via a PipelineClient with context-
// aware cancellation — Client.Do's mirror for fasthttp.PipelineClient (a
// deadline selects DoDeadline; no deadline uses the 60s DoTimeout default;
// a done ctx returns ctx.Err() immediately).
//
// Unlike fasthttp.Client, PipelineClient does not retry requests that fail
// on a pooled connection the server just closed: the first call after an
// idle gap surfaces io.EOF, EPIPE, or "pipeline connection has been
// stopped" (worker teardown while queued). Callers must keep their idle
// timeout below the peer's admin-server idle timeout so the client closes
// idle connections first (config.Cluster.PeerMaxIdleConnDuration); retries
// belong at the caller for idempotent RPCs if that ordering cannot be
// guaranteed.
func PipelineDo(ctx context.Context, c *fasthttp.PipelineClient, req *fasthttp.Request, resp *fasthttp.Response) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if deadline, ok := ctx.Deadline(); ok {
		return c.DoDeadline(req, resp, deadline)
	}
	return c.DoTimeout(req, resp, defaultDoTimeout)
}

// Server wraps fasthttp.Server for inbound HTTP (data plane, admin,
// cluster) — a thin wrapper providing a consistent type across the codebase
// and logging integration in future phases.
//
// Unstable.
type Server struct {
	*fasthttp.Server
}

// NewServer creates a transport Server from a raw fasthttp.Server.
func NewServer(fs *fasthttp.Server) *Server {
	return &Server{Server: fs}
}

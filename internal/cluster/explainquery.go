package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// Explain-query channel (issue #971): the default `bouine explain`
// asks the ring owner for the full decision-tree document of one URL,
// so a read-only admin call that lands on a non-owner behind a
// load-balanced admin Service still reports the owner's authoritative
// view (`--node` opts out to the answering node). Like the keys-query
// channel (issue #816) this is a
// point-to-point GET between admin servers: the owner resolves
// variants and bans on its own side in one shot, so the payload is
// the full explain document — never re-fragmented per key.

const (
	// PeerExplainPath is mounted on each peer's admin server. Token
	// is not required: like every /v1/peer/* route the traffic is
	// intra-cluster and the admin port is network-isolated in
	// production (see AGENTS.md §6). The path is new, so an older peer
	// answers non-200 (401 on a token-protected peer before routing,
	// 404 when the token is empty) and the caller falls back to the
	// local answer with partial=true — wire-safe against rolling
	// upgrades.
	PeerExplainPath = "/v1/peer/explain"
	// maxExplainQueryBytes caps the peer explain response we accept
	// and hand to the decoder. The document is small for typical
	// objects (the stored-variant list is the only growable field),
	// so 256 KiB leaves generous headroom; the transport read itself
	// is bounded by the shared pipeline client's ReadTimeout, this
	// cap is the accept/reject line after it.
	maxExplainQueryBytes = 256 << 10
)

// NewPeerExplainHandler returns a fasthttp.RequestHandler that answers
// GET /v1/peer/explain?url=<raw> with the local decision-tree document,
// delegating to fn (the node's explain provider). The document is
// encoded verbatim as JSON: the type lives in internal/admin, which
// this package must not import (layer matrix), so fn returns any and
// the wire bytes are produced here.
func NewPeerExplainHandler(fn func(ctx context.Context, rawURL string) any) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		raw := string(ctx.QueryArgs().Peek("url"))
		if raw == "" {
			ctx.Error("bad request: missing url query parameter", fasthttp.StatusBadRequest)
			return
		}
		doc := fn(ctx, raw)
		ctx.Response.Header.Set(header.ContentType, "application/json")
		ctx.SetStatusCode(fasthttp.StatusOK)
		_ = json.NewEncoder(ctx).Encode(doc)
	}
}

// QueryExplain asks peer for the explain document of rawURL over the
// peer admin channel. It reuses the fetcher's pipelined client pool,
// the per-address breaker, and the PeerFetchTimeout RPC budget, but
// not a fetch semaphore slot (same rationale as QueryKeyState: an
// admin-path read, never a data-plane miss). The body is returned raw
// and decoded leniently by the caller: unlike /v1/peer/keys/find this
// payload is produced only by peers new enough to know the route, and
// forward compatibility (a newer peer adding a field) must not break
// the read. A non-200 answer — including the 404 of an older peer —
// is an error; the caller decides on the local fallback.
func (f *PeerFetcher) QueryExplain(ctx context.Context, peer api.PeerInfo, rawURL string) ([]byte, error) {
	addr := peerAddr(peer)
	if !f.breakerAllowed(addr) {
		return nil, fmt.Errorf("cluster: explain query: peer %s in breaker cooldown", addr)
	}
	c := f.getPipelineClient(addr)
	if c == nil {
		return nil, fmt.Errorf("cluster: explain query: fetcher closed")
	}
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.Header.SetMethod(fasthttp.MethodGet)
	req.SetRequestURI(PeerExplainPath + "?url=" + url.QueryEscape(rawURL))
	req.SetHost(addr)
	req.Header.Set(ClusterVersionHeader, ClusterProtocolVersion)
	if err := f.pipelineDo(ctx, c, req, resp); err != nil {
		f.recordPeerFailure(addr)
		return nil, fmt.Errorf("cluster: explain query: %w", err)
	}
	f.recordPeerSuccess(addr)
	if resp.StatusCode() != fasthttp.StatusOK {
		return nil, fmt.Errorf("cluster: explain query: status %d from %s", resp.StatusCode(), addr)
	}
	body := resp.Body()
	if len(body) > maxExplainQueryBytes {
		return nil, fmt.Errorf("cluster: explain query: response exceeds %d bytes", maxExplainQueryBytes)
	}
	if !json.Valid(body) {
		return nil, fmt.Errorf("cluster: explain query: response is not valid JSON")
	}
	return append([]byte(nil), body...), nil
}

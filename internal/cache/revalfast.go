package cache

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/api"
)

// revalHeadPool recycles the serialized outbound revalidation heads; the
// fetch copies Head into its own pooled buffer synchronously, so the head is
// free to recycle as soon as DoDirectFetch returns.
var revalHeadPool = sync.Pool{
	New: func() any { b := make([]byte, 0, 1024); return &b },
}

// revalHeadPoolMax caps what revalHeadPool retains.
const revalHeadPoolMax = 64 << 10

// strHost is the Host header name for the byte-wise skip in doFetchBgDirect.
var strHost = []byte("Host")

// The direct revalidation fetch: a revalidation is a conditional GET (or HEAD)
// — idempotent, and its 304 answer is bodyless — so the raw pooled fetch
// serves it with the same shape declines the direct miss uses: an unservable
// response falls back to the ordinary client's re-fetch, which is safe for an
// idempotent method. The request head is serialized from the revalidation
// request the slow path already built (conditional headers, outbound
// rewrites, trace headers included), so the fetch is faithful by
// construction; only the fetch engine changes.

// doFetchBgDirect runs the revalidation fetch through the raw pooled client
// when the request qualifies, converting the raw result to the fill
// machinery's fetchResult; every decline — unsupported pool, unservable
// shape, non-origin-form target — keeps the ordinary doFetchBg, which
// re-fetches. A raw fetch that reached the origin and errored is returned as
// the fetch error itself, the ordinary client's surface.
func (h *Handler) doFetchBgDirect(ctx context.Context, req *fasthttp.Request) (res fetchResult) {
	if h.directFetch == nil {
		return h.doFetchBg(ctx, req)
	}
	method := string(req.Header.Method())
	if method != "GET" && method != "HEAD" {
		return h.doFetchBg(ctx, req)
	}
	uri := req.URI()
	path := string(uri.Path())
	if len(path) == 0 || path[0] != '/' {
		return h.doFetchBg(ctx, req)
	}
	// Serialize the outbound head from the raw header block, skipping only
	// the Host line (the fetch owns it): bytes are appended verbatim — no
	// per-header string(k)/string(v) conversions, which were a measurable
	// share of miss-path allocations (fasthttp allocArg/appendArg).
	headPtr := revalHeadPool.Get().(*[]byte)
	head := (*headPtr)[:0]
	for k, v := range req.Header.All() {
		if bytes.EqualFold(k, strHost) {
			continue // the fetch owns the Host line
		}
		head = append(head, k...)
		head = append(head, ": "...)
		head = append(head, v...)
		head = append(head, '\r', '\n')
	}

	deadline := time.Time{}
	if h.fetchTimeout > 0 {
		deadline = time.Now().Add(h.fetchTimeout)
	}
	raw, err := h.directFetch.DoDirectFetch(api.DirectFetchRequest{
		Head:     head,
		Host:     string(req.Header.Host()),
		Path:     path,
		Query:    string(uri.QueryString()),
		Method:   method,
		MaxBody:  int(h.maxResponseBytes),
		Deadline: deadline,
	})
	// DoDirectFetch copies Head into its pooled request buffer before
	// returning, so the head buffer is free to recycle here on every path.
	if cap(head) <= revalHeadPoolMax {
		*headPtr = head[:0]
		revalHeadPool.Put(headPtr)
	}
	if err != nil {
		if errors.Is(err, api.ErrDirectFetchUnsupported) || errors.Is(err, api.ErrDirectFetchShape) ||
			errors.Is(err, api.ErrDirectFetchExotic) {
			// Safe for an idempotent method: the ordinary client re-fetches.
			return h.doFetchBg(ctx, req)
		}
		return fetchResult{Err: err}
	}
	// The raw body is an exact-size, cache-owned allocation (readDirectBody),
	// so the store may alias it like doFetchBg's bodyOwned copy.
	return fetchResult{
		StatusCode: raw.Status,
		Header:     fromHeaderMap(mapFromRawHead(raw.Head)),
		Body:       raw.Body,
		Delay:      raw.Delay,
		bodyOwned:  true,
	}
}

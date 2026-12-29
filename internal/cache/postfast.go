package cache

import (
	"bytes"
	"errors"
	"strconv"
	"time"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/observability/tracing"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// The direct invalidating proxy (the direct miss/bypass paths' fetch twin for
// POST/PUT/DELETE): the request is already fully materialized when the slow
// path reaches invalidateAndProxy, so the raw pooled fetch writes the whole
// request — head, then body — in one Write, reads the response head and body
// inline, and hands the materialized response to the ordinary downstream
// code (streaming gate, over-cap 502, header copy, body write, invalidations,
// reusable POST store). A POST cannot be re-issued: the origin may have acted
// on it — so the fetch owns every response shape it can read (chunked decoded,
// close-framed read to EOF, both capped) instead of declining, never retries
// past a stale connection, and the over-cap shape keeps the slow path's own
// "upstream response too large" surface.

// directPostMaxBodyBytes caps the request body a direct invalidating fetch
// writes from the parser-side buffer: past it the ordinary client's streaming
// upload machinery owns the request. The CF-shape POSTs (~22 KB) sit well
// inside.
const directPostMaxBodyBytes = 64 << 10

// directPostCapable reports whether the route config keeps a direct
// invalidating fetch byte-faithful: rewrites and the forwarded policy change
// the outbound request, and tracing injects its span headers into the origin
// request — the raw fetch carries none of those, so those routes keep the
// ordinary client. Cluster machinery is not gated: invalidations fan out
// from the downstream code either way.
func directPostCapable(h *Handler) bool {
	return h.directFetch != nil &&
		h.fastClient != nil &&
		len(h.stripPrefix) == 0 &&
		h.pathRewrite == nil &&
		h.reqHeaderSet == nil &&
		h.reqHeaderRemove == nil &&
		h.respHeaderSet == nil &&
		h.respHeaderRemove == nil &&
		!h.forwarded.Enabled() &&
		!tracing.Enabled()
}

// postDirectQualifies gates the request side; declines are free — the
// ordinary path re-fetches nothing because it has not fetched yet.
func postDirectQualifies(ctx *fasthttp.RequestCtx) bool {
	switch string(ctx.Method()) {
	case "POST", "PUT", "DELETE":
	default:
		return false
	}
	// A chunked or otherwise lengthless request body keeps the ordinary
	// client (its upload machinery owns those shapes).
	if ctx.Request.Header.ContentLength() < 0 {
		return false
	}
	if len(ctx.Request.Body()) > directPostMaxBodyBytes {
		return false
	}
	// Origin-form targets only: absolute-form goes through the ordinary
	// path's URI handling.
	uri := ctx.RequestURI()
	if len(uri) == 0 || uri[0] != '/' {
		return false
	}
	return true
}

// fetchDirectPost runs the raw invalidating fetch and materializes the
// response into a fasthttp.Response — Header.Read parses the same raw head
// bytes the ordinary client would, so every downstream branch sees the slow
// path's own shapes. ErrDirectFetchShape is the over-cap surface; every
// other error is the ordinary fetch's error surface.
func (h *Handler) fetchDirectPost(ctx *fasthttp.RequestCtx) (*fasthttp.Response, error) {
	// The outbound header copy the ordinary path builds: hop-by-hop set
	// stripped, Accept-Encoding bucketed — then serialized to raw lines.
	rh := &fasthttp.RequestHeader{}
	copyOutboundHeaders(rh, &ctx.Request.Header)
	h.rewriteOutboundAE(rh)
	head := make([]byte, 0, 512)
	for k, v := range rh.All() {
		if api.EqualFold(string(k), header.Host) {
			continue // the fetch owns the Host line
		}
		if api.EqualFold(string(k), header.ContentLength) {
			continue // the body's own length is appended below
		}
		head = append(head, k...)
		head = append(head, ": "...)
		head = append(head, v...)
		head = append(head, '\r', '\n')
	}
	head = append(head, header.ContentLength...)
	head = append(head, ": "...)
	head = strconv.AppendInt(head, int64(len(ctx.Request.Body())), 10)
	head = append(head, '\r', '\n')

	uri := h.originURI(ctx.RequestURI())
	path, query := splitDirectTarget(uri)

	deadline := time.Time{}
	if h.fetchTimeout > 0 {
		deadline = time.Now().Add(h.fetchTimeout)
	}
	res, err := h.directFetch.DoDirectFetch(api.DirectFetchRequest{
		Head:     head,
		Host:     string(ctx.Host()),
		Path:     path,
		Query:    query,
		Method:   string(ctx.Method()),
		Body:     ctx.Request.Body(),
		MaxBody:  int(h.maxResponseBytes),
		Own:      true,
		Deadline: deadline,
	})
	if err != nil {
		return nil, err
	}
	return materializeDirectResponse(res)
}

// splitDirectTarget splits an origin-form request target into its path and
// query; a fragment ends the target like the ordinary client's URI parse.
func splitDirectTarget(uri []byte) (string, string) {
	if i := bytes.IndexByte(uri, '#'); i >= 0 {
		uri = uri[:i]
	}
	path, query := uri, []byte(nil)
	if i := bytes.IndexByte(uri, '?'); i >= 0 {
		path, query = uri[:i], uri[i+1:]
	}
	return string(path), string(query)
}

// materializeDirectResponse parses the raw fetch result into a materialized
// fasthttp.Response: the origin's own head lines are added one by one (the
// same canonicalized store the ordinary client's parser produces), the
// decoded body is set raw with its exact length, and hop framing is set
// explicitly — a decoded chunked or close-framed body must not keep its
// Transfer-Encoding header, and a bodyless status carries no length. The
// origin's Connection line is forwarded like the ordinary client's parsed
// response forwards it.
func materializeDirectResponse(res *api.DirectFetchResult) (*fasthttp.Response, error) {
	resp := fasthttp.AcquireResponse()
	resp.SetStatusCode(res.Status)
	for len(res.Head) > 0 {
		lineEnd := bytes.Index(res.Head, rawLineSep)
		var line []byte
		if lineEnd < 0 {
			line, res.Head = res.Head, nil
		} else {
			line, res.Head = res.Head[:lineEnd], res.Head[lineEnd+2:]
		}
		colon := bytes.IndexByte(line, ':')
		if colon <= 0 {
			continue
		}
		key, val := line[:colon], bytes.Trim(line[colon+1:], " \t")
		if api.EqualFold(string(key), header.ContentLength) {
			continue // the decoded body's own length is set below
		}
		if api.EqualFold(string(key), header.TransferEncoding) {
			continue // the decoded body ships identity-framed
		}
		resp.Header.AddBytesKV(key, val)
	}
	if len(res.Body) > 0 {
		resp.Header.SetContentLength(len(res.Body))
		resp.SetBodyRaw(res.Body)
	}
	return resp, nil
}

// directPostErrorSurface reports whether the direct invalidating fetch's
// error keeps the slow path's over-cap branch ("upstream response too
// large"); every other error takes the ordinary writeUpstreamError surface.
func directPostOverCap(err error) bool {
	return errors.Is(err, api.ErrDirectFetchShape)
}

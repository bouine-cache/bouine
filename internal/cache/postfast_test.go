package cache

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// postTestHandler builds a direct-post-capable handler around a scripted raw
// fetcher, with the ordinary flow's client wired as the fallback.
func postTestHandler(t *testing.T, df api.DirectFetcher) *Handler {
	t.Helper()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	return NewHandler(HandlerConfig{
		Upstream:    origin200("slow-path-fallback"),
		FastClient:  &testFastClient{handler: origin200("fasthttp-flow")},
		DirectFetch: df,
		Store:       store,
	})
}

// postCtx builds a POST RequestCtx carrying a body.
func postCtx(t *testing.T, path, body string) *fasthttp.RequestCtx {
	t.Helper()
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod("POST")
	ctx.Request.SetRequestURI(path)
	ctx.Request.Header.SetHost("example.com")
	ctx.Request.Header.Set("Content-Type", "text/plain")
	ctx.Request.SetBody([]byte(body))
	return ctx
}

// postDirectSpy scripts the raw fetch and records the request it received.
type postDirectSpy struct {
	head []byte
	body []byte
	resp *api.DirectFetchResult
	err  error
}

func (s *postDirectSpy) DoDirectFetch(fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	s.head = fr.Head
	s.body = fr.Body
	if s.err != nil {
		return nil, s.err
	}
	return s.resp, nil
}

func TestPostDirect_ServesAndInvalidates(t *testing.T) {
	t.Parallel()
	spy := &postDirectSpy{resp: &api.DirectFetchResult{
		Status: 200,
		Head:   []byte("Content-Type: application/json\r\nX-Origin-Marker: yes\r\n"),
		Body:   []byte(`{"ok":true}`),
	}}
	invalidated := make(chan string, 4)
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:      origin200("slow-path-fallback"),
		FastClient:    &testFastClient{handler: origin200("stale-get-body")},
		DirectFetch:   spy,
		Store:         store,
		OnInvalidated: func(u string) { invalidated <- u },
	})

	// Pre-store the GET representation through the ordinary fill.
	getCtx := &fasthttp.RequestCtx{}
	getCtx.Request.Header.SetMethod("GET")
	getCtx.Request.SetRequestURI("/api/thing")
	getCtx.Request.Header.SetHost("example.com")
	h.ServeRequest(getCtx)
	require.Equal(t, "stale-get-body", string(getCtx.Response.Body()))

	ctx := postCtx(t, "/api/thing", "create-payload")
	h.invalidateAndProxy(ctx)

	assert.Equal(t, 200, ctx.Response.StatusCode())
	assert.Equal(t, `{"ok":true}`, string(ctx.Response.Body()))
	assert.Equal(t, "MISS", string(ctx.Response.Header.Peek(header.XCache)))
	assert.Equal(t, "yes", string(ctx.Response.Header.Peek("X-Origin-Marker")))

	// The wire request: head lines with the body's own Content-Length, the
	// body bytes, POST method.
	assert.True(t, strings.HasPrefix(string(spy.head), "Content-Type: text/plain\r\n"), "head: %s", spy.head)
	assert.Contains(t, string(spy.head), "Content-Length: 14\r\n")
	assert.Equal(t, "create-payload", string(spy.body))

	// The invalidation ran: the stored GET is gone and the URL was reported.
	select {
	case u := <-invalidated:
		assert.Contains(t, u, "/api/thing")
	default:
		t.Fatal("the POST must report its invalidated URL")
	}
	getRI := requestInfoFromCtx(getCtx)
	getRI.Method = "GET"
	obj, _, _ := h.store.Get(context.Background(), BuildKey(getRI, h.policy))
	assert.Nil(t, obj, "the POST must purge the GET representation")
}

func TestPostDirect_OverCapKeepsSlowPathSurface(t *testing.T) {
	t.Parallel()
	h := postTestHandler(t, &postDirectSpy{err: api.ErrDirectFetchShape})
	ctx := postCtx(t, "/api/thing", "create-payload")
	h.invalidateAndProxy(ctx)
	assert.Equal(t, fasthttp.StatusBadGateway, ctx.Response.StatusCode())
	assert.Equal(t, "upstream response too large", string(ctx.Response.Body()))
}

func TestPostDirect_FetchErrorKeepsUpstreamSurface(t *testing.T) {
	t.Parallel()
	h := postTestHandler(t, &postDirectSpy{err: errors.New("dial tcp: connection refused")})
	ctx := postCtx(t, "/api/thing", "create-payload")
	h.invalidateAndProxy(ctx)
	assert.Equal(t, fasthttp.StatusBadGateway, ctx.Response.StatusCode())
	assert.Equal(t, "MISS", string(ctx.Response.Header.Peek(header.XCache)))
}

// TestPostDirect_DeclinesTakeOrdinaryPath: a chunked request body (no
// Content-Length) and a non-POST method never reach the raw fetcher.
func TestPostDirect_DeclinesTakeOrdinaryPath(t *testing.T) {
	t.Parallel()
	spy := &postDirectSpy{resp: &api.DirectFetchResult{Status: 500}}
	h := postTestHandler(t, spy)

	// Chunked request: fasthttp reports ContentLength -1 for a chunked body
	// set via SetBody... a streaming request keeps the ordinary path.
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod("POST")
	ctx.Request.SetRequestURI("/api/thing")
	ctx.Request.Header.SetHost("example.com")
	ctx.Request.Header.SetContentLength(-1) // unknown length: the ordinary upload machinery owns it
	h.invalidateAndProxy(ctx)
	assert.Equal(t, "fasthttp-flow", string(ctx.Response.Body()), "the ordinary client owns the fetch")
	assert.Nil(t, spy.head, "the raw fetcher must not be consulted")
}

func TestPostDirect_Gates(t *testing.T) {
	t.Parallel()
	// postDirectQualifies: method, length, cap, origin-form.
	ok := postCtx(t, "/p", "b")
	assert.True(t, postDirectQualifies(ok))
	for _, tc := range []struct {
		name string
		mut  func(*fasthttp.RequestCtx)
	}{
		{"GET method", func(c *fasthttp.RequestCtx) { c.Request.Header.SetMethod("GET") }},
		{"absolute-form", func(c *fasthttp.RequestCtx) { c.Request.SetRequestURI("http://example.com/p") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := postCtx(t, "/p", "b")
			tc.mut(c)
			assert.False(t, postDirectQualifies(c))
		})
	}
	// Body over the direct cap keeps the ordinary path.
	big := postCtx(t, "/p", strings.Repeat("x", directPostMaxBodyBytes+1))
	assert.False(t, postDirectQualifies(big))
}

func TestMaterializeDirectResponse(t *testing.T) {
	t.Parallel()
	t.Run("known CL", func(t *testing.T) {
		resp, err := materializeDirectResponse(&api.DirectFetchResult{
			Status: 201,
			Head:   []byte("Content-Type: application/json\r\nX-M: yes\r\n"),
			Body:   []byte(`{"id":1}`),
		})
		require.NoError(t, err)
		defer fasthttp.ReleaseResponse(resp)
		assert.Equal(t, 201, resp.StatusCode())
		assert.Equal(t, `{"id":1}`, string(resp.Body()))
		assert.Equal(t, "yes", string(resp.Header.Peek("X-M")))
		assert.Equal(t, "8", string(resp.Header.Peek(header.ContentLength)))
	})
	t.Run("chunked decoded strips TE", func(t *testing.T) {
		resp, err := materializeDirectResponse(&api.DirectFetchResult{
			Status: 200,
			Head:   []byte("Transfer-Encoding: chunked\r\nContent-Type: text/plain\r\n"),
			Body:   []byte("decoded"),
		})
		require.NoError(t, err)
		defer fasthttp.ReleaseResponse(resp)
		assert.Empty(t, string(resp.Header.Peek(header.TransferEncoding)), "a decoded body must not ship with chunked framing headers")
		assert.Equal(t, "text/plain", string(resp.Header.Peek(header.ContentType)))
		assert.Equal(t, "decoded", string(resp.Body()))
	})
	t.Run("bodyless 204", func(t *testing.T) {
		resp, err := materializeDirectResponse(&api.DirectFetchResult{
			Status: 204,
			Head:   []byte("X-M: yes\r\n"),
		})
		require.NoError(t, err)
		defer fasthttp.ReleaseResponse(resp)
		assert.Equal(t, 204, resp.StatusCode())
		assert.Empty(t, resp.Body())
	})
}

func TestSplitDirectTarget(t *testing.T) {
	t.Parallel()
	p, q := splitDirectTarget([]byte("/a/b?k=v&x=1"))
	assert.Equal(t, "/a/b", p)
	assert.Equal(t, "k=v&x=1", q)
	p, q = splitDirectTarget([]byte("/a/b#frag"))
	assert.Equal(t, "/a/b", p)
	assert.Empty(t, q)
}

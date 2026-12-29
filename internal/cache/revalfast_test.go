package cache

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// revalDirectSpy scripts the raw revalidation fetch and records the request.
type revalDirectSpy struct {
	head    []byte
	inmSeen bool
	resp    *api.DirectFetchResult
	err     error
}

func (s *revalDirectSpy) DoDirectFetch(fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	s.head = fr.Head
	for _, line := range splitLines(string(fr.Head)) {
		if len(line) > 2 && line[:14] == "If-None-Match:" {
			s.inmSeen = true
		}
	}
	if s.err != nil {
		return nil, s.err
	}
	return s.resp, nil
}

func splitLines(s string) []string {
	var out []string
	start := 0
	for i := 0; i+1 < len(s); i++ {
		if s[i] == '\r' && s[i+1] == '\n' {
			out = append(out, s[start:i])
			start = i + 2
			i++
		}
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}

// revalHandler wires the spy plus the ordinary client fallback.
func revalHandler(t *testing.T, spy *revalDirectSpy) *Handler {
	t.Helper()
	return NewHandler(HandlerConfig{
		Upstream:    origin200("slow-path-fallback"),
		FastClient:  &testFastClient{handler: origin200("ordinary-flow")},
		DirectFetch: spyDirectAdapter{spy},
		Store:       storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2}),
	})
}

// spyDirectAdapter adapts the reval spy to api.DirectFetcher with the
// fallback semantics doFetchBgDirect expects (shape/unsupported → ordinary).
type spyDirectAdapter struct{ s *revalDirectSpy }

func (a spyDirectAdapter) DoDirectFetch(fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	return a.s.DoDirectFetch(fr)
}

func TestRevalDirect_304Converts(t *testing.T) {
	t.Parallel()
	spy := &revalDirectSpy{resp: &api.DirectFetchResult{
		Status: 304,
		Head:   []byte("ETag: \"v1\"\r\nCache-Control: max-age=60\r\n"),
	}}
	h := revalHandler(t, spy)

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod("GET")
	req.SetRequestURI("/p")
	req.Header.SetHost("example.com")
	req.Header.Set(header.IfNoneMatch, `"v1"`)

	res := h.doFetchBgDirect(context.Background(), req)
	require.NoError(t, res.Err)
	assert.Equal(t, 304, res.StatusCode)
	assert.Empty(t, res.Body)
	assert.True(t, spy.inmSeen, "the conditional header must cross the wire")
	assert.Equal(t, `"v1"`, res.Header.ToMap().Get(header.ETag), "the 304's validators reach the merge")
	assert.True(t, res.bodyOwned)
	assert.False(t, res.Delay < 0)
}

func TestRevalDirect_FallbackOnShape(t *testing.T) {
	t.Parallel()
	spy := &revalDirectSpy{err: api.ErrDirectFetchShape}
	h := revalHandler(t, spy)

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod("GET")
	req.SetRequestURI("/p")
	req.Header.SetHost("example.com")

	res := h.doFetchBgDirect(context.Background(), req)
	require.NoError(t, res.Err)
	assert.Equal(t, 200, res.StatusCode)
	assert.Equal(t, "ordinary-flow", string(res.Body), "a shape decline re-fetches through the ordinary client")
}

func TestRevalDirect_NonGETKeepsOrdinary(t *testing.T) {
	t.Parallel()
	spy := &revalDirectSpy{}
	h := revalHandler(t, spy)

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod("POST")
	req.SetRequestURI("/p")
	req.Header.SetHost("example.com")

	res := h.doFetchBgDirect(context.Background(), req)
	require.NoError(t, res.Err)
	assert.Equal(t, "ordinary-flow", string(res.Body))
	assert.Nil(t, spy.head, "a non-GET never reaches the raw fetcher")
}

func TestRevalDirect_OriginErrorIsFetchError(t *testing.T) {
	t.Parallel()
	spy := &revalDirectSpy{err: errDialFailed}
	h := revalHandler(t, spy)

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod("GET")
	req.SetRequestURI("/p")
	req.Header.SetHost("example.com")

	res := h.doFetchBgDirect(context.Background(), req)
	assert.Error(t, res.Err, "an origin error is the fetch error, not a fallback re-fetch")
}

var errDialFailed = &dialError{}

type dialError struct{}

func (*dialError) Error() string { return "dial tcp: connection refused" }

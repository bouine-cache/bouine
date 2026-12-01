package cluster

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
	"github.com/bouine-cache/bouine/pkg/api"

	"github.com/valyala/fasthttp"
)

func TestPeerExplainHandler(t *testing.T) {
	t.Parallel()
	handler := NewPeerExplainHandler(func(_ context.Context, rawURL string) any {
		return map[string]any{"url": rawURL, "verdict": "hit"}
	})

	srv := fasthttptest.NewServer(t, handler)
	defer srv.Close()

	client := &fasthttp.Client{}
	do := func(query string) (int, map[string]any) {
		t.Helper()
		req := fasthttp.AcquireRequest()
		resp := fasthttp.AcquireResponse()
		defer fasthttp.ReleaseRequest(req)
		defer fasthttp.ReleaseResponse(resp)
		req.SetRequestURI("http://" + srv.Addr + PeerExplainPath + "?" + query)
		require.NoError(t, client.Do(req, resp))
		var doc map[string]any
		if resp.StatusCode() == fasthttp.StatusOK {
			require.NoError(t, json.Unmarshal(resp.Body(), &doc))
		}
		return resp.StatusCode(), doc
	}

	code, doc := do("url=https%3A%2F%2Fexample.com%2Fp%3Fx%3D1")
	require.Equal(t, fasthttp.StatusOK, code)
	assert.Equal(t, "https://example.com/p?x=1", doc["url"])
	assert.Equal(t, "hit", doc["verdict"])

	// Missing url is a 400.
	code, _ = do("")
	assert.Equal(t, fasthttp.StatusBadRequest, code)
}

func TestPeerFetcher_QueryExplain(t *testing.T) {
	t.Parallel()
	want := map[string]any{"url": "https://example.com/p", "verdict": "miss", "reason": "banned"}

	srv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		require.Equal(t, "GET", string(ctx.Method()))
		require.Equal(t, "https://example.com/p", string(ctx.QueryArgs().Peek("url")))
		require.Equal(t, ClusterProtocolVersion, string(ctx.Request.Header.Peek(ClusterVersionHeader)))
		ctx.Response.Header.SetContentType("application/json")
		_ = json.NewEncoder(ctx).Encode(want)
	})
	defer srv.Close()

	f := NewPeerFetcherWithConfig(PeerFetcherConfig{MaxIdleConnDuration: 100 * time.Millisecond}, nil, nil)
	defer func() { _ = f.Close(context.Background()) }()

	body, err := f.QueryExplain(context.Background(), api.PeerInfo{AdminAddr: srv.Addr}, "https://example.com/p")
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(body, &got))
	assert.Equal(t, want, got)
}

func TestPeerFetcher_QueryExplain_Errors(t *testing.T) {
	t.Parallel()
	f := NewPeerFetcherWithConfig(PeerFetcherConfig{MaxIdleConnDuration: 100 * time.Millisecond}, nil, nil)
	defer func() { _ = f.Close(context.Background()) }()

	// An older peer that does not know the route answers 404: the
	// caller falls back to local with partial=true.
	notFound := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusNotFound)
	})
	defer notFound.Close()
	_, err := f.QueryExplain(context.Background(), api.PeerInfo{AdminAddr: notFound.Addr}, "https://example.com/x")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "status 404")

	// Non-JSON bodies are rejected.
	garbage := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		_, _ = ctx.WriteString("not json at all")
	})
	defer garbage.Close()
	_, err = f.QueryExplain(context.Background(), api.PeerInfo{AdminAddr: garbage.Addr}, "https://example.com/x")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not valid JSON")

	// Transport failure (nothing listens there).
	_, err = f.QueryExplain(context.Background(), api.PeerInfo{AdminAddr: "127.0.0.1:1"}, "https://example.com/x")
	require.Error(t, err)

	// Oversized bodies are rejected before decoding.
	big := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.SetContentType("application/json")
		ctx.Write(make([]byte, maxExplainQueryBytes+1)) //nolint:errcheck // test payload
	})
	defer big.Close()
	_, err = f.QueryExplain(context.Background(), api.PeerInfo{AdminAddr: big.Addr}, "https://example.com/x")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds")
}

package admin

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/api"
)

func cdnTestServer(cfg Config) *Server {
	cfg.Token = "test"
	cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	return New(cfg)
}

func decodeBody(t *testing.T, ctx *fasthttp.RequestCtx) map[string]any {
	t.Helper()
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(ctx.Response.Body(), &decoded))
	return decoded
}

func TestCDNStatus_ListsEveryProvider(t *testing.T) {
	t.Parallel()
	lastError := "fastly: API error 403"
	s := cdnTestServer(Config{CDNStatusFn: func() []api.CDNStatus {
		return []api.CDNStatus{
			{Provider: "cloudflare", ScopeID: "zone-1", Enabled: true, Async: true},
			{Provider: "fastly", ScopeID: "service-1", Enabled: true, LastError: &lastError},
		}
	}})
	ctx := testCtxWithAuth("GET", "/v1/cdn/status", "test")

	s.Handler()(ctx)

	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	body := decodeBody(t, ctx)
	providers, ok := body["providers"].([]any)
	require.True(t, ok)
	require.Len(t, providers, 2)
	first, ok := providers[0].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "cloudflare", first["provider"])
	assert.Equal(t, "zone-1", first["scope_id"])
	assert.Equal(t, true, first["enabled"])
	assert.Equal(t, true, first["async"])
	second, ok := providers[1].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "fastly", second["provider"])
	assert.Equal(t, "fastly: API error 403", second["last_error"])
}

func TestCDNStatus_WithoutProviderFnIsNotFound(t *testing.T) {
	t.Parallel()
	s := cdnTestServer(Config{})
	ctx := testCtxWithAuth("GET", "/v1/cdn/status", "test")

	s.Handler()(ctx)

	assert.Equal(t, fasthttp.StatusNotFound, ctx.Response.StatusCode())
}

func TestCDNPropagate_ForwardsTheRequest(t *testing.T) {
	t.Parallel()
	var received []api.CDNPropagateRequest
	s := cdnTestServer(Config{CDNPropagateFn: func(_ context.Context, req api.CDNPropagateRequest) error {
		received = append(received, req)
		return nil
	}})
	ctx := testCtxWithBodyAuth("POST", "/v1/cdn/propagate", []byte(`{"kind":"urls","items":["https://example.com/a","https://example.com/b"]}`), "test")

	s.Handler()(ctx)

	require.Equal(t, fasthttp.StatusAccepted, ctx.Response.StatusCode())
	assert.Equal(t, "accepted", decodeBody(t, ctx)["status"])
	require.Len(t, received, 1)
	assert.Equal(t, api.CDNPropagateRequest{Kind: "urls", Items: []string{"https://example.com/a", "https://example.com/b"}}, received[0])
}

func TestCDNPropagate_RejectsAnIncompleteRequest(t *testing.T) {
	t.Parallel()
	for _, body := range []string{`{}`, `{"kind":"urls"}`, `{"items":["a"]}`, `not json`} {
		s := cdnTestServer(Config{CDNPropagateFn: func(context.Context, api.CDNPropagateRequest) error {
			t.Fatal("an incomplete request must not reach a provider")
			return nil
		}})
		ctx := testCtxWithBodyAuth("POST", "/v1/cdn/propagate", []byte(body), "test")

		s.Handler()(ctx)

		assert.Equal(t, fasthttp.StatusBadRequest, ctx.Response.StatusCode(), body)
	}
}

func TestCDNPropagate_ReportsAProviderFailure(t *testing.T) {
	t.Parallel()
	s := cdnTestServer(Config{CDNPropagateFn: func(context.Context, api.CDNPropagateRequest) error {
		return errors.New("cdn: no provider takes kind hosts")
	}})
	ctx := testCtxWithBodyAuth("POST", "/v1/cdn/propagate", []byte(`{"kind":"hosts","items":["example.com"]}`), "test")

	s.Handler()(ctx)

	require.Equal(t, fasthttp.StatusBadGateway, ctx.Response.StatusCode())
	assert.Contains(t, decodeBody(t, ctx), "error")
}

func TestCDNPropagate_WithoutProviderFnIsNotFound(t *testing.T) {
	t.Parallel()
	s := cdnTestServer(Config{})
	ctx := testCtxWithBodyAuth("POST", "/v1/cdn/propagate", []byte(`{"kind":"urls","items":["a"]}`), "test")

	s.Handler()(ctx)

	assert.Equal(t, fasthttp.StatusNotFound, ctx.Response.StatusCode())
}

// TestCloudflareStatus_ShapeIsUnchanged pins the keys of the Cloudflare-only status route,
// which predates /v1/cdn/status and whose shape clients may read. Zero-valued number and
// bool fields are part of that shape: the response encoder keeps them despite omitempty.
func TestCloudflareStatus_ShapeIsUnchanged(t *testing.T) {
	t.Parallel()
	s := cdnTestServer(Config{CFStatusFn: func() CloudflareStatus {
		return CloudflareStatus{Enabled: true, ZoneID: "zone-1", CircuitState: "open", DLQDepth: 2, TokenCount: 3}
	}})
	ctx := testCtxWithAuth("GET", "/v1/cloudflare/status", "test")

	s.Handler()(ctx)

	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	body := string(ctx.Response.Body())
	assert.Equal(t, `{"last_error":null,"last_success_at":null,"zone_id":"zone-1","circuit_state":"open","last_lag_ms":0,"dlq_depth":2,"token_count":3,"enabled":true,"async":false,"batch_enabled":false}`, body)
}

func TestCloudflarePropagate_ForwardsToCloudflareOnly(t *testing.T) {
	t.Parallel()
	var received CFPropagateRequest
	s := cdnTestServer(Config{CFPropagateFn: func(_ context.Context, req CFPropagateRequest) error {
		received = req
		return nil
	}})
	ctx := testCtxWithBodyAuth("POST", "/v1/cloudflare/propagate", []byte(`{"kind":"tags","items":["product-1"]}`), "test")

	s.Handler()(ctx)

	require.Equal(t, fasthttp.StatusAccepted, ctx.Response.StatusCode())
	assert.Equal(t, CFPropagateRequest{Kind: "tags", Items: []string{"product-1"}}, received)
}

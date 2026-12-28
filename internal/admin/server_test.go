package admin

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

func newTestServer(t *testing.T, ready func() bool) *Server {
	t.Helper()
	return New(Config{
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		ReadyFn: ready,
	})
}

func get(t *testing.T, s *Server, path string) (int, []byte) {
	t.Helper()
	ctx := testCtx("GET", path)
	s.Handler()(ctx)
	return ctx.Response.StatusCode(), ctx.Response.Body()
}

func TestHealthz(t *testing.T) {
	t.Parallel()
	s := newTestServer(t, nil)
	status, body := get(t, s, "/healthz")
	require.Equal(t, fasthttp.StatusOK, status)
	var got map[string]string
	err := json.Unmarshal(body, &got)
	require.NoError(t, err, "unmarshal")
	require.Equal(t, "ok", got["status"])
}

func TestReadyz_Ready(t *testing.T) {
	t.Parallel()
	s := newTestServer(t, func() bool { return true })
	status, _ := get(t, s, "/readyz")
	require.Equal(t, fasthttp.StatusOK, status)
}

func TestReadyz_NotReady(t *testing.T) {
	t.Parallel()
	s := newTestServer(t, func() bool { return false })
	status, _ := get(t, s, "/readyz")
	require.Equal(t, fasthttp.StatusServiceUnavailable, status)
}

func TestReadyz_Detail_NotReady(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		ReadyFn: func() bool { return false },
		ConditionsFn: func() []Condition {
			return []Condition{
				{Name: "store-loaded", Ready: true},
				{Name: "listeners-bound", Ready: false},
			}
		},
	})
	status, body := get(t, s, "/readyz?detail=1")
	require.Equal(t, fasthttp.StatusServiceUnavailable, status)
	var resp map[string]any
	err := json.Unmarshal(body, &resp)
	require.NoError(t, err, "unmarshal")
	require.Equal(t, "not-ready", resp["status"])
	conds, ok := resp["conditions"].([]any)
	require.True(t, ok)
	require.Len(t, conds, 2)
}

func TestReadyz_Detail_Ready(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		ReadyFn: func() bool { return true },
		ConditionsFn: func() []Condition {
			return []Condition{
				{Name: "store-loaded", Ready: true},
				{Name: "listeners-bound", Ready: true},
			}
		},
	})
	status, body := get(t, s, "/readyz?detail=1")
	require.Equal(t, fasthttp.StatusOK, status)
	var resp map[string]any
	err := json.Unmarshal(body, &resp)
	require.NoError(t, err, "unmarshal")
	require.Equal(t, "ready", resp["status"])
	conds, ok := resp["conditions"].([]any)
	require.True(t, ok)
	require.Len(t, conds, 2)
}

func TestReadyz_Detail_NoConditionsFn(t *testing.T) {
	t.Parallel()
	s := newTestServer(t, func() bool { return true })
	status, body := get(t, s, "/readyz?detail=1")
	require.Equal(t, fasthttp.StatusOK, status)
	var resp map[string]any
	err := json.Unmarshal(body, &resp)
	require.NoError(t, err, "unmarshal")
	conds, ok := resp["conditions"].([]any)
	require.True(t, ok)
	require.Len(t, conds, 0)
}

func TestVersion(t *testing.T) {
	t.Parallel()
	s := newTestServer(t, nil)
	status, body := get(t, s, "/version")
	require.Equal(t, fasthttp.StatusOK, status)
	require.True(t, bytes.Contains(body, []byte("version")))
}

func TestMetrics_Mounted(t *testing.T) {
	t.Parallel()
	m := observability.NewMetrics()
	s := New(Config{
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Metrics: m,
	})
	status, body := get(t, s, "/metrics")
	require.Equal(t, fasthttp.StatusOK, status)
	require.True(t, bytes.Contains(body, []byte("go_info")))
}

func TestAuth_WriteRequiresToken(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:   "secret",
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn: func(_ api.Key) error { return nil },
	})

	// Write without token → 401.
	ctx := testCtxWithBody("POST", "/v1/purge", []byte(`{"url":"https://example.com/"}`))
	s.Handler()(ctx)
	require.Equal(t, fasthttp.StatusUnauthorized, ctx.Response.StatusCode())

	// Write with wrong token → 401.
	ctx = testCtxWithBodyAuth("POST", "/v1/purge", []byte(`{"url":"https://example.com/"}`), "wrong")
	s.Handler()(ctx)
	require.Equal(t, fasthttp.StatusUnauthorized, ctx.Response.StatusCode())

	// Write with correct token → 200.
	ctx = testCtxWithBodyAuth("POST", "/v1/purge", []byte(`{"url":"https://example.com/"}`), "secret")
	s.Handler()(ctx)
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
}

func TestAuth_ReadEndpointsExempt(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:  "secret",
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})

	for _, p := range []string{"/healthz", "/readyz", "/version", "/drain"} {
		ctx := testCtx("GET", p)
		s.Handler()(ctx)
		assert.NotEqual(t, fasthttp.StatusUnauthorized, ctx.Response.StatusCode())
	}
}

func TestAuth_PeerMetricsExempt(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:  "secret",
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PeerMetricsHandler: func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusOK)
			_, _ = ctx.Write([]byte("{}"))
		},
	})

	// GET without token should succeed because /v1/peer/metrics is in
	// the auth-exempt map (same as peer fetch/purge/ban RPCs).
	ctx := testCtx("GET", "/v1/peer/metrics")
	s.Handler()(ctx)
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	body := respBody(ctx)
	require.Equal(t, "{}", body)
}

func TestDrain_NoDrainFn(t *testing.T) {
	t.Parallel()
	s := newTestServer(t, func() bool { return true })
	status, body := get(t, s, "/drain")
	require.Equal(t, fasthttp.StatusOK, status)
	var got map[string]string
	err := json.Unmarshal(body, &got)
	require.NoError(t, err, "unmarshal")
	require.Equal(t, "drained", got["status"])
}

func TestDrain_CallsDrainFn(t *testing.T) {
	t.Parallel()
	called := false
	s := New(Config{
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		ReadyFn: func() bool { return true },
		DrainFn: func() { called = true },
	})
	status, _ := get(t, s, "/drain")
	require.Equal(t, fasthttp.StatusOK, status)
	require.True(t, called)
}

// TestDrain_LongDrainFnSurvivesWriteTimeout verifies that the /drain
// endpoint returns 200 even when DrainFn blocks longer than the admin
// server's WriteTimeout. This reproduces the K8s preStop hook failure
// where a 10s drain sleep exceeds the 5s WriteTimeout and net/http kills
// the connection before the response is written.
func TestDrain_LongDrainFnSurvivesWriteTimeout(t *testing.T) {
	t.Parallel()

	drainStarted := make(chan struct{})
	s := New(Config{
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		ReadyFn: func() bool { return true },
		DrainFn: func() {
			close(drainStarted)
			time.Sleep(200 * time.Millisecond)
		},
	})

	// Shrink the write timeout below the drain sleep so the test
	// reproduces the production failure (5s WriteTimeout vs 10s drain).
	s.inner.WriteTimeout = 50 * time.Millisecond

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err, "listen")
	defer ln.Close()

	go s.inner.Serve(ln)
	defer s.inner.Shutdown()

	fc := &fasthttp.Client{}
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI("http://" + ln.Addr().String() + "/drain")
	require.NoError(t, fc.Do(req, resp), "drain request failed (write timeout killed connection)")
	require.Equal(t, fasthttp.StatusOK, resp.StatusCode())
	var got map[string]string
	body := resp.Body()
	require.NoError(t, json.Unmarshal(body, &got), "unmarshal")
	require.Equal(t, "drained", got["status"])

	// DrainFn must have been called synchronously — the response is
	// only written after it returns, so the channel must already be
	// closed.
	select {
	case <-drainStarted:
	default:
		t.Fatal("expected DrainFn to be called before response is written")
	}
}

func postWithToken(t *testing.T, s *Server, path, body string) (int, []byte) {
	t.Helper()
	ctx := testCtxWithBodyAuth("POST", path, []byte(body), "secret")
	s.Handler()(ctx)
	return ctx.Response.StatusCode(), ctx.Response.Body()
}

func TestPurge_EmptyURL(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:   "secret",
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn: func(_ api.Key) error { return nil },
	})
	code, body := postWithToken(t, s, "/v1/purge", `{}`)
	require.Equal(t, fasthttp.StatusBadRequest, code)
	require.True(t, bytes.Contains(body, []byte("url field is required")))
}

func TestPurge_UnknownField(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:   "secret",
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn: func(_ api.Key) error { return nil },
	})
	code, _ := postWithToken(t, s, "/v1/purge", `{"patdddh_regex":"^/reviews/"}`)
	require.Equal(t, fasthttp.StatusBadRequest, code)
}

func TestPurge_MalformedJSON(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:   "secret",
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn: func(_ api.Key) error { return nil },
	})
	code, _ := postWithToken(t, s, "/v1/purge", `{not json`)
	require.Equal(t, fasthttp.StatusBadRequest, code)
}

func TestPurge_Valid(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:   "secret",
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn: func(_ api.Key) error { return nil },
	})
	code, _ := postWithToken(t, s, "/v1/purge", `{"url":"https://example.com/reviews/1"}`)
	require.Equal(t, fasthttp.StatusOK, code)
}

func TestRefresh_EmptyURL(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:     "secret",
		Logger:    slog.New(slog.NewJSONHandler(io.Discard, nil)),
		RefreshFn: func(_ api.Key) error { return nil },
	})
	code, body := postWithToken(t, s, "/v1/refresh", `{}`)
	require.Equal(t, fasthttp.StatusBadRequest, code)
	require.True(t, bytes.Contains(body, []byte("url or surrogate_key field is required")))
}

func TestRefresh_UnknownField(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:     "secret",
		Logger:    slog.New(slog.NewJSONHandler(io.Discard, nil)),
		RefreshFn: func(_ api.Key) error { return nil },
	})
	code, _ := postWithToken(t, s, "/v1/refresh", `{"patdddh_regex":"^/reviews/"}`)
	require.Equal(t, fasthttp.StatusBadRequest, code)
}

func TestRefresh_Valid(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:     "secret",
		Logger:    slog.New(slog.NewJSONHandler(io.Discard, nil)),
		RefreshFn: func(_ api.Key) error { return nil },
	})
	code, _ := postWithToken(t, s, "/v1/refresh", `{"url":"https://example.com/reviews/1"}`)
	require.Equal(t, fasthttp.StatusOK, code)
}

// TestURLInvalidation_ReachesBothNames pins what the purge or the refresh of a URL reaches: the
// response under the scheme of the URL and under the other scheme bouine serves. Behind a proxy
// that terminates TLS the copy sits under the second one.
func TestURLInvalidation_ReachesBothNames(t *testing.T) {
	t.Parallel()
	named, other := cache.BuildKeysFromURL("https://example.com/reviews/1", nil)
	for _, tc := range []struct{ name, path, body string }{
		{"purge", "/v1/purge", `{"url":"https://example.com/reviews/1"}`},
		{"purge batch", "/v1/purge/batch", `{"urls":["https://example.com/reviews/1"]}`},
		{"refresh", "/v1/refresh", `{"url":"https://example.com/reviews/1"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var keys []api.Key
			apply := func(key api.Key) error {
				keys = append(keys, key)
				return nil
			}
			s := New(Config{
				Token:     "secret",
				Logger:    slog.New(slog.NewJSONHandler(io.Discard, nil)),
				PurgeFn:   apply,
				RefreshFn: apply,
			})

			code, _ := postWithToken(t, s, tc.path, tc.body)

			require.Equal(t, fasthttp.StatusOK, code)
			assert.Equal(t, []api.Key{named, other}, keys)
		})
	}
}

// TestURLInvalidation_ReportsTheFailureOfTheSecondName pins that a failure on the copy under
// the other scheme is an error of the request, not a silent success.
func TestURLInvalidation_ReportsTheFailureOfTheSecondName(t *testing.T) {
	t.Parallel()
	calls := 0
	failing := errors.New("storage unavailable")
	s := New(Config{
		Token:  "secret",
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn: func(api.Key) error {
			calls++
			if calls == 2 {
				return failing
			}
			return nil
		},
	})

	code, body := postWithToken(t, s, "/v1/purge", `{"url":"https://example.com/reviews/1"}`)

	require.Equal(t, fasthttp.StatusInternalServerError, code)
	assert.Contains(t, string(body), failing.Error())
}

func TestBan_EmptyExpr(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:  "secret",
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		BanFn:  func(_ api.BanExpr) (int, error) { return 0, nil },
	})
	code, body := postWithToken(t, s, "/v1/ban", `{}`)
	require.Equal(t, fasthttp.StatusBadRequest, code)
	require.True(t, bytes.Contains(body, []byte("at least one of")))
}

func TestBan_UnknownField(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:  "secret",
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		BanFn:  func(_ api.BanExpr) (int, error) { return 0, nil },
	})
	code, _ := postWithToken(t, s, "/v1/ban", `{"patdddh_regex":"^/reviews/"}`)
	require.Equal(t, fasthttp.StatusBadRequest, code)
}

func TestBan_Valid(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:  "secret",
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		BanFn:  func(_ api.BanExpr) (int, error) { return 42, nil },
	})
	code, body := postWithToken(t, s, "/v1/ban", `{"path_regex":"^/reviews/"}`)
	require.Equal(t, fasthttp.StatusOK, code)
	require.True(t, bytes.Contains(body, []byte("42")))
}

func TestPurgeBatch_Success(t *testing.T) {
	t.Parallel()
	var purgedKeys []api.Key
	s := New(Config{
		Token:  "secret",
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn: func(key api.Key) error {
			purgedKeys = append(purgedKeys, key)
			return nil
		},
	})
	body := `{"urls":["https://a.com/","https://b.com/","https://c.com/"]}`
	code, respBody := postWithToken(t, s, "/v1/purge/batch", body)
	require.Equal(t, fasthttp.StatusOK, code)
	// Two keys per URL: the scheme of the URL and the other one bouine serves.
	require.Len(t, purgedKeys, 6)
	require.True(t, bytes.Contains(respBody, []byte(`"count":3`)))
	require.True(t, bytes.Contains(respBody, []byte(`"failed":0`)))
}

func TestPurgeBatch_PartialFailure(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:  "secret",
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn: func(key api.Key) error {
			if key == cache.BuildKeyFromURL("https://b.com/", nil) {
				return errors.New("storage error")
			}
			return nil
		},
	})
	body := `{"urls":["https://a.com/","https://b.com/","https://c.com/"]}`
	code, respBody := postWithToken(t, s, "/v1/purge/batch", body)
	require.Equal(t, fasthttp.StatusOK, code)
	require.True(t, bytes.Contains(respBody, []byte(`"count":2`)))
	require.True(t, bytes.Contains(respBody, []byte(`"failed":1`)))
}

func TestPurgeBatch_Empty(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:   "secret",
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn: func(_ api.Key) error { return nil },
	})
	code, _ := postWithToken(t, s, "/v1/purge/batch", `{"urls":[]}`)
	require.Equal(t, fasthttp.StatusBadRequest, code)
}

func TestPurgeBatch_ExceedsMax(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:        "secret",
		Logger:       slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn:      func(_ api.Key) error { return nil },
		MaxBatchSize: 2,
	})
	body := `{"urls":["https://a.com/","https://b.com/","https://c.com/"]}`
	code, _ := postWithToken(t, s, "/v1/purge/batch", body)
	require.Equal(t, fasthttp.StatusRequestEntityTooLarge, code)
}

func TestAuthCheck_WithToken(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:  "secret",
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	// Without token → 401.
	status, _ := get(t, s, "/v1/auth/check")
	require.Equal(t, fasthttp.StatusUnauthorized, status)
	// With token → 200.
	ctx := testCtxWithAuth("GET", "/v1/auth/check", "secret")
	s.Handler()(ctx)
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
}

func TestRateLimit_PostRejected(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:              "secret",
		Logger:             slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn:            func(_ api.Key) error { return nil },
		RateLimitPerSecond: 1,
	})
	// First POST succeeds (consumes the single token).
	code, _ := postWithToken(t, s, "/v1/purge", `{"url":"https://a.com/"}`)
	require.Equal(t, fasthttp.StatusOK, code)
	// Second POST immediately → 429 (bucket empty, refill not yet).
	code, _ = postWithToken(t, s, "/v1/purge", `{"url":"https://b.com/"}`)
	require.Equal(t, fasthttp.StatusTooManyRequests, code)
	// GET still works (rate limiter skips GET).
	status, _ := get(t, s, "/healthz")
	require.Equal(t, fasthttp.StatusOK, status)
}

// --- pprof tests ---

func TestPprof_DisabledByDefault(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:  "secret",
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	// With auth, the route is not registered → mux returns 404.
	ctx := testCtxWithAuth("GET", "/debug/pprof/heap", "secret")
	s.Handler()(ctx)
	require.Equal(t, fasthttp.StatusNotFound, ctx.Response.StatusCode())
}

func TestPprof_Enabled_HeapDebug(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Logger:       slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PprofEnabled: true,
	})
	code, body := get(t, s, "/debug/pprof/heap?debug=1")
	require.Equal(t, fasthttp.StatusOK, code)
	require.True(t, bytes.Contains(body, []byte("heap")))
}

func TestPprof_NoAuthRequired(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Logger:       slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Token:        "secret",
		PprofEnabled: true,
	})
	// No Authorization header — pprof must still be reachable.
	code, _ := get(t, s, "/debug/pprof/heap?debug=1")
	require.Equal(t, fasthttp.StatusOK, code)
}

func TestPprof_GoroutineDebug(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Logger:       slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PprofEnabled: true,
	})
	code, body := get(t, s, "/debug/pprof/goroutine?debug=1")
	require.Equal(t, fasthttp.StatusOK, code)
	require.True(t, bytes.Contains(body, []byte("goroutine")))
}

func TestPprof_Index(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Logger:       slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PprofEnabled: true,
	})
	code, body := get(t, s, "/debug/pprof/")
	require.Equal(t, fasthttp.StatusOK, code)
	require.True(t, bytes.Contains(body, []byte("pprof")))
}

// TestPprof_AuthStillEnforcedOnOtherEndpoints proves the auth exemption
// is scoped to /debug/pprof/* only — non-pprof write endpoints still
// require the bearer token when pprof is enabled.
func TestPprof_AuthStillEnforcedOnOtherEndpoints(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:        "secret",
		Logger:       slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn:      func(_ api.Key) error { return nil },
		PprofEnabled: true,
	})
	// POST /v1/purge without token → must still get 401, not 200.
	ctx := testCtx("POST", "/v1/purge")
	ctx.Request.Header.Set(header.ContentType, "application/json")
	s.Handler()(ctx)
	require.Equal(t, fasthttp.StatusUnauthorized, ctx.Response.StatusCode())
}

// TestAdminIdleTimeout_DefaultAndOverride asserts the admin server
// applies DefaultAdminIdleTimeout when admin.idle_timeout is unset and
// honors an explicit value otherwise. Cluster peer RPCs ride the admin
// server, so peer clients must keep their idle timeout below this
// value; the resolver is what keeps that contract testable.
func TestAdminIdleTimeout_DefaultAndOverride(t *testing.T) {
	t.Parallel()

	// Zero applies the built-in default.
	s := New(Config{Logger: slog.New(slog.NewJSONHandler(io.Discard, nil))})
	require.Equal(t, DefaultAdminIdleTimeout, s.inner.IdleTimeout)

	// Explicit value is honored.
	s = New(Config{Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), IdleTimeout: 45 * time.Second})
	require.Equal(t, 45*time.Second, s.inner.IdleTimeout)

	// Negative also falls back to the default.
	s = New(Config{Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), IdleTimeout: -1 * time.Second})
	require.Equal(t, DefaultAdminIdleTimeout, s.inner.IdleTimeout)

	// NewMinimal keeps the default too.
	m := NewMinimal("", nil, nil, nil, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.Equal(t, DefaultAdminIdleTimeout, m.inner.IdleTimeout)
}

// TestPurgeBatch_BatchFnCoalesced verifies that when PurgeBatchFn is
// wired (the engine does), a batch request reaches it as one call
// carrying every URL, instead of per-URL PurgeFn dispatches
// (ADR-0044 end-to-end batch purge).
func TestPurgeBatch_BatchFnCoalesced(t *testing.T) {
	t.Parallel()
	var singleCalls, batchCalls int
	var batchURLs []string
	s := New(Config{
		Token:  "secret",
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PurgeFn: func(_ api.Key) error {
			singleCalls++
			return nil
		},
		PurgeBatchFn: func(urls []string) (int, int) {
			batchCalls++
			batchURLs = urls
			return len(urls), 0
		},
	})
	body := `{"urls":["https://a.com/","https://b.com/","https://c.com/"]}`
	code, respBody := postWithToken(t, s, "/v1/purge/batch", body)
	require.Equal(t, fasthttp.StatusOK, code)
	require.Equal(t, 1, batchCalls, "batch must reach PurgeBatchFn exactly once")
	require.Equal(t, 0, singleCalls, "per-URL PurgeFn must not be used when PurgeBatchFn is set")
	require.Equal(t, []string{"https://a.com/", "https://b.com/", "https://c.com/"}, batchURLs)
	require.True(t, bytes.Contains(respBody, []byte(`"count":3`)))
}

func newRefreshSurrogateServer(fn func(string) (int, error)) *Server {
	return New(Config{
		Token:              "secret",
		Logger:             slog.New(slog.NewJSONHandler(io.Discard, nil)),
		RefreshFn:          func(_ api.Key) error { return nil },
		RefreshSurrogateFn: fn,
	})
}

func TestRefresh_SurrogateKey(t *testing.T) {
	t.Parallel()
	var gotSK string
	s := newRefreshSurrogateServer(func(sk string) (int, error) {
		gotSK = sk
		return 3, nil
	})
	code, body := postWithToken(t, s, "/v1/refresh", `{"surrogate_key":"product-42"}`)
	require.Equal(t, fasthttp.StatusOK, code)
	require.Equal(t, "product-42", gotSK)
	var resp map[string]any
	require.NoError(t, json.Unmarshal(body, &resp))
	require.Equal(t, "refreshed", resp["status"])
	require.Equal(t, float64(3), resp["count"])
}

func TestRefresh_SurrogateKey_Validation(t *testing.T) {
	t.Parallel()
	called := false
	s := newRefreshSurrogateServer(func(string) (int, error) { called = true; return 0, nil })
	cases := []struct {
		name string
		body string
	}{
		{"both fields", `{"url":"https://example.com/","surrogate_key":"x"}`},
		{"empty key", `{"surrogate_key":""}`},
		{"whitespace", `{"surrogate_key":"a b"}`},
		{"comma", `{"surrogate_key":"a,b"}`},
		{"control char", `{"surrogate_key":"a\tb"}`},
		{"too long", `{"surrogate_key":"` + string(make([]byte, 0)) + repeatStr(257) + `"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			called = false
			code, _ := postWithToken(t, s, "/v1/refresh", tc.body)
			require.Equal(t, fasthttp.StatusBadRequest, code)
			require.False(t, called)
		})
	}
}

func repeatStr(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = 'x'
	}
	return string(b)
}

func TestRefresh_SurrogateKey_NotWired(t *testing.T) {
	t.Parallel()
	s := New(Config{
		Token:     "secret",
		Logger:    slog.New(slog.NewJSONHandler(io.Discard, nil)),
		RefreshFn: func(_ api.Key) error { return nil },
	})
	code, _ := postWithToken(t, s, "/v1/refresh", `{"surrogate_key":"x"}`)
	require.Equal(t, fasthttp.StatusNotFound, code)
}

func TestRefresh_SurrogateKey_Error(t *testing.T) {
	t.Parallel()
	s := newRefreshSurrogateServer(func(string) (int, error) { return 0, errors.New("store down") })
	code, body := postWithToken(t, s, "/v1/refresh", `{"surrogate_key":"x"}`)
	require.Equal(t, fasthttp.StatusInternalServerError, code)
	require.Contains(t, string(body), "store down")
}

func TestValidSurrogateKey(t *testing.T) {
	t.Parallel()
	require.True(t, validSurrogateKey("product-42"))
	require.True(t, validSurrogateKey(repeatStr(256)))
	require.False(t, validSurrogateKey(""))
	require.False(t, validSurrogateKey(repeatStr(257)))
	require.False(t, validSurrogateKey("a b"))
	require.False(t, validSurrogateKey("a,b"))
	require.False(t, validSurrogateKey("a\x00b"))
	require.False(t, validSurrogateKey("a\x7fb"))
}

// TestBodyLimitMiddlewareExemptsPeerPut: the write-to-owner path
// bypasses the admin body cap; every other admin POST stays capped.
func TestBodyLimitMiddlewareExemptsPeerPut(t *testing.T) {
	t.Parallel()
	s := &Server{cfg: Config{}}
	served := 0
	next := func(ctx *fasthttp.RequestCtx) {
		served++
		ctx.SetStatusCode(fasthttp.StatusOK)
	}
	mw := s.bodyLimitMiddleware(next, 1<<20)

	// 2 MiB: over the 1 MiB admin cap, under the 64 MiB peer ceiling.
	big := make([]byte, 2<<20)

	putCtx := testCtxWithBody("POST", "/v1/peer/put", big)
	mw(putCtx)
	assert.Equal(t, fasthttp.StatusOK, putCtx.Response.StatusCode(),
		"the peer put path must bypass the admin body cap")
	require.Equal(t, 1, served)

	purgeCtx := testCtxWithBody("POST", "/v1/purge", big)
	mw(purgeCtx)
	assert.Equal(t, fasthttp.StatusRequestEntityTooLarge, purgeCtx.Response.StatusCode(),
		"non-peer admin routes must stay capped")
	require.Equal(t, 1, served, "the capped request must not reach the handler")
}

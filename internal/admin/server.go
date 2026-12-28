package admin

import (
	"context"
	"crypto/subtle"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"regexp"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/internal/admin/pprofwrapper"
	"github.com/bouine-cache/bouine/internal/buildinfo"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/observability/tracing"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// Config controls the admin server (Stable).
type Config struct {
	Logger           observability.Logger
	PeerPutHandler   fasthttp.RequestHandler
	PeerPurgeHandler fasthttp.RequestHandler
	Metrics          *observability.Metrics
	PeersFn          func() []api.PeerInfo
	PurgeFn          func(key api.Key) error
	// PurgeBatchFn applies a whole batch of purge URLs in one call — one local
	// pass and one cluster broadcast (ADR-0044); falls back to PurgeFn per key
	// when unset.
	PurgeBatchFn func(urls []string) (purged int, failed int)
	BanFn        func(expr api.BanExpr) (int, error)
	CacheCheckFn func(ctx context.Context, rawURL string) CacheCheckResult
	// ExplainFn builds the GET /v1/explain document (bouine explain, issue #814):
	// read-only, side-effect-free store reads. Default (node=false) is the
	// cluster view — strong mode forwards to the ring owner (issue #971);
	// node=true serves the local document. nil disables the endpoint.
	ExplainFn func(ctx context.Context, rawURL string, node bool) ExplainResult
	ConfigFn  func() any
	StatsFn   func() api.Stats
	// StatusFn builds the GET /v1/status document (bouine status, issue #813).
	// Default (node=false) asks for the one-round-trip peer aggregation
	// (issue #971); node=true serves node-local data. nil disables the endpoint.
	StatusFn func(ctx context.Context, node bool) StatusReport
	// HotKnobsFn serves GET /v1/config/hot (bouine config get/diff, issue #815);
	// nil disables the endpoint.
	HotKnobsFn func() []HotKnob
	// HotSetFn serves POST /v1/config/hot (bouine config set): a validated point
	// mutation on one hot knob; DryRun reports without applying. nil disables the
	// endpoint.
	HotSetFn func(ctx context.Context, req HotSetRequest) (HotSetResult, error)
	// ReloadFn serves POST /v1/config/reload (bouine config reload, issue #817):
	// re-parse and validate a config file, apply the hot-appliable subset, and
	// report what needs a restart. nil disables the endpoint
	// (experimental.config_reload off).
	ReloadFn func(ctx context.Context, req ConfigReloadRequest) (ConfigReloadResult, error)
	// KeysFindFn serves GET /v1/keys/find (bouine keys find, issue #816): compute
	// the cache key for a URL the way the data plane does, report this node's
	// storage state, and — with peer=true in cluster mode — query the ring owner
	// over the peer channel. nil disables the endpoint.
	KeysFindFn func(ctx context.Context, rawURL string, peer bool) (KeysFindResult, error)
	// KeysTopFn serves GET /v1/keys/top and GET /v1/keys/recent
	// (bouine keys top/recent, issue #816): the URL ring's recorded
	// traffic, kind "top" (most requests) or "recent" (latest
	// activity). The default (node=false, issue #971) is the merge of
	// every peer's ring from one peer-metrics fan-out; node=true
	// serves this node's ring only. nil disables both endpoints.
	KeysTopFn func(ctx context.Context, kind, class string, limit int, node bool) KeysTopResult
	// PeerKeysFindHandler serves GET /v1/peer/keys/find: the peer side of the
	// keys-query channel. nil (cluster disabled) leaves the route unmounted.
	PeerKeysFindHandler fasthttp.RequestHandler
	// PeerExplainHandler serves GET /v1/peer/explain: the peer side of the
	// explain-query channel (issue #971). nil leaves the route unmounted (older
	// peers answer non-200, which callers treat as "fall back to local").
	PeerExplainHandler fasthttp.RequestHandler
	DrainFn            func()
	RefreshFn          func(key api.Key) error
	// RefreshSurrogateFn soft-purges every local object carrying the given
	// surrogate key and returns how many keys were refreshed; serves POST
	// /v1/refresh {"surrogate_key": ...}. nil leaves the surrogate form of the
	// route answering 404, same as an unwired url-mode RefreshFn.
	RefreshSurrogateFn func(surrogateKey string) (int, error)
	ConditionsFn       func() []Condition
	PeerBanHandler     fasthttp.RequestHandler
	PeerRefreshHandler fasthttp.RequestHandler
	// PeerRefreshSurrogateHandler serves POST /v1/peer/refresh/surrogate: the
	// cluster fan-out of a surrogate-key refresh. nil unmounts it.
	PeerRefreshSurrogateHandler fasthttp.RequestHandler
	// PeerPurgeBatchHandler serves POST /v1/peer/purge/batch (ADR-0044).
	PeerPurgeBatchHandler fasthttp.RequestHandler
	// PeerRefreshBatchHandler serves POST /v1/peer/refresh/batch (ADR-0044).
	PeerRefreshBatchHandler fasthttp.RequestHandler
	// PeerHotSetHandler serves POST /v1/peer/config/hot: a runtime knob set
	// fanned out by a peer's broadcaster — applies locally, never re-broadcasts
	// (loop-safe by construction). nil (cluster disabled) unmounts it.
	PeerHotSetHandler fasthttp.RequestHandler
	// PeerConfigReloadHandler serves POST /v1/peer/config/reload: the cluster
	// fan-out of a config reload (issue #951 phase 2). Authed with the admin
	// bearer token like /v1/peer/config/hot; applies locally, never re-broadcasts
	// (loop-free). nil leaves the route unmounted.
	PeerConfigReloadHandler fasthttp.RequestHandler
	// ClusterDisabledReason, when set, explains why PeersFn is nil on a daemon
	// that looks clustered from the outside: GET /v1/cluster/peers then returns
	// 503 with this message instead of a bare 404 (issue #815 follow-up).
	ClusterDisabledReason string
	ReadyFn               func() bool
	CDNStatusFn           func() []api.CDNStatus
	CFStatusFn            func() CloudflareStatus
	DashboardHandler      fasthttp.RequestHandler
	OnRefreshed           func(ctx context.Context, url string)
	// OnRefreshSurrogate is the CDN-propagation hook for a surrogate-key
	// refresh; nil disables it.
	OnRefreshSurrogate func(ctx context.Context, surrogateKey string)
	OnBanned           func(ctx context.Context, expr api.BanExpr)
	PeerFetchHandler   fasthttp.RequestHandler
	CDNPropagateFn     func(ctx context.Context, req api.CDNPropagateRequest) error
	CFPropagateFn      func(ctx context.Context, req CFPropagateRequest) error
	PeerMetricsHandler fasthttp.RequestHandler
	OnPurged           func(ctx context.Context, url string)
	FaviconHandler     fasthttp.RequestHandler
	// OpsLogFn records an invalidation operation (purge/ban/refresh) in the ops
	// history shown on the dashboard invalidation page; nil disables recording.
	// Set to OpsLogRing.Record by the engine.
	OpsLogFn func(op, arg, result string)
	Addr     string
	Token    string
	// NodeName is the answering node's name, reported by GET /version (issue
	// #971: behind a load-balanced admin Service the answering pod is arbitrary);
	// empty on the minimal boot server.
	NodeName string
	// ProxyPeerCIDRs lists the peer IPs/CIDRs allowed to use the
	// X-Forwarded-Authorization credential (Kubernetes API-server egress ranges
	// when reachable via services/proxy). Empty means the header is never
	// trusted: the API server owns Authorization and strips it, so kube://
	// remotes need these ranges configured.
	ProxyPeerCIDRs     []string
	IdleTimeout        time.Duration
	RateLimitPerSecond int
	MaxBodyBytes       int
	MaxBatchSize       int
	PprofEnabled       bool
}

// Condition is a readiness condition status entry for the /readyz?detail=1
// JSON response.
type Condition struct {
	Name  string `json:"name"`
	Ready bool   `json:"ready"`
}

// swapHandler is an atomic wrapper around fasthttp.RequestHandler.
type swapHandler struct {
	h atomic.Value
}

func (s *swapHandler) ServeRequest(ctx *fasthttp.RequestCtx) {
	s.h.Load().(fasthttp.RequestHandler)(ctx)
}

func (s *swapHandler) Store(h fasthttp.RequestHandler) {
	s.h.Store(h)
}

// Server is the admin HTTP server with lifecycle methods matching the
// supervised-group contract (Stable).
type Server struct {
	resolved atomic.Value
	inner    *fasthttp.Server
	swap     *swapHandler
	addr     string
	cfg      Config
}

// DefaultAdminIdleTimeout is the keep-alive idle timeout for admin server
// connections when admin.idle_timeout is not set: 300s so idle peer
// connections survive quiet periods. Cluster peer RPCs ride the admin server,
// so peer clients must keep their idle timeout strictly below this value
// (config.AdminConfig.IdleTimeout).
const DefaultAdminIdleTimeout = 300 * time.Second

// resolveAdminIdleTimeout applies the default when admin.idle_timeout is unset.
func resolveAdminIdleTimeout(v time.Duration) time.Duration {
	if v <= 0 {
		return DefaultAdminIdleTimeout
	}
	return v
}

// NewMinimal creates an admin server with only healthz, readyz, version, and
// drain routes.
func NewMinimal(addr string, readyFn func() bool, conditionsFn func() []Condition, drainFn func(), logger observability.Logger) *Server {
	if addr == "" {
		addr = ":9000"
	}
	logger = observability.ResolveLogger(logger)
	s := &Server{
		cfg:  Config{Addr: addr, ReadyFn: readyFn, ConditionsFn: conditionsFn, DrainFn: drainFn, Logger: logger},
		addr: addr,
	}
	handler := stripProxyPrefix(s.minimalHandler())
	sh := &swapHandler{}
	sh.Store(handler)
	s.swap = sh
	s.inner = &fasthttp.Server{
		Handler:      sh.ServeRequest,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
		IdleTimeout:  DefaultAdminIdleTimeout,
		// The minimal server serves no peer RPCs; bodies stay small.
		MaxRequestBodySize:    fasthttp.DefaultMaxRequestBodySize,
		NoDefaultServerHeader: true,
		// Route fasthttp's internal error diagnostics into slog instead of its raw
		// stderr default (see FastHTTPLogger).
		Logger: observability.NewFastHTTPLogger(logger, "admin"),
	}
	return s
}

// SwapHandler atomically replaces the server's handler.
func (s *Server) SwapHandler(h fasthttp.RequestHandler) {
	if s.swap != nil {
		s.swap.Store(h)
	}
}

// viaProxyKey tags requests that arrived through the Kubernetes API-server
// services/proxy subresource (path prefix /proxy), so proxied traffic is
// distinguishable from direct connections.
const viaProxyKey = "bouine.admin.via_proxy"

// stripProxyPrefix strips one leading "/proxy" segment so requests arriving
// through the Kubernetes API-server services/proxy subresource route identically
// to direct ones (the API server forwards the path after .../proxy/). Without
// the prefix it is a no-op, so direct traffic is unaffected; applies to both the
// full and the minimal (boot) handler.
func stripProxyPrefix(next fasthttp.RequestHandler) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		p := ctx.Path()
		if rest, ok := strings.CutPrefix(string(p), "/proxy"); ok && (rest == "" || rest[0] == '/') {
			ctx.URI().SetPath(rest)
			if rest == "" {
				ctx.URI().SetPath("/")
			}
			ctx.SetUserValue(viaProxyKey, true)
		}
		next(ctx)
	}
}

// New constructs the admin server.
func New(cfg Config) *Server {
	cfg.Logger = observability.ResolveLogger(cfg.Logger)
	if cfg.Addr == "" {
		cfg.Addr = ":9000"
	}
	s := &Server{cfg: cfg, addr: cfg.Addr}
	handler := stripProxyPrefix(s.fullHandler())
	s.inner = &fasthttp.Server{
		Handler:      handler,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
		IdleTimeout:  resolveAdminIdleTimeout(cfg.IdleTimeout),
		// Explicit: peer put bodies ride this server, bounded by the
		// cluster wire limit. Non-peer routes stay capped at
		// admin.max_body_bytes by bodyLimitMiddleware.
		MaxRequestBodySize:    int(api.MaxPeerObjectBytes),
		NoDefaultServerHeader: true,
		// Route fasthttp's internal error diagnostics into slog instead of its raw
		// stderr default (see FastHTTPLogger).
		Logger: observability.NewFastHTTPLogger(cfg.Logger, "admin"),
	}
	if cfg.PprofEnabled {
		s.inner.WriteTimeout = 0
	}
	return s
}

func (s *Server) minimalHandler() fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		switch string(ctx.Path()) {
		case "/healthz":
			s.healthz(ctx)
		case "/readyz":
			s.readyz(ctx)
		case "/version":
			s.version(ctx)
		case "/drain":
			s.drain(ctx)
		default:
			ctx.Error("not found", fasthttp.StatusNotFound)
		}
	}
}

func (s *Server) fullHandler() fasthttp.RequestHandler {
	core := s.routeHandler()
	authed := s.authMiddleware(core)
	maxBody := s.cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = 1 << 20
	}
	limited := s.bodyLimitMiddleware(authed, maxBody)
	var top = limited
	if s.cfg.RateLimitPerSecond > 0 {
		top = s.rateLimitMiddleware(limited, s.cfg.RateLimitPerSecond)
	}
	// Outermost: OTel server span — extracts the W3C traceparent the invalidation
	// caller propagates on /v1/ban and /v1/refresh, joining the platform trace.
	// Skipped for the dashboard subtree, which has its own handler below.
	traced := tracing.FastHTTPMiddleware("bouine.admin", top)
	if s.cfg.DashboardHandler != nil {
		dashHandler := s.cfg.DashboardHandler
		faviconHandler := s.cfg.FaviconHandler
		return func(ctx *fasthttp.RequestCtx) {
			p := string(ctx.Path())
			if p == "/" {
				ctx.Redirect("/dashboard/", fasthttp.StatusFound)
				return
			}
			if strings.HasPrefix(p, "/dashboard/") {
				dashHandler(ctx)
				return
			}
			if faviconHandler != nil {
				switch p {
				case "/favicon.ico":
					ctx.Redirect("/favicon/favicon.ico", fasthttp.StatusMovedPermanently)
					return
				case "/apple-touch-icon.png":
					ctx.Redirect("/favicon/apple-touch-icon.png", fasthttp.StatusMovedPermanently)
					return
				case "/site.webmanifest":
					ctx.Redirect("/favicon/site.webmanifest", fasthttp.StatusMovedPermanently)
					return
				}
				if strings.HasPrefix(p, "/favicon/") || p == "/logo.png" || p == "/logo-white.png" {
					faviconHandler(ctx)
					return
				}
			}
			traced(ctx)
		}
	}
	return traced
}

func (s *Server) routeHandler() fasthttp.RequestHandler {
	peerPurge, peerBan, peerRefresh, peerFetch, peerPut, peerMetrics, peerHotSet := s.buildPeerHandlers()
	pprofIndexHandler, pprofMap := s.buildPprofHandlers()

	return func(ctx *fasthttp.RequestCtx) {
		p := string(ctx.Path())
		m := string(ctx.Method())

		if s.handleCoreRoutes(ctx, p) {
			return
		}
		if s.handleWriteRoutes(ctx, p, m) {
			return
		}
		if s.handlePeerRoutes(ctx, p, peerPurge, peerBan, peerRefresh, peerFetch, peerPut, peerMetrics, peerHotSet) {
			return
		}
		if s.handleDataRoutes(ctx, p, m) {
			return
		}
		if pprofMap != nil && strings.HasPrefix(p, "/debug/pprof/") {
			if h, ok := pprofMap[p]; ok {
				h(ctx)
				return
			}
			if pprofIndexHandler != nil {
				pprofIndexHandler(ctx)
				return
			}
		}
		ctx.Error("not found", fasthttp.StatusNotFound)
	}
}

func (s *Server) buildPeerHandlers() (peerPurge, peerBan, peerRefresh, peerFetch, peerPut, peerMetrics, peerHotSet fasthttp.RequestHandler) {
	if s.cfg.PeerPurgeHandler != nil {
		peerPurge = s.cfg.PeerPurgeHandler
	}
	if s.cfg.PeerBanHandler != nil {
		peerBan = s.cfg.PeerBanHandler
	}
	if s.cfg.PeerRefreshHandler != nil {
		peerRefresh = s.cfg.PeerRefreshHandler
	}
	if s.cfg.PeerFetchHandler != nil {
		peerFetch = s.cfg.PeerFetchHandler
	}
	if s.cfg.PeerPutHandler != nil {
		peerPut = s.cfg.PeerPutHandler
	}
	if s.cfg.PeerMetricsHandler != nil {
		peerMetrics = s.cfg.PeerMetricsHandler
	}
	if s.cfg.PeerHotSetHandler != nil {
		peerHotSet = s.cfg.PeerHotSetHandler
	}
	return
}

func (s *Server) buildPprofHandlers() (fasthttp.RequestHandler, map[string]fasthttp.RequestHandler) {
	if !s.cfg.PprofEnabled {
		return nil, nil
	}
	pprofIndexHandler := pprofwrapper.Index()
	pprofMap := pprofwrapper.Map()
	return pprofIndexHandler, pprofMap
}

func (s *Server) handleCoreRoutes(ctx *fasthttp.RequestCtx, p string) bool {
	switch p {
	case "/healthz":
		s.healthz(ctx)
		return true
	case "/readyz":
		s.readyz(ctx)
		return true
	case "/version":
		s.version(ctx)
		return true
	case "/drain":
		s.drain(ctx)
		return true
	case "/metrics":
		if s.cfg.Metrics != nil {
			s.cfg.Metrics.Handler()(ctx)
			return true
		}
	case "/v1/cluster/peers":
		if s.cfg.PeersFn != nil {
			s.clusterPeers(ctx)
			return true
		}
		if s.cfg.ClusterDisabledReason != "" {
			writeJSON(ctx, fasthttp.StatusServiceUnavailable, map[string]string{"error": s.cfg.ClusterDisabledReason})
			return true
		}
	case "/v1/auth/check":
		if s.cfg.Token != "" {
			s.authCheck(ctx)
			return true
		}
	}
	return false
}

func (s *Server) handleWriteRoutes(ctx *fasthttp.RequestCtx, p, m string) bool {
	requirePost := func(fn func(*fasthttp.RequestCtx), available bool) bool {
		if !available {
			return false
		}
		if m != "POST" {
			ctx.Error("method not allowed", fasthttp.StatusMethodNotAllowed)
			return true
		}
		fn(ctx)
		return true
	}
	switch p {
	case "/v1/purge":
		return requirePost(s.purge, s.cfg.PurgeFn != nil)
	case "/v1/purge/batch":
		return requirePost(s.purgeBatch, s.cfg.PurgeFn != nil)
	case "/v1/ban":
		return requirePost(s.ban, s.cfg.BanFn != nil)
	case "/v1/refresh":
		return requirePost(s.refresh, s.cfg.RefreshFn != nil)
	case "/v1/config/hot":
		// Two methods share this path: POST sets (write table, here), GET lists
		// knobs (data table, handleDataRoutes); anything else is a 405.
		switch m {
		case "POST":
			return requirePost(s.hotSet, s.cfg.HotSetFn != nil)
		case "GET":
			return false
		default:
			ctx.Error("method not allowed", fasthttp.StatusMethodNotAllowed)
			return true
		}
	case "/v1/cdn/propagate":
		return requirePost(s.cdnPropagate, s.cfg.CDNPropagateFn != nil)
	case "/v1/cloudflare/propagate":
		return requirePost(s.cloudflarePropagate, s.cfg.CFPropagateFn != nil)
	case "/v1/config/reload":
		return requirePost(s.configReload, s.cfg.ReloadFn != nil)
	}
	return false
}

func (s *Server) handlePeerRoutes(ctx *fasthttp.RequestCtx, p string, peerPurge, peerBan, peerRefresh, peerFetch, peerPut, peerMetrics, peerHotSet fasthttp.RequestHandler) bool {
	switch p {
	case "/v1/peer/purge":
		return servePeer(ctx, peerPurge)
	case "/v1/peer/purge/batch":
		return s.handlePeerBatchRoute(ctx, p)
	case "/v1/peer/ban":
		return servePeer(ctx, peerBan)
	case "/v1/peer/refresh":
		return servePeer(ctx, peerRefresh)
	case "/v1/peer/refresh/surrogate":
		// Lives on Config directly, following the batch-route precedent: the
		// positional buildPeerHandlers returns predate it.
		return servePeer(ctx, s.cfg.PeerRefreshSurrogateHandler)
	case "/v1/peer/refresh/batch":
		return s.handlePeerBatchRoute(ctx, p)
	case "/v1/peer/fetch":
		return servePeer(ctx, peerFetch)
	case "/v1/peer/put":
		return servePeer(ctx, peerPut)
	case "/v1/peer/metrics":
		return servePeer(ctx, peerMetrics)
	case "/v1/peer/config/hot":
		return servePeer(ctx, peerHotSet)
	case "/v1/peer/config/reload":
		return servePeer(ctx, s.cfg.PeerConfigReloadHandler)
	case "/v1/peer/keys/find":
		// Reads Config directly, following the batch-route precedent: the
		// positional buildPeerHandlers returns predate these.
		return servePeer(ctx, s.cfg.PeerKeysFindHandler)
	case "/v1/peer/explain":
		// Same Config-direct precedent as /v1/peer/keys/find (issue #971).
		return servePeer(ctx, s.cfg.PeerExplainHandler)
	}
	return false
}

// servePeer dispatches to a wired peer handler; an unwired route falls
// through to the next routing table.
func servePeer(ctx *fasthttp.RequestCtx, h fasthttp.RequestHandler) bool {
	if h == nil {
		return false
	}
	h(ctx)
	return true
}

// handlePeerBatchRoute dispatches the ADR-0044 batch endpoints, which live on
// Server.Config directly rather than the positional buildPeerHandlers returns
// (which predate them).
func (s *Server) handlePeerBatchRoute(ctx *fasthttp.RequestCtx, p string) bool {
	switch p {
	case "/v1/peer/purge/batch":
		if s.cfg.PeerPurgeBatchHandler != nil {
			s.cfg.PeerPurgeBatchHandler(ctx)
			return true
		}
	case "/v1/peer/refresh/batch":
		if s.cfg.PeerRefreshBatchHandler != nil {
			s.cfg.PeerRefreshBatchHandler(ctx)
			return true
		}
	}
	return false
}

func (s *Server) handleDataRoutes(ctx *fasthttp.RequestCtx, p, m string) bool {
	switch p {
	case "/v1/cdn/status":
		if s.cfg.CDNStatusFn != nil {
			s.cdnStatus(ctx)
			return true
		}
	case "/v1/cloudflare/status":
		if s.cfg.CFStatusFn != nil {
			s.cloudflareStatus(ctx)
			return true
		}
	case "/v1/stats":
		if s.cfg.StatsFn != nil {
			s.stats(ctx)
			return true
		}
	case "/v1/config":
		if s.cfg.ConfigFn != nil {
			s.configHandler(ctx)
			return true
		}
	case "/v1/status":
		if s.cfg.StatusFn != nil {
			s.status(ctx)
			return true
		}
	case "/v1/config/hot":
		// The write table claims POST; only GET belongs here.
		if m == "GET" && s.cfg.HotKnobsFn != nil {
			s.hotKnobs(ctx)
			return true
		}
	}
	if s.handleKeyRoutes(ctx, p) {
		return true
	}
	return s.handleInspectionRoutes(ctx, p)
}

// handleKeyRoutes serves the read-only /v1/keys/* endpoints (find, top,
// recent); split from handleDataRoutes so the /v1 route table stays under the
// complexity budget, mirroring handleInspectionRoutes.
func (s *Server) handleKeyRoutes(ctx *fasthttp.RequestCtx, p string) bool {
	switch p {
	case "/v1/keys/find":
		if s.cfg.KeysFindFn != nil {
			s.keysFind(ctx)
			return true
		}
	case "/v1/keys/top":
		if s.cfg.KeysTopFn != nil {
			s.keysTop(ctx, "top")
			return true
		}
	case "/v1/keys/recent":
		if s.cfg.KeysTopFn != nil {
			s.keysTop(ctx, "recent")
			return true
		}
	}
	return false
}

// handleInspectionRoutes serves the read-only inspection endpoints: the flat
// cachecheck (back-compat) and the decision-tree explain (issue #814); split
// from handleDataRoutes so the /v1 route table stays under the complexity
// budget — these two share the url-parameter shape and nothing else.
func (s *Server) handleInspectionRoutes(ctx *fasthttp.RequestCtx, p string) bool {
	switch p {
	case "/v1/debug/cachecheck":
		if s.cfg.CacheCheckFn != nil {
			s.cacheCheck(ctx)
			return true
		}
	case "/v1/explain":
		if s.cfg.ExplainFn != nil {
			s.explain(ctx)
			return true
		}
	}
	return false
}

func (s *Server) healthz(ctx *fasthttp.RequestCtx) {
	writeJSON(ctx, fasthttp.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) status(ctx *fasthttp.RequestCtx) {
	v := string(ctx.QueryArgs().Peek("node"))
	writeJSON(ctx, fasthttp.StatusOK, s.cfg.StatusFn(ctx, v == "1" || v == "true"))
}

func (s *Server) hotKnobs(ctx *fasthttp.RequestCtx) {
	writeJSON(ctx, fasthttp.StatusOK, s.cfg.HotKnobsFn())
}

func (s *Server) hotSet(ctx *fasthttp.RequestCtx) {
	var req HotSetRequest
	if !decodeJSON(ctx, &req) {
		return
	}
	if req.Key == "" {
		ctx.Error("bad request: key is required", fasthttp.StatusBadRequest)
		return
	}
	res, err := s.cfg.HotSetFn(ctx, req)
	if err != nil {
		writeJSON(ctx, fasthttp.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	result := "applied"
	if req.DryRun {
		result = "dry-run"
	}
	s.recordOp("config set", req.Key+"="+req.Value, result)
	writeJSON(ctx, fasthttp.StatusOK, res)
}

// configReload applies a re-parsed config file to the running daemon (issue
// #817). Refusals are precise: disabled answers 503 with the opt-in
// instructions, parse/validation failures answer 400 without touching the
// running config.
func (s *Server) configReload(ctx *fasthttp.RequestCtx) {
	var req ConfigReloadRequest
	if !decodeJSON(ctx, &req) {
		return
	}
	res, err := s.cfg.ReloadFn(ctx, req)
	if err != nil {
		if errors.Is(err, ErrReloadDisabled) {
			writeJSON(ctx, fasthttp.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(ctx, fasthttp.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	result := "noop"
	if len(res.Applied) > 0 {
		result = "applied"
	}
	s.recordOp("config reload", req.Path, result)
	writeJSON(ctx, fasthttp.StatusOK, res)
}

func (s *Server) readyz(ctx *fasthttp.RequestCtx) {
	ready := s.cfg.ReadyFn == nil || s.cfg.ReadyFn()
	if string(ctx.QueryArgs().Peek("detail")) != "" {
		conditions := []Condition{}
		if s.cfg.ConditionsFn != nil {
			conditions = s.cfg.ConditionsFn()
		}
		status := "ready"
		code := fasthttp.StatusOK
		if !ready {
			status = "not-ready"
			code = fasthttp.StatusServiceUnavailable
		}
		writeJSON(ctx, code, map[string]any{"status": status, "conditions": conditions})
		return
	}
	if !ready {
		writeJSON(ctx, fasthttp.StatusServiceUnavailable, map[string]string{"status": "not-ready"})
		return
	}
	writeJSON(ctx, fasthttp.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) version(ctx *fasthttp.RequestCtx) {
	out := map[string]string{
		"version": buildinfo.Version,
		"commit":  buildinfo.Commit,
		"date":    buildinfo.Date,
	}
	// Node names the answering pod (issue #971); omitted when the server was
	// built without a node name (minimal boot server).
	if s.cfg.NodeName != "" {
		out["node"] = s.cfg.NodeName
	}
	writeJSON(ctx, fasthttp.StatusOK, out)
}

func (s *Server) drain(ctx *fasthttp.RequestCtx) {
	if s.cfg.DrainFn != nil {
		s.cfg.DrainFn()
	}
	writeJSON(ctx, fasthttp.StatusOK, map[string]string{"status": "drained"})
}

// Handler returns the server's request handler, useful for testing.
func (s *Server) Handler() fasthttp.RequestHandler {
	return s.inner.Handler
}

func (s *Server) clusterPeers(ctx *fasthttp.RequestCtx) {
	writeJSON(ctx, fasthttp.StatusOK, s.cfg.PeersFn())
}

// purgeBoth applies an invalidation to the two names a URL has in the cache: the scheme of the
// URL and the other one bouine serves. The first failure stops it and is returned.
func purgeBoth(apply func(api.Key) error, key, other api.Key) error {
	for _, key := range [2]api.Key{key, other} {
		if err := apply(key); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) purge(ctx *fasthttp.RequestCtx) {
	var req struct {
		URL string `json:"url"`
	}
	if !decodeJSON(ctx, &req) {
		return
	}
	if req.URL == "" {
		ctx.Error("bad request: url field is required", fasthttp.StatusBadRequest)
		return
	}
	// A key starts with the scheme the request arrived on. Behind a proxy that terminates
	// TLS that is not the scheme of the URL, so the purge reaches both names of the response.
	key, other := cache.BuildKeysFromURL(req.URL, nil)
	if err := purgeBoth(s.cfg.PurgeFn, key, other); err != nil {
		s.recordOp("purge", req.URL, err.Error())
		writeJSON(ctx, fasthttp.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.recordOp("purge", req.URL, "ok")
	if s.cfg.OnPurged != nil {
		s.cfg.OnPurged(context.Background(), req.URL)
	}
	writeJSON(ctx, fasthttp.StatusOK, map[string]string{"status": "purged"})
}

func (s *Server) purgeBatch(ctx *fasthttp.RequestCtx) {
	maxBatch := s.cfg.MaxBatchSize
	if maxBatch <= 0 {
		maxBatch = 1000
	}
	var req struct {
		URLs []string `json:"urls"`
	}
	if !decodeJSON(ctx, &req) {
		return
	}
	if len(req.URLs) == 0 {
		ctx.Error("bad request: urls field is required", fasthttp.StatusBadRequest)
		return
	}
	if len(req.URLs) > maxBatch {
		writeJSON(ctx, fasthttp.StatusRequestEntityTooLarge, map[string]any{
			"error": "batch size exceeds maximum", "max_batch_size": maxBatch, "provided": len(req.URLs),
		})
		return
	}
	for _, u := range req.URLs {
		if u == "" {
			ctx.Error("bad request: urls must not contain empty entries", fasthttp.StatusBadRequest)
			return
		}
	}
	purged, failed := 0, 0
	if s.cfg.PurgeBatchFn != nil {
		purged, failed = s.cfg.PurgeBatchFn(req.URLs)
		// The batch callback reports counts only, so the history gets a single
		// batch entry; per-URL outcomes are not visible here.
		res := fmt.Sprintf("ok, %d/%d purged", purged, len(req.URLs))
		if failed > 0 {
			res = fmt.Sprintf("partial, %d/%d purged, %d failed", purged, len(req.URLs), failed)
		}
		s.recordOp("purge", fmt.Sprintf("batch of %d urls", len(req.URLs)), res)
	} else {
		for _, u := range req.URLs {
			key, other := cache.BuildKeysFromURL(u, nil)
			if err := purgeBoth(s.cfg.PurgeFn, key, other); err != nil {
				failed++
				s.recordOp("purge", u, err.Error())
				continue
			}
			purged++
			s.recordOp("purge", u, "ok")
			if s.cfg.OnPurged != nil {
				s.cfg.OnPurged(context.Background(), u)
			}
		}
	}
	writeJSON(ctx, fasthttp.StatusOK, map[string]any{"status": "purged", "count": purged, "failed": failed})
}

func (s *Server) authCheck(ctx *fasthttp.RequestCtx) {
	writeJSON(ctx, fasthttp.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) ban(ctx *fasthttp.RequestCtx) {
	var expr api.BanExpr
	if !decodeJSON(ctx, &expr) {
		return
	}
	if expr.HostRegex == "" && expr.PathRegex == "" && expr.SurrogateKey == "" {
		ctx.Error("bad request: at least one of host_regex, path_regex, or surrogate_key is required", fasthttp.StatusBadRequest)
		return
	}
	if expr.HostRegex != "" {
		if _, err := regexp.Compile(expr.HostRegex); err != nil {
			ctx.Error("bad request: invalid host_regex: "+err.Error(), fasthttp.StatusBadRequest)
			return
		}
	}
	if expr.PathRegex != "" {
		if _, err := regexp.Compile(expr.PathRegex); err != nil {
			ctx.Error("bad request: invalid path_regex: "+err.Error(), fasthttp.StatusBadRequest)
			return
		}
	}
	count, err := s.cfg.BanFn(expr)
	if err != nil {
		s.recordOp("ban", banArg(expr), err.Error())
		writeJSON(ctx, fasthttp.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	res := "ok"
	if count > 0 {
		res = fmt.Sprintf("ok, %d evicted", count)
	}
	s.recordOp("ban", banArg(expr), res)
	if s.cfg.OnBanned != nil {
		s.cfg.OnBanned(context.Background(), expr)
	}
	writeJSON(ctx, fasthttp.StatusOK, map[string]any{"status": "banned", "count": count})
}

// maxSurrogateKeyLen caps an admin-supplied surrogate key: a forged admin
// request must not send an unbounded string that every peer then re-scans
// stores against; 256 bytes matches realistic tag cardinality and keeps the
// gossip frame far below the UDP budget.
const maxSurrogateKeyLen = 256

// validSurrogateKey reports whether sk is a well-formed opaque surrogate
// token: non-empty, length-capped, free of whitespace, commas, and control
// bytes; exact match tokens, never patterns (same rule as
// BanExpr.SurrogateKey, internal/storage/bans.go).
func validSurrogateKey(sk string) bool {
	if sk == "" || len(sk) > maxSurrogateKeyLen {
		return false
	}
	for i := 0; i < len(sk); i++ {
		c := sk[i]
		if c <= ' ' || c == ',' || c == 0x7f {
			return false
		}
	}
	return true
}

func (s *Server) refresh(ctx *fasthttp.RequestCtx) {
	var req struct {
		URL          string `json:"url"`
		SurrogateKey string `json:"surrogate_key"`
	}
	if !decodeJSON(ctx, &req) {
		return
	}
	if req.URL != "" && req.SurrogateKey != "" {
		ctx.Error("bad request: url and surrogate_key are mutually exclusive", fasthttp.StatusBadRequest)
		return
	}
	if req.SurrogateKey != "" {
		s.refreshSurrogate(ctx, req.SurrogateKey)
		return
	}
	if req.URL == "" {
		ctx.Error("bad request: url or surrogate_key field is required", fasthttp.StatusBadRequest)
		return
	}
	// As for a purge, the refresh reaches the response under both schemes bouine serves.
	key, other := cache.BuildKeysFromURL(req.URL, nil)
	if err := purgeBoth(s.cfg.RefreshFn, key, other); err != nil {
		s.recordOp("refresh", req.URL, err.Error())
		writeJSON(ctx, fasthttp.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.recordOp("refresh", req.URL, "ok")
	if s.cfg.OnRefreshed != nil {
		s.cfg.OnRefreshed(context.Background(), req.URL)
	}
	writeJSON(ctx, fasthttp.StatusOK, map[string]string{"status": "refreshed"})
}

// refreshSurrogate handles POST /v1/refresh {"surrogate_key": ...}: it
// soft-purges every local object carrying the tag; the response count is local
// only, each peer reports its own when the event fans out.
func (s *Server) refreshSurrogate(ctx *fasthttp.RequestCtx, sk string) {
	if !validSurrogateKey(sk) {
		ctx.Error("bad request: invalid surrogate_key (max 256 bytes, no whitespace/commas)", fasthttp.StatusBadRequest)
		return
	}
	if s.cfg.RefreshSurrogateFn == nil {
		ctx.Error("not found", fasthttp.StatusNotFound)
		return
	}
	count, err := s.cfg.RefreshSurrogateFn(sk)
	if err != nil {
		s.recordOp("refresh", "surrogate:"+sk, err.Error())
		writeJSON(ctx, fasthttp.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	res := "ok"
	if count > 0 {
		res = fmt.Sprintf("ok, %d refreshed", count)
	}
	s.recordOp("refresh", "surrogate:"+sk, res)
	if s.cfg.OnRefreshSurrogate != nil {
		s.cfg.OnRefreshSurrogate(context.Background(), sk)
	}
	writeJSON(ctx, fasthttp.StatusOK, map[string]any{"status": "refreshed", "count": count})
}

// recordOp appends an invalidation outcome to the ops history shown on
// the dashboard invalidation page, when recording is wired.
func (s *Server) recordOp(op, arg, result string) {
	if s.cfg.OpsLogFn != nil {
		s.cfg.OpsLogFn(op, arg, result)
	}
}

// banArg renders a ban expression as a compact history label.
func banArg(expr api.BanExpr) string {
	return strings.TrimSpace(expr.HostRegex + " " + expr.PathRegex)
}

// Serve starts the admin server on the configured address.
func (s *Server) Serve(ctx context.Context) error {
	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", s.addr)
	if err != nil {
		return err
	}
	s.resolved.Store(ln.Addr().String())
	s.cfg.Logger.Info("admin server listening", "addr", s.resolved.Load().(string))
	errCh := make(chan error, 1)
	go func() { errCh <- s.inner.Serve(ln) }()
	select {
	case <-ctx.Done():
		_ = ln.Close()
		_ = s.inner.Shutdown()
		return nil
	case err := <-errCh:
		if err != nil && err != fasthttp.ErrConnectionClosed {
			return err
		}
		return nil
	}
}

// Addr returns the resolved address the server is listening on.
func (s *Server) Addr() string {
	if v := s.resolved.Load(); v != nil {
		return v.(string)
	}
	return s.addr
}

func (s *Server) rateLimitMiddleware(next fasthttp.RequestHandler, perSecond int) fasthttp.RequestHandler {
	capacity := perSecond
	if capacity > 10000 {
		capacity = 10000
	}
	tokens := make(chan struct{}, capacity)
	for i := 0; i < capacity; i++ {
		tokens <- struct{}{}
	}
	refillInterval := time.Second / time.Duration(capacity)
	if refillInterval < time.Millisecond {
		refillInterval = time.Millisecond
	}
	go func() {
		ticker := time.NewTicker(refillInterval)
		defer ticker.Stop()
		for range ticker.C {
			select {
			case tokens <- struct{}{}:
			default:
			}
		}
	}()
	return func(ctx *fasthttp.RequestCtx) {
		if string(ctx.Method()) != "POST" {
			next(ctx)
			return
		}
		select {
		case <-tokens:
			next(ctx)
		default:
			writeJSON(ctx, fasthttp.StatusTooManyRequests, map[string]string{"error": "rate limit exceeded"})
		}
	}
}

func (s *Server) bodyLimitMiddleware(next fasthttp.RequestHandler, maxBytes int) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		// The write-to-owner RPC (/v1/peer/put) carries a full encoded object,
		// exempt from the admin API's max_body_bytes — bounded by the
		// server-level MaxRequestBodySize instead; other peer RPCs keep the
		// middleware cap plus their own handler-level limits.
		if string(ctx.Path()) == "/v1/peer/put" {
			next(ctx)
			return
		}
		if string(ctx.Method()) == "POST" && len(ctx.PostBody()) > maxBytes {
			writeJSON(ctx, fasthttp.StatusRequestEntityTooLarge, map[string]string{"error": "request body too large"})
			return
		}
		next(ctx)
	}
}

func (s *Server) authMiddleware(next fasthttp.RequestHandler) fasthttp.RequestHandler {
	exempt := map[string]bool{
		"/healthz": true, "/readyz": true, "/drain": true,
		"/metrics": true, "/version": true, "/v1/cluster/peers": true,
		"/v1/peer/fetch": true, "/v1/peer/put": true, "/v1/peer/purge": true,
		"/v1/peer/purge/batch": true, "/v1/peer/ban": true, "/v1/peer/refresh": true,
		"/v1/peer/refresh/batch": true, "/v1/peer/refresh/surrogate": true,
		"/v1/peer/metrics":       true,
		"/v1/peer/config/hot":    true,
		"/v1/peer/config/reload": true,
		"/v1/peer/keys/find":     true,
		"/v1/peer/explain":       true,
	}
	return func(ctx *fasthttp.RequestCtx) {
		defer func() {
			if v := recover(); v != nil {
				s.cfg.Logger.Error("admin handler panic", "path", string(ctx.Path()), "panic", v)
				buf := make([]byte, 4096)
				n := runtime.Stack(buf, false)
				s.cfg.Logger.Error("admin handler stack", "stack", string(buf[:n]))
				ctx.Error("internal server error", fasthttp.StatusInternalServerError)
			}
		}()
		p := string(ctx.Path())
		if exempt[p] {
			next(ctx)
			return
		}
		if s.cfg.PprofEnabled && strings.HasPrefix(p, "/debug/pprof/") {
			next(ctx)
			return
		}
		if s.cfg.Token == "" {
			next(ctx)
			return
		}
		want := "Bearer " + s.cfg.Token
		got := string(ctx.Request.Header.Peek(header.Authorization))
		if subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
			// SECURITY: the via-proxy tag must never come from the request path —
			// stripProxyPrefix tags on the path, which a direct client can spoof
			// with /proxy/... — so it is re-derived from the peer address: the
			// API-server services/proxy subresource always connects from the
			// apiserver egress CIDRs in cfg.ProxyPeerCIDRs.
			if isProxyPeer(ctx, s.cfg.ProxyPeerCIDRs) {
				fw := string(ctx.Request.Header.Peek(header.XForwardedAuthorization))
				if subtle.ConstantTimeCompare([]byte(fw), []byte(want)) == 1 {
					next(ctx)
					return
				}
			}
			ctx.Response.Header.Set(header.WWWAuthenticate, `Bearer realm="bouine-admin"`)
			ctx.Error("unauthorized", fasthttp.StatusUnauthorized)
			return
		}
		next(ctx)
	}
}

// isProxyPeer reports whether the connection peer is in the configured proxy
// CIDR list — the only peers whose X-Forwarded-Authorization is trusted (the
// Kubernetes API-server egress ranges). The request path is NOT consulted:
// a direct client can spoof /proxy/...
func isProxyPeer(ctx *fasthttp.RequestCtx, cidrs []string) bool {
	if len(cidrs) == 0 {
		return false
	}
	host, _, err := net.SplitHostPort(string(ctx.RemoteAddr().String()))
	if err != nil {
		host = string(ctx.RemoteAddr().String())
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	for _, c := range cidrs {
		if _, n, err := net.ParseCIDR(c); err == nil && n.Contains(ip) {
			return true
		}
		if pip := net.ParseIP(c); pip != nil && pip.Equal(ip) {
			return true
		}
	}
	return false
}

func writeJSON(ctx *fasthttp.RequestCtx, code int, v any) {
	ctx.Response.Header.Set(header.ContentType, "application/json")
	ctx.SetStatusCode(code)
	b, _ := jsonv2.Marshal(v)
	_, _ = ctx.Write(b)
}

func decodeJSON(ctx *fasthttp.RequestCtx, v any) bool {
	if err := jsonv2.Unmarshal(ctx.PostBody(), v, jsonv2.RejectUnknownMembers(true)); err != nil {
		ctx.Error("bad request: invalid or malformed JSON", fasthttp.StatusBadRequest)
		return false
	}
	return true
}

// CacheCheckResult is the JSON response for the /debug/cachecheck endpoint.
type CacheCheckResult struct {
	URL         string `json:"url"`
	KeyHex      string `json:"key_hex"`
	Source      string `json:"source"`
	CacheResult string `json:"cache_result"`
	Route       string `json:"route,omitempty"`
	Pool        string `json:"pool,omitempty"`
	TTL         string `json:"ttl,omitempty"`
	Age         string `json:"age,omitempty"`
}

// CloudflareStatus is the JSON response of GET /v1/cloudflare/status, the status route
// dedicated to Cloudflare that predates GET /v1/cdn/status. Its shape is kept for the clients
// that read it.
type CloudflareStatus struct {
	LastError     *string `json:"last_error"`
	LastSuccessAt *string `json:"last_success_at"`
	ZoneID        string  `json:"zone_id,omitempty"`
	CircuitState  string  `json:"circuit_state,omitempty"`
	LastLagMs     int64   `json:"last_lag_ms,omitempty"`
	DLQDepth      int     `json:"dlq_depth,omitempty"`
	TokenCount    int     `json:"token_count,omitempty"`
	Enabled       bool    `json:"enabled"`
	Async         bool    `json:"async"`
	BatchEnabled  bool    `json:"batch_enabled,omitempty"`
}

// CFPropagateRequest is the JSON body of POST /v1/cloudflare/propagate, the propagate
// route dedicated to Cloudflare that predates POST /v1/cdn/propagate.
type CFPropagateRequest struct {
	Kind  string   `json:"kind"`
	Items []string `json:"items"`
}

func (s *Server) cloudflareStatus(ctx *fasthttp.RequestCtx) {
	writeJSON(ctx, fasthttp.StatusOK, s.cfg.CFStatusFn())
}

// cdnStatus handles GET /v1/cdn/status.
func (s *Server) cdnStatus(ctx *fasthttp.RequestCtx) {
	writeJSON(ctx, fasthttp.StatusOK, cdnStatusResponse{Providers: s.cfg.CDNStatusFn()})
}

type cdnStatusResponse struct {
	Providers []api.CDNStatus `json:"providers"`
}

// cdnPropagate handles POST /v1/cdn/propagate: the request reaches every configured CDN
// provider that can purge by the requested kind.
func (s *Server) cdnPropagate(ctx *fasthttp.RequestCtx) {
	var req api.CDNPropagateRequest
	if !decodeJSON(ctx, &req) {
		return
	}
	if req.Kind == "" || len(req.Items) == 0 {
		writeJSON(ctx, fasthttp.StatusBadRequest, map[string]string{"error": "kind and items are required"})
		return
	}
	if err := s.cfg.CDNPropagateFn(context.Background(), req); err != nil {
		writeJSON(ctx, fasthttp.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(ctx, fasthttp.StatusAccepted, map[string]string{"status": "accepted"})
}

func (s *Server) cloudflarePropagate(ctx *fasthttp.RequestCtx) {
	var req CFPropagateRequest
	if !decodeJSON(ctx, &req) {
		return
	}
	if req.Kind == "" || len(req.Items) == 0 {
		writeJSON(ctx, fasthttp.StatusBadRequest, map[string]string{"error": "kind and items are required"})
		return
	}
	if err := s.cfg.CFPropagateFn(context.Background(), req); err != nil {
		writeJSON(ctx, fasthttp.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(ctx, fasthttp.StatusAccepted, map[string]string{"status": "accepted"})
}

func (s *Server) stats(ctx *fasthttp.RequestCtx) {
	writeJSON(ctx, fasthttp.StatusOK, s.cfg.StatsFn())
}

func (s *Server) configHandler(ctx *fasthttp.RequestCtx) {
	writeJSON(ctx, fasthttp.StatusOK, s.cfg.ConfigFn())
}

func (s *Server) cacheCheck(ctx *fasthttp.RequestCtx) {
	rawURL := string(ctx.QueryArgs().Peek("url"))
	if rawURL == "" {
		writeJSON(ctx, fasthttp.StatusBadRequest, map[string]string{"error": "missing url query parameter"})
		return
	}
	result := s.cfg.CacheCheckFn(ctx, rawURL)
	writeJSON(ctx, fasthttp.StatusOK, result)
}

// explain serves GET /v1/explain?url=... (issue #814): the full decision tree
// for one URL, recomputed read-only (cachecheck stays unchanged for back-compat;
// explain is additive). Default (issue #971) is the owner-targeted document —
// strong mode non-owners forward to the ring owner, otherwise the local
// document is served, marked partial when the owner answer could not be
// fetched; node=1 asks for the answering node's local document only.
func (s *Server) explain(ctx *fasthttp.RequestCtx) {
	rawURL := string(ctx.QueryArgs().Peek("url"))
	if rawURL == "" {
		writeJSON(ctx, fasthttp.StatusBadRequest, map[string]string{"error": "missing url query parameter"})
		return
	}
	v := string(ctx.QueryArgs().Peek("node"))
	node := v == "1" || v == "true"
	writeJSON(ctx, fasthttp.StatusOK, s.cfg.ExplainFn(ctx, rawURL, node))
}

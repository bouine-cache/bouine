package origin

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/transport"

	"github.com/valyala/fasthttp"
)

// Pool is a named set of upstream targets with round-robin selection
// and passive health checking.
//
// Stable.
type Pool struct {
	logger observability.Logger
	client *fasthttp.Client
	// streamClient serves SSE-intent requests (Accept: text/event-stream):
	// its connections use per-read idle read deadlines so event streams are
	// not cut by the absolute fetch deadline (see sse.go).
	streamClient *fasthttp.Client
	Name         string
	targets      []*Target
	// clientConfig holds the resolved connect settings the shared client was
	// built with; inside the pointer block for a minimal GC scan prefix
	// (fieldalignment).
	clientConfig clientConfig
	next         atomic.Uint64

	// ejectFor bounds how long a passively ejected target stays out; zero
	// keeps it out until a probe or manual restore. Atomic hot-config knob
	// (pool:<name>.health.passive.eject_for): read by the reaper every tick,
	// never under the pool mutex.
	ejectFor atomic.Int64

	// hedgeTimeout, when positive, fires a duplicate request against the pool
	// after this delay for idempotent methods; first response wins
	// (connect.hedge_timeout). Zero disables hedging.
	hedgeTimeout time.Duration
	// consecutive5xx is the passive-ejection threshold, kept on the Pool so
	// the cache-path fetch client records passive health exactly like the
	// proxy FastHandler path (ADR-0051: the ejection signal must be live on
	// cached routes for grace retention). Atomic hot-config knob
	// (pool:<name>.health.passive.consecutive_5xx), read per fetch.
	consecutive5xx atomic.Int64
	mu             sync.RWMutex
	// anyHealthy caches "at least one healthy target" so HasHealthyTarget is
	// one atomic load instead of an RLock + scan (the TTL reaper's MayReap
	// gate calls it per held entry under the shard write lock, issue #939);
	// maintained by setTargetHealthy, recomputed on target add.
	anyHealthy atomic.Bool
	// preserveHost keeps the request's own Host header on origin fetches
	// instead of the pool target (connect.preserve_host); read by
	// doSingleFetch and FastHandler via the UseHostHeader flag.
	preserveHost bool
	// fetchSem is the single concurrency limiter for all origin fetches
	// through this pool. Shared by every route handler wired to this pool
	// (via HandlerConfig.FetchSem), it replaces both the per-route
	// fetchSem and fasthttp.Client.MaxConnsPerHost as the admission
	// control — one queue, not two. Sized by connect.max_concurrent_fetches.
	fetchSem chan struct{}
}

// Target is a single upstream endpoint.
//
// Unstable fields Addr accessor for reload merge: the addr string is
// the reuse key when a config reload swaps a pool's target list.
type Target struct {
	url     *url.URL
	metrics *Metrics
	addr    string
	// pool is the owning pool, set at NewPool; lets Target-level health
	// transitions refresh the pool's anyHealthy cache (issue #939) without
	// changing the health-checker call-site signatures.
	pool *Pool
	// originPrefix is scheme://host precomputed once at construction; fetch
	// paths append the request URI without re-deriving or allocating per fetch.
	originPrefix  []byte
	passiveErrors atomic.Int64
	// lastSuccessUnix is the Unix-nano timestamp of the most recent non-5xx
	// fetch completion (a 304 counts — a conditional hit proves the origin
	// is alive). Written by notePassiveSuccess, read by successWithin to gate
	// 5xx passive counting (issue #839). Zero never gates.
	lastSuccessUnix atomic.Int64
	// lastProbeSuccessUnix is the most recent successful active probe; it
	// gates probe failures the way lastSuccessUnix gates passive 5xx (#839,
	// #914): against a multi-endpoint target (a Service VIP, where each
	// probe lands on a random ready pod) one failed probe only proves one
	// endpoint sick. Zero — never probed — never gates.
	lastProbeSuccessUnix atomic.Int64
	probeErrors          atomic.Int64
	successes            atomic.Int64
	healthy              atomic.Bool
	// lastChange is the Unix-nano timestamp of the most recent health
	// transition (ejection or restore); zero renders as an empty last_change.
	// Written only inside healthy-transition CAS blocks, never on the fetch
	// path.
	lastChange atomic.Int64
	// ejectedAt is the Unix-nano timestamp of the most recent passive
	// ejection; the eject_for reaper restores once the window elapses.
	// Zero while healthy; written by the ejection site, read by the reaper
	// and MarkHealthy.
	ejectedAt atomic.Int64
	// obsCache caches the per-status duration observer (pool name threaded by
	// the caller — reload-built targets carry no pool pointer).
	obsCache sync.Map // status string -> prometheus.Observer
	// activeGauge is the fixed-label active-connections gauge, resolved once.
	activeGauge atomic.Pointer[gaugeAdder]
	// directIdle holds this target's idle direct-fetch connections.
	directIdle directIdleConns
}

// passive5xxCountWindow bounds how recent a successful (non-5xx) fetch
// completion must be for an observed 5xx to be excused from the ejection
// streak (issue #839): an origin still answering successes is alive, so its
// 5xx only drives ejection once successes stopped for the window. Five
// seconds spans same-host burst shapes while still ejecting a genuinely
// failing origin. A fixed engineering default (not an operator knob);
// promote to config only with operator demand.
const passive5xxCountWindow = 5 * time.Second

// recordPassiveError increments the passive counter and ejects via CAS at
// the threshold. Called from the connection-error path: a transport failure
// never coincides with a successful response, so no success window gates it
// — the origin not answering at all ejects by the consecutive count alone.
// The source string rides the ejection log for operator visibility.
func (t *Target) recordPassiveError(threshold int, logger observability.Logger, poolName, source, status string) {
	cnt := t.passiveErrors.Add(1)
	if t.metrics != nil {
		t.metrics.incPassiveError(poolName, t.addr, status)
	}
	t.passiveEjectAt(cnt, threshold, logger, poolName, source)
}

// recordPassive5xx counts an origin 5xx RESPONSE toward passive ejection
// under the success-window gate (issue #839): a well-formed 5xx proves the
// target is alive, so it only drives ejection when no successful fetch
// completed within passive5xxCountWindow — consecutive-by-completion-order
// alone was burst-fragile (a released fill wave could land threshold-many
// adjacent 5xx between two successes and eject a healthy origin; PR
// #837/#838). The metric counts every 5xx regardless; the gate only bounds
// the streak.
func (t *Target) recordPassive5xx(threshold int, logger observability.Logger, poolName, status string) {
	if t.metrics != nil {
		t.metrics.incPassiveError(poolName, t.addr, status)
	}
	if t.successWithin(passive5xxCountWindow) {
		return
	}
	t.passiveEjectAt(t.passiveErrors.Add(1), threshold, logger, poolName, "passive 5xx")
}

// notePassiveSuccess records a fetch completed with a non-5xx response:
// the streak resets and the success window advances. A 304 counts — a
// conditional hit proves the origin is alive.
func (t *Target) notePassiveSuccess() {
	t.passiveErrors.Store(0)
	t.lastSuccessUnix.Store(time.Now().UnixNano())
}

// successWithin reports whether a fetch completed non-5xx within d of now;
// zero last-success — never a successful fetch — never gates.
func (t *Target) successWithin(d time.Duration) bool {
	return within(t.lastSuccessUnix.Load(), d)
}

// probeSuccessWithin reports whether an active probe succeeded within d
// of now; zero — never probed successfully — never gates.
func (t *Target) probeSuccessWithin(d time.Duration) bool {
	return within(t.lastProbeSuccessUnix.Load(), d)
}

func within(lastUnixNano int64, d time.Duration) bool {
	if lastUnixNano == 0 {
		return false
	}
	return time.Since(time.Unix(0, lastUnixNano)) < d
}

// passiveEjectAt performs the threshold check and ejection CAS shared by
// the passive paths once the streak counter has been read.
func (t *Target) passiveEjectAt(cnt int64, threshold int, logger observability.Logger, poolName, source string) {
	if cnt < int64(threshold) {
		return
	}
	if t.pool != nil {
		if t.pool.setTargetHealthy(t, false) {
			t.afterEject(poolName, source, cnt, logger)
		}
		return
	}
	if t.healthy.CompareAndSwap(true, false) {
		t.afterEject(poolName, source, cnt, logger)
	}
}

// afterEject records ejection side effects after the healthy flag flipped
// false (shared by the nil-pool legacy and pool-backed paths, issue #939).
func (t *Target) afterEject(poolName, source string, cnt int64, logger observability.Logger) {
	now := time.Now().UnixNano()
	t.ejectedAt.Store(now)
	t.lastChange.Store(now)
	if t.metrics != nil {
		t.metrics.incEjection(poolName, t.addr, "passive")
	}
	logger.Warn("target ejected (passive)",
		"pool", poolName,
		"target", t.addr,
		"source", source,
		"consecutive_errors", cnt)
}

// recordProbeError increments the probe counter and ejects via CAS at the
// threshold. window gates the streak on recent probe successes, mirroring
// the passive 5xx gate (#839): against a multi-endpoint target (Service
// VIP) a single failed probe only proves one endpoint sick. Unlike the
// passive connection-error path, probe transport errors ARE excused — each
// probe is a fresh connection kube-proxy may route to the sick pod. Zero
// window disables the gate; the metric counts every failure regardless.
func (t *Target) recordProbeError(threshold int, window time.Duration, logger observability.Logger, poolName string) {
	if t.metrics != nil {
		t.metrics.incProbeError(poolName, t.addr)
	}
	if window > 0 && t.probeSuccessWithin(window) {
		return
	}
	cnt := t.probeErrors.Add(1)
	if cnt >= int64(threshold) {
		flipped := false
		if t.pool != nil {
			flipped = t.pool.setTargetHealthy(t, false)
		} else {
			flipped = t.healthy.CompareAndSwap(true, false)
		}
		if flipped {
			if t.metrics != nil {
				t.metrics.incEjection(poolName, t.addr, "active")
			}
			t.lastChange.Store(time.Now().UnixNano())
			logger.Warn("target ejected (active)",
				"pool", poolName,
				"target", t.addr,
				"consecutive_failures", cnt)
		}
	}
}

// recordProbeSuccess increments the probe success counter and restores via
// CAS at the healthy threshold. Does NOT touch passiveErrors — passive and
// active counters are independent.
func (t *Target) recordProbeSuccess(threshold int, logger observability.Logger, poolName string) {
	t.probeErrors.Store(0)
	t.lastProbeSuccessUnix.Store(time.Now().UnixNano())
	if t.healthy.Load() {
		return
	}
	cnt := t.successes.Add(1)
	if cnt >= int64(threshold) {
		flipped := false
		if t.pool != nil {
			flipped = t.pool.setTargetHealthy(t, true)
		} else {
			flipped = t.healthy.CompareAndSwap(false, true)
		}
		if flipped {
			t.successes.Store(0)
			t.lastChange.Store(time.Now().UnixNano())
			if t.metrics != nil {
				t.metrics.incRestore(poolName, t.addr, "active")
			}
			logger.Info("target restored (active)",
				"pool", poolName,
				"target", t.addr,
				"consecutive_successes", cnt)
		}
	}
}

// DefaultResponseHeaderTimeout bounds the wait for the origin's response
// headers after the request is sent; fallback for
// connect.response_header_timeout.
const DefaultResponseHeaderTimeout = 30 * time.Second

// DefaultMaxIdleConnDuration is how long an idle pooled origin connection
// is kept; fallback for connect.max_idle_conn_duration.
const DefaultMaxIdleConnDuration = 90 * time.Second

// defaultDialTimeout bounds the TCP dial to an origin target; fallback for
// connect.timeout.
const defaultDialTimeout = 10 * time.Second

// defaultEjectFor is how long a passively ejected target stays out when
// the operator configured passive health but left eject_for unset. Without
// a window, a transient burst ejected the target for the process lifetime
// on pools without an active probe or restore endpoint — in the load-test
// topology, 22 clustered connection errors produced one ejection and every
// subsequent miss was an instant 502. Deliberately short: a
// restored-but-broken target re-ejects after the threshold, so a dead
// origin flaps instead of failing permanently.
const defaultEjectFor = 30 * time.Second

// defaultKeepAlive is the TCP keep-alive probe interval on origin
// connections; fallback for connect.keep_alive.
const defaultKeepAlive = 30 * time.Second

// classifyConnError maps an origin connection error to a short reason
// string for the connection-errors metric label, using string matching to
// avoid platform-specific syscall imports. Returns "timeout", "refused",
// "reset", or "error".
func classifyConnError(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	if strings.Contains(s, "timeout") || strings.Contains(s, "deadline") {
		return "timeout"
	}
	if strings.Contains(s, "refused") {
		return "refused"
	}
	if strings.Contains(s, "reset") || strings.Contains(s, "broken pipe") {
		return "reset"
	}
	return "error"
}

// writeUpstreamError writes the proxied fetch-failure response for the
// uncached FastHandler path: 504 (RFC 9110 §15.6.5) on upstream timeout —
// the same "timeout" reason string the metric label carries, so wire status
// and metric agree — and 502 for every other upstream failure (refused,
// reset, DNS). Cached paths carry their own mapping (cache.writeUpstreamError).
func writeUpstreamError(ctx *fasthttp.RequestCtx, connErrReason string) {
	if connErrReason == "timeout" {
		ctx.Error("upstream timeout", fasthttp.StatusGatewayTimeout)
		return
	}
	ctx.Error("upstream error", fasthttp.StatusBadGateway)
}

// defaultMaxConcurrentFetches bounds concurrent origin fetches per pool.
// This is the single admission-control semaphore shared by every route
// handler wired to the pool — it replaces both the former per-route
// fetchSem (default 256) and fasthttp.Client.MaxConnsPerHost (default 128).
// Sized from Little's law: slots >= miss-rate x origin latency. At 25k RPS
// with 10% misses against a 50ms origin, 125 slots suffice; 256 gives 2x
// headroom. The fasthttp.Client's MaxConnsPerHost is set to 0 (unlimited)
// because this semaphore is the only queue — a slot holder never waits
// for a connection inside the client.
const defaultMaxConcurrentFetches = 256

// clientConfig holds the resolved (defaults applied) origin client settings,
// produced once at pool construction and shared by every handler/client
// built from the pool. dialControl leads the struct so pointer fields stay
// contiguous for the GC scan prefix (fieldalignment).
type clientConfig struct {
	// dialControl, when non-nil, is installed as net.Dialer.Control on both
	// pool clients' outbound dials (outbound TCP Fast Open; wired by the
	// engine because internal/origin must not import internal/platform).
	// nil keeps plain dials.
	dialControl           func(network, addr string, c syscall.RawConn) error
	dialTimeout           time.Duration
	keepAlive             time.Duration
	maxConcurrentFetches  int
	maxIdleConnDuration   time.Duration
	responseHeaderTimeout time.Duration
}

// PoolConfig configures a Pool at construction time.
type PoolConfig struct {
	Logger observability.Logger
	// Metrics holds Prometheus collectors for origin health events; nil is
	// safe — all counter methods are no-ops on a nil Metrics.
	Metrics *Metrics
	// DialControl, when non-nil, is installed as net.Dialer.Control on every
	// origin-bound dial of both pool clients. The engine wires outbound TCP
	// Fast Open here (connect.tcp_fast_open); declared in this package — the
	// consumer — because internal/origin must not import internal/platform
	// (depguard layer matrix). A pure pointer before the string/slice fields
	// for the GC scan prefix (fieldalignment).
	DialControl func(network, addr string, c syscall.RawConn) error
	Name        string
	Targets     []string
	// Passive health: eject after this many consecutive 5xx; zero disables.
	Consecutive5xx int
	// EjectFor bounds how long a passively ejected target stays out before
	// restore. Zero applies the built-in 30s default when passive health is
	// configured (Consecutive5xx > 0): without a default window, a transient
	// burst ejected the only origin permanently on pools without an active
	// probe or restore endpoint. Pools without passive health never eject.
	// To disable automatic restore, set a very long window — there is no
	// eject-forever sentinel anymore.
	EjectFor time.Duration
	// HedgeTimeout fires a duplicate request against the pool after this
	// delay for idempotent methods (GET/HEAD/OPTIONS); first response wins.
	// Zero disables hedging.
	HedgeTimeout time.Duration
	// PreserveHost keeps the request's own Host header on the origin-bound
	// request instead of the pool target. The dial target is always the
	// configured pool target — only the wire-level Host header changes.
	// Origins that derive behaviour from the request Host (market, locale,
	// virtual-host routing) need this. Zero (default) keeps the historical
	// behaviour (origin sees the pool target; request.forwarded:
	// forwarded.host tells it the public hostname).
	PreserveHost bool
	// DialTimeout bounds the TCP dial. Zero applies a 10s default.
	DialTimeout time.Duration
	// KeepAlive is the TCP keep-alive probe interval; zero applies a 30s default.
	KeepAlive time.Duration
	// MaxConcurrentFetches bounds concurrent origin fetches across all routes
	// using this pool. This is the single admission-control semaphore (shared
	// via HandlerConfig.FetchSem); the fasthttp.Client's MaxConnsPerHost is
	// set to 0 (unlimited) so a slot holder never queues a second time inside
	// the client. Zero applies the 256 default.
	MaxConcurrentFetches int
	// MaxIdleConnDuration is how long idle pooled connections are kept; zero
	// applies a 90s default.
	MaxIdleConnDuration time.Duration
	// ResponseHeaderTimeout bounds the wait for origin response headers; zero
	// applies a 30s default. Also the default origin wait inherited by every
	// pool route without its own fetch timeout (see
	// cmd/bouine/serve.resolveRouteFetchTimeout); the client carries no
	// client-level read cap, so per-request deadlines are the only bound.
	ResponseHeaderTimeout time.Duration
}

// resolveDefault returns def when v is zero; zero config always yields the
// built-in default so existing configs keep today's behaviour.
func resolveDefault(v, def time.Duration) time.Duration {
	if v == 0 {
		return def
	}
	return v
}

// newOriginClient builds the shared fasthttp.Client for a pool.
//
// MaxConnsPerHost is 0 (unlimited): the pool's fetchSem (sized by
// connect.max_concurrent_fetches) is the single admission-control queue
// shared by every route handler. A fetchSem slot holder never waits a
// second time inside the fasthttp client for a connection — the two-queue
// problem (slot acquired, then connection wait) is eliminated by construction.
//
// Header-name normalizing must stay ENABLED: the cache layer reads origin
// responses with canonical Peek keys (ETag, Cache-Control, ...) and origins
// commonly emit lowercase names (Node.js); with DisableHeaderNamesNormalizing
// Peek misses them and the cache misclassifies freshness (cache-tests drops
// to 283/365). ReadTimeout stays 0: fasthttp composes the effective deadline
// as min(per-request deadline, client.ReadTimeout), so a non-zero client
// value would silently cap every route's fetch timeout; the per-request
// deadlines are the sole authoritative origin-wait bound (the FastHandler
// passthrough passes its own DoTimeout).
func newOriginClient(cc clientConfig) *fasthttp.Client {
	dialer := &net.Dialer{Timeout: cc.dialTimeout, KeepAlive: cc.keepAlive, Control: cc.dialControl}
	return &fasthttp.Client{
		MaxConnsPerHost:     0,
		MaxIdleConnDuration: cc.maxIdleConnDuration,
		ReadTimeout:         0,
		WriteTimeout:        5 * time.Minute,
		// fasthttp's default 4 KiB read buffer caps the parseable response
		// header block; origins emitting a single large header (pages-origin
		// /compare/ Cache-Tag, ~4-5 KB) fail every fetch with ErrSmallBuffer
		// and the retries replay the same deterministic parse error (502).
		// The inbound servers already use 64 KiB — the origin client must not
		// be the smaller pipe.
		ReadBufferSize: 64 << 10,
		// The write buffer carries one full serialized origin request per
		// flush; a large Cookie header or POST body prefix can exceed 4 KiB,
		// forcing a mid-request flush (extra syscall, latency bubble).
		// 16 KiB covers realistic header blocks without inflating per-conn
		// memory on idle pools.
		WriteBufferSize: 16 << 10,
		Dial: func(addr string) (net.Conn, error) {
			conn, err := dialer.Dial("tcp", addr)
			if err != nil {
				return nil, err
			}
			// Latency-bound per request: disable Nagle so the (single,
			// buffered) request write goes out immediately.
			if tc, ok := conn.(*net.TCPConn); ok {
				_ = tc.SetNoDelay(true)
			}
			return conn, nil
		},
	}
}

// NewPool constructs a pool from config; an error when no targets are
// provided.
func NewPool(cfg PoolConfig) (*Pool, error) {
	cfg.Logger = observability.ResolveLogger(cfg.Logger)
	if len(cfg.Targets) == 0 {
		return nil, fmt.Errorf("origin: pool %q has no targets", cfg.Name)
	}

	maxFetches := cfg.MaxConcurrentFetches
	if maxFetches <= 0 {
		maxFetches = defaultMaxConcurrentFetches
	}

	p := &Pool{
		Name:         cfg.Name,
		logger:       cfg.Logger,
		hedgeTimeout: cfg.HedgeTimeout,
		preserveHost: cfg.PreserveHost,
		fetchSem:     make(chan struct{}, maxFetches),
		clientConfig: clientConfig{
			dialTimeout:           resolveDefault(cfg.DialTimeout, defaultDialTimeout),
			keepAlive:             resolveDefault(cfg.KeepAlive, defaultKeepAlive),
			maxConcurrentFetches:  maxFetches,
			maxIdleConnDuration:   resolveDefault(cfg.MaxIdleConnDuration, DefaultMaxIdleConnDuration),
			responseHeaderTimeout: resolveDefault(cfg.ResponseHeaderTimeout, DefaultResponseHeaderTimeout),
			dialControl:           cfg.DialControl,
		},
	}
	// Atomically-typed hot knobs cannot go in the struct literal; Store them
	// before the pool is shared. eject_for zero resolves to the built-in
	// default when passive health is configured, so a transient burst cannot
	// eject the origin permanently.
	ejectFor := cfg.EjectFor
	if ejectFor <= 0 && cfg.Consecutive5xx > 0 {
		ejectFor = defaultEjectFor
	}
	p.ejectFor.Store(int64(ejectFor))
	p.consecutive5xx.Store(int64(cfg.Consecutive5xx))
	p.client = newOriginClient(p.clientConfig)
	p.streamClient = newOriginStreamClient(p.clientConfig)

	for _, addr := range cfg.Targets {
		t, err := newTarget(addr)
		if err != nil {
			return nil, fmt.Errorf("origin: pool %q: %w", cfg.Name, err)
		}
		t.metrics = cfg.Metrics
		t.pool = p
		p.targets = append(p.targets, t)
	}
	// All targets boot healthy (newTarget stores true), so the cached
	// anyHealthy starts true (issue #939).
	p.anyHealthy.Store(len(p.targets) > 0)

	return p, nil
}

// setTargetHealthy flips t.healthy (the CAS makes transition sites agree on
// the log/flag pair) and recomputes the pool anyHealthy cache under p.mu so
// recomputes never race (issue #939).
func (p *Pool) setTargetHealthy(t *Target, healthy bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if t.healthy.CompareAndSwap(!healthy, healthy) {
		p.recomputeAnyHealthyLocked()
		return true
	}
	return false
}

// recomputeAnyHealthyLocked is recomputeAnyHealthy for callers already
// holding p.mu.
func (p *Pool) recomputeAnyHealthyLocked() {
	any := false
	for _, t := range p.targets {
		if t.healthy.Load() {
			any = true
			break
		}
	}
	p.anyHealthy.Store(any)
}

// SetConsecutive5xx swaps the passive-ejection threshold at runtime
// (pool:<name>.health.passive.consecutive_5xx); zero disables. Atomic: the
// cache-path reads take effect on the next request, no locks, no rebuild.
//
// Unstable: part of the hot-config knob surface (#815).
func (p *Pool) SetConsecutive5xx(n int) { p.consecutive5xx.Store(int64(n)) }

// Consecutive5xx returns the live passive-ejection threshold (the knob read path).
func (p *Pool) Consecutive5xx() int { return int(p.consecutive5xx.Load()) }

// SetEjectFor swaps the passive-ejection restore window at runtime
// (pool:<name>.health.passive.eject_for); the reaper reads it every tick, so
// a shorter window restores sooner and zero pauses restores entirely. The
// reaper only runs for pools whose boot config set eject_for: setting this
// on a reaper-less pool has no effect until restart (the knob layer rejects
// such sets).
//
// Unstable: part of the hot-config knob surface (#815).
func (p *Pool) SetEjectFor(d time.Duration) { p.ejectFor.Store(int64(d)) }

// EjectFor returns the live passive-ejection restore window (the knob read path).
func (p *Pool) EjectFor() time.Duration { return time.Duration(p.ejectFor.Load()) }

func newTarget(addr string) (*Target, error) {
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	u, err := url.Parse(addr)
	if err != nil {
		return nil, fmt.Errorf("parse target %q: %w", addr, err)
	}
	t := &Target{addr: u.Host, url: u}
	// newTarget prepends "http://" when addr has no scheme, so u.Scheme is
	// always non-empty here; the fallback is defensive only.
	scheme := u.Scheme
	if scheme == "" {
		scheme = "http"
	}
	t.originPrefix = []byte(scheme + "://" + u.Host)
	t.healthy.Store(true)
	return t, nil
}

// pick selects the next healthy target via atomic round-robin; nil only
// when the pool has no targets. When every target is ejected it falls back
// to plain round-robin: ejection is a hint, not a fact — against a Service
// VIP the sick pods are already out of Endpoints, so traffic to the ejected
// target beats an instant 502, and a truly dead origin still fails the fetch
// and records passive errors. The RLock is held across the element read:
// SetTargets swaps the slice header under mu.Lock during reload (issue
// #951), so the whole scan stays under one RLock.
func (p *Pool) pick() *Target {
	p.mu.RLock()
	defer p.mu.RUnlock()
	n := uint64(len(p.targets))
	if n == 0 {
		return nil
	}

	start := p.next.Add(1)
	for i := uint64(0); i < n; i++ {
		idx := (start + i) % n
		t := p.targets[idx]
		if t.healthy.Load() {
			return t
		}
	}
	t := p.targets[start%n]
	p.logger.Debug("all targets ejected, falling back to unhealthy target",
		"pool", p.Name,
		"target", t.addr)
	return t
}

// TargetAddrs returns the current target addresses in order (the reuse keys
// for a SetTargets merge).
func (p *Pool) TargetAddrs() []string {
	targets := p.targetsRef()
	out := make([]string, len(targets))
	for i, t := range targets {
		out[i] = t.addr
	}
	return out
}

// TargetByAddr returns the *Target for addr, or nil.
func (p *Pool) TargetByAddr(addr string) *Target {
	targets := p.targetsRef()
	for _, t := range targets {
		if t.addr == addr {
			return t
		}
	}
	return nil
}

// NewTargetForReload builds a fresh healthy target for a config-reload pool
// target swap (issue #951): the engine merges by addr, reusing existing
// *Target objects so eject/error state survives the swap.
func NewTargetForReload(addr string, metrics *Metrics) (*Target, error) {
	t, err := newTarget(addr)
	if err != nil {
		return nil, err
	}
	t.metrics = metrics
	return t, nil
}

// SetTargets atomically replaces the pool's target list (config reload
// phase 2, issue #951). The new slice is assigned as a whole under mu.Lock —
// the previous backing array is never mutated, so readers that copied the
// slice header under RLock stay safe. Unchanged addresses keep their
// existing *Target objects (matched by addr), preserving eject/error state;
// new addresses get fresh healthy targets.
func (p *Pool) SetTargets(newTargets []*Target) {
	p.mu.Lock()
	p.targets = newTargets
	p.mu.Unlock()
}

// targetsRef returns the current target slice header under RLock for
// readers that iterate outside pick (status, health, reaper); the returned
// slice must not be retained across a SetTargets call.
func (p *Pool) targetsRef() []*Target {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.targets
}

// FastHandler returns a fasthttp.RequestHandler that reverse-proxies to
// this pool: round-robin target pick per request through the pool's shared
// client, with passive health (consecutive-5xx ejection) applied on response.
func (p *Pool) FastHandler(consecutive5xx int) fasthttp.RequestHandler {
	conc5xx := consecutive5xx
	return p.fastHandler(conc5xx)
}

// fastHandler is the FastHandler body as a named method so the CodeQL
// request-forgery barrier can attach to it by signature (closures cannot be
// addressed in the barrier model).
func (p *Pool) fastHandler(conc5xx int) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		t := p.pick()
		if t == nil {
			ctx.Error("no healthy upstream", fasthttp.StatusBadGateway)
			return
		}

		activeGauge := t.activeGaugeCached(p.Name)
		activeGauge.Inc()
		defer activeGauge.Dec()
		originStart := time.Now()

		// Absolute-form URI assembled from the precomputed scheme://host prefix
		// into a stack buffer. A request-target over 8 KiB grows uri to a heap
		// backing array via append (correct, just not stack-resident).
		// SetRequestURIBytes copies into the pooled request's own URI buffer,
		// so no per-request string concat. stackBuf is per-invocation:
		// FastHandler runs one invocation per request, never concurrently.
		var stackBuf [8192]byte
		uri := append(stackBuf[:0], t.originPrefix...)
		uri = append(uri, ctx.Path()...)
		if q := ctx.QueryArgs(); q.Len() > 0 {
			uri = append(uri, '?')
			uri = append(uri, q.QueryString()...)
		}

		req := fasthttp.AcquireRequest()
		defer fasthttp.ReleaseRequest(req)
		resp := fasthttp.AcquireResponse()
		defer fasthttp.ReleaseResponse(resp)

		req.Header.SetMethod(string(ctx.Method()))
		req.SetRequestURIBytes(uri)
		req.Header.SetHost(t.url.Host)
		// Preserve the client's Host on the wire for preserve_host pools (same
		// UseHostHeader mechanism as doSingleFetch): the ctx Request carries
		// the client's Host, and VisitAll below copies it over the pool target.
		if p.preserveHost {
			req.UseHostHeader = true
		}
		for k, v := range ctx.Request.Header.All() {
			req.Header.AddBytesKV(k, v)
		}
		if len(ctx.PostBody()) > 0 {
			req.SetBodyRaw(ctx.PostBody())
		}

		// DoTimeout directly: *fasthttp.RequestCtx.Done() panics when the ctx
		// was created manually (not by a real fasthttp server). Bounded by
		// connect.response_header_timeout: on this proxied (never-cached) path
		// it doubles as the total fetch bound, covering headers and body.
		if err := p.client.DoTimeout(req, resp, p.clientConfig.responseHeaderTimeout); err != nil {
			p.logger.Warn("upstream error",
				"pool", p.Name,
				"target", t.addr,
				"uri", uri,
				"error", err)
			connErrReason := classifyConnError(err)
			t.metrics.incConnectionError(p.Name, t.addr, connErrReason)
			t.metrics.observeRequestDuration(p.Name, t.addr, connErrReason, time.Since(originStart).Seconds())
			if conc5xx > 0 {
				t.recordPassiveError(conc5xx, p.logger, p.Name, "connection error", connErrReason)
			}
			writeUpstreamError(ctx, connErrReason)
			return
		}

		statusCode := resp.StatusCode()
		statusStr := strconv.Itoa(statusCode)
		t.observer(p.Name, statusStr).Observe(time.Since(originStart).Seconds())

		// Passive health: eject on consecutive 5xx once successes stopped for
		// the success window; note every success (reset + window advance).
		if conc5xx > 0 {
			if statusCode >= 500 {
				t.recordPassive5xx(conc5xx, p.logger, p.Name, statusStr)
			} else {
				t.notePassiveSuccess()
			}
		}

		// Copy response headers and body to the client.
		dst := &ctx.Response.Header
		for k, v := range resp.Header.All() {
			dst.AddBytesKV(k, v)
		}
		ctx.SetStatusCode(statusCode)
		if string(ctx.Method()) != "HEAD" {
			_, _ = ctx.Write(resp.Body())
		}
	}
}

// ClientSettings exposes the pool's resolved origin client settings for
// observability and wiring tests.
type ClientSettings struct {
	DialTimeout           time.Duration
	KeepAlive             time.Duration
	MaxConcurrentFetches  int
	MaxIdleConnDuration   time.Duration
	ResponseHeaderTimeout time.Duration
}

// ResolvedClientConfig returns the connect settings this pool's shared
// fasthttp.Client was built with, after defaults. Stable.
func (p *Pool) ResolvedClientConfig() ClientSettings {
	return ClientSettings{
		DialTimeout:           p.clientConfig.dialTimeout,
		KeepAlive:             p.clientConfig.keepAlive,
		MaxConcurrentFetches:  p.clientConfig.maxConcurrentFetches,
		MaxIdleConnDuration:   p.clientConfig.maxIdleConnDuration,
		ResponseHeaderTimeout: p.clientConfig.responseHeaderTimeout,
	}
}

// FetchSem returns the pool's shared fetch-semaphore channel. Every route
// handler wired to this pool uses this same channel as its fetchSem (via
// HandlerConfig.FetchSem), so concurrent origin fetches across all routes
// are bounded by one semaphore — one queue, not two. The fasthttp.Client's
// MaxConnsPerHost is 0 (unlimited); this semaphore is the only admission
// control. Stable.
func (p *Pool) FetchSem() chan struct{} {
	return p.fetchSem
}

// FastClient returns a cache.FastClient that fetches from this pool via
// fasthttp: each Do() selects a healthy target by round-robin, rewrites the
// request URI, and sends through the pool's shared client; no healthy target
// is an error.
func (p *Pool) FastClient() *PoolFastClient {
	return &PoolFastClient{
		pool:         p,
		client:       p.client,
		streamClient: p.streamClient,
		hedgeTimeout: p.hedgeTimeout,
	}
}

// PoolFastClient implements cache.FastClient by selecting a target from
// the pool and fetching via fasthttp.Client. SSE-intent requests are routed
// to the pool's stream client, whose connections carry per-read idle read
// deadlines instead of the absolute fetch deadline (see sse.go). With
// hedge_timeout configured, idempotent requests (GET/HEAD/OPTIONS) fire a
// duplicate against the same pool after the hedge delay and the first
// response wins (see hedgedfetch.go).
type PoolFastClient struct {
	pool         *Pool
	client       *fasthttp.Client
	streamClient *fasthttp.Client
	// uriScratchPool recycles per-attempt buffers for the absolute-form origin
	// URI (precomputed scheme://host prefix + request URI). Hedged fetches run
	// doSingleFetch attempts concurrently on the same client, so each attempt
	// owns its buffer instead of sharing one mutex-guarded scratch.
	uriScratchPool sync.Pool
	hedgeTimeout   time.Duration
}

// Do performs an origin fetch via fasthttp; when hedge_timeout is configured
// and the request is hedgable (idempotent, non-SSE), the fetch is wrapped by
// doHedgedFetch (see hedgedfetch.go).
func (c *PoolFastClient) Do(ctx context.Context, req *fasthttp.Request, resp *fasthttp.Response) error {
	return c.dispatch(ctx, req, resp, time.Time{})
}

// DoDeadline performs an origin fetch bounded by an absolute deadline,
// enforced via fasthttp's kernel-level connection read/write deadlines — no
// context, no timer goroutine. The socket-level deadline is the only
// mechanism that actually reaches the transport (transport.Client.Do contexts
// without a deadline fall back to a fixed 60s DoTimeout, so ctx-based
// timeouts alone never enforce fetch_timeout here). Hedged like Do when
// configured; each attempt inherits the same absolute deadline.
//
//nolint:staticcheck // SA1012: the DoDeadline contract has no context; dispatch nil-checks before use
func (c *PoolFastClient) DoDeadline(req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error {
	return c.dispatch(nil, req, resp, deadline)
}

// dispatch routes a fetch through the hedge wrapper or straight to a single
// attempt. ctx may be nil (the DoDeadline path has no context); a non-zero
// deadline selects the kernel-level DoDeadline path, zero the ctx-aware Do.
func (c *PoolFastClient) dispatch(ctx context.Context, req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error {
	if c.hedgeTimeout <= 0 || !hedgingAllowed(req, c.streamClient) {
		return c.doSingleFetch(ctx, req, resp, deadline)
	}
	return c.doHedgedFetch(ctx, req, resp, func(aCtx context.Context, r *fasthttp.Request, dst *fasthttp.Response) error {
		return c.doSingleFetch(aCtx, r, dst, deadline)
	})
}

// doSingleFetch performs one attempt of an origin fetch: pick a target,
// rewrite the URI, fetch, record metrics + passive health. Exactly the
// pre-hedge Do/DoDeadline bodies, parameterized by the deadline mechanism
// (non-zero absolute DoDeadline path, otherwise ctx-aware Do; transport maps
// ctx.Deadline to DoDeadline and falls back to a 60s DoTimeout). attemptCtx
// is nil on the unhedged DoDeadline path; SSE stream-client routing and
// metric labels are identical on every path.
func (c *PoolFastClient) doSingleFetch(attemptCtx context.Context, req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error {
	t := c.pool.pick()
	if t == nil {
		return fmt.Errorf("no healthy upstream")
	}
	// Rewrite the request URI to the selected target, using the precomputed
	// scheme://host prefix into a per-attempt pooled buffer.
	// Header.RequestURI() returns the raw stored target verbatim — origin-form
	// (path+query) only because every production caller sets it via
	// SetRequestURIBytes(h.originURI(...)), which canonicalizes absolute-form
	// input down to path+query; no URI parse is needed here.
	// SetRequestURIBytes copies into the pooled request's own URI buffer BEFORE
	// the scratch is released, so the request never aliases it (each attempt
	// owns its pooled buffer, so no mutex).
	scratchAny := c.uriScratchPool.Get()
	var uri []byte
	if scratchAny == nil {
		uri = make([]byte, 0, len(t.originPrefix)+8192)
	} else {
		uri = (*scratchAny.(*[]byte))[:0]
	}
	uri = append(uri, t.originPrefix...)
	uri = append(uri, req.Header.RequestURI()...)
	// The dialed host is always the operator-configured pool target; only the
	// request's own path/query is appended — the same data flow as Do and
	// FastHandler, which carry the already-accepted go/request-forgery alerts.
	// lgtm[go/request-forgery] — see docs/security/threat-model.md (T06/T07)
	req.SetRequestURIBytes(uri)
	c.uriScratchPool.Put(&uri)
	// With an absolute-form request URI, fasthttp's Request.Write replaces
	// the Host header with the URI's host (the pool target) unless
	// UseHostHeader is set; preserving the request's own Host is what
	// preserve_host pools opt into. The dial target is unchanged.
	if c.pool.preserveHost {
		req.UseHostHeader = true
	}

	activeGauge := t.activeGaugeCached(c.pool.Name)
	activeGauge.Inc()
	defer activeGauge.Dec()
	originStart := time.Now()

	// SSE-intent requests go through the stream client (per-read idle read
	// deadlines) so the stream is not cut by the absolute deadline (sse.go).
	fetchClient := c.client
	if c.streamClient != nil && isSSERequest(req) {
		fetchClient = c.streamClient
	}

	attempt := func() error {
		switch {
		case !deadline.IsZero():
			return fetchClient.DoDeadline(req, resp, deadline)
		case attemptCtx != nil:
			tc := transport.NewClient(fetchClient)
			return tc.Do(attemptCtx, req, resp)
		default:
			return fetchClient.DoTimeout(req, resp, DefaultResponseHeaderTimeout)
		}
	}
	err := attempt()
	// ErrConnectionClosed is the origin's idle keep-alive reaping a pooled
	// connection; the client's own retries walk the stale idle list, so an
	// idempotent request gets one refetch on a cleared list — the same
	// forced-fresh retry the raw direct fetch gives a stale connection.
	if errors.Is(err, fasthttp.ErrConnectionClosed) && staleRetryIdempotent(req) {
		fetchClient.CloseIdleConnections()
		err = attempt()
	}
	if err != nil {
		connErrReason := classifyConnError(err)
		t.metrics.incConnectionError(c.pool.Name, t.addr, connErrReason)
		t.metrics.observeRequestDuration(c.pool.Name, t.addr, connErrReason, time.Since(originStart).Seconds())
		// Passive health on the cache path (ADR-0051): consecutive fetch
		// failures eject the target exactly like the proxy FastHandler path,
		// so the ejection signal — which the stayin_alive grace gate keys on —
		// is live for cached routes too, and picks fail fast once every target
		// is out.
		if threshold := c.pool.consecutive5xx.Load(); threshold > 0 {
			t.recordPassiveError(int(threshold), c.pool.logger, c.pool.Name, "connection error", connErrReason)
		}
		return err
	}
	statusStr := strconv.Itoa(resp.StatusCode())
	t.observer(c.pool.Name, statusStr).Observe(time.Since(originStart).Seconds())
	// Passive health: eject on consecutive 5xx once successes stopped for the
	// success window; note every success. A 304 is a success — a conditional
	// hit means the origin is alive (the revalidation fast path).
	if threshold := c.pool.consecutive5xx.Load(); threshold > 0 {
		if resp.StatusCode() >= 500 {
			t.recordPassive5xx(int(threshold), c.pool.logger, c.pool.Name, statusStr)
		} else {
			t.notePassiveSuccess()
		}
	}
	return nil
}

// staleRetryIdempotent reports whether refetching the request after a
// stale-connection close cannot change the origin's state (RFC 9110 §9.2.2).
func staleRetryIdempotent(req *fasthttp.Request) bool {
	h := &req.Header
	return h.IsGet() || h.IsHead() || h.IsPut() || h.IsDelete() || h.IsOptions() || h.IsTrace()
}

// doHedgedFetch clones the caller's request per attempt, runs both attempts
// through doSingleFetch, and copies the winner's response into the caller's
// resp. doHedgedResponse returns on the first attempt's result — the losing
// goroutine may still be in flight — so the attempts work from a
// caller-goroutine snapshot of req and never touch caller-owned objects; the
// caller's resp is only written here, after the winner is reaped. ctx may be
// nil (unhedged DoDeadline); hedging then runs bounded by the per-attempt
// deadline.
func (c *PoolFastClient) doHedgedFetch(
	ctx context.Context,
	req *fasthttp.Request,
	resp *fasthttp.Response,
	fire func(attemptCtx context.Context, r *fasthttp.Request, dst *fasthttp.Response) error,
) error {
	// Snapshot the caller's request once, on the caller's goroutine, before
	// any attempt is spawned. An attempt goroutine must never read req: the
	// loser may still be inside its closure when doHedgedResponse returns and
	// the caller's ReleaseRequest recycles req — the loser's read would race
	// the next owner's writes (the race detector caught exactly that: a read
	// in Request.CopyTo against a released-then-reacquired request). The
	// snapshot is deliberately never returned to the fasthttp pool — an
	// object a loser may still read must not be reused; garbage-collected
	// instead (hedged is the slow-origin path, pool slack is fine).
	snap := fasthttp.AcquireRequest()
	req.CopyTo(snap)

	// The winner's bytes are staged per attempt and moved to the caller's
	// resp only after doHedgedResponse returns — the single-writer,
	// single-reader handoff: the attempt goroutine owns the stage until the
	// channel send, the caller after. The loser never touches the caller's resp.
	attempt := func(attemptCtx context.Context) (*fasthttp.Response, error) {
		r := fasthttp.AcquireRequest()
		defer fasthttp.ReleaseRequest(r)
		snap.CopyTo(r)
		dst := fasthttp.AcquireResponse()
		err := fire(attemptCtx, r, dst)
		if err != nil {
			fasthttp.ReleaseResponse(dst)
			return nil, err
		}
		return dst, nil
	}
	winner, err := doHedgedResponse(ctx, c.hedgeTimeout, attempt)
	if err != nil {
		return err
	}
	if winner != nil {
		winner.CopyTo(resp)
		fasthttp.ReleaseResponse(winner)
	}
	return nil
}

// HasHealthyTarget reports whether at least one target is currently healthy
// — whether a miss could be refilled. It is the health signal the
// stayin_alive grace gate keys on (ADR-0051): while false, expired KeepGrace
// entries are withheld from the TTL reaper. Iterates the current target
// slice (targetsRef) rather than reading the anyHealthy cache so the answer
// stays correct across a SetTargets swap; per-target healthy is an atomic
// load, safe per held entry inside the reaper's shard lock.
func (p *Pool) HasHealthyTarget() bool {
	targets := p.targetsRef()
	for _, t := range targets {
		if t.healthy.Load() {
			return true
		}
	}
	return false
}

// Healthy returns the list of currently healthy target addresses.
func (p *Pool) Healthy() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []string
	for _, t := range p.targets {
		if t.healthy.Load() {
			out = append(out, t.addr)
		}
	}
	return out
}

// TargetStatus reports the health and error counts for a single upstream
// target. ConsecutiveErrors is the sum of passive and probe errors for
// backward compatibility with dashboard consumers. ProbeSuccesses is the
// current consecutive probe-success streak; LastChangeUnixNano is the most
// recent health transition (0 = none since boot).
type TargetStatus struct {
	Addr               string
	Healthy            bool
	ConsecutiveErrors  int64
	PassiveErrors      int64
	ProbeErrors        int64
	ProbeSuccesses     int64
	LastChangeUnixNano int64
}

// Targets returns the health status of all targets in the pool.
func (p *Pool) Targets() []TargetStatus {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]TargetStatus, len(p.targets))
	for i, t := range p.targets {
		pe := t.passiveErrors.Load()
		pr := t.probeErrors.Load()
		out[i] = TargetStatus{
			Addr:               t.addr,
			Healthy:            t.healthy.Load(),
			ConsecutiveErrors:  pe + pr,
			PassiveErrors:      pe,
			ProbeErrors:        pr,
			ProbeSuccesses:     t.successes.Load(),
			LastChangeUnixNano: t.lastChange.Load(),
		}
	}
	return out
}

// MarkHealthy resets a previously ejected target so it can receive traffic
// again (active health checker or manual admin); CAS so the log and flag
// always agree.
func (p *Pool) MarkHealthy(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, t := range p.targets {
		if t.addr == addr {
			t.passiveErrors.Store(0)
			t.probeErrors.Store(0)
			t.successes.Store(0)
			if t.healthy.CompareAndSwap(false, true) {
				p.recomputeAnyHealthyLocked()
				t.lastChange.Store(time.Now().UnixNano())
				p.logger.Info("target restored (manual)",
					"pool", p.Name,
					"target", t.addr)
			}
		}
	}
}

// Close drains idle upstream connections so rolling restarts don't leak
// TIME_WAIT sockets on origins.
func (p *Pool) Close(_ context.Context) error {
	p.client.CloseIdleConnections()
	return nil
}

// defaultEjectReapInterval is how often the eject_for reaper scans for
// ejects whose window elapsed. One second keeps restore latency near the
// configured bound; the scan is O(targets) atomics on pools with eject_for
// set, and the reaper goroutine is not started on pools without it.
const defaultEjectReapInterval = time.Second

// EjectReaper restores passively ejected targets once ejectFor has elapsed.
// Zero cost when eject_for is unset (Run returns immediately; engine wiring
// only starts it for pools with the knob configured). The restore is a blind
// CAS healthy=false→true: the target was ejected for consecutive 5xx, and
// eject_for is an explicit opt-in to probing it again with real traffic. A
// still-broken target re-ejects after Consecutive5xx fresh errors — the
// counter is zeroed on restore, so the threshold counts new errors only.
//
// Stable.
type EjectReaper struct {
	pool     *Pool
	interval time.Duration
}

// NewEjectReaper creates a reaper for the pool; nil when ejectFor is unset
// (no reaper, no goroutine, historical behavior).
func NewEjectReaper(pool *Pool) *EjectReaper {
	if pool.ejectFor.Load() <= 0 {
		return nil
	}
	return &EjectReaper{pool: pool, interval: defaultEjectReapInterval}
}

// Run restores ejected targets whose window has elapsed, until ctx is
// cancelled (supervised-group contract).
func (r *EjectReaper) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			r.reap()
		}
	}
}

// reap restores every target whose ejection is older than ejectFor; the
// healthy CAS makes concurrent reaper+probe+manual restores safe — exactly
// one wins and logs.
func (r *EjectReaper) reap() {
	p := r.pool
	ejectFor := time.Duration(p.ejectFor.Load())
	if ejectFor <= 0 {
		return
	}
	now := time.Now()
	targets := p.targetsRef()
	targets = append([]*Target(nil), targets...)
	for _, t := range targets {
		if t.healthy.Load() {
			continue
		}
		ejectedAt := t.ejectedAt.Load()
		if ejectedAt == 0 {
			continue
		}
		if now.Sub(time.Unix(0, ejectedAt)) < ejectFor {
			continue
		}
		t.passiveErrors.Store(0)
		t.successes.Store(0)
		if p.setTargetHealthy(t, true) {
			t.ejectedAt.Store(0)
			if t.metrics != nil {
				t.metrics.incRestore(p.Name, t.addr, "eject_for")
			}
			p.logger.Info("target restored (eject_for)",
				"pool", p.Name,
				"target", t.addr,
				"ejected_for", now.Sub(time.Unix(0, ejectedAt)).Truncate(time.Second).String())
		}
	}
}

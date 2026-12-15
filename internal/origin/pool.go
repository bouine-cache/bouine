package origin

import (
	"context"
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
	// streamClient serves requests that announced SSE intent
	// (Accept: text/event-stream): its connections use per-read idle
	// read deadlines so event streams are not cut by the absolute
	// fetch deadline (see sse.go).
	streamClient *fasthttp.Client
	Name         string
	targets      []*Target
	// clientConfig holds the resolved connect settings the shared
	// client was built with. Sits inside the pointer block — its
	// dialControl field is pointer-bearing — so the GC scan prefix
	// stays minimal (fieldalignment).
	clientConfig clientConfig
	next         atomic.Uint64

	// ejectFor bounds how long a passively ejected target stays out.
	// Zero (default) keeps the historical behavior: the target is out
	// until an active probe or manual MarkHealthy restores it. Atomic
	// (hot-config knob pool:<name>.health.passive.eject_for): the
	// reaper reads it every tick, never under the pool mutex.
	ejectFor atomic.Int64

	// hedgeTimeout, when positive, fires a duplicate request against the
	// pool after this delay for idempotent methods; the first response
	// wins (config connect.hedge_timeout). Zero disables hedging.
	hedgeTimeout time.Duration
	// consecutive5xx is the pool's passive-ejection threshold, kept on
	// the Pool so the cache-path fetch client (FastClient) can record
	// passive health exactly like the proxy FastHandler path does
	// (ADR-0051: the ejection signal must be live on cached routes so
	// grace retention can key on it). Zero disables passive health.
	// Atomic (hot-config knob pool:<name>.health.passive.consecutive_5xx):
	// read per fetch on the data plane, so it swaps without locks.
	consecutive5xx atomic.Int64
	mu             sync.RWMutex
	// anyHealthy caches "at least one target is currently healthy" so
	// HasHealthyTarget is a single atomic load instead of an RLock +
	// per-target scan (the TTL reaper's MayReap gate calls it per held
	// entry per pass under the shard write lock, issue #939).
	// Maintained by setTargetHealthy on every transition; recomputed
	// from scratch on target add (NewPool builds all-healthy).
	anyHealthy atomic.Bool
	// preserveHost keeps the request's own Host header on origin-bound
	// fetches instead of the pool target (config connect.preserve_host).
	// Read by doSingleFetch and FastHandler via the UseHostHeader flag.
	preserveHost bool
}

// Target is a single upstream endpoint.
//
// Unstable fields Addr accessor for reload merge: the addr string is
// the reuse key when a config reload swaps a pool's target list.
type Target struct {
	url     *url.URL
	metrics *Metrics
	addr    string
	// pool is the owning pool, set at NewPool; lets the Target-level
	// health transitions refresh the pool's cached anyHealthy flag
	// (issue #939) without changing their signatures for the
	// health-checker call sites.
	pool *Pool
	// originPrefix is scheme://host precomputed once at construction; the
	// fetch paths append the request URI to it without re-deriving the
	// scheme+host or allocating a concat per fetch.
	originPrefix  []byte
	passiveErrors atomic.Int64
	// lastSuccessUnix is the Unix-nanosecond timestamp of the most
	// recent fetch completed with a non-5xx response (a 304 counts — a
	// conditional hit proves the origin is alive). Written by
	// notePassiveSuccess on every successful fetch completion, read by
	// successWithin to gate 5xx passive counting (issue #839). Zero — a
	// target that has never completed a successful fetch — never gates.
	lastSuccessUnix atomic.Int64
	// lastProbeSuccessUnix is the Unix-nanosecond timestamp of the most
	// recent successful active probe, written by recordProbeSuccess. It
	// gates probe failures the way lastSuccessUnix gates passive 5xx
	// (#839, #914): a probe against a multi-endpoint target (a Kubernetes
	// Service VIP, where each probe connection lands on a random ready
	// pod) only proves that one endpoint failed. Zero — never probed —
	// never gates, so cold targets eject by streak alone.
	lastProbeSuccessUnix atomic.Int64
	probeErrors          atomic.Int64
	successes            atomic.Int64
	healthy              atomic.Bool
	// lastChange is the Unix-nanosecond timestamp of the most recent
	// health-state transition (ejection or restore). Zero means no
	// transition was recorded since boot; /v1/status renders it as an
	// empty last_change. Written only inside healthy-transition CAS
	// blocks, never on the fetch path.
	lastChange atomic.Int64
	// ejectedAtUnix is the Unix-nanosecond timestamp of the most recent
	// passive ejection; the eject_for reaper restores the target once
	// the configured window has elapsed. Zero while healthy. Written
	// by the ejection site, read by the reaper and MarkHealthy.
	ejectedAt atomic.Int64
}

// passive5xxCountWindow bounds how recent a successful (non-5xx) fetch
// completion must be for an observed 5xx response to be excused from
// the passive-ejection streak (issue #839): an origin still answering
// successes is alive, so its 5xx responses only drive ejection once
// successes have stopped for the window. Five seconds spans any
// same-host burst shape (released fill waves, draining slow-origin
// backlogs) while still ejecting a genuinely failing origin within the
// window plus threshold-many 5xx completions. A fixed engineering
// default in the family of defaultOriginMaxConnsPerHost, not an
// operator knob; promote it to health.passive config only with
// operator demand.
const passive5xxCountWindow = 5 * time.Second

// recordPassiveError increments the passive error counter and ejects the
// target via CompareAndSwap if the threshold is reached. Called from the
// connection-error path: a transport failure never coincides with a
// successful response, so no success window gates it — the origin not
// answering at all ejects by the consecutive count alone. The source
// string is included in the ejection log for operator visibility.
func (t *Target) recordPassiveError(threshold int, logger observability.Logger, poolName, source, status string) {
	cnt := t.passiveErrors.Add(1)
	if t.metrics != nil {
		t.metrics.incPassiveError(poolName, t.addr, status)
	}
	t.passiveEjectAt(cnt, threshold, logger, poolName, source)
}

// recordPassive5xx counts an origin 5xx RESPONSE toward passive ejection
// under the success-window gate (issue #839): a well-formed 5xx proves
// the target is alive, so it only drives ejection when the target has
// not completed a successful fetch within passive5xxCountWindow. An
// origin still answering successes on any path is therefore never
// ejected by a 5xx burst on another path, no matter how the completions
// interleave — consecutive-by-completion-order alone was burst-fragile
// (a released fill wave or a draining backlog could land
// threshold-many adjacent 5xx completions between two successes, and
// ejected a healthy origin; PR #837/#838). The metric counts every
// observed 5xx regardless of the gate; the gate only bounds the
// ejection streak.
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
// the ejection streak resets and the completion timestamp advances the
// success window that gates 5xx counting. A 304 counts — a conditional
// hit proves the origin is alive.
func (t *Target) notePassiveSuccess() {
	t.passiveErrors.Store(0)
	t.lastSuccessUnix.Store(time.Now().UnixNano())
}

// successWithin reports whether a fetch on this target completed with a
// non-5xx response within d of now. Zero last-success — a target that
// has never completed a successful fetch — never gates.
func (t *Target) successWithin(d time.Duration) bool {
	return within(t.lastSuccessUnix.Load(), d)
}

// probeSuccessWithin reports whether an active probe succeeded within d
// of now. Zero — never probed successfully — never gates.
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

// afterEject records the ejection side effects after the healthy flag
// has flipped to false (shared by the nil-pool legacy path and the
// pool-backed path, issue #939).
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

// recordProbeError increments the probe error counter and ejects the
// target via CompareAndSwap if the threshold is reached. Called from the
// active health checker. Counter increments are lock-free; the CAS on
// healthy ensures the log and flag always agree.
//
// window gates the streak on recent probe successes, mirroring the
// passive 5xx gate (#839): a probe failure is excused while any probe
// succeeded within window, because against a multi-endpoint target
// (Service VIP) a single failed probe only proves one endpoint is sick.
// Unlike the passive connection-error path, probe transport errors ARE
// excused — each probe is a fresh connection that kube-proxy may route
// to the sick pod. Zero window disables the gate. The metric counts
// every failure regardless; only the streak is gated.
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

// recordProbeSuccess increments the probe success counter and restores
// the target via CompareAndSwap if the healthy threshold is reached.
// Does NOT touch passiveErrors — passive and active counters are
// independent.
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

// DefaultResponseHeaderTimeout bounds the time waiting for the origin's
// response headers after the request is fully sent. Used as the fallback
// when the operator has not configured connect.response_header_timeout.
const DefaultResponseHeaderTimeout = 30 * time.Second

// DefaultMaxIdleConnDuration is how long an idle pooled origin connection
// is kept before closing. Used as the fallback when the operator has not
// configured connect.max_idle_conn_duration.
const DefaultMaxIdleConnDuration = 90 * time.Second

// defaultDialTimeout bounds the TCP dial to an origin target. Fallback
// for connect.timeout.
const defaultDialTimeout = 10 * time.Second

// defaultEjectFor is how long a passively ejected target stays out when
// the operator configured passive health (consecutive_5xx) but left
// eject_for unset. Without a default window, a transient error burst
// ejected the target for the process lifetime on pools without an active
// probe or a restore endpoint: measured in the load-test topology, 22
// clustered connection errors produced one ejection and every subsequent
// miss of the run was an instant 502 (no healthy upstream). The window is
// deliberately short — a restored-but-still-broken target re-ejects after
// the consecutive threshold, so a dead origin flaps instead of failing
// permanently.
const defaultEjectFor = 30 * time.Second

// defaultKeepAlive is the TCP keep-alive probe interval on origin
// connections. Fallback for connect.keep_alive.
const defaultKeepAlive = 30 * time.Second

// classifyConnError maps an origin connection error to a short reason
// string for the bouine_origin_connection_errors_total metric label.
// Uses string matching on the error message to avoid platform-specific
// syscall imports. Returns "timeout", "refused", "reset", or "error".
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
// uncached FastHandler path: 504 Gateway Timeout (RFC 9110 §15.6.5) when
// the upstream fetch timed out — the same "timeout" reason string the
// bouine_origin_connection_errors_total label carries, so the wire status
// and the metric agree on what a timeout is — and 502 Bad Gateway for
// every other upstream failure (refused, reset, DNS). The cached paths
// carry their own mapping (cache.writeUpstreamError).
func writeUpstreamError(ctx *fasthttp.RequestCtx, connErrReason string) {
	if connErrReason == "timeout" {
		ctx.Error("upstream timeout", fasthttp.StatusGatewayTimeout)
		return
	}
	ctx.Error("upstream error", fasthttp.StatusBadGateway)
}

// defaultOriginMaxConnsPerHost caps persistent connections per origin host
// in the fasthttp.Client pool. At 3k req/s with ~2.6ms mean origin latency,
// Little's Law requires ~8 concurrent connections; 128 gives ~16x headroom
// for traffic growth while bounding FD usage.
const defaultOriginMaxConnsPerHost = 128

// clientConfig holds the resolved (defaults applied) origin client
// settings. Produced once at pool construction and shared by every
// handler/client built from the pool. dialControl leads the struct so
// the pointer fields stay contiguous for the GC scan prefix
// (fieldalignment).
type clientConfig struct {
	// dialControl, when non-nil, is installed as net.Dialer.Control on
	// both pool clients' outbound dials (outbound TCP Fast Open; wired
	// by the engine because internal/origin must not import
	// internal/platform). nil keeps plain dials.
	dialControl           func(network, addr string, c syscall.RawConn) error
	dialTimeout           time.Duration
	keepAlive             time.Duration
	maxConnsPerHost       int
	maxIdleConnDuration   time.Duration
	responseHeaderTimeout time.Duration
}

// PoolConfig configures a Pool at construction time.
type PoolConfig struct {
	Logger observability.Logger
	// Metrics holds Prometheus collectors for origin health events.
	// Nil is safe — all counter methods are no-ops on a nil Metrics.
	Metrics *Metrics
	// DialControl, when non-nil, is installed as net.Dialer.Control on
	// every origin-bound dial of both pool clients (shared and SSE).
	// The engine wires outbound TCP Fast Open here (connect.tcp_fast_open);
	// declared in this package — the consumer — because internal/origin
	// must not import internal/platform (depguard layer matrix). Sits
	// before the string/slice fields — a pure pointer — so the GC scan
	// prefix stays minimal (fieldalignment).
	DialControl func(network, addr string, c syscall.RawConn) error
	Name        string
	Targets     []string
	// Passive health: eject after this many consecutive 5xx.
	// Zero disables passive health.
	Consecutive5xx int
	// EjectFor bounds how long a passively ejected target stays out
	// before being restored. Zero (default) applies the built-in
	// default (30s) when passive health is configured
	// (Consecutive5xx > 0): without a default window, a transient error
	// burst ejected the only origin target permanently on pools without
	// an active probe or a restore endpoint, converting one bad moment
	// into a full miss outage until restart. Pools without passive
	// health never eject, so zero stays zero for them. To disable
	// automatic restore on a passive pool, set a very long window —
	// there is no eject-forever sentinel anymore.
	EjectFor time.Duration
	// HedgeTimeout fires a duplicate request against the pool after
	// this delay for idempotent methods (GET/HEAD/OPTIONS); the first
	// response wins. Zero disables hedging.
	HedgeTimeout time.Duration
	// PreserveHost keeps the request's own Host header on the
	// origin-bound request instead of replacing it with the pool
	// target. The dial target is always the configured pool target —
	// only the wire-level Host header changes. Origins that derive
	// behaviour (market, locale, virtual-host routing) from the
	// request Host need this; host-blind origins keep it off. Zero
	// (default) preserves the historical behaviour: the origin sees
	// the pool target as its Host, and request.forwarded:
	// forwarded.host is the way to tell it which public hostname was
	// requested.
	PreserveHost bool
	// DialTimeout bounds the TCP dial. Zero applies a 10s default.
	DialTimeout time.Duration
	// KeepAlive is the TCP keep-alive probe interval. Zero applies a
	// 30s default.
	KeepAlive time.Duration
	// MaxConnsPerHost caps concurrent connections per origin host.
	// Zero applies a 64 default.
	MaxConnsPerHost int
	// MaxIdleConnDuration is how long idle pooled connections are kept.
	// Zero applies a 90s default.
	MaxIdleConnDuration time.Duration
	// ResponseHeaderTimeout bounds the wait for origin response headers.
	// Zero applies a 30s default. Also serves as the default origin wait
	// inherited by every route on the pool that does not set its own
	// fetch timeout (see cmd/bouine/cmd.resolveRouteFetchTimeout); the
	// client no longer carries a client-level read cap, so per-request
	// deadlines are the only bound.
	ResponseHeaderTimeout time.Duration
}

// resolveDefault returns def when v is zero, v otherwise. Zero
// configuration always yields the built-in default so existing configs
// keep today's behaviour.
func resolveDefault(v, def time.Duration) time.Duration {
	if v == 0 {
		return def
	}
	return v
}

// resolveDefaultInt returns def when v is not positive, v otherwise.
// Zero configuration always yields the built-in default so existing
// configs keep today's behaviour; negatives are rejected by the loader
// but clamped here too so a raw PoolConfig can't disable the cap.
func resolveDefaultInt(v, def int) int {
	if v <= 0 {
		return def
	}
	return v
}

// newOriginClient builds the shared fasthttp.Client for a pool from the
// resolved connect settings. One client per pool means MaxConnsPerHost
// is enforced per pool, not per route handler.
//
// Header-name normalizing must stay ENABLED: the cache layer reads
// origin responses with canonical Peek keys (ETag, Cache-Control, ...)
// and origins commonly emit lowercase names (Node.js does); with
// DisableHeaderNamesNormalizing fasthttp Peek misses them and the
// cache misclassifies freshness and conditional revalidation
// (http-tests/cache-tests drops to 283/365).
//
// ReadTimeout stays 0 (unlimited): fasthttp composes the effective
// read deadline as min(per-request deadline, client.ReadTimeout), so a
// non-zero client-level value silently caps every route's fetch
// timeout at the pool-wide response_header_timeout. The per-request
// deadlines (cache.Handler.fetchTimeout via DoDeadline / ctx) are the
// sole, authoritative origin-wait bound; the builder resolves each
// route's unset fetch_timeout to the pool's response_header_timeout so
// the historical default still applies. The FastHandler passthrough
// path passes its own DoTimeout explicitly.
func newOriginClient(cc clientConfig) *fasthttp.Client {
	dialer := &net.Dialer{Timeout: cc.dialTimeout, KeepAlive: cc.keepAlive, Control: cc.dialControl}
	return &fasthttp.Client{
		MaxConnsPerHost:     cc.maxConnsPerHost,
		MaxIdleConnDuration: cc.maxIdleConnDuration,
		ReadTimeout:         0,
		WriteTimeout:        5 * time.Minute,
		// fasthttp's default read buffer is 4 KiB, capping the
		// parseable response-header block at that size. Origins
		// emitting a single large header — pages-origin's /compare/
		// Cache-Tag carries one product UUID per variant, ~4-5 KB —
		// exceed it, and every fetch fails with ErrSmallBuffer: the
		// idempotent retries replay the same deterministic parse error
		// and the request surfaces as a 502. The inbound data-plane
		// and admin servers already use 64 KiB (server/listener.go);
		// the origin client must not be the smaller pipe.
		ReadBufferSize: 64 << 10,
		// The write buffer carries one full serialized origin request per
		// flush. GET/HEAD misses serialize to well under 4 KiB, but a
		// request with a large Cookie header or a POST body prefix can
		// exceed it, forcing a mid-request flush (extra write syscall and
		// a latency bubble on the origin connection). 16 KiB covers the
		// realistic header block head/U+200Bthroom without inflating
		// per-conn memory on idle pools.
		WriteBufferSize: 16 << 10,
		Dial: func(addr string) (net.Conn, error) {
			conn, err := dialer.Dial("tcp", addr)
			if err != nil {
				return nil, err
			}
			// Origin fetches are latency-bound per request: disable
			// Nagle so the (now single, buffered) request write goes
			// out immediately instead of waiting for an ACK.
			if tc, ok := conn.(*net.TCPConn); ok {
				_ = tc.SetNoDelay(true)
			}
			return conn, nil
		},
	}
}

// NewPool constructs a pool from config. Returns an error if no
// targets are provided.
func NewPool(cfg PoolConfig) (*Pool, error) {
	cfg.Logger = observability.ResolveLogger(cfg.Logger)
	if len(cfg.Targets) == 0 {
		return nil, fmt.Errorf("origin: pool %q has no targets", cfg.Name)
	}

	p := &Pool{
		Name:         cfg.Name,
		logger:       cfg.Logger,
		hedgeTimeout: cfg.HedgeTimeout,
		preserveHost: cfg.PreserveHost,
		clientConfig: clientConfig{
			dialTimeout:           resolveDefault(cfg.DialTimeout, defaultDialTimeout),
			keepAlive:             resolveDefault(cfg.KeepAlive, defaultKeepAlive),
			maxConnsPerHost:       resolveDefaultInt(cfg.MaxConnsPerHost, defaultOriginMaxConnsPerHost),
			maxIdleConnDuration:   resolveDefault(cfg.MaxIdleConnDuration, DefaultMaxIdleConnDuration),
			responseHeaderTimeout: resolveDefault(cfg.ResponseHeaderTimeout, DefaultResponseHeaderTimeout),
			dialControl:           cfg.DialControl,
		},
	}
	// Atomically-typed hot knobs cannot be set in the struct literal;
	// Store them immediately after construction (before the pool is
	// shared with any goroutine). The eject_for zero value resolves to
	// the built-in default when passive health is configured, so a
	// transient error burst cannot eject the origin permanently on
	// pools that never set the knob.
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

// setTargetHealthy flips t.healthy to healthy (the CAS makes
// concurrent transition sites agree on the log/flag pair, as before)
// and recomputes the pool-level anyHealthy cache under p.mu so the
// recompute never races another recompute (issue #939).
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
// (the hot-config knob pool:<name>.health.passive.consecutive_5xx).
// Zero disables passive ejection. Atomic: the cache-path fetch reads
// take effect on the very next request, no locks, no rebuild.
//
// Unstable: part of the hot-config knob surface (#815).
func (p *Pool) SetConsecutive5xx(n int) { p.consecutive5xx.Store(int64(n)) }

// Consecutive5xx returns the live passive-ejection threshold
// (the hot-config knob read path).
func (p *Pool) Consecutive5xx() int { return int(p.consecutive5xx.Load()) }

// SetEjectFor swaps the passive-ejection restore window at runtime
// (the hot-config knob pool:<name>.health.passive.eject_for). The
// EjectReaper reads it every tick, so a shorter window restores
// ejected targets sooner and zero pauses restores entirely. Note the
// reaper only runs for pools whose boot config set eject_for: setting
// this on a reaper-less pool has no effect until the next restart
// (the knob layer rejects such sets with a precise error).
//
// Unstable: part of the hot-config knob surface (#815).
func (p *Pool) SetEjectFor(d time.Duration) { p.ejectFor.Store(int64(d)) }

// EjectFor returns the live passive-ejection restore window
// (the hot-config knob read path).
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

// pick selects the next healthy target via atomic round-robin.
// Returns nil only when the pool has no targets at all. When every
// target is ejected it falls back to plain round-robin over all of
// them: ejection is a hint, not a fact — against a Service VIP the
// sick pods are already out of Endpoints, so sending traffic to the
// ejected target is strictly better than an instant 502, and a truly
// dead origin still fails the fetch and records passive errors.
//
// The RLock is held across the element read, not just len(p.targets):
// SetTargets swaps the slice header under mu.Lock during config reload
// (issue #951), and reading p.targets[idx] unlocked would race that
// swap. The whole scan stays under one RLock so the slice the loop
// indexes is the same one len was taken from.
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

// TargetAddrs returns the current target addresses in order (the
// reuse keys for a SetTargets merge).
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

// NewTargetForReload builds a fresh healthy target for a config-reload
// pool target swap (issue #951): the engine merges by addr, reusing
// existing *Target objects for unchanged addresses so eject/error
// state survives the swap.
func NewTargetForReload(addr string, metrics *Metrics) (*Target, error) {
	t, err := newTarget(addr)
	if err != nil {
		return nil, err
	}
	t.metrics = metrics
	return t, nil
}

// SetTargets atomically replaces the pool's target list (config reload
// phase 2, issue #951). The new slice is assigned as a whole under
// mu.Lock — the previous backing array is never mutated, so readers
// that copied the slice header under RLock (HasHealthyTarget, the
// eject reaper) stay safe. Unchanged addresses keep their existing
// *Target objects (matched by addr), preserving per-target ejected
// and error state; new addresses get fresh, healthy targets.
// Callers pass metrics on every new Target (see NewPool).
func (p *Pool) SetTargets(newTargets []*Target) {
	p.mu.Lock()
	p.targets = newTargets
	p.mu.Unlock()
}

// targetsRef returns the current target slice header under RLock for
// readers that iterate outside pick (status, health, reaper): the
// returned slice must not be retained across a SetTargets call.
func (p *Pool) targetsRef() []*Target {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.targets
}

// FastHandler returns a fasthttp.RequestHandler that reverse-proxies
// to this pool. The handler picks a target per request via round-robin
// and forwards through the pool's shared fasthttp.Client. Passive
// health checking (consecutive-5xx ejection) is applied on response.
func (p *Pool) FastHandler(consecutive5xx int) fasthttp.RequestHandler {
	conc5xx := consecutive5xx
	return p.fastHandler(conc5xx)
}

// fastHandler is the FastHandler body as a named method so the CodeQL
// request-forgery barrier can attach to it by signature (closures cannot
// be addressed in the barrier model).
func (p *Pool) fastHandler(conc5xx int) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		t := p.pick()
		if t == nil {
			ctx.Error("no healthy upstream", fasthttp.StatusBadGateway)
			return
		}

		t.metrics.incActiveConnection(p.Name, t.addr)
		defer t.metrics.decActiveConnection(p.Name, t.addr)
		originStart := time.Now()

		// Absolute-form URI assembled from the precomputed scheme://host
		// prefix into a stack buffer. A request-target over 8 KiB grows
		// uri to a heap backing array via append (correct, just not
		// stack-resident; the fast path caps URIs at 8 KiB, the slow
		// fall-through can exceed it). SetRequestURIBytes copies into the
		// pooled request's own URI buffer, so no per-request string
		// concat. stackBuf is per-handler-invocation: FastHandler runs one
		// invocation per request, never concurrently on itself.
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
		// Preserve the client's Host on the wire for preserve_host
		// pools (same UseHostHeader mechanism as doSingleFetch): the
		// ctx Request carries the client's Host, and VisitAll below
		// copies it over the pool target set above.
		if p.preserveHost {
			req.UseHostHeader = true
		}
		for k, v := range ctx.Request.Header.All() {
			req.Header.AddBytesKV(k, v)
		}
		if len(ctx.PostBody()) > 0 {
			req.SetBodyRaw(ctx.PostBody())
		}

		// Use DoTimeout directly because *fasthttp.RequestCtx.Done()
		// panics when the ctx was created manually (not by a real
		// fasthttp server). Bound by connect.response_header_timeout:
		// on this proxied (never-cached) path it doubles as the total
		// fetch bound, covering headers and body.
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
		t.metrics.observeRequestDuration(p.Name, t.addr, statusStr, time.Since(originStart).Seconds())

		// Passive health: eject on consecutive 5xx once successes have
		// stopped for the success window, note every success (reset +
		// window advance).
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

// ClientSettings exposes the pool's resolved origin client settings
// (defaults applied) for observability and wiring tests.
type ClientSettings struct {
	DialTimeout           time.Duration
	KeepAlive             time.Duration
	MaxConnsPerHost       int
	MaxIdleConnDuration   time.Duration
	ResponseHeaderTimeout time.Duration
}

// ResolvedClientConfig returns the connect settings this pool's shared
// fasthttp.Client was built with, after zero-value defaults were
// applied. Stable.
func (p *Pool) ResolvedClientConfig() ClientSettings {
	return ClientSettings{
		DialTimeout:           p.clientConfig.dialTimeout,
		KeepAlive:             p.clientConfig.keepAlive,
		MaxConnsPerHost:       p.clientConfig.maxConnsPerHost,
		MaxIdleConnDuration:   p.clientConfig.maxIdleConnDuration,
		ResponseHeaderTimeout: p.clientConfig.responseHeaderTimeout,
	}
}

// FastClient returns a cache.FastClient that fetches from this pool
// using fasthttp instead of httputil.ReverseProxy. Each Do() call
// selects a healthy target via round-robin, rewrites the request URI,
// and sends via the pool's shared fasthttp.Client. When no healthy
// target is available, returns an error.
func (p *Pool) FastClient() *PoolFastClient {
	return &PoolFastClient{
		pool:         p,
		client:       p.client,
		streamClient: p.streamClient,
		hedgeTimeout: p.hedgeTimeout,
	}
}

// PoolFastClient implements cache.FastClient by selecting a target
// from the pool and fetching via fasthttp.Client. Requests that
// announced SSE intent are routed to the pool's stream client, whose
// connections carry per-read idle read deadlines instead of the
// absolute fetch deadline (see sse.go). When hedge_timeout is
// configured on the pool, idempotent requests (GET/HEAD/OPTIONS) fire
// a duplicate against the same pool after the hedge delay and the
// first response wins (see hedgedfetch.go).
type PoolFastClient struct {
	pool         *Pool
	client       *fasthttp.Client
	streamClient *fasthttp.Client
	// uriScratchPool recycles per-attempt buffers for the absolute-form
	// origin URI (precomputed scheme://host prefix + request URI).
	// Hedged fetches run doSingleFetch attempts concurrently on the same
	// client, so each attempt owns its buffer from this pool instead of
	// sharing one mutex-guarded scratch.
	uriScratchPool sync.Pool
	hedgeTimeout   time.Duration
}

// Do performs an origin fetch via fasthttp. When the pool configures
// hedge_timeout and the request is hedgable (idempotent, non-SSE), the
// fetch is wrapped by doHedgedFetch: a duplicate fires after the hedge
// delay and the first response wins. See hedgedfetch.go.
func (c *PoolFastClient) Do(ctx context.Context, req *fasthttp.Request, resp *fasthttp.Response) error {
	return c.dispatch(ctx, req, resp, time.Time{})
}

// DoDeadline performs an origin fetch bounded by an absolute deadline,
// enforced via fasthttp's kernel-level connection read/write deadlines.
// It maps directly to fasthttp.Client.DoDeadline: no context, no timer
// goroutine, no timer allocation. The deadline aborts a hung origin at
// the socket level — the only mechanism that actually reaches the
// transport (transport.Client.Do contexts without a deadline fall
// back to a fixed 60s DoTimeout, so ctx-based timeouts alone never
// enforce fetch_timeout here). Hedged like Do when the pool configures
// hedge_timeout and the request is hedgable; each attempt inherits the
// same absolute deadline.
//
//nolint:staticcheck // SA1012: the DoDeadline contract has no context; dispatch nil-checks before use
func (c *PoolFastClient) DoDeadline(req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error {
	return c.dispatch(nil, req, resp, deadline)
}

// dispatch routes a fetch through the hedge wrapper or straight to a
// single attempt. ctx may be nil (the DoDeadline path has no context);
// the deadline selects the mechanism: non-zero uses the kernel-level
// DoDeadline path, zero uses the ctx-aware Do path.
func (c *PoolFastClient) dispatch(ctx context.Context, req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error {
	if c.hedgeTimeout <= 0 || !hedgingAllowed(req, c.streamClient) {
		return c.doSingleFetch(ctx, req, resp, deadline)
	}
	return c.doHedgedFetch(ctx, req, resp, func(aCtx context.Context, r *fasthttp.Request, dst *fasthttp.Response) error {
		return c.doSingleFetch(aCtx, r, dst, deadline)
	})
}

// doSingleFetch performs one attempt of an origin fetch: pick a target,
// rewrite the URI, fetch, and record metrics + passive health. Exactly
// the pre-hedge Do/DoDeadline bodies, parameterized by the deadline
// mechanism: when deadline is non-zero the absolute DoDeadline path is
// used, otherwise the ctx-aware Do path (transport.Client maps
// ctx.Deadline to DoDeadline and falls back to a 60s DoTimeout).
// attemptCtx is nil on the unhedged DoDeadline path (no context
// exists); the SSE stream-client routing and metric labels are
// identical on every path.
func (c *PoolFastClient) doSingleFetch(attemptCtx context.Context, req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error {
	t := c.pool.pick()
	if t == nil {
		return fmt.Errorf("no healthy upstream")
	}
	// Rewrite the request URI to the selected target, using the
	// precomputed scheme://host prefix into a per-attempt pooled buffer.
	// Header.RequestURI() returns the raw stored target verbatim; it is
	// origin-form (path+query) only because every production caller sets
	// it via SetRequestURIBytes(h.originURI(...)) — the originURI choke
	// point canonicalizes absolute-form input down to path+query. No URI
	// parse is needed here. SetRequestURIBytes copies into the pooled
	// request's own URI buffer BEFORE the scratch is released, so the
	// request never aliases it (hedged attempts run doSingleFetch
	// concurrently on the same client; the pool gives each attempt its
	// own buffer, so no mutex is needed).
	scratchAny := c.uriScratchPool.Get()
	var uri []byte
	if scratchAny == nil {
		uri = make([]byte, 0, len(t.originPrefix)+8192)
	} else {
		uri = (*scratchAny.(*[]byte))[:0]
	}
	uri = append(uri, t.originPrefix...)
	uri = append(uri, req.Header.RequestURI()...)
	// The dialed host is always the operator-configured pool target;
	// only the request's own path/query is appended — the same data
	// flow as Do and FastHandler, which carry the already-accepted
	// go/request-forgery alerts. Suppressing here keeps this
	// duplicated sink from adding a third alert.
	// lgtm[go/request-forgery] — see docs/security/threat-model.md (T06/T07)
	req.SetRequestURIBytes(uri)
	c.uriScratchPool.Put(&uri)
	// With an absolute-form request URI, fasthttp's Request.Write
	// replaces the Host header with the URI's host (the pool target)
	// unless UseHostHeader is set. Preserving the request's own Host
	// (already set by the cache handler to the client's Host) is what
	// preserve_host pools opt into; the dial target is unchanged.
	if c.pool.preserveHost {
		req.UseHostHeader = true
	}

	t.metrics.incActiveConnection(c.pool.Name, t.addr)
	defer t.metrics.decActiveConnection(c.pool.Name, t.addr)
	originStart := time.Now()

	// SSE-intent requests go through the stream client (per-read idle
	// read deadlines) so the event stream is not cut by the absolute
	// deadline fasthttp arms before the response headers (sse.go).
	fetchClient := c.client
	if c.streamClient != nil && isSSERequest(req) {
		fetchClient = c.streamClient
	}

	var err error
	switch {
	case !deadline.IsZero():
		err = fetchClient.DoDeadline(req, resp, deadline)
	case attemptCtx != nil:
		tc := transport.NewClient(fetchClient)
		err = tc.Do(attemptCtx, req, resp)
	default:
		err = fetchClient.DoTimeout(req, resp, DefaultResponseHeaderTimeout)
	}
	if err != nil {
		connErrReason := classifyConnError(err)
		t.metrics.incConnectionError(c.pool.Name, t.addr, connErrReason)
		t.metrics.observeRequestDuration(c.pool.Name, t.addr, connErrReason, time.Since(originStart).Seconds())
		// Passive health on the cache path (ADR-0051): consecutive
		// fetch failures eject the target exactly like the proxy
		// FastHandler path, so the ejection signal — which the
		// stayin_alive grace gate keys on — is live for cached
		// routes too, and picks fail fast once every target is out.
		if threshold := c.pool.consecutive5xx.Load(); threshold > 0 {
			t.recordPassiveError(int(threshold), c.pool.logger, c.pool.Name, "connection error", connErrReason)
		}
		return err
	}
	statusStr := strconv.Itoa(resp.StatusCode())
	t.metrics.observeRequestDuration(c.pool.Name, t.addr, statusStr, time.Since(originStart).Seconds())
	// Passive health: eject on consecutive 5xx once successes have
	// stopped for the success window, note every success (reset +
	// window advance). A 304 is a success here — a conditional hit
	// means the origin is alive (it is the revalidation fast path).
	if threshold := c.pool.consecutive5xx.Load(); threshold > 0 {
		if resp.StatusCode() >= 500 {
			t.recordPassive5xx(int(threshold), c.pool.logger, c.pool.Name, statusStr)
		} else {
			t.notePassiveSuccess()
		}
	}
	return nil
}

// doHedgedFetch clones the caller's request per attempt, runs both
// attempts through doSingleFetch, and copies the winner's response into
// the caller's resp. doHedgedResponse returns on the first attempt's
// result — the losing attempt's goroutine may still be in flight (its
// result is buffered, its transport reaped by the cancel or the kernel
// deadline), so the attempts work from a caller-goroutine snapshot of
// req (below) and never touch caller-owned objects; the caller's resp
// is only ever written here, after the winner is reaped. ctx may be nil
// (the unhedged DoDeadline path passes nil — there is no context);
// hedging then runs without cancellation, bounded by the per-attempt
// deadline.
func (c *PoolFastClient) doHedgedFetch(
	ctx context.Context,
	req *fasthttp.Request,
	resp *fasthttp.Response,
	fire func(attemptCtx context.Context, r *fasthttp.Request, dst *fasthttp.Response) error,
) error {
	// Snapshot the caller's request once, on the caller's goroutine,
	// before any attempt is spawned. An attempt goroutine must never
	// read req: the loser may still be inside its closure when
	// doHedgedResponse returns and the caller regains req, and the
	// caller's fasthttp.ReleaseRequest recycles it into the fasthttp
	// pool — the loser's template read would race the next owner's
	// writes (the race detector caught exactly that on the ubuntu CI
	// runner: a read in Request.CopyTo from the attempt closure against
	// a released-then-reacquired request). The snapshot is deliberately
	// never returned to the fasthttp pool: an object a loser goroutine
	// may still read must not be reused — unreleased, it is
	// garbage-collected instead. The hedged path is the slow-origin
	// path, not the zero-alloc hit path, so the pool slack is fine.
	snap := fasthttp.AcquireRequest()
	req.CopyTo(snap)

	// The winner's bytes are staged per attempt and moved to the
	// caller's resp only after doHedgedResponse returns. The staged
	// copy is the single-writer, single-reader handoff: the attempt
	// goroutine owns it until the channel send, the caller owns it
	// after. The loser never touches the caller's resp.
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

// HasHealthyTarget reports whether at least one target is currently
// healthy — i.e. whether a miss could be refilled from this pool. It is
// the health signal the stayin_alive grace gate keys on (ADR-0051):
// while false, expired KeepGrace entries are withheld from the TTL
// reaper. Iterates the current target slice (targetsRef) rather than
// reading the anyHealthy cache so the answer stays correct across a
// SetTargets swap; the per-target healthy flag is an atomic load, so it
// is safe to call per held entry from inside the reaper's shard lock.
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

// TargetStatus reports the health and error counts for a single
// upstream target. ConsecutiveErrors is the sum of passive and probe
// errors for backward compatibility with dashboard consumers.
// ProbeSuccesses is the current consecutive probe-success streak;
// LastChangeUnixNano is the most recent health transition (0 = none
// since boot).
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

// MarkHealthy resets a previously ejected target so it can receive
// traffic again. Called by the active health checker or manual admin
// intervention. Uses CompareAndSwap so the log and the flag always
// agree.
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

// Close drains idle upstream connections. Satisfies the lifecycle
// contract so that rolling restarts don't leak TIME_WAIT sockets on
// origins.
func (p *Pool) Close(_ context.Context) error {
	p.client.CloseIdleConnections()
	return nil
}

// defaultEjectReapInterval is how often the eject_for reaper scans for
// ejected targets whose window elapsed. One second keeps restore latency
// near the operator-configured bound without meaningful CPU cost (the
// scan is O(targets) atomics on pools with eject_for set; zero-cost for
// pools without it — the reaper goroutine is not started).
const defaultEjectReapInterval = time.Second

// EjectReaper restores passively ejected targets once ejectFor has
// elapsed. Zero cost when eject_for is unset (Run returns immediately);
// engine wiring only starts it for pools with the knob configured.
//
// The restore is a blind CAS healthy=false→true: the target was ejected
// for consecutive 5xx, and the operator's eject_for window is an
// explicit opt-in to probing it again with real traffic. A target that
// is still broken re-ejects after Consecutive5xx fresh errors — the
// threshold counts new errors only (the counter is zeroed on restore).
//
// Stable.
type EjectReaper struct {
	pool     *Pool
	interval time.Duration
}

// NewEjectReaper creates a reaper for the pool. Returns nil when
// ejectFor is unset: no reaper, no goroutine, historical behavior.
func NewEjectReaper(pool *Pool) *EjectReaper {
	if pool.ejectFor.Load() <= 0 {
		return nil
	}
	return &EjectReaper{pool: pool, interval: defaultEjectReapInterval}
}

// Run restores ejected targets whose eject_for window has elapsed.
// Runs until ctx is cancelled (supervised-group contract).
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

// reap restores every target whose ejection is older than ejectFor.
// The healthy CAS makes concurrent reaper+probe+manual restores safe:
// exactly one wins and logs.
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

package config

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/bouine-cache/bouine/pkg/api"
)

// maxFetchTimeout is the upper bound for fetch_timeout. It must stay strictly
// below internal/server.safetyNetWriteTimeout so the write deadline never
// fires during an origin fetch. Duplicated across packages because the
// layering rules prevent a shared import — change one, change the other.
const maxFetchTimeout = 5 * time.Minute

// maxFetchWaitTimeout is the upper bound for fetch_wait_timeout (issue #562):
// the wait bound absorbs sub-second fetch-queue bursts, not sustained
// overload — no finite wait drains an arrival rate above the semaphore's
// drain rate, so a longer bound only parks goroutines (and their connections)
// longer before shedding. 1s binds the fetch-queue shed before the cruder
// connection-limit shed and matches the Retry-After: 1 sent to shed clients.
const maxFetchWaitTimeout = 1 * time.Second

// defaultAdminIdleTimeout mirrors admin.DefaultAdminIdleTimeout (300s);
// duplicated because config is a leaf — change one, change the other.
const defaultAdminIdleTimeout = 300 * time.Second

// MaxPeerFetchConcurrency mirrors cluster.MaxPeerFetchConcurrency (128);
// duplicated because config is a leaf — change one, change the other.
const MaxPeerFetchConcurrency = 128

// maxReadTimeout is the upper bound for listen.read_timeout: strictly below
// internal/server.safetyNetWriteTimeout so the safety net, not the read
// deadline, bounds a request's total lifetime. Duplicated because config is
// a leaf — change one, change the other.
const maxReadTimeout = 5 * time.Minute

// Validation caps for experimental.near_cache (ADR-0088). Duplicated
// from internal/cache (nearDefaultMaxBytes, nearMaxTTLDefault) because
// config is a leaf; the cache-layer defaults apply the same values at
// runtime when the config leaves them at zero.
const (
	// maxNearCacheBytes caps the per-node near store: 256 MiB is a
	// deliberate multiple of the 32 MiB default — enough to serve a
	// large near working set, small enough that a typo cannot double a
	// node's heap.
	maxNearCacheBytes = 256 << 20
	// maxNearCacheTTL caps the staleness bound of a near copy: 5
	// minutes of possibly-unpropagated staleness is the most an
	// operator may ask the rest of the fleet to accept from an
	// experimental feature.
	maxNearCacheTTL = 5 * time.Minute
)

// Defaults returns a Config populated with safe defaults; the "admin:
// :9000" listener is enabled so the daemon is operable even with an empty
// config file.
func Defaults() Config {
	return Config{
		Listen: Listen{
			Admin: ":9000",
		},
		TLS: TLS{
			MinVersion: TLSVersion1_2,
		},
		Cluster: Cluster{
			Mode:     ClusterModeStrong,
			HopLimit: 2,
		},
		Admin: AdminConfig{
			DrainDuration: 10 * time.Second,
		},
	}
}

// defaultHotMaxBytesRatio is the fraction of GOMEMLIMIT deriving the hot
// store budget when hot_max_bytes is unset; 75% leaves headroom for RSS
// overhead and non-aggressive GC near GOMEMLIMIT (issue #161).
const defaultHotMaxBytesRatio = 75

// defaultWarmMaxEntriesRatio is the fraction of GOMEMLIMIT deriving the
// warm index entry cap when warm_max_entries is unset; 15% leaves headroom
// for the hot store (75%), runtime overhead, and GC fragmentation (at 14 GiB
// GOMEMLIMIT, 15% = ~16 M entries, ~2 GiB heap).
const defaultWarmMaxEntriesRatio = 15

// defaultStreamingBufferRatio is the fraction of GOMEMLIMIT deriving the
// streaming tee buffer cap when max_streaming_buffer_bytes is unset: 7%
// (53 MiB at 768 MiB GOMEMLIMIT) bounds peak tee allocations — bytes.Buffer
// doubles — below the OOMKill threshold with margin for the in-loop cap to
// act before all 32 fetchSem slots fill; ~1 GiB at 14 GiB, generous enough
// that the cap rarely triggers in normal traffic.
const defaultStreamingBufferRatio = 7

// Load reads a YAML file from path, applies Defaults, and validates; strict
// mode rejects unknown fields so typos surface immediately.
func Load(path string) (*Config, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve %q: %w", path, err)
	}

	raw, err := os.ReadFile(abs) //nolint:gosec // configured path, see threat-model T15
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", abs, err)
	}
	return Parse(raw)
}

// Parse decodes YAML bytes into a Config, applying Defaults underneath and
// rejecting unknown keys; empty input is valid and equals Defaults(). Env
// interpolation runs before decoding: ${VAR} and ${VAR:-default} substitute
// from the process environment, applied only to env-var-shaped names (a
// letter or underscore, then letters/digits/underscores) so braced
// capture-group references like ${1} survive untouched; literal dollars
// escape as $$.
func Parse(b []byte) (*Config, error) {
	expanded := expandEnvVars(b)
	cfg := Defaults()
	if len(strings.TrimSpace(string(expanded))) > 0 {
		dec := yaml.NewDecoder(strings.NewReader(string(expanded)))
		dec.KnownFields(true)
		if err := dec.Decode(&cfg); err != nil {
			return nil, fmt.Errorf("yaml decode: %w", err)
		}
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// Derive hot_max_bytes from GOMEMLIMIT when unset so the budget adapts to
	// the deployment's memory limit (issue #161); runs for empty configs too.
	cfg.Storage.ResolveHotMaxBytes(os.Getenv("GOMEMLIMIT"))
	cfg.Storage.ResolveWarmMaxEntries(os.Getenv("GOMEMLIMIT"))
	// Derive max_streaming_buffer_bytes from GOMEMLIMIT when unset (PR #524
	// OOMKill fix); per-route like the other cache fields.
	for i := range cfg.Routes {
		cfg.Routes[i].Cache.ResolveMaxStreamingBufferBytes(os.Getenv("GOMEMLIMIT"))
	}
	return &cfg, nil
}

// Validate runs cross-field checks, reporting every invalid field at once
// (each a *FieldError; multiples joined with errors.Join). Called by
// Load/Parse and useful from tests.
//
//nolint:gocyclo // 22: validation is a flat checklist of independent fields
func (c *Config) Validate() error {
	ec := &errCollector{}

	// At least one listener must be enabled; Admin alone is OK when no TLS is
	// configured.
	if c.Listen.HTTP == "" && c.Listen.HTTPS == "" &&
		c.Listen.Admin == "" {
		ec.addf("listen", "at least one listener must be configured")
	}

	// Upstream pool names must be unique.
	seen := make(map[string]struct{}, len(c.UpstreamPools))
	for i := range c.UpstreamPools {
		p := &c.UpstreamPools[i]
		path := fmt.Sprintf("upstream_pools[%d]", i)
		if p.Name == "" {
			ec.addf(path+".name", "must be non-empty")
		} else if _, dup := seen[p.Name]; dup {
			ec.addf(path+".name", "is a duplicate (pool %q is declared twice)", p.Name)
		} else {
			seen[p.Name] = struct{}{}
		}
		if len(p.Targets) == 0 {
			ec.addf(path+".targets", "must list at least one target (pool %q)", p.Name)
		}
		validatePoolDurations(ec, i, p)
	}

	c.validateRouteDefaults(ec)
	c.mergeRouteDefaults()
	// Route identity must be unique (issue #951 decision 12): name-keyed
	// reload diffing needs one identity per route and the derived name feeds
	// the route Prometheus label, so a collision silently merges metrics.
	// Identity = the (possibly auto-derived) name PLUS the full match
	// predicate, mirroring routeIdentity in cmd/bouine/serve.
	routeIdent := make(map[string]int, len(c.Routes))
	for i := range c.Routes {
		c.validateRoute(ec, i, seen)
		r := &c.Routes[i]
		identity := r.Name + "|" + r.Match.Host + "|" + r.Match.PathLabel() + "|" + fmt.Sprintf("%v", r.Match.Methods)
		if j, dup := routeIdent[identity]; dup {
			ec.addf(fmt.Sprintf("routes[%d].name", i),
				"route identity %q is a duplicate (routes[%d] has the same identity); rename one or change its match predicate — colliding identities merge Prometheus route labels and break name-keyed config reloads", identity, j)
		} else {
			routeIdent[identity] = i
		}
	}
	c.validateStayinAliveHealthSignal(ec)

	c.validateCluster(ec)

	// SO_REUSEPORT is Linux-only; the config package is a leaf and cannot
	// import internal/platform, so GOOS is checked directly
	// (platform.ReusePortSupported mirrors this check).
	if c.Listen.ReusePort != nil && *c.Listen.ReusePort && runtime.GOOS != "linux" {
		ec.addf("listen.reuse_port", "is only supported on Linux")
	}

	if c.Listen.IdleTimeout < 0 {
		ec.addf("listen.idle_timeout", "must be >= 0, got %v", c.Listen.IdleTimeout)
	}

	if c.Listen.ReadTimeout < 0 {
		ec.addf("listen.read_timeout", "must be >= 0, got %v", c.Listen.ReadTimeout)
	}
	if c.Listen.ReadTimeout >= maxReadTimeout {
		ec.addf("listen.read_timeout", "must be < %v (data plane safety-net WriteTimeout), got %v", maxReadTimeout, c.Listen.ReadTimeout)
	}

	if c.Listen.MaxRequestBody < 0 {
		ec.addf("listen.max_request_body", "must be >= 0, got %v", c.Listen.MaxRequestBody)
	}

	// experimental.near_cache (ADR-0088): bounds make the feature's
	// blast radius explicit — a near store is per-node heap on top of
	// the hot tier, and max_ttl is the staleness bound that holds even
	// when invalidation propagation is unavailable (single-node admin
	// surfaces, broadcast backlog).
	c.validateNearCache(ec)

	// GOGC must be -1 (off) or a positive percentage; zero would trigger GC on
	// every allocation and other negatives are meaningless.
	if c.GOGC != nil && *c.GOGC != -1 && *c.GOGC <= 0 {
		ec.addf("gogc", "must be -1 (off) or a positive percentage")
	}

	c.validateTrafficClasses(ec)

	// <provider>.propagate.url_scheme is written onto the URLs of data-plane writes;
	// unknown values would silently behave like "auto" at runtime, so reject them
	// at load (never silently approximate).
	ec.checkURLScheme("cloudflare", c.Cloudflare.Propagate.URLScheme)
	ec.checkURLScheme("fastly", c.Fastly.Propagate.URLScheme)

	c.validateModeCompatibility(ec)

	c.Warnings = ec.warningList()
	return ec.err()
}

// poolHasHealthSignal reports whether the named pool has at least one
// ejection-capable health signal (passive consecutive_5xx or an active
// probe). Without one, targets never eject, so ADR-0051's reaper grace gate
// can never see an unhealthy pool and stayin_alive degrades to TTL+SWR+SIE.
func (c *Config) poolHasHealthSignal(name string) bool {
	for i := range c.UpstreamPools {
		p := &c.UpstreamPools[i]
		if p.Name != name {
			continue
		}
		return p.Health.Passive.Consecutive5xx > 0 || p.Health.Active.Path != ""
	}
	return false
}

// validateStayinAliveHealthSignal warns (never errors) when a route enables
// stayin_alive on a pool without any health signal (issue #933): the serving
// layer still serves stale on error/5xx, but the reaper's grace retention
// cannot engage, silently capping the "indefinitely" contract at
// TTL+SWR+SIE. Static routes and disabled caches skip the check.
func (c *Config) validateStayinAliveHealthSignal(ec *errCollector) {
	for i := range c.Routes {
		r := &c.Routes[i]
		if r.Pool == "" || r.Static.Root != "" || !r.Cache.StayinAlive || r.Cache.Disabled() {
			continue
		}
		if !c.poolHasHealthSignal(r.Pool) {
			ec.warnf(fmt.Sprintf("routes[%d].cache.stayin_alive", i),
				"route %q enables stayin_alive but pool %q has no health signal "+
					"(health.passive.consecutive_5xx or health.active.path): the TTL reaper "+
					"will still collect expired entries during an outage, capping stale serving "+
					"at TTL+SWR+SIE instead of indefinitely (ADR-0051); configure passive "+
					"consecutive_5xx (plus eject_for for auto-restore) or an active health check",
				r.Name, r.Pool)
		}
	}
}

// validateNearCache checks the experimental.near_cache block (ADR-0088):
// bounds make the feature's blast radius explicit — a near store is
// per-node heap on top of the hot tier, and max_ttl is the staleness
// bound that holds even when invalidation propagation is unavailable.
// A disabled block is skipped entirely (a config can carry the knobs
// ahead of the flip without satisfying caps it does not use).
func (c *Config) validateNearCache(ec *errCollector) {
	nc := c.Experimental.NearCache
	if nc == nil || !nc.Enabled {
		return
	}
	if nc.MaxBytes < 0 {
		ec.addf("experimental.near_cache.max_bytes", "must be >= 0, got %v", int64(nc.MaxBytes))
	}
	if nc.MaxBytes > maxNearCacheBytes {
		ec.addf("experimental.near_cache.max_bytes", "must be <= %v (per-node near-store cap), got %v", maxNearCacheBytes, int64(nc.MaxBytes))
	}
	if nc.MaxTTL < 0 {
		ec.addf("experimental.near_cache.max_ttl", "must be >= 0, got %v", nc.MaxTTL)
	}
	if nc.MaxTTL > maxNearCacheTTL {
		ec.addf("experimental.near_cache.max_ttl", "must be <= %v (staleness bound), got %v", maxNearCacheTTL, nc.MaxTTL)
	}
	if nc.MaxObjectSize < 0 {
		ec.addf("experimental.near_cache.max_object_size", "must be >= 0, got %v", int64(nc.MaxObjectSize))
	}
	if nc.MaxObjectSize > maxNearCacheBytes {
		ec.addf("experimental.near_cache.max_object_size", "must be <= %v, the largest store a node may have, got %v", maxNearCacheBytes,
			int64(nc.MaxObjectSize))
	}
	// Route allowlist (ADR-0088 am #2): an empty list is VALID — it is
	// the fail-closed rollout shape (the near path runs nowhere; the
	// engine logs the inert warning) — but a listed name that matches
	// no route is a typo that would silently de-scope a route the
	// operator selected, so it fails the load. Route names are already
	// normalized here (validateRoute derives them when unset), so the
	// comparison sees the same names the engine's route scoping will.
	if len(nc.Routes) == 0 {
		return
	}
	named := make(map[string]struct{}, len(c.Routes))
	for i := range c.Routes {
		named[c.Routes[i].Name] = struct{}{}
	}
	for i, name := range nc.Routes {
		if name == "" {
			ec.addf(fmt.Sprintf("experimental.near_cache.routes[%d]", i),
				"must be a route name, not empty (unnamed routes are selected by their derived label, e.g. \"host:/path\")")
			continue
		}
		if _, ok := named[name]; !ok {
			ec.addf(fmt.Sprintf("experimental.near_cache.routes[%d]", i),
				"routes %q matches no configured route (routes are selected by their name — explicit or derived host:path/path label)", name)
		}
	}
}

// Traffic-class validation caps (ADR-0047): the closed label set is bounded
// by construction — the classifier and the metrics slot table are sized from
// these caps.
const (
	MaxTrafficClasses      = 8
	MaxTrafficClassHosts   = 64
	maxTrafficClassNameLen = 32 // ^[a-z][a-z0-9_]{0,31}$
)

// validateTrafficClasses checks metrics.traffic_classes: the name must be
// a valid Prometheus label value shape and unique, the reserved
// "unclassified" is rejected (it is the fallback, not a configurable class),
// and host patterns must be the exact / leading "*." / trailing ".*"|"*"
// glob forms — anything else is a typo today and a dead class tomorrow.
// Findings append to ec like every other section.
func (c *Config) validateTrafficClasses(ec *errCollector) {
	if len(c.Metrics.TrafficClasses) > MaxTrafficClasses {
		ec.addf("metrics.traffic_classes", "at most %d classes, got %d",
			MaxTrafficClasses, len(c.Metrics.TrafficClasses))
	}
	seen := make(map[string]struct{}, len(c.Metrics.TrafficClasses))
	for i := range c.Metrics.TrafficClasses {
		tc := &c.Metrics.TrafficClasses[i]
		base := fmt.Sprintf("metrics.traffic_classes[%d]", i)
		// One name finding per class (the upstream_pools pattern): the shape
		// check gates the reserved/duplicate checks so an invalid name does not
		// also pile a duplicate finding onto every later class declared with it.
		if !validTrafficClassName(tc.Name) {
			ec.addf(base+".name", "name %q must match ^[a-z][a-z0-9_]{0,31}$", tc.Name)
		} else if tc.Name == "unclassified" {
			ec.addf(base+".name", "name %q is reserved (the no-match fallback)", tc.Name)
		} else if _, dup := seen[tc.Name]; dup {
			ec.addf(base+".name", "duplicate class name %q", tc.Name)
		} else {
			seen[tc.Name] = struct{}{}
		}
		if len(tc.Hosts) == 0 {
			ec.addf(base+".hosts", "class %q has no hosts", tc.Name)
		}
		if len(tc.Hosts) > MaxTrafficClassHosts {
			ec.addf(base+".hosts", "class %q has more than %d hosts", tc.Name, MaxTrafficClassHosts)
		}
		for j, h := range tc.Hosts {
			if !validTrafficClassHostPattern(h) {
				ec.addf(fmt.Sprintf("%s.hosts[%d]", base, j),
					"invalid host pattern %q (exact host, leading \"*.\", or trailing \".*\"/\"*\" only)", h)
			}
		}
	}
}

// validTrafficClassName enforces ^[a-z][a-z0-9_]{0,31}$ — a Prometheus label
// value shape that keeps class names stable in queries and safe in
// slot-table indexes.
func validTrafficClassName(name string) bool {
	if name == "" || len(name) > maxTrafficClassNameLen {
		return false
	}
	if name[0] < 'a' || name[0] > 'z' {
		return false
	}
	for i := 1; i < len(name); i++ {
		b := name[i]
		if ('a' <= b && b <= 'z') || ('0' <= b && b <= '9') || b == '_' {
			continue
		}
		return false
	}
	return true
}

// validTrafficClassHostPattern accepts three glob forms: an exact host, a
// single leading "*." (suffix match), or a single trailing ".*" / "*"
// (prefix match). A bare "*" is rejected — it matches every host and would
// dead-config every later class under first-match precedence; so are
// anchors without a single alphanumeric byte (".*" or "*."), which compile
// to a prefix/suffix no real host matches — dead config the shadow detector
// can never report because nothing shadows it.
func validTrafficClassHostPattern(pattern string) bool {
	switch {
	case pattern == "" || pattern == "*":
		return false
	case strings.HasPrefix(pattern, "*."):
		return hasHostAnchor(pattern[2:]) && !strings.Contains(pattern[2:], "*")
	case strings.HasSuffix(pattern, ".*"):
		return hasHostAnchor(pattern[:len(pattern)-2]) && !strings.Contains(pattern[:len(pattern)-2], "*")
	case strings.HasSuffix(pattern, "*"):
		return len(pattern) > 1 && hasHostAnchor(pattern[:len(pattern)-1]) && !strings.Contains(pattern[:len(pattern)-1], "*")
	default:
		return hasHostAnchor(pattern) && !strings.Contains(pattern, "*")
	}
}

// hasHostAnchor requires the pattern's fixed (non-glob) part to keep at
// least one alphanumeric byte — anchors reduced to "." compile to a
// prefix/suffix no real host matches (dead config surviving both this
// validation and the boot-time shadow report).
func hasHostAnchor(s string) bool {
	for i := 0; i < len(s); i++ {
		b := s[i]
		if ('a' <= b && b <= 'z') || ('A' <= b && b <= 'Z') || ('0' <= b && b <= '9') {
			return true
		}
	}
	return false
}

// expandEnvVars replaces ${VAR} and ${VAR:-default} in the raw config bytes
// from the process environment; $$ escapes a literal $.
func expandEnvVars(b []byte) []byte {
	s := string(b)
	var sb strings.Builder
	sb.Grow(len(s))
	i := 0
	for i < len(s) {
		if i+1 < len(s) && s[i] == '$' && s[i+1] == '$' {
			sb.WriteByte('$')
			i += 2
			continue
		}
		if i+1 < len(s) && s[i] == '$' && s[i+1] == '{' {
			end := strings.IndexByte(s[i+2:], '}')
			if end < 0 {
				sb.WriteByte(s[i])
				i++
				continue
			}
			expr := s[i+2 : i+2+end]
			name := expr
			defVal := ""
			if idx := strings.Index(expr, ":-"); idx >= 0 {
				name = expr[:idx]
				defVal = expr[idx+2:]
			}
			// Only env-var-shaped names interpolate: a braced run starting with a
			// digit (${1}, ${01}) is a path_rewrite capture-group reference or a
			// typo, not an env lookup (POSIX names never start with a digit) —
			// leaving it verbatim keeps the documented `${1}x` template syntax
			// intact through the loader.
			if !isEnvName(name) {
				sb.WriteString(s[i : i+2+end+1])
				i += 2 + end + 1
				continue
			}
			val := os.Getenv(name)
			if val == "" {
				val = defVal
			}
			sb.WriteString(val)
			i += 2 + end + 1
			continue
		}
		sb.WriteByte(s[i])
		i++
	}
	return []byte(sb.String())
}

// isEnvName reports whether s is shaped like a POSIX environment variable
// name (a letter or underscore, then letters/digits/underscores) — the gate
// that keeps braced capture-group references (${1}, ${01}) verbatim through
// the loader.
func isEnvName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b == '_' || ('a' <= b && b <= 'z') || ('A' <= b && b <= 'Z') {
			continue
		}
		if i > 0 && '0' <= b && b <= '9' {
			continue
		}
		return false
	}
	return true
}

// ResolveHotMaxBytes derives the hot store budget from GOMEMLIMIT when
// hot_max_bytes is unset, keeping SIEVE eviction headroom below the runtime
// soft limit so the GC does not death-spiral as the cache fills (issue
// #161). Explicit values are kept; empty/unparseable GOMEMLIMIT leaves the
// field unchanged (HotStore internal default) — the unparseable branch is
// unreachable in practice (the runtime rejects bad GOMEMLIMIT at start) and
// tolerated only for unit tests.
func (s *Storage) ResolveHotMaxBytes(goMemLimit string) {
	if s.HotMaxBytes > 0 {
		return
	}
	raw := strings.TrimSpace(goMemLimit)
	if raw == "" {
		return
	}
	n, err := parseByteSize(raw)
	if err != nil || n <= 0 {
		return
	}
	s.HotMaxBytes = ByteSize(n * int64(defaultHotMaxBytesRatio) / 100)
}

// ResolveWarmMaxEntries derives the warm index entry cap from GOMEMLIMIT
// when warm_max_entries is unset, bounding the Go heap cost of the warm
// index to a percentage of the memory limit (preventing the OOMKill of
// unbounded heap growth). Explicit values kept; empty/unparseable
// GOMEMLIMIT leaves the field unchanged (zero = unlimited). The 160
// constant is inlined from warm.EstimatedWarmLocHeapBytes to avoid a
// circular import.
func (s *Storage) ResolveWarmMaxEntries(goMemLimit string) {
	if s.WarmMaxEntries > 0 {
		return
	}
	raw := strings.TrimSpace(goMemLimit)
	if raw == "" {
		return
	}
	n, err := parseByteSize(raw)
	if err != nil || n <= 0 {
		return
	}
	// 160 = warm.EstimatedWarmLocHeapBytes. Inlined to avoid a circular
	// import (config -> warm -> storage). Update both if warmLoc changes.
	s.WarmMaxEntries = n * int64(defaultWarmMaxEntriesRatio) / (100 * 160)
}

// ResolveMaxStreamingBufferBytes derives the streaming tee buffer cap from
// GOMEMLIMIT when max_streaming_buffer_bytes is unset, bounding the memory
// held in live streaming buffers during concurrent miss-fetches (the PR #524
// OOMKill under slow-origin events). Explicit values kept; empty/unparseable
// GOMEMLIMIT leaves the field unchanged (handler default 64 MiB).
func (c *RouteCache) ResolveMaxStreamingBufferBytes(goMemLimit string) {
	if c.MaxStreamingBufferBytes > 0 {
		return
	}
	raw := strings.TrimSpace(goMemLimit)
	if raw == "" {
		return
	}
	n, err := parseByteSize(raw)
	if err != nil || n <= 0 {
		return
	}
	c.MaxStreamingBufferBytes = ByteSize(n * int64(defaultStreamingBufferRatio) / 100)
}

// validateRoute checks a single route entry and normalises its fields; a
// route must specify exactly one of Pool or Static.Root.
func (c *Config) validateRoute(ec *errCollector, i int, pools map[string]struct{}) {
	r := &c.Routes[i]
	prefix := fmt.Sprintf("routes[%d]", i)
	hasPool := r.Pool != ""
	hasStatic := r.Static.Root != ""
	if hasPool && hasStatic {
		ec.addf(prefix, "has both pool and static.root — specify exactly one")
	}
	if !hasPool && !hasStatic {
		ec.addf(prefix, "has no pool or static.root")
	}
	if hasPool {
		if _, ok := pools[r.Pool]; !ok {
			ec.addf(prefix+".pool", "references unknown pool %q", r.Pool)
		}
	}
	if hasStatic {
		validateStatic(ec, prefix+".static", r.Static)
	}
	// Auto-derive Route.Name when empty so Prometheus metrics and the dashboard
	// have consistent route labels without requiring operators to name every
	// route.
	if r.Name == "" {
		switch {
		case r.Match.Host != "":
			r.Name = r.Match.Host + ":" + r.Match.PathLabel()
		case r.Match.PathLabel() != "":
			r.Name = r.Match.PathLabel()
		default:
			r.Name = "_catch-all"
		}
	}
	validateRouteMatch(ec, prefix, &r.Match)
	for j, m := range r.Match.Methods {
		up := strings.ToUpper(strings.TrimSpace(m))
		if !isKnownHTTPMethod(up) {
			ec.addf(fmt.Sprintf("%s.match.methods[%d]", prefix, j), "unknown HTTP method %q", m)
			continue
		}
		r.Match.Methods[j] = up
	}
	validateRouteKeyHostSelector(ec, prefix, r)
	if sp := r.Request.StripPrefix; sp != "" && !strings.HasPrefix(sp, "/") {
		ec.addf(prefix+".request.strip_prefix", "must start with '/', got %q", sp)
	}
	validatePathRewrite(ec, prefix+".request", r.Request)
	validateForwarded(ec, prefix, r)
	validateRouteCache(ec, prefix+".cache", &r.Cache)
}

// validateRouteMatch checks the extended route predicate surface (issue
// #772): match.path (RE2, anchored, compiled here so a bad pattern fails
// startup instead of the first request) is mutually exclusive with
// match.path_prefix, and match.host accepts an exact host or a single leading
// "*." wildcard — anything else containing "*" is a typo today and a dead
// route tomorrow.
func validateRouteMatch(ec *errCollector, prefix string, m *RouteMatch) {
	if m.PathPrefix != "" && m.Path != "" {
		ec.addf(prefix+".match", "path_prefix and path are mutually exclusive — specify exactly one")
	}
	if m.Path != "" {
		validateRoutePathPattern(ec, prefix+".match.path", m.Path)
	}
	if !validRouteHostPattern(m.Host) {
		ec.addf(prefix+".match.host",
			"invalid host pattern %q (exact host or leading \"*.\" wildcard only)", m.Host)
	}
}

// validateRoutePathPattern gates one match.path RE2 pattern: anchored at
// both ends (an unanchored pattern silently matches unintended suffixes),
// size-capped, free of raw control bytes (they can never appear in a parsed
// request path), and compiled now — RE2 is linear-time, so an
// operator-supplied pattern cannot ReDoS the data plane (the choice
// request.path_rewrite already made).
func validateRoutePathPattern(ec *errCollector, path, pattern string) {
	if !strings.HasPrefix(pattern, "^") || !strings.HasSuffix(pattern, "$") {
		ec.addf(path, "must be anchored: start with '^' and end with '$', got %q", pattern)
	}
	if len(pattern) > MaxRoutePathPatternBytes {
		ec.addf(path, "exceeds %d bytes", MaxRoutePathPatternBytes)
	}
	rejectControlBytes(ec, path, pattern)
	if _, err := regexp.Compile(pattern); err != nil {
		ec.addf(path, "is not a valid regular expression: %v", err)
	}
}

// validRouteHostPattern accepts an exact host or a single leading "*."
// wildcard whose remainder is star-free and keeps at least one alphanumeric
// byte ("." alone compiles to a suffix no real host matches). A bare "*"
// matches every host and would dead-config every later route under
// first-match precedence, so it is rejected too.
func validRouteHostPattern(host string) bool {
	switch {
	case host == "":
		return true
	case strings.HasPrefix(host, "*."):
		return hasHostAnchor(host[2:]) && !strings.Contains(host[2:], "*")
	default:
		return !strings.Contains(host, "*")
	}
}

// validateForwarded validates the request.forwarded block (issue #769):
// forwarded headers only apply to origin-proxy routes, header_set wins over
// forwarded injection for the same header (the conflict is rejected so the
// effective value is never an application-order accident), and max_append is
// bounded. Zero max_append is normalised to DefaultForwardedMaxAppend when
// any flag is on. Runs after mergeRouteDefaults, so inherited blocks are
// validated exactly like route-authored ones.
func validateForwarded(ec *errCollector, prefix string, r *Route) {
	f := &r.Request.Forwarded
	if !f.ClientIP && !f.Proto && !f.Host && !f.Via {
		return
	}
	if r.Pool == "" {
		ec.addf(prefix+".request.forwarded",
			"requires a pool — a static route forwards to no origin")
		return
	}
	if f.MaxAppend < 0 || f.MaxAppend > MaxForwardedAppend {
		ec.addf(prefix+".request.forwarded.max_append",
			"must be between 1 and %d, got %d", MaxForwardedAppend, f.MaxAppend)
		return
	}
	if f.MaxAppend == 0 {
		f.MaxAppend = DefaultForwardedMaxAppend
	}
	// header_set and forwarded both write the same headers; whichever applied
	// second would silently mask the other — reject instead of picking a
	// winner. Names are listed literally (not via pkg/header) to keep this
	// leaf package's import set minimal.
	targets := map[string]string{
		"x-forwarded-for":   "X-Forwarded-For",
		"x-forwarded-proto": "X-Forwarded-Proto",
		"x-forwarded-host":  "X-Forwarded-Host",
		"via":               "Via",
	}
	for name := range r.Request.HeaderSet {
		if canonical, ok := targets[strings.ToLower(name)]; ok {
			ec.addf(prefix+".request.forwarded",
				"is mutually exclusive with header_set entry %q — specify exactly one", canonical)
		}
	}
}

// ---- forwarded YAML unmarshalling ----

// UnmarshalYAML implements yaml.Unmarshaler for ForwardedConfig, accepting
// the four shapes under one name (see ForwardedConfig): scalar preset
// (`standard` / `none`, plus the bool spellings), token list
// (`[client_ip, proto]`), or the full mapping. Every shape normalizes to the
// one struct at decode time — the negative_ttl dual-form precedent.
func (f *ForwardedConfig) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		if value.Tag == "!!null" {
			return nil
		}
		var v any
		if err := value.Decode(&v); err != nil {
			return fmt.Errorf("config: forwarded must be a preset, bool, token list, or mapping: %w", err)
		}
		switch t := v.(type) {
		case bool:
			if t {
				*f = ForwardedStandard()
			} else {
				f.form = forwardedFormOff
			}
			return nil
		case string:
			return f.applyPreset(t)
		default:
			return fmt.Errorf("config: forwarded must be a preset, bool, token list, or mapping, got %T", v)
		}
	case yaml.SequenceNode:
		var tokens []string
		if err := value.Decode(&tokens); err != nil {
			return fmt.Errorf("config: forwarded must be a preset, bool, token list, or mapping: %w", err)
		}
		return f.applyTokens(tokens)
	case yaml.MappingNode:
		// A distinct field-only type: decoding into ForwardedConfig directly
		// would recurse into this method forever.
		type forwardedFields struct {
			ClientIP  bool `yaml:"client_ip"`
			Proto     bool `yaml:"proto"`
			Host      bool `yaml:"host"`
			Via       bool `yaml:"via"`
			MaxAppend int  `yaml:"max_append"`
		}
		var raw forwardedFields
		if err := value.Decode(&raw); err != nil {
			return fmt.Errorf("config: forwarded must be a preset, bool, token list, or mapping: %w", err)
		}
		f.ClientIP, f.Proto, f.Host, f.Via, f.MaxAppend =
			raw.ClientIP, raw.Proto, raw.Host, raw.Via, raw.MaxAppend
		f.form = forwardedFormMerge
		return nil
	default:
		return fmt.Errorf("config: forwarded must be a preset, bool, token list, or mapping, got YAML kind %d", value.Kind)
	}
}

// applyPreset resolves the scalar spellings; the string forms of the
// booleans are accepted so quoting in generated YAML (Helm) cannot flip the
// meaning.
func (f *ForwardedConfig) applyPreset(s string) error {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case ForwardedPresetStandard, "true":
		*f = ForwardedStandard()
		return nil
	case ForwardedPresetNone, "false":
		f.form = forwardedFormOff
		return nil
	default:
		return fmt.Errorf("config: forwarded preset must be %q or %q (or a token list like [client_ip, proto]), got %q",
			ForwardedPresetStandard, ForwardedPresetNone, s)
	}
}

// applyTokens resolves the list form: exactly the named headers, no
// implicit extras, so dropping a single route_defaults flag is expressible.
func (f *ForwardedConfig) applyTokens(tokens []string) error {
	if len(tokens) == 0 {
		return fmt.Errorf("config: forwarded token list must not be empty — use %q to disable the block", ForwardedPresetNone)
	}
	for _, tok := range tokens {
		switch strings.ToLower(strings.TrimSpace(tok)) {
		case ForwardedTokenClientIP:
			f.ClientIP = true
		case ForwardedTokenProto:
			f.Proto = true
		case ForwardedTokenHost:
			f.Host = true
		case ForwardedTokenVia:
			f.Via = true
		default:
			return fmt.Errorf("config: unknown forwarded token %q (valid: %s, %s, %s, %s)",
				tok, ForwardedTokenClientIP, ForwardedTokenProto, ForwardedTokenHost, ForwardedTokenVia)
		}
	}
	f.form = forwardedFormExact
	return nil
}

// validateRouteDefaults bounds-checks the route_defaults block itself,
// before any merge, so an invalid default reports once at its own path
// instead of surfacing as a confusing error on every route.
func (c *Config) validateRouteDefaults(ec *errCollector) {
	f := c.RouteDefaults.Request.Forwarded
	if f.ClientIP || f.Proto || f.Host || f.Via {
		if f.MaxAppend < 0 || f.MaxAppend > MaxForwardedAppend {
			ec.addf("route_defaults.request.forwarded.max_append",
				"must be between 1 and %d, got %d", MaxForwardedAppend, f.MaxAppend)
		}
	}
	validateBypassOnUserAgent(ec, "route_defaults.cache.bypass_on_user_agent",
		c.RouteDefaults.Cache.BypassOnUserAgent)
	validateDownstreamFreshness(ec, "route_defaults.cache",
		c.RouteDefaults.Cache.DownstreamFreshness)
	validateCookieNameListCapped(ec, "route_defaults.cache.key.cookie_values",
		c.RouteDefaults.Cache.Key.CookieValues, maxCookieValueNames)
}

// mergeRouteDefaults folds route_defaults into every route before per-route
// validation. Each half merges independently (an empty or opted-out default
// in one never blocks the other); all halves are idempotent (Validate may be
// called more than once) and skipped when their own default is invalid, so
// the route_defaults error stands alone.
func (c *Config) mergeRouteDefaults() {
	c.mergeForwardedDefaults()
	c.mergeBypassOnUserAgentDefaults()
	c.mergeDownstreamFreshnessDefaults()
	c.mergeCookieValuesDefaults()
	c.mergeStayinAliveDefaults()
}

// mergeForwardedDefaults folds route_defaults.request.forwarded into every
// route before per-route validation. Precedence, by the route block's form:
// unset inherits the default wholesale (marked inherited); `forwarded:
// false`/`none` opts out entirely; preset/token list replaces the default's
// flags (max_append falls back to the default's when unset); mapping ORs
// flags per field — a false field means "not set here", so dropping a single
// default flag requires the token-list form. A programmatically built
// non-zero block (form unset but fields populated) is treated as exact so
// the merge never clobbers explicit values. Static routes inherit nothing
// (the block is vacuous without an origin-bound request; an explicit block
// on a static route stays a validation error). Skipped when the default
// itself is invalid.
func (c *Config) mergeForwardedDefaults() {
	d := c.RouteDefaults.Request.Forwarded
	if d.form == forwardedFormOff {
		return
	}
	if !d.ClientIP && !d.Proto && !d.Host && !d.Via && d.MaxAppend == 0 {
		return
	}
	if d.MaxAppend < 0 || d.MaxAppend > MaxForwardedAppend {
		return
	}
	for i := range c.Routes {
		if r := &c.Routes[i]; r.Pool != "" {
			applyForwardedDefault(&r.Request.Forwarded, d)
		}
	}
}

// applyForwardedDefault folds the route_defaults forwarded block into one
// route's block, by the route block's form (see mergeForwardedDefaults for
// the precedence contract); mutates f in place, idempotently.
func applyForwardedDefault(f *ForwardedConfig, d ForwardedConfig) {
	switch f.form {
	case forwardedFormUnset:
		// Unset: a fully zero block inherits wholesale; a programmatically
		// populated one is treated as exact so the merge never clobbers
		// explicit values.
		if f.ClientIP || f.Proto || f.Host || f.Via || f.MaxAppend != 0 {
			f.form = forwardedFormExact
			inheritDefaultMaxAppend(f, d)
			return
		}
		inherited := d
		inherited.inherited = true
		*f = inherited
	case forwardedFormOff:
		// Explicit opt-out: the zero value stands.
	case forwardedFormExact:
		inheritDefaultMaxAppend(f, d)
	case forwardedFormMerge:
		f.ClientIP = f.ClientIP || d.ClientIP
		f.Proto = f.Proto || d.Proto
		f.Host = f.Host || d.Host
		f.Via = f.Via || d.Via
		inheritDefaultMaxAppend(f, d)
	}
}

// mergeBypassOnUserAgentDefaults folds route_defaults.cache.bypass_on_user_agent
// (issue #771, ADR-0055) into every pool route before per-route validation.
// Precedence: unset route list (nil) inherits the default wholesale (the
// route's slice aliases the default's — config is read-only after load, and
// aliasing keeps the merge allocation-free); a route's own list replaces it
// wholesale (never a union, mirroring the forwarded token-list form); an
// explicit empty list (`bypass_on_user_agent: []`) opts out. Static routes
// inherit nothing (pool routes only), and cache-disabled pool routes
// (enabled: false, ADR-0074) inherit nothing either (the knob is dead config
// there). Skipped when the default list is invalid, so the route_defaults
// error stands alone.
func (c *Config) mergeBypassOnUserAgentDefaults() {
	d := c.RouteDefaults.Cache.BypassOnUserAgent
	if len(d) == 0 {
		return
	}
	if !bypassOnUserAgentValid(d) {
		return
	}
	for i := range c.Routes {
		if r := &c.Routes[i]; r.Pool != "" && r.Cache.BypassOnUserAgent == nil && !r.Cache.Disabled() {
			r.Cache.BypassOnUserAgent = d
		}
	}
}

// bypassOnUserAgentValid reports whether a pattern list passes
// validateBypassOnUserAgent's checks — a merge-side gate only; the
// authoritative errors are reported at the list's own path.
func bypassOnUserAgentValid(patterns []string) bool {
	var ec errCollector
	return validateBypassOnUserAgent(&ec, "", patterns)
}

// UnmarshalYAML implements yaml.Unmarshaler for RouteCache: it decodes
// through a re-encoder so strict KnownFields checking still applies
// (value.Decode into a shadow type bypasses the known-fields gate), and
// records whether stayin_alive was explicitly present, so the
// route_defaults merge can tell "unset" from "explicitly false" (issue
// #934).
func (rc *RouteCache) UnmarshalYAML(value *yaml.Node) error {
	var buf strings.Builder
	if err := yaml.NewEncoder(&buf).Encode(value); err != nil {
		return err
	}
	type routeCacheFields RouteCache
	var raw routeCacheFields
	dec := yaml.NewDecoder(strings.NewReader(buf.String()))
	dec.KnownFields(true)
	if err := dec.Decode(&raw); err != nil {
		return err
	}
	*rc = RouteCache(raw)
	if value.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(value.Content); i += 2 {
			if value.Content[i].Value == "stayin_alive" {
				rc.stayinAliveSet = true
			}
		}
	}
	return nil
}

// mergeStayinAliveDefaults folds route_defaults.cache.stayin_alive into
// every route that did not set the key itself (issue #934): a default of
// true turns emergency stale mode on for unset routes, while a route that
// wrote `stayin_alive: false` (tracked by stayinAliveSet) keeps its opt-out.
// Idempotent: an inherited route is marked set on the first pass so a second
// Validate does not re-merge.
func (c *Config) mergeStayinAliveDefaults() {
	if !c.RouteDefaults.Cache.StayinAlive {
		return
	}
	for i := range c.Routes {
		rc := &c.Routes[i].Cache
		if !rc.stayinAliveSet {
			rc.StayinAlive = true
			rc.stayinAliveSet = true
		}
	}
}

// mergeCookieValuesDefaults folds route_defaults.cache.key.cookie_values
// (issue #870) into every route before per-route validation. Precedence:
// unset route list (nil) inherits wholesale (aliasing the default's slice,
// allocation-free); a route's own list replaces it wholesale (never a union);
// an explicit empty list (`cookie_values: []`) opts out. Every route inherits
// (unlike bypass_on_user_agent) except cache-disabled routes (ADR-0074),
// where the key block is dead config. Idempotent and skipped when the
// default is invalid, so the route_defaults error stands alone;
// post-merge-only conflicts are reported at the route's path.
func (c *Config) mergeCookieValuesDefaults() {
	d := c.RouteDefaults.Cache.Key.CookieValues
	if len(d) == 0 {
		return
	}
	var ec errCollector
	if !validateCookieNameListCapped(&ec, "", d, maxCookieValueNames) {
		return
	}
	for i := range c.Routes {
		if r := &c.Routes[i]; r.Cache.Key.CookieValues == nil && !r.Cache.Disabled() {
			r.Cache.Key.CookieValues = d
		}
	}
}

// mergeDownstreamFreshnessDefaults folds
// route_defaults.cache.downstream_freshness (ADR-0063) into every route
// before per-route validation. Precedence: unset route value ("") inherits
// the default; a route's own value replaces it wholesale (the enum's explicit
// opt-out is the value itself — no empty-form escape hatch to design).
// Unlike bypass_on_user_agent, static routes inherit too (consumed by every
// cache handler). Idempotent and skipped when the default is invalid, so the
// route_defaults error stands alone.
func (c *Config) mergeDownstreamFreshnessDefaults() {
	d := c.RouteDefaults.Cache.DownstreamFreshness
	if d == "" {
		return
	}
	switch d {
	case DownstreamFreshnessPassthrough, DownstreamFreshnessSync:
	default:
		return
	}
	for i := range c.Routes {
		if r := &c.Routes[i]; r.Cache.DownstreamFreshness == "" {
			r.Cache.DownstreamFreshness = d
		}
	}
}

// inheritDefaultMaxAppend fills an unset route max_append from the default —
// the one field both override forms still inherit.
func inheritDefaultMaxAppend(f *ForwardedConfig, d ForwardedConfig) {
	if f.MaxAppend == 0 {
		f.MaxAppend = d.MaxAppend
	}
}

// validateRouteKeyHostSelector rejects include_host: false on a route that
// sets match.host: the host selector no longer separates what the key just
// merged, and a second route with the same prefix but no host selector would
// shadow it for the host-agnostic key space.
func validateRouteKeyHostSelector(ec *errCollector, prefix string, r *Route) {
	if r.Cache.Key.IncludeHost == nil || *r.Cache.Key.IncludeHost || r.Match.Host == "" {
		return
	}
	ec.addf(prefix+".cache.key.include_host",
		"cannot be false on a route that sets match.host — the host selector and a host-agnostic key disagree")
}

// validatePathRewrite validates the request.path_rewrite block: both fields
// required together (a half-configured rewrite is an operator mistake),
// mutually exclusive with strip_prefix, compiled here so a bad pattern fails
// startup instead of the first request, size-capped, free of raw control
// bytes, and every template reference resolvable against the pattern's
// capture groups.
func validatePathRewrite(ec *errCollector, reqPath string, req RouteRequest) {
	pw := req.PathRewrite
	if pw.Match == "" && pw.Replace == "" {
		return
	}
	basePath := reqPath + ".path_rewrite"
	if pw.Match == "" || pw.Replace == "" {
		ec.addf(basePath, "requires both match and replace")
		return
	}
	if req.StripPrefix != "" {
		ec.addf(basePath, "is mutually exclusive with strip_prefix — specify exactly one")
	}
	if len(pw.Match) > MaxPathRewritePatternBytes {
		ec.addf(basePath+".match", "exceeds %d bytes", MaxPathRewritePatternBytes)
	}
	if len(pw.Replace) > MaxPathRewritePatternBytes {
		ec.addf(basePath+".replace", "exceeds %d bytes", MaxPathRewritePatternBytes)
	}
	// Raw control bytes can never appear in a request path (rejected at parse
	// time), so a template carrying them can only produce a corrupted origin
	// request; escaped forms in the pattern (`\x0d`) stay legal — they simply
	// never match.
	rejectControlBytes(ec, basePath+".match", pw.Match)
	rejectControlBytes(ec, basePath+".replace", pw.Replace)
	// The replace template is a literal, not a regex: bytes that cannot appear
	// in an origin-form request-target can only corrupt the origin-bound
	// request — a raw space breaks the request line, a raw '?' splices a second
	// query delimiter in front of the preserved original query, a raw '#' is a
	// fragment marker. In the match pattern these stay legal (space and '?' are
	// regex syntax there; a literal '?' in match simply never matches, since
	// the query is split off first).
	rejectNonTargetBytes(ec, basePath+".replace", pw.Replace)
	// Compile now (RE2 — linear time, no backtracking, so an operator-supplied
	// pattern cannot ReDoS the data plane). A correctness gate, not a compile
	// cache: cache.NewPathRewrite recompiles for the handler.
	re, err := regexp.Compile(pw.Match)
	if err != nil {
		ec.addf(basePath+".match", "is not a valid regular expression: %v", err)
		return
	}
	// Every $reference in the template must resolve to a group of the pattern:
	// Go's Expand silently expands an unknown reference to the empty string —
	// the classic `$1x` typo would corrupt every rewritten path with no error
	// anywhere. Reject it here, at config load.
	validateTemplateRefs(ec, basePath+".replace", re, pw.Replace)
}

// rejectControlBytes rejects raw C0 control bytes in a path_rewrite string;
// escaped regex syntax is untouched (only literal bytes < 0x20 plus DEL are
// checked — exactly the set a request path cannot carry).
func rejectControlBytes(ec *errCollector, path, s string) {
	for j := 0; j < len(s); j++ {
		if s[j] < 0x20 || s[j] == 0x7f {
			ec.addf(path, "contains a raw control byte (0x%02x) at offset %d — escape it or remove it", s[j], j)
			return
		}
	}
}

// rejectNonTargetBytes rejects raw bytes that cannot appear in an
// origin-form request-target and are always a mistake in the literal replace
// template: space (breaks the origin request line), '?' (the engine re-appends
// the original query itself, so a template '?' splices a second delimiter
// into it), and '#' (fragment marker: fasthttp drops it from the parsed path
// while sending it raw).
func rejectNonTargetBytes(ec *errCollector, path, s string) {
	for j := 0; j < len(s); j++ {
		if s[j] == ' ' || s[j] == '?' || s[j] == '#' {
			ec.addf(path, "contains %q at offset %d — a request-target cannot carry it raw (write %%20 for a space; the query string is never modified by the template)", s[j], j)
			return
		}
	}
}

// validateTemplateRefs checks every $-reference in the replace template
// against the compiled pattern's capture groups ($$ literal dollar; $1, $2…
// index, 0 = whole match; $name named group; ${name} disambiguates from
// following word bytes). Go's Expand takes the longest word-run after $ as
// the group name, so `$1x` is a lookup of group "1x" — an unknown reference
// that silently expands to the empty string. Fail loudly at load instead.
func validateTemplateRefs(ec *errCollector, path string, re *regexp.Regexp, template string) {
	numGroups := re.NumSubexp()
	names := re.SubexpNames() // index 0 = "", names for (?P<name>…) groups
	for j := 0; j < len(template); j++ {
		if template[j] != '$' {
			continue
		}
		if j+1 < len(template) && template[j+1] == '$' {
			j++ // $$ literal dollar — skip both
			continue
		}
		// Collect the reference: optional '{' … '}', else the longest
		// word-run ([A-Za-z0-9_]).
		ref, next := "", j+1
		if next < len(template) && template[next] == '{' {
			end := strings.IndexByte(template[next:], '}')
			if end < 0 {
				ec.addf(path, "has unterminated '${' reference at offset %d", j)
				return
			}
			ref, next = template[next+1:next+end], next+end+1
		} else {
			for next < len(template) && isWordByte(template[next]) {
				next++
			}
			ref = template[j+1 : next]
		}
		if ref == "" {
			ec.addf(path, "has a lone '$' at offset %d — use $$ for a literal dollar", j)
			return
		}
		resolveTemplateRef(ec, path, ref, numGroups, names)
		j = next - 1
	}
}

// resolveTemplateRef checks one parsed reference against the pattern.
func resolveTemplateRef(ec *errCollector, path, ref string, numGroups int, names []string) {
	if allDigits(ref) {
		// Go's Expand disallows leading-zero indexes: extract() marks them as
		// names ("01" is a group name, not group 1), and an unknown name expands
		// to the empty string — the same failure class as an out-of-range index.
		if len(ref) > 1 && ref[0] == '0' {
			ec.addf(path, "references $%s — leading-zero group indexes are not valid (Go expands them to the empty string); write the index without padding", ref)
			return
		}
		n, err := strconv.Atoi(ref)
		if err != nil || n > numGroups {
			ec.addf(path, "references group $%s but the pattern has only %d capture group(s)", ref, numGroups)
		}
		return
	}
	for _, name := range names {
		if name == ref {
			return
		}
	}
	ec.addf(path, "references unknown group %q — the pattern defines no (?P<%s>...) group", ref, ref)
}

// isWordByte reports whether b is a byte Go's Expand treats as part of a
// reference name ([A-Za-z0-9_]).
func isWordByte(b byte) bool {
	return b == '_' || ('a' <= b && b <= 'z') || ('A' <= b && b <= 'Z') || ('0' <= b && b <= '9')
}

// allDigits reports whether s is non-empty and all decimal digits.
func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for j := 0; j < len(s); j++ {
		if s[j] < '0' || s[j] > '9' {
			return false
		}
	}
	return true
}

// validateStatic validates a StaticConfig block.
func validateStatic(ec *errCollector, path string, sc StaticConfig) {
	if !filepath.IsAbs(sc.Root) {
		ec.addf(path+".root", "must be an absolute path, got %q", sc.Root)
	}
	if sc.MaxFileSize < 0 {
		ec.addf(path+".max_file_size", "must be >= 0, got %s", sc.MaxFileSize)
	}
	for j, idx := range sc.Index {
		if strings.Contains(idx, "/") {
			ec.addf(fmt.Sprintf("%s.index[%d]", path, j), "must not contain '/', got %q", idx)
		}
	}
}

// validateNonNegativeDurations rejects negative values for the plain-duration
// cache knobs in one flat table (they share the "must be >= 0" contract and
// the table keeps validateRouteCache under the gocyclo limit).
func validateNonNegativeDurations(ec *errCollector, path string, rc *RouteCache) {
	for _, d := range []struct {
		name string
		val  time.Duration
	}{
		{"ttl_override", rc.TTLOverride},
		{"ttl_default", rc.TTLDefault},
		{"stale_while_revalidate", rc.StaleWhileRevalidate},
		{"swr_override", rc.SWROverride},
		{"stale_if_error", rc.StaleIfError},
	} {
		if d.val < 0 {
			ec.addf(path+"."+d.name, "must be >= 0, got %v", d.val)
		}
	}
}

func validateRouteCache(ec *errCollector, path string, rc *RouteCache) {
	if rc.Disabled() {
		validateDisabledRouteCache(ec, path, rc)
		return
	}
	validateNonNegativeDurations(ec, path, rc)
	validateStatusTTL(ec, path+".negative_ttl", &rc.NegativeTTL)
	validateStatusTTL(ec, path+".negative_ttl", &rc.NegativeTTL)
	if rc.JitterPercent < 0 || rc.JitterPercent > 50 {
		ec.addf(path+".jitter_percent", "must be 0–50, got %d", rc.JitterPercent)
	}
	if rc.MaxResponseBytes < 0 {
		ec.addf(path+".max_response_bytes", "must be >= 0, got %s", rc.MaxResponseBytes)
	}
	if rc.MaxStreamingBufferBytes < 0 {
		ec.addf(path+".max_streaming_buffer_bytes", "must be >= 0, got %s", rc.MaxStreamingBufferBytes)
	}
	if rc.MaxFetchConcurrency < 0 {
		ec.addf(path+".max_fetch_concurrency", "must be >= 0, got %d", rc.MaxFetchConcurrency)
	}
	if rc.MaxVariants < 0 {
		ec.addf(path+".max_variants", "must be >= 0, got %d", rc.MaxVariants)
	}
	if rc.FetchTimeout < 0 {
		ec.addf(path+".fetch_timeout", "must be >= 0, got %v", rc.FetchTimeout)
	}
	if rc.FetchTimeout >= maxFetchTimeout {
		ec.addf(path+".fetch_timeout", "must be < %v (data plane safety-net WriteTimeout), got %v", maxFetchTimeout, rc.FetchTimeout)
	}
	if rc.FetchWaitTimeout < 0 {
		ec.addf(path+".fetch_wait_timeout", "must be >= 0, got %v", rc.FetchWaitTimeout)
	}
	// An unbounded wait recreates the goroutine pileup this knob exists to
	// prevent (issue #562): every handler parks holding a connection.
	if rc.FetchWaitTimeout > maxFetchWaitTimeout {
		ec.addf(path+".fetch_wait_timeout", "must be <= %v, got %v", maxFetchWaitTimeout, rc.FetchWaitTimeout)
	}
	validateRouteKey(ec, path+".key", rc.Key)
	validateDownstreamFreshness(ec, path, rc.DownstreamFreshness)
	validateBypassOnUserAgent(ec, path+".bypass_on_user_agent", rc.BypassOnUserAgent)
	validateCookieNames(ec, path, *rc)
	validateCookieKeyingConflicts(ec, path, *rc)
	validateRefreshConfig(ec, path, *rc)
	validateCompression(ec, path+".compression", rc.Compression)
	// compression implies Vary: Accept-Encoding via the AE bucket (ADR-0075);
	// verbatim_encoding keys the raw AE spelling instead, re-fragmenting the
	// variant space the compression block exists to share.
	if rc.Compression.Enabled && rc.Key.VerbatimEncoding {
		ec.addf(path+".key.verbatim_encoding", "conflicts with compression.enabled: compression buckets Accept-Encoding into the variant key, verbatim_encoding keys the raw value — pick one")
	}
}

// maxCompressionSize hard-caps cache.compression.max_size at 1 MiB — one
// fill must never pin more than that in store-buffer memory (the streaming
// tee already bounds concurrent buffers via the global cap).
const maxCompressionSize = 1 << 20

// validateCompression checks the routes.*.cache.compression block: the zero
// value (disabled) is always valid; enabled blocks must name at least one
// known content type, restrict encodings to {br, zstd, gzip}, and keep
// 0 < min_size < max_size <= 1 MiB.
//
//nolint:gocyclo // 20: flat checklist of independent rejections, mirrors validateRouteCache's shape
func validateCompression(ec *errCollector, path string, cc CompressionConfig) {
	if !cc.Enabled {
		if cc.MinSize != 0 || cc.MaxSize != 0 || len(cc.Encodings) > 0 || len(cc.ContentTypes) > 0 {
			ec.addf(path, "fields are dead config when enabled is false — remove them or set enabled: true")
		}
		return
	}
	validateCompressionContentTypes(ec, path, cc.ContentTypes)
	validateCompressionEncodings(ec, path, cc.Encodings)
	minSize, maxSize := cc.MinSize, cc.MaxSize
	if minSize < 0 {
		ec.addf(path+".min_size", "must be >= 0, got %s", minSize)
	}
	if maxSize < 0 {
		ec.addf(path+".max_size", "must be >= 0, got %s", maxSize)
	}
	if maxSize > maxCompressionSize {
		ec.addf(path+".max_size", "must be <= %d bytes (1 MiB hard cap), got %s", maxCompressionSize, maxSize)
	}
	if minSize > 0 && maxSize > 0 && minSize >= maxSize {
		ec.addf(path, "min_size (%s) must be < max_size (%s)", minSize, maxSize)
	}
}

// validateCompressionContentTypes checks the media-type allow-list:
// non-empty essences (type/subtype or type/*), case-folded, no duplicates.
func validateCompressionContentTypes(ec *errCollector, path string, contentTypes []string) {
	if len(contentTypes) == 0 {
		ec.addf(path+".content_types", "required when compression is enabled")
	}
	seen := make(map[string]bool, len(contentTypes))
	for _, ct := range contentTypes {
		essence := strings.ToLower(strings.TrimSpace(ct))
		if essence == "" {
			ec.addf(path+".content_types", "empty entry")
			continue
		}
		if seen[essence] {
			ec.addf(path+".content_types", "duplicate entry %q", ct)
		}
		seen[essence] = true
		if !strings.Contains(essence, "/") {
			ec.addf(path+".content_types", "%q is not a media type (want type/subtype or type/*)", ct)
		}
	}
}

// validateCompressionEncodings checks the coding allow-list: one of
// br/zstd/gzip, case-insensitively, without duplicates.
func validateCompressionEncodings(ec *errCollector, path string, encodings []string) {
	seen := make(map[string]bool, len(encodings))
	for _, e := range encodings {
		switch strings.ToLower(strings.TrimSpace(e)) {
		case "br", "zstd", "gzip":
			if seen[e] {
				ec.addf(path+".encodings", "duplicate entry %q", e)
			}
			seen[e] = true
		default:
			ec.addf(path+".encodings", "unknown coding %q (want br, zstd or gzip)", e)
		}
	}
}

// validateDisabledRouteCache validates a route with enabled: false
// (ADR-0074). Storage-side knobs are dead config and rejected at load —
// including refresh_before_expiry, so a disabled route never needs
// ttl_default; fetch-side knobs stay live on the BYPASS path and keep their
// range checks; jitter_percent, allow_set_cookie, stayin_alive,
// downstream_freshness, and max_object_size are accepted-but-inert (freshness
// may be inherited from route_defaults).
//
//nolint:gocyclo // 23: flat checklist of independent rejections plus the fetch-knob range checks
func validateDisabledRouteCache(ec *errCollector, path string, rc *RouteCache) {
	dead := func(field, why string) {
		ec.addf(path+"."+field, "%s", "is dead config on a route with cache.enabled: false — "+why+
			"; remove it or set cache.enabled: true")
	}
	if rc.BypassOnCookie != nil && *rc.BypassOnCookie {
		dead("bypass_on_cookie", "every request already bypasses: the gate is permanently open (ADR-0074)")
	}
	if len(rc.BypassOnCookieNames) > 0 {
		dead("bypass_on_cookie_names", "every request already bypasses: the gate is permanently open (ADR-0074)")
	}
	if len(rc.BypassOnUserAgent) > 0 {
		dead("bypass_on_user_agent", "every request already bypasses: the gate is permanently open (ADR-0074)")
	}
	if routeKeyConfigured(rc.Key) {
		dead("key", "no lookup is ever performed, so the key policy never runs")
	}
	if rc.TTLDefault != 0 {
		dead("ttl_default", "nothing is stored, so there is no fallback lifetime to set")
	}
	if rc.TTLOverride != 0 {
		dead("ttl_override", "nothing is stored, so there is no storage lifetime to override")
	}
	if rc.StaleWhileRevalidate != 0 {
		dead("stale_while_revalidate", "nothing is stored, so there is no stale window to default")
	}
	if rc.SWROverride != 0 {
		dead("swr_override", "nothing is stored, so there is no stale window to bound")
	}
	if rc.StaleIfError != 0 {
		dead("stale_if_error", "nothing is stored, so there is no stale-on-error window to default")
	}
	if !rc.NegativeTTL.IsZero() {
		dead("negative_ttl", "error responses are proxied, never stored")
	}
	if rc.MaxVariants != 0 {
		dead("max_variants", "no variants are ever stored, so there is nothing to cap")
	}
	if rc.RefreshBeforeExpiry {
		dead("refresh_before_expiry", "there is no stored object to refresh")
	}
	if rc.Compression.Enabled {
		dead("compression", "nothing is stored, so there is no fill to compress")
	}
	// Fetch-side knobs stay live on the BYPASS path — keep the range checks.
	if rc.MaxResponseBytes < 0 {
		ec.addf(path+".max_response_bytes", "must be >= 0, got %s", rc.MaxResponseBytes)
	}
	if rc.MaxStreamingBufferBytes < 0 {
		ec.addf(path+".max_streaming_buffer_bytes", "must be >= 0, got %s", rc.MaxStreamingBufferBytes)
	}
	if rc.MaxFetchConcurrency < 0 {
		ec.addf(path+".max_fetch_concurrency", "must be >= 0, got %d", rc.MaxFetchConcurrency)
	}
	if rc.FetchTimeout < 0 {
		ec.addf(path+".fetch_timeout", "must be >= 0, got %v", rc.FetchTimeout)
	}
	if rc.FetchTimeout >= maxFetchTimeout {
		ec.addf(path+".fetch_timeout", "must be < %v (data plane safety-net WriteTimeout), got %v", maxFetchTimeout, rc.FetchTimeout)
	}
	if rc.FetchWaitTimeout < 0 {
		ec.addf(path+".fetch_wait_timeout", "must be >= 0, got %v", rc.FetchWaitTimeout)
	}
	if rc.FetchWaitTimeout > maxFetchWaitTimeout {
		ec.addf(path+".fetch_wait_timeout", "must be <= %v, got %v", maxFetchWaitTimeout, rc.FetchWaitTimeout)
	}
	// Form checks on the accepted-but-inert knobs so a typo still fails at load.
	if rc.JitterPercent < 0 || rc.JitterPercent > 50 {
		ec.addf(path+".jitter_percent", "must be 0–50, got %d", rc.JitterPercent)
	}
	validateDownstreamFreshness(ec, path, rc.DownstreamFreshness)
}

// routeKeyConfigured reports whether any cache.key field is set — the merge-
// and validation-side gate for "does this route have a key policy at all"
// (a disabled route with one is dead config; the cookie_values merge uses it
// to skip disabled routes).
func routeKeyConfigured(rk RouteKey) bool {
	return len(rk.StripQueryParams) > 0 || len(rk.KeepQueryParams) > 0 ||
		len(rk.StripQueryPrefix) > 0 || rk.StripEmptyParams || rk.DedupQueryParams ||
		len(rk.IncludeHeaders) > 0 || len(rk.ExcludeHeaders) > 0 ||
		(rk.IncludeHost != nil && !*rk.IncludeHost) || rk.VerbatimEncoding ||
		len(rk.CookiePresence) > 0 || len(rk.CookieValues) > 0
}

// validateDownstreamFreshness checks the downstream_freshness enum
// (ADR-0063 D3): the zero value, passthrough, and sync; kept separate so
// validateRouteCache stays within the complexity budget.
func validateDownstreamFreshness(ec *errCollector, path string, v DownstreamFreshness) {
	switch v {
	case "", DownstreamFreshnessPassthrough, DownstreamFreshnessSync:
		// valid
	default:
		ec.addf(path+".downstream_freshness", `must be %q or %q, got %q`, DownstreamFreshnessPassthrough, DownstreamFreshnessSync, v)
	}
}

// maxBypassUAEntries caps the bypass_on_user_agent pattern list: the
// per-request match walks every pattern, so an unbounded list would turn a
// cold-route opt-in into a CPU budget knob. Mirrors include_headers (16).
const maxBypassUAEntries = 16

// maxBypassUAPatternBytes caps a single pattern: User-Agent values are
// bounded by the 8 KiB per-header budget (threat-model T37), so a pattern
// anywhere near that size is a paste error, not operator intent.
const maxBypassUAPatternBytes = 256

// validateBypassOnUserAgent validates a bypass_on_user_agent pattern list
// (issue #771, ADR-0055): capped count and length, printable ASCII with `*`
// as the only wildcard, no lone or adjacent `*`, no case-insensitive
// duplicates. Matching semantics are pinned by internal/cache's
// ua_bypass_test.go; this gate exists so a malformed pattern fails at load
// instead of silently never-matching (or matching everything) in production.
// Returns whether the whole list passed — the merge side uses the boolean to
// skip inheriting an invalid default.
func validateBypassOnUserAgent(ec *errCollector, path string, patterns []string) bool {
	valid := true
	if len(patterns) > maxBypassUAEntries {
		ec.addf(path, "capped at %d entries, got %d", maxBypassUAEntries, len(patterns))
		valid = false
	}
	seen := make(map[string]bool, len(patterns))
	for j, raw := range patterns {
		entryPath := fmt.Sprintf("%s[%d]", path, j)
		p := strings.TrimSpace(raw)
		if p == "" {
			ec.addf(entryPath, "must be a non-empty pattern")
			valid = false
			continue
		}
		if len(p) > maxBypassUAPatternBytes {
			ec.addf(entryPath, "capped at %d bytes, got %d", maxBypassUAPatternBytes, len(p))
			valid = false
			continue
		}
		if p == "*" {
			ec.addf(entryPath, `a lone "*" matches every request and disables the route's cache; set cache.enabled: false instead`)
			valid = false
			continue
		}
		if strings.Contains(p, "**") {
			ec.addf(entryPath, "(%q) contains an empty wildcard (**); use a single *", p)
			valid = false
			continue
		}
		if msg := uaPatternCharError(p); msg != "" {
			ec.addf(entryPath, "(%q) %s", p, msg)
			valid = false
			continue
		}
		lower := strings.ToLower(p)
		if seen[lower] {
			ec.addf(entryPath, "(%s) is a duplicate (comparison is case-insensitive)", p)
			valid = false
			continue
		}
		seen[lower] = true
	}
	return valid
}

// uaPatternCharError reports why p is not a valid bypass_on_user_agent
// pattern on the character level, or "" when valid. Only graphic ASCII
// (0x21-0x7E, space excluded) is accepted, and the glob metacharacters `?`,
// `[`, `]`, `\` are rejected — `*` is the only supported wildcard
// (ADR-0055), so another would read as a literal and silently never match.
// Space is rejected on purpose: real User-Agent strings contain spaces
// ("Mozilla/5.0 (…)"), so an exact pattern containing one could never match
// a real UA — fail loudly at load instead. Spaced UAs are matched with the
// `*Bot*` substring form.
func uaPatternCharError(p string) string {
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c < 0x21 || c > 0x7E {
			return "must contain only graphic ASCII bytes 0x21-0x7E (space is not allowed; match a spaced User-Agent with a *Pattern* substring glob)"
		}
		switch c {
		case '?', '[', ']', '\\':
			return fmt.Sprintf("must not contain %q: '*' is the only supported wildcard", c)
		}
	}
	return ""
}

// validateCookieKeyingConflicts rejects cache.key.cookie_values and
// cache.key.cookie_presence combined with either bypass knob (issues #768,
// #870): a bypassed request never reaches the cache, so keying the variant
// dimension it selects is dead config whose cost buys nothing. Rejected at
// load so the conflict surfaces before a warm cache, not after.
func validateCookieKeyingConflicts(ec *errCollector, path string, rc RouteCache) {
	if len(rc.Key.CookieValues) > 0 {
		if rc.BypassOnCookie != nil && *rc.BypassOnCookie {
			ec.addf(path+".key.cookie_values", "is mutually exclusive with bypass_on_cookie: bypassed requests never reach the cache, so value keying is dead config")
		}
		if len(rc.BypassOnCookieNames) > 0 {
			ec.addf(path+".key.cookie_values", "is mutually exclusive with bypass_on_cookie_names: bypassed requests never reach the cache, so value keying is dead config")
		}
	}
	if len(rc.Key.CookiePresence) == 0 {
		return
	}
	if rc.BypassOnCookie != nil && *rc.BypassOnCookie {
		ec.addf(path+".key.cookie_presence", "is mutually exclusive with bypass_on_cookie: bypassed requests never reach the cache, so presence keying is dead config")
	}
	if len(rc.BypassOnCookieNames) > 0 {
		ec.addf(path+".key.cookie_presence", "is mutually exclusive with bypass_on_cookie_names: bypassed requests never reach the cache, so presence keying is dead config")
	}
}

// validateCookieNames validates cache.bypass_on_cookie_names (issue #768):
// capped at 16 entries (mirrors include_headers), every entry a valid RFC
// 6265 §4.1.1 cookie-name (an RFC 9110 §5.6.2 token — the cookie grammar is
// stricter: the name-value pair also excludes ";" and "=" as separators,
// which isHTTPToken already forbids), no case-insensitive duplicates, and
// mutually exclusive with bypass_on_cookie (the presence trigger fires on
// any cookie, so a name list under it is dead config whose apparent scope
// would mislead operators reviewing a warm cache).
func validateCookieNames(ec *errCollector, path string, rc RouteCache) {
	if len(rc.BypassOnCookieNames) == 0 {
		return
	}
	if rc.BypassOnCookie != nil && *rc.BypassOnCookie {
		ec.addf(path+".bypass_on_cookie_names", "is mutually exclusive with bypass_on_cookie: the presence trigger already bypasses every cookied request")
		return
	}
	validateCookieNameList(ec, path+".bypass_on_cookie_names", rc.BypassOnCookieNames)
}

// validateCookieNameListCapped is the shared entry-format check for
// cookie-name lists: RFC 6265 §4.1.1 tokens (via isHTTPToken), a
// caller-supplied entry cap, and case-insensitive uniqueness on trimmed
// entries (the cache layer trims before storing, so " a " and "a" must be
// rejected here or validation and the stored policy disagree). Returns
// whether the list is fully valid (the merge gates skip inheritance on an
// invalid default; the authoritative errors are the ones added to ec).
func validateCookieNameListCapped(ec *errCollector, path string, names []string, max int) bool {
	if len(names) > max {
		ec.addf(path, "capped at %d entries, got %d", max, len(names))
		return false
	}
	valid := true
	seen := make(map[string]bool, len(names))
	for j, raw := range names {
		entryPath := fmt.Sprintf("%s[%d]", path, j)
		name := strings.TrimSpace(raw)
		if name == "" {
			ec.addf(entryPath, "must be a non-empty cookie name")
			valid = false
			continue
		}
		lower := strings.ToLower(name)
		if !isHTTPToken(lower) {
			ec.addf(entryPath, "(%q) must be a valid RFC 6265 §4.1.1 cookie name: one token, no separators, whitespace, ';', '=', or commas", name)
			valid = false
			continue
		}
		if seen[lower] {
			ec.addf(entryPath, "(%s) is a duplicate (cookie names are case-insensitive)", name)
			valid = false
			continue
		}
		seen[lower] = true
	}
	return valid
}

// validateCookieNameList is the 16-entry form of
// validateCookieNameListCapped (bypass_on_cookie_names,
// cookie_presence — both capped at 16, mirroring include_headers).
func validateCookieNameList(ec *errCollector, path string, names []string) {
	validateCookieNameListCapped(ec, path, names, maxCookieNames)
}

//nolint:gocyclo // 22: validation is a flat checklist of independent fields
func validateRefreshConfig(ec *errCollector, path string, rc RouteCache) {
	if rc.RefreshBeforeExpiry {
		if rc.TTLDefault <= 0 && rc.TTLOverride <= 0 {
			ec.addf(path+".refresh_before_expiry", "requires ttl_default or ttl_override > 0")
		}
	}
	if rc.RefreshMarginPercent < 0 || rc.RefreshMarginPercent > 50 {
		ec.addf(path+".refresh_margin_percent", "must be 0-50, got %d", rc.RefreshMarginPercent)
	}
	if rc.RefreshConcurrency < 0 || rc.RefreshConcurrency > 64 {
		ec.addf(path+".refresh_concurrency", "must be 0-64, got %d", rc.RefreshConcurrency)
	}
	if rc.RefreshTimeout < 0 || rc.RefreshTimeout > 120*time.Second {
		ec.addf(path+".refresh_timeout", "must be 0-120s, got %v", rc.RefreshTimeout)
	}
	if rc.RefreshMinHits < 0 {
		ec.addf(path+".refresh_min_hits", "must be >= 0, got %d", rc.RefreshMinHits)
	}
	if rc.RefreshPersistCycles < 0 {
		ec.addf(path+".refresh_persist_cycles", "must be >= 0, got %d", rc.RefreshPersistCycles)
	}
	if rc.RefreshPersistCycles > 0 && rc.RefreshMinHits <= 0 {
		ec.addf(path+".refresh_persist_cycles", "requires refresh_min_hits > 0")
	}
	if rc.RefreshMinScore < 0 {
		ec.addf(path+".refresh_min_score", "must be >= 0, got %d", rc.RefreshMinScore)
	}
	if rc.RefreshMinScore > 0 && rc.RefreshMinHits <= 0 {
		ec.addf(path+".refresh_min_score", "requires refresh_min_hits > 0")
	}
	if rc.RefreshMaxRPS < 0 || rc.RefreshMaxRPS > 10000 {
		ec.addf(path+".refresh_max_rps", "must be 0 or 1-10000, got %d", rc.RefreshMaxRPS)
	}
	if rc.RefreshReactiveFirst {
		if rc.StaleWhileRevalidate <= 0 {
			ec.addf(path+".refresh_reactive_first", "requires stale_while_revalidate > 0")
		}
		if rc.RefreshMinHits <= 0 {
			ec.addf(path+".refresh_reactive_first", "requires refresh_min_hits > 0")
		}
	}
}

// maxCookieNames caps bypass_on_cookie_names and cookie_presence entries
// (issues #768): the per-request scan walks the list, so an unbounded list
// would turn an opt-in into a CPU budget knob. Mirrors include_headers.
const maxCookieNames = 16

// maxCookieValueNames caps cache.key.cookie_values (issue #870) at a stricter
// bound than the presence list: distinct values multiply the stored variant
// count per primary key (presence only bit-doubles, 2^N for N names), so four
// value-keyed dimensions already allow an unbounded × unbounded × unbounded ×
// unbounded variant space. Bounded by max_variants downstream regardless (a
// Put over the cap is refused, never a wrong variant) — this cap rejects the
// config early so operators learn the cardinality budget at load time.
const maxCookieValueNames = 4

// validateRouteKey validates cache key construction fields on a route.
func validateRouteKey(ec *errCollector, path string, rk RouteKey) {
	if len(rk.KeepQueryParams) > 0 {
		if len(rk.StripQueryParams) > 0 {
			ec.addf(path+".keep_query_params", "is mutually exclusive with strip_query_params")
		}
		if len(rk.StripQueryPrefix) > 0 {
			ec.addf(path+".keep_query_params", "is mutually exclusive with strip_query_prefix")
		}
	}
	if len(rk.StripQueryPrefix) > 16 {
		ec.addf(path+".strip_query_prefix", "capped at 16 entries, got %d", len(rk.StripQueryPrefix))
	}
	for j, p := range rk.StripQueryPrefix {
		if p == "" {
			ec.addf(fmt.Sprintf("%s.strip_query_prefix[%d]", path, j), "must be non-empty")
		}
	}
	validateIncludeHeaders(ec, path, rk)
	validateCookiePresence(ec, path, rk)
	validateCookieValues(ec, path, rk)
}

// validateCookiePresence validates cache.key.cookie_presence (issue #768):
// RFC 6265 §4.1.1 tokens, 16-entry cap, case-insensitive uniqueness
// (validateCookieNameList); the bypass conflicts are checked in
// validateRouteCache, where both the key and the cache block are visible.
func validateCookiePresence(ec *errCollector, path string, rk RouteKey) {
	if len(rk.CookiePresence) == 0 {
		return
	}
	validateCookieNameList(ec, path+".cookie_presence", rk.CookiePresence)
}

// validateCookieValues validates cache.key.cookie_values (issue #870): RFC
// 6265 §4.1.1 tokens, the maxCookieValueNames cap, case-insensitive
// uniqueness, no overlap with cookie_presence (a name keyed by its value and
// by its presence is ambiguous — the value subsumes the bit), and no
// "cookie" entry in include_headers alongside either cookie list (that would
// hash the whole header a second way; the lists are the sanctioned
// single-keying path, threat-model T06). Bypass conflicts are checked in
// validateRouteCache.
func validateCookieValues(ec *errCollector, path string, rk RouteKey) {
	if len(rk.CookieValues) == 0 {
		return
	}
	validateCookieNameListCapped(ec, path+".cookie_values", rk.CookieValues, maxCookieValueNames)
	validateCookieValuesPresenceOverlap(ec, path, rk)
	validateCookieKeyingIncludeHeaders(ec, path, rk)
}

// validateCookieValuesPresenceOverlap rejects a cookie name listed in both
// cookie_values and cookie_presence (case-insensitive, trimmed): the
// value-keyed dimension already splits every variant the presence bit could,
// so the overlap is redundant or a mistake about which knob was wanted.
func validateCookieValuesPresenceOverlap(ec *errCollector, path string, rk RouteKey) {
	if len(rk.CookieValues) == 0 || len(rk.CookiePresence) == 0 {
		return
	}
	presence := make(map[string]bool, len(rk.CookiePresence))
	for _, raw := range rk.CookiePresence {
		if n := strings.TrimSpace(raw); n != "" {
			presence[strings.ToLower(n)] = true
		}
	}
	for j, raw := range rk.CookieValues {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		if presence[strings.ToLower(name)] {
			ec.addf(fmt.Sprintf("%s.cookie_values[%d]", path, j), "(%s) is also listed in cookie_presence: a cookie is keyed by its value or its presence, never both", name)
		}
	}
}

// validateCookieKeyingIncludeHeaders rejects listing "cookie" in
// include_headers while cookie_values or cookie_presence is configured:
// include_headers unions the raw Cookie header into the Vary field list,
// keying every byte of it — combined with a cookie list the same header is
// keyed two different ways, and operators reading either knob alone would
// miss the other.
func validateCookieKeyingIncludeHeaders(ec *errCollector, path string, rk RouteKey) {
	if len(rk.CookieValues) == 0 && len(rk.CookiePresence) == 0 {
		return
	}
	for j, raw := range rk.IncludeHeaders {
		if strings.EqualFold(strings.TrimSpace(raw), "cookie") {
			ec.addf(fmt.Sprintf("%s.include_headers[%d]", path, j), `must not list "cookie" in include_headers while cookie keying (cookie_values / cookie_presence) is configured: the cookie lists are the sanctioned single-keying path (threat-model T06)`)
		}
	}
}

// validateIncludeHeaders validates cache.key.include_headers: capped at 16
// entries, every entry a single RFC 9110 §5.6.2 token (one comma-free header
// name — "x,y" would be one union field to effectiveVary but two Vary fields
// to the variant-key builders), no "*" (a wildcard Vary is unkeyable and
// would explode the variant space), no case-insensitive duplicates, and no
// overlap with exclude_headers — load-bearing, not cosmetic: an excluded
// header force-included into the key would silently collapse variants.
// Comparisons run on the trimmed entry (NewKeyPolicy trims before storing, so
// validation and the stored policy must agree).
func validateIncludeHeaders(ec *errCollector, path string, rk RouteKey) {
	if len(rk.IncludeHeaders) > 16 {
		ec.addf(path+".include_headers", "capped at 16 entries, got %d", len(rk.IncludeHeaders))
	}
	seen := make(map[string]bool, len(rk.IncludeHeaders))
	for j, raw := range rk.IncludeHeaders {
		h := strings.TrimSpace(raw)
		entryPath := fmt.Sprintf("%s.include_headers[%d]", path, j)
		if h == "" {
			ec.addf(entryPath, "must be a non-empty header name")
			continue
		}
		lower := strings.ToLower(h)
		if lower == "*" {
			ec.addf(entryPath, `must not be "*": a wildcard Vary is unkeyable (RFC 9111 §4.1)`)
			continue
		}
		if !isHTTPToken(lower) {
			ec.addf(entryPath, "(%q) must be a single RFC 9110 §5.1 header name: one comma-free token, no whitespace or separators", h)
			continue
		}
		if seen[lower] {
			ec.addf(entryPath, "(%s) is a duplicate (comparison is case-insensitive)", h)
			continue
		}
		seen[lower] = true
	}
	for j, raw := range rk.ExcludeHeaders {
		if seen[strings.ToLower(strings.TrimSpace(raw))] {
			ec.addf(fmt.Sprintf("%s.exclude_headers[%d]", path, j), "(%s) is also listed in include_headers: an excluded header must not participate in the key", raw)
		}
	}
}

// isHTTPToken reports whether s is a valid RFC 9110 §5.6.2 token — one or
// more tchar, the shape of a single header field name.
func isHTTPToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !isTchar(s[i]) {
			return false
		}
	}
	return true
}

// isTchar reports whether c is an RFC 9110 §5.6.2 tchar: ALPHA, DIGIT, or
// one of "!#$%&'*+-.^_`|~"; everything else fails the token check.
func isTchar(c byte) bool {
	return tcharTable[c]
}

// tcharTable is the RFC 9110 §5.6.2 tchar bit set, indexed by byte.
var tcharTable = [256]bool{
	'0': true, '1': true, '2': true, '3': true, '4': true,
	'5': true, '6': true, '7': true, '8': true, '9': true,
	'A': true, 'B': true, 'C': true, 'D': true, 'E': true,
	'F': true, 'G': true, 'H': true, 'I': true, 'J': true,
	'K': true, 'L': true, 'M': true, 'N': true, 'O': true,
	'P': true, 'Q': true, 'R': true, 'S': true, 'T': true,
	'U': true, 'V': true, 'W': true, 'X': true, 'Y': true,
	'Z': true,
	'a': true, 'b': true, 'c': true, 'd': true, 'e': true,
	'f': true, 'g': true, 'h': true, 'i': true, 'j': true,
	'k': true, 'l': true, 'm': true, 'n': true, 'o': true,
	'p': true, 'q': true, 'r': true, 's': true, 't': true,
	'u': true, 'v': true, 'w': true, 'x': true, 'y': true,
	'z': true,
	'!': true, '#': true, '$': true, '%': true, '&': true,
	'\'': true, '*': true, '+': true, '-': true, '.': true,
	'^': true, '_': true, '`': true, '|': true, '~': true,
}

func validatePoolDurations(ec *errCollector, i int, p *UpstreamPool) {
	base := fmt.Sprintf("upstream_pools[%d]", i)
	if p.Health.Active.Interval < 0 {
		ec.addf(base+".health.active.interval", "pool %q: must be >= 0, got %v", p.Name, p.Health.Active.Interval)
	}
	if p.Health.Active.Timeout < 0 {
		ec.addf(base+".health.active.timeout", "pool %q: must be >= 0, got %v", p.Name, p.Health.Active.Timeout)
	}
	if p.Health.Passive.EjectFor < 0 {
		ec.addf(base+".health.passive.eject_for", "pool %q: must be >= 0, got %v", p.Name, p.Health.Passive.EjectFor)
	}
	if p.Connect.Timeout < 0 {
		ec.addf(base+".connect.timeout", "pool %q: must be >= 0, got %v", p.Name, p.Connect.Timeout)
	}
	if p.Connect.KeepAlive < 0 {
		ec.addf(base+".connect.keep_alive", "pool %q: must be >= 0, got %v", p.Name, p.Connect.KeepAlive)
	}
	if p.Connect.MaxIdleConnDuration < 0 {
		ec.addf(base+".connect.max_idle_conn_duration", "pool %q: must be >= 0, got %v", p.Name, p.Connect.MaxIdleConnDuration)
	}
	if p.Connect.ResponseHeaderTimeout < 0 {
		ec.addf(base+".connect.response_header_timeout", "pool %q: must be >= 0, got %v", p.Name, p.Connect.ResponseHeaderTimeout)
	}
	// This knob is the fallback origin-fetch bound for every route on the pool
	// without its own cache.fetch_timeout: the same safety-net ordering as
	// route fetch_timeout must hold here, or an inherited default aborts the
	// client connection before the origin wait gives up.
	if p.Connect.ResponseHeaderTimeout >= maxFetchTimeout {
		ec.addf(base+".connect.response_header_timeout", "pool %q: must be < %v (data plane safety-net WriteTimeout), got %v", p.Name, maxFetchTimeout, p.Connect.ResponseHeaderTimeout)
	}
	if p.Connect.MaxConnections < 0 {
		ec.addf(base+".connect.max_connections", "pool %q: must be >= 0, got %v", p.Name, p.Connect.MaxConnections)
	}
	if p.Connect.HedgeTimeout < 0 {
		ec.addf(base+".connect.hedge_timeout", "pool %q: must be >= 0, got %v", p.Name, p.Connect.HedgeTimeout)
	}
}

// validateCluster checks and normalises cluster configuration; the cluster
// is enabled when Listen.Cluster is non-empty.
func (c *Config) validateCluster(ec *errCollector) {
	if c.Listen.Cluster != "" {
		c.Cluster.Mode = ClusterMode(strings.TrimSpace(string(c.Cluster.Mode)))
		switch c.Cluster.Mode {
		case ClusterModeStrong, ClusterModeEventual:
			// valid
		case "":
			c.Cluster.Mode = ClusterModeStrong
		default:
			ec.addf("cluster.mode", "must be %q or %q, got %q",
				ClusterModeStrong, ClusterModeEventual, c.Cluster.Mode)
		}
	} else if c.Cluster.Mode != "" && c.Cluster.Mode != ClusterModeStrong {
		ec.addf("cluster.mode", "%q requires listen.cluster to be set", c.Cluster.Mode)
	}
	if c.Cluster.Mode == "" {
		c.Cluster.Mode = ClusterModeStrong
	}
	if c.Cluster.HandoffQueueDepth < 0 {
		ec.addf("cluster.handoff_queue_depth", "must be >= 0 (0 = default), got %d",
			c.Cluster.HandoffQueueDepth)
	}
	if c.Cluster.HandoffQueueDepth > maxHandoffQueueDepth {
		ec.addf("cluster.handoff_queue_depth", "must be <= %d, got %d (each slot costs a pointer + message header per peer)",
			maxHandoffQueueDepth, c.Cluster.HandoffQueueDepth)
	}
	c.validatePeerFetchConfig(ec)
	c.validateClusterStorage(ec)
	validateEvictionAlgorithm(ec, &c.Storage)
}

// validateModeCompatibility warns (never errors) when a strong-mode-only
// option is set while the cluster runs in eventual mode or without a
// cluster listener. These options are silently inert outside strong mode:
// peer fetch never runs, HTTP invalidation fan-out never fires, and the
// near-cache branch lives inside the peer-ask path. Surfacing them as
// config advisories (not fatal errors) lets the operator keep a shared
// config file across modes without a hard failure, while still making
// the dead config visible at startup, on reload, and in the dashboard.
func (c *Config) validateModeCompatibility(ec *errCollector) {
	if c.Cluster.Mode == ClusterModeStrong && c.Listen.Cluster != "" {
		return
	}
	mode := c.Cluster.Mode
	if c.Listen.Cluster == "" {
		mode = "single-node (no listen.cluster)"
	}
	if c.Cluster.HopLimit > 0 {
		ec.warnf("cluster.hop_limit",
			"hop_limit=%d has no effect in %s mode: peer fetch only runs in strong mode",
			c.Cluster.HopLimit, mode)
	}
	if c.Cluster.PeerFetchConcurrency > 0 {
		ec.warnf("cluster.peer_fetch_concurrency",
			"peer_fetch_concurrency=%d has no effect in %s mode: peer fetch only runs in strong mode",
			c.Cluster.PeerFetchConcurrency, mode)
	}
	if c.Cluster.PeerMaxConnsPerHost > 0 {
		ec.warnf("cluster.peer_max_conns_per_host",
			"peer_max_conns_per_host=%d has no effect in %s mode: peer fetch only runs in strong mode",
			c.Cluster.PeerMaxConnsPerHost, mode)
	}
	if c.Cluster.PeerMaxIdleConnDuration > 0 {
		ec.warnf("cluster.peer_max_idle_conn_duration",
			"peer_max_idle_conn_duration=%v has no effect in %s mode: peer fetch only runs in strong mode",
			c.Cluster.PeerMaxIdleConnDuration, mode)
	}
	if c.Cluster.PeerTCPFastOpen != nil && *c.Cluster.PeerTCPFastOpen {
		ec.warnf("cluster.peer_tcp_fast_open",
			"peer_tcp_fast_open has no effect in %s mode: peer-bound dials only happen in strong mode",
			mode)
	}
	if c.Cluster.TLS.CABundle != "" || c.Cluster.TLS.CertFile != "" || c.Cluster.TLS.KeyFile != "" {
		ec.warnf("cluster.tls",
			"cluster.tls has no effect in %s mode: mTLS secures peer-fetch and HTTP fan-out RPCs, which only run in strong mode (gossip uses memberlist's own transport)",
			mode)
	}
	if nc := c.Experimental.NearCache; nc != nil && nc.Enabled {
		ec.warnf("experimental.near_cache.enabled",
			"near_cache is enabled but has no effect in %s mode: the near-cache branch lives inside the peer-ask path, which only runs in strong mode",
			mode)
	}
}

// validateClusterStorage checks the cluster storage sync settings; extracted
// from validateCluster to keep cyclomatic complexity under the gocyclo limit.
func (c *Config) validateClusterStorage(ec *errCollector) {
	if c.Storage.WarmSyncInterval < -1 {
		ec.addf("storage.warm_sync_interval", "must be >= -1 (-1 = disabled), got %v", c.Storage.WarmSyncInterval)
	}
	if c.Storage.WarmSyncBatchSize < 0 {
		ec.addf("storage.warm_sync_batch_size", "must be >= 0, got %v", c.Storage.WarmSyncBatchSize)
	}
	if c.Storage.WALSyncInterval < -1 {
		ec.addf("storage.wal_sync_interval", "must be >= -1 (-1 = synchronous mode), got %v", c.Storage.WALSyncInterval)
	}
	if c.Storage.TombstoneQueueSize < 0 {
		ec.addf("storage.tombstone_queue_size", "must be >= 0 (0 = default 65536), got %v", c.Storage.TombstoneQueueSize)
	}
	if c.Storage.TombstoneDrainInterval < -1 {
		ec.addf("storage.tombstone_drain_interval", "must be >= -1 (-1 = disabled), got %v", c.Storage.TombstoneDrainInterval)
	}
}

// validatePeerFetchConfig checks the peer fetch pipelining settings
// (ADR-0039); extracted from validateCluster to keep cyclomatic complexity
// under the gocyclo limit.
func (c *Config) validatePeerFetchConfig(ec *errCollector) {
	if c.Cluster.PeerMaxConnsPerHost < 0 {
		ec.addf("cluster.peer_max_conns_per_host", "must be >= 0 (0 = default 16), got %d",
			c.Cluster.PeerMaxConnsPerHost)
	}
	if c.Cluster.PeerMaxIdleConnDuration < 0 {
		ec.addf("cluster.peer_max_idle_conn_duration", "must be >= 0 (0 = default 120s), got %v",
			c.Cluster.PeerMaxIdleConnDuration)
	}
	if c.Cluster.PeerFetchConcurrency < 0 {
		ec.addf("cluster.peer_fetch_concurrency", "must be >= 0 (0 = default 16), got %d",
			c.Cluster.PeerFetchConcurrency)
	}
	if c.Cluster.PeerFetchConcurrency > MaxPeerFetchConcurrency {
		ec.addf("cluster.peer_fetch_concurrency", "must be <= %d, got %d",
			MaxPeerFetchConcurrency, c.Cluster.PeerFetchConcurrency)
	}
	if c.Cluster.BanTTL < 0 {
		ec.addf("cluster.ban_ttl", "must be >= 0 (0 = default 24h), got %v",
			c.Cluster.BanTTL)
	}
	if c.Cluster.BanTTL > 0 && c.Cluster.BanTTL < time.Second {
		ec.addf("cluster.ban_ttl", "must be >= 1s when set, got %v",
			c.Cluster.BanTTL)
	}
	if c.Admin.IdleTimeout < 0 {
		ec.addf("admin.idle_timeout", "must be >= 0 (0 = default 300s), got %v",
			c.Admin.IdleTimeout)
	}
	for _, cidr := range c.Admin.ProxyPeerCIDRs {
		if _, _, err := net.ParseCIDR(cidr); err != nil && net.ParseIP(cidr) == nil {
			ec.addf("admin.proxy_peer_cidrs", "invalid CIDR or IP %q", cidr)
		}
	}
	// The peer client must close idle connections before the admin server
	// reaps them, or the first peer RPC on a reaped connection fails EOF/broken
	// pipe and falls back to origin. Only enforced when both values are
	// explicitly set: the built-in defaults (120s client / 300s server) already
	// satisfy the ordering.
	if id := c.Cluster.PeerMaxIdleConnDuration; id > 0 {
		adminIdle := c.Admin.IdleTimeout
		if adminIdle <= 0 {
			adminIdle = defaultAdminIdleTimeout
		}
		if id >= adminIdle {
			ec.addf("cluster.peer_max_idle_conn_duration",
				"(%v) must be below admin.idle_timeout (%v): the client must close idle peer connections before the admin server reaps them, or peer RPCs fail with EOF/broken pipe",
				id, adminIdle)
		}
	}
}

// validateEvictionAlgorithm checks the eviction policy selection for both
// tiers: the shared EvictionAlgorithm sets the default, Hot/Warm overrides
// apply per tier, all three accept the zero value, EvictionSieve, or
// EvictionCachaner. A pure check — it does not mutate s.
func validateEvictionAlgorithm(ec *errCollector, s *Storage) {
	for _, algo := range []struct {
		path  string
		value EvictionAlgorithm
	}{
		{"storage.eviction_algorithm", s.EvictionAlgorithm},
		{"storage.hot_eviction_algorithm", s.HotEvictionAlgorithm},
		{"storage.warm_eviction_algorithm", s.WarmEvictionAlgorithm},
	} {
		switch algo.value {
		case "", EvictionSieve, EvictionCachaner:
			// valid
		default:
			ec.addf(algo.path, `must be %q or %q, got %q`, EvictionSieve, EvictionCachaner, algo.value)
		}
	}
}

// isKnownHTTPMethod reports whether m is a standard HTTP method accepted in
// route match.methods; non-standard methods are rejected at parse time.
func isKnownHTTPMethod(m string) bool {
	switch m {
	case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE":
		return true
	}
	return false
}

// ---- ByteSize YAML unmarshalling ----

// UnmarshalYAML implements yaml.Unmarshaler for ByteSize: an integer (bytes)
// or a string suffixed with B/KB/KiB/MB/MiB/GB/GiB/TB/TiB/Ko/Mo/Go/To
// (case-insensitive).
func (b *ByteSize) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		raw := strings.TrimSpace(value.Value)
		if raw == "" {
			*b = 0
			return nil
		}
		n, err := parseByteSize(raw)
		if err != nil {
			return fmt.Errorf("config: invalid byte size %q: %w", raw, err)
		}
		*b = ByteSize(n)
		return nil
	default:
		return fmt.Errorf("config: byte size must be scalar, got kind %d", value.Kind)
	}
}

// Bytes returns the value as a plain int64.
func (b ByteSize) Bytes() int64 { return int64(b) }

// IsZero reports whether the ByteSize is zero so yaml.v3 omitempty works.
func (b ByteSize) IsZero() bool { return int64(b) == 0 }

// MarshalYAML emits ByteSize as its human-readable string form (e.g. "2Go"),
// matching what operators write in config files.
func (b ByteSize) MarshalYAML() (interface{}, error) {
	if b == 0 {
		return 0, nil
	}
	return b.String(), nil
}

// MarshalJSON emits ByteSize as its human-readable string form so the
// dashboard's JSON matches the YAML representation.
func (b ByteSize) MarshalJSON() ([]byte, error) {
	if b == 0 {
		return []byte("0"), nil
	}
	return json.Marshal(b.String())
}

// String returns a human-readable representation of the byte size.
func (b ByteSize) String() string {
	v := int64(b)
	switch {
	case v >= 1<<30:
		return fmt.Sprintf("%.0fGo", float64(v)/(1<<30))
	case v >= 1<<20:
		return fmt.Sprintf("%.0fMo", float64(v)/(1<<20))
	case v >= 1<<10:
		return fmt.Sprintf("%.0fKo", float64(v)/(1<<10))
	default:
		return fmt.Sprintf("%dB", v)
	}
}

// byteSizeUnits maps the uppercased unit suffix to its multiplier; unknown
// units are rejected by parseByteSize.
var byteSizeUnits = map[string]float64{
	"":    1,
	"B":   1,
	"K":   1e3,
	"KB":  1e3,
	"KI":  1 << 10,
	"KIB": 1 << 10,
	"KO":  1e3,
	"M":   1e6,
	"MB":  1e6,
	"MI":  1 << 20,
	"MIB": 1 << 20,
	"MO":  1e6,
	"G":   1e9,
	"GB":  1e9,
	"GI":  1 << 30,
	"GIB": 1 << 30,
	"GO":  1e9,
	"T":   1e12,
	"TB":  1e12,
	"TI":  1 << 40,
	"TIB": 1 << 40,
	"TO":  1e12,
}

func parseByteSize(s string) (int64, error) {
	// Numeric-only — treat as bytes.
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n, nil
	}

	i := 0
	for i < len(s) && (s[i] == '-' || s[i] == '.' || (s[i] >= '0' && s[i] <= '9')) {
		i++
	}
	num := strings.TrimSpace(s[:i])
	unit := strings.ToUpper(strings.TrimSpace(s[i:]))
	if num == "" {
		return 0, fmt.Errorf("missing number")
	}
	val, err := strconv.ParseFloat(num, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid number %q: %w", num, err)
	}
	mult, ok := byteSizeUnits[unit]
	if !ok {
		return 0, fmt.Errorf("unknown unit %q", unit)
	}
	return int64(val * mult), nil
}

// validateStatusTTL resolves the route's negative-caching policy via
// api.NewStatusTTLMap — the single parser and overlap checker — and stores the
// built policy on the config, consuming the raw map the decoder left behind.
// A nil raw map means the policy is already resolved (programmatic
// construction) or absent; rebuilding would clobber it. After Validate, the
// policy is the only stored form; the raw map never escapes the config layer.
func validateStatusTTL(ec *errCollector, path string, n *NegativeTTLConfig) {
	if n.raw == nil {
		return
	}
	p, err := api.NewStatusTTLMap(n.raw)
	if err != nil {
		ec.addf(path, "%v", err)
		return
	}
	n.policy = p
	n.raw = nil
}

// ---- negative_ttl YAML unmarshalling ----

// NegativeTTLConfig is the decoded form of the negative_ttl config key, which
// accepts two shapes under one name so operators keep a single mental slot
// for negative caching — `negative_ttl: 30s` (shorthand expanding to the
// default error set 404/405/410/501 via api.DefaultNegTTLMap) or
// `negative_ttl: {404: 1m, 5xx: 10s, 410: 0}` (the complete per-status
// policy, no implicit fallback statuses). Both normalize to one map at
// decode; Validate builds the *api.StatusTTLPolicy from it and drops the map
// — the policy is the single stored representation, its enumeration methods
// (Entries, CoversAnything) are how consumers see it. Key format, bounds, and
// overlaps are validated by Validate via api.NewStatusTTLMap; only the shape
// is decided here.
type NegativeTTLConfig struct {
	// raw holds the decoded map between UnmarshalYAML and Validate; nil
	// afterwards. It never leaves the config layer.
	raw map[string]time.Duration
	// policy is the resolved *api.StatusTTLPolicy, built once by Validate; nil
	// when the route has no negative caching.
	policy *api.StatusTTLPolicy
}

// Policy returns the resolved negative-caching policy, built once by
// Validate via api.NewStatusTTLMap; nil when the route has none. Consumers
// must not construct it themselves: a config that passed Validate already
// has it.
func (n NegativeTTLConfig) Policy() *api.StatusTTLPolicy {
	return n.policy
}

// IsZero reports whether any negative-caching policy is configured, so
// yaml.v3 omitempty drops the key when empty; a policy resolved by Validate
// also counts as configured.
func (n NegativeTTLConfig) IsZero() bool {
	return len(n.raw) == 0 && n.policy == nil
}

// durationValue decodes one TTL scalar: yaml.v3's native time.Duration
// decoding rejects bare numbers, so entries share the ByteSize scalar-or-parse
// path — numbers mean seconds, strings are duration literals; both forms
// agree (`negative_ttl: 30` and `{404: 30}` both mean 30 seconds).
type durationValue time.Duration

func (d *durationValue) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.ScalarNode {
		return fmt.Errorf("invalid duration %q: must be a scalar", value.Value)
	}
	var dur time.Duration
	if err := value.Decode(&dur); err != nil {
		// Not a duration literal; a bare number means seconds (mirrors "0"
		// disabling a status in the map example).
		var secs float64
		if ferr := value.Decode(&secs); ferr != nil || secs < 0 {
			return fmt.Errorf("invalid duration %q", value.Value)
		}
		dur = time.Duration(secs * float64(time.Second))
	}
	*d = durationValue(dur)
	return nil
}

// UnmarshalYAML implements yaml.Unmarshaler for the negative_ttl key: a
// duration scalar (shorthand for the default error statuses) or a map of
// status codes/classes to durations (complete policy).
func (n *NegativeTTLConfig) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		var d durationValue
		if err := value.Decode(&d); err != nil {
			return fmt.Errorf("config: negative_ttl must be a duration or a status map: %w", err)
		}
		n.raw = api.DefaultNegTTLMap(time.Duration(d))
		return nil
	case yaml.MappingNode:
		var raw map[string]durationValue
		if err := value.Decode(&raw); err != nil {
			return fmt.Errorf("config: negative_ttl must be a duration or a status map: %w", err)
		}
		n.raw = make(map[string]time.Duration, len(raw))
		for k, v := range raw {
			n.raw[k] = time.Duration(v)
		}
		return nil
	default:
		return fmt.Errorf("config: negative_ttl must be a duration or a status map, got YAML kind %d", value.Kind)
	}
}

// NegTTLScalar builds the scalar shorthand's policy programmatically (tests,
// SDK): d applies to the default error set; non-positive d yields no negative
// caching. Delegates to NegTTLMap over the default expansion — one
// construction path for both forms, so they can never disagree.
func NegTTLScalar(d time.Duration) NegativeTTLConfig {
	// An error here is impossible: DefaultNegTTLMap emits only keys this
	// parser accepts; swallowing it keeps the constructor total, matching the
	// config-file path where d <= 0 means "no policy".
	neg, _ := NegTTLMap(api.DefaultNegTTLMap(d))
	return neg
}

// NegTTLMap builds a per-status policy programmatically; keys use the same
// "404" / "5xx" format as YAML. An invalid map is rejected here, not deferred
// to Validate — an unrepresentable policy is a programming error.
func NegTTLMap(m map[string]time.Duration) (NegativeTTLConfig, error) {
	p, err := api.NewStatusTTLMap(m)
	if err != nil {
		return NegativeTTLConfig{}, err
	}
	return NegativeTTLConfig{policy: p}, nil
}

// MarshalYAML emits the map form rebuilt from the policy's entries; it
// round-trips through UnmarshalYAML with the same semantics (the scalar
// shorthand is canonical only at input).
func (n NegativeTTLConfig) MarshalYAML() (any, error) {
	m := make(map[string]time.Duration, len(n.policy.Entries()))
	for _, e := range n.policy.Entries() {
		m[e.Key] = e.TTL
	}
	return m, nil
}

// MarshalJSON emits the map form for the dashboard's JSON surfaces, rebuilt
// from the policy's entries; json.Marshal renders an empty map as {} and
// omits it via omitempty — the policy, not a stored raw map, is the single
// representation.
func (n NegativeTTLConfig) MarshalJSON() ([]byte, error) {
	m := make(map[string]time.Duration, len(n.policy.Entries()))
	for _, e := range n.policy.Entries() {
		m[e.Key] = e.TTL
	}
	return json.Marshal(m)
}

// checkURLScheme rejects a url_scheme setting the runtime would not recognise.
func (ec *errCollector) checkURLScheme(provider, scheme string) {
	switch scheme {
	case "", "auto", "http", "https":
	default:
		ec.addf(provider+".propagate.url_scheme",
			`must be one of "auto", "http", "https", got %q`, scheme)
	}
}

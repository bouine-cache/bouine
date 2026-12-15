package cache

import (
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// headerGetter is the minimal header-read constraint (generic; no runtime boxing).
type headerGetter interface {
	Get(key string) string
}

// Decision is the outcome of the cache state machine.
type Decision int

const (
	// Hit means serve from cache, no origin contact.
	Hit Decision = iota
	// Miss means not in cache; fetch from origin.
	Miss
	// Revalidate means stale; conditional fetch possible.
	Revalidate
	// StaleHit means serve stale (SWR/SIE window).
	StaleHit
	// Bypass means directives forbid caching.
	Bypass
)

// Disposition describes what the caller should do after the Decision.
type Disposition struct {
	Object   *api.Object
	Decision Decision
}

// Evaluate runs the RFC 9111 state machine on a RequestInfo; delegates to the shared evaluate so
// every serving path (header.Map, Peek, RawRequest fast path) decides identically.
func Evaluate(ri RequestInfo, obj *api.Object, now time.Time) Disposition {
	if ri.GetMethod() != "GET" && ri.GetMethod() != "HEAD" {
		return Disposition{Decision: Bypass}
	}

	// No Cache-Control → empty Directives{} is correct: every field absent (RFC 9111 §5.2).
	var reqCC Directives
	if rawCC := ri.Header.Get(header.CacheControl); rawCC != "" {
		reqCC = ParseCacheControl(rawCC)
	}

	// Pragma: no-cache ≡ Cache-Control: no-cache for HTTP/1.0 (RFC 9111 §5.4).
	if !reqCC.NoCache && ri.Header.Get(header.Pragma) == "no-cache" {
		reqCC.NoCache = true
	}

	if reqCC.NoStore {
		return Disposition{Decision: Bypass}
	}
	if obj == nil {
		return evalMiss(reqCC)
	}

	// Inlined objDirectives (the helper exceeds the inline budget; a measured hot-path regression).
	ccStr := obj.CacheControl
	if ccStr == "" {
		ccStr = obj.Header.Get(header.CacheControl)
	}
	respCC := ParseCacheControl(ccStr)
	return evaluate(obj, reqCC, respGateFromDirectives(respCC), now)
}

// respGate is the response-side CC subset the machine branches on: no-cache (must revalidate to
// serve) and must/proxy-revalidate (must not serve stale). Decouples the core from where the
// directives come from — parsed string (Evaluate) or pre-parsed object flags (fast paths).
type respGate struct {
	noCache        bool
	mustRevalidate bool
}

// respGateFromDirectives derives the gate from a parsed response Cache-Control.
func respGateFromDirectives(respCC Directives) respGate {
	return respGate{
		noCache:        respCC.NoCache,
		mustRevalidate: respCC.MustRevalidate || respCC.ProxyRevalidate,
	}
}

// respGateFromObject derives the gate from buildObject's flags (already OR proxy-revalidate).
// Nil-safe: a nil object yields the zero gate.
func respGateFromObject(obj *api.Object) respGate {
	if obj == nil {
		return respGate{}
	}
	return respGate{noCache: obj.RespNoCache, mustRevalidate: obj.RespMustRevalidate}
}

// evaluate is the single RFC 9111 decision core: pre-parsed request directives, the response gate,
// the object — zero allocs. The GET/HEAD check is the caller's (Evaluate/evaluateFast/fast path).
func evaluate(obj *api.Object, reqCC Directives, rg respGate, now time.Time) Disposition {
	if reqCC.NoStore {
		return Disposition{Decision: Bypass}
	}
	if obj == nil {
		return evalMiss(reqCC)
	}

	// RFC 9111 §5.2.1.4/§5.2.2: no-cache either side → revalidate if validators exist, else miss.
	if rg.noCache || reqCC.NoCache {
		if obj.ETag != "" || !obj.LastModified.IsZero() {
			return Disposition{Decision: Revalidate, Object: obj}
		}
		return Disposition{Decision: Miss}
	}

	if freshWithRequestCC(obj, reqCC, now) {
		return Disposition{Decision: Hit, Object: obj}
	}

	// must/proxy-revalidate forbid serving stale (RFC 9111 §5.2.2.3).
	if rg.mustRevalidate {
		return revalidateOrMiss(obj)
	}
	return evalStale(reqCC, obj, now)
}

// objDirectives returns a stored object's parsed directives: the pre-merged CacheControl field
// (set at fill), falling back to the header map for warm/legacy objects. The single definition.
func objDirectives(obj *api.Object) Directives {
	cc := obj.CacheControl
	if cc == "" {
		cc = obj.Header.Get(header.CacheControl)
	}
	return ParseCacheControl(cc)
}

// effectiveOriginAge returns the origin-side Age: the pre-parsed field, else re-parsed header
// (warm-tier/legacy objects whose transient field is zero).
func effectiveOriginAge(obj *api.Object) time.Duration {
	if obj.OriginAge != 0 {
		return obj.OriginAge
	}
	return parseOriginAge(obj.Header)
}

func evalMiss(reqCC Directives) Disposition {
	if reqCC.OnlyIfCached {
		// RFC 9111 §5.2.1.7: only-if-cached → 504 Gateway Timeout.
		return Disposition{Decision: Bypass}
	}
	return Disposition{Decision: Miss}
}

// freshWithRequestCC reports whether obj is fresh enough given request CC: base freshness from
// api.Object.Fresh (single source of truth), narrowed — never extended — by request directives
// (RFC 9111 §5.2.1). OriginAge is NOT re-applied: computeTTL already subtracted it at store time.
func freshWithRequestCC(obj *api.Object, reqCC Directives, now time.Time) bool {
	if !obj.Fresh(now) {
		return false
	}
	if reqCC.MaxAgeSet {
		// current_age = elapsed since store + age already accrued at origin.
		age := now.Sub(obj.StoredAt) + effectiveOriginAge(obj)
		if age > reqCC.MaxAge {
			return false
		}
	}
	if reqCC.MinFreshSet {
		// Remaining lifetime reduces to (StoredAt+TTL)−now: OriginAge cancels (in both terms).
		if obj.StoredAt.Add(obj.TTL).Sub(now) < reqCC.MinFresh {
			return false
		}
	}
	return true
}

// evalStale evaluates the stale path (RFC 9111 §4.2) once freshness failed and the gate ruled out
// must-revalidate: max-stale, SWR, SIE, heuristic freshness. Response CC parsed lazily — off-hit.
func evalStale(reqCC Directives, obj *api.Object, now time.Time) Disposition {
	originAge := effectiveOriginAge(obj)
	if reqCC.MaxStaleSet {
		age := now.Sub(obj.StoredAt) + originAge
		// RFC 9111 §5.2.1.2: stale age = current_age - freshness_lifetime.
		// freshness_lifetime = TTL + originAge (TTL = freshness_lifetime - originAge).
		staleAge := age - (obj.TTL + originAge)
		if staleAge <= reqCC.MaxStale {
			return Disposition{Decision: StaleHit, Object: obj}
		}
	}
	// stale-while-revalidate (RFC 5861 §3): serve stale now; handler revalidates in background.
	if obj.StaleForSWR(now) {
		return Disposition{Decision: StaleHit, Object: obj}
	}
	// stale-if-error (RFC 5861 §4): SIE window, but MUST revalidate first — return Revalidate;
	// the revalidate path serves stale only when the origin errors.
	if obj.StaleForSIE(now) {
		return revalidateOrMiss(obj)
	}
	// Heuristic freshness (RFC 9111 §4.2.2): no explicit freshness at all → MAY serve stale.
	respCC := objDirectives(obj)
	if !respCC.MaxAgeSet && !respCC.SMaxAgeSet && obj.Header.Get(header.Expires) == "" {
		return Disposition{Decision: StaleHit, Object: obj}
	}
	return revalidateOrMiss(obj)
}

func revalidateOrMiss(obj *api.Object) Disposition {
	if obj.ETag != "" || !obj.LastModified.IsZero() {
		return Disposition{Decision: Revalidate, Object: obj}
	}
	return Disposition{Decision: Miss}
}

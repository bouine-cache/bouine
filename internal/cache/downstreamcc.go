package cache

import (
	"strconv"
	"strings"
	"time"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// downstreamSync is the wire value enabling synthesis (DownstreamFreshnessSync, ADR-0063 D3): the
// RFC 9213 field is synthesized on client-facing serves so no downstream CDN trusts content past
// bouine's clock. Cache-Control itself is never mutated (invariant I1; ADR-0011 passthrough).
const downstreamSync = "sync"

// cdcStrict is the strict cap — no clock, no stale window — for serves outside every sanctioned
// staleness window and for stale-clocked 304s (ADR-0063 §Decision point 2): downstream revalidates.
const cdcStrict = "public, max-age=0"

// appendServeCDCLine appends the full "Cdn-Cache-Control: <directives>\r\n" serve line; zero-alloc
// (AGENTS.md §7; SetCanonical copies the bytes, so stack buffers are safe).
func appendServeCDCLine(hbuf []byte, obj *api.Object, now time.Time, result cacheResult) []byte {
	hbuf = append(hbuf, header.CDNCacheControl...)
	hbuf = append(hbuf, ": "...)
	hbuf = appendServeCDCDirectives(hbuf, obj, now, result)
	return append(hbuf, '\r', '\n')
}

// appendServeCDCDirectives appends the serve directive list. Hit: public, max-age=<until wall>
// (+must-revalidate, I2). Revalidated no-cache objects: "public, no-cache" — a clock would license
// unvalidated downstream serving (RFC 9111 §5.2.2.4). Stale: mirror or strict cap (below).
func appendServeCDCDirectives(hbuf []byte, obj *api.Object, now time.Time, result cacheResult) []byte {
	if result == cacheStale {
		return appendStaleMirrorDirectives(hbuf, obj, now)
	}
	if result == cacheRevalidated && obj.RespNoCache {
		return append(hbuf, "public, no-cache"...)
	}
	hbuf = append(hbuf, "public, max-age="...)
	// Wall = (StoredAt+TTL)−now, not TTL−Age: Age folds OriginAge the stored TTL already excludes
	// (computeTTL), so TTL−Age undershoots on responses that arrived pre-aged behind a CDN.
	hbuf = strconv.AppendInt(hbuf, cdcWallRemaining(obj, now), 10)
	if obj.RespMustRevalidate {
		hbuf = append(hbuf, ", must-revalidate"...)
	}
	return hbuf
}

// appendStaleMirrorDirectives appends the stale-serve list: the SWR mirror inside the object's own
// SWR window, the SIE mirror inside SIE, the strict cap outside both (ADR-0063 §Decision point 2) —
// mirroring StaleForSWR/StaleForSIE so only engine-sanctioned serves carry a window.
func appendStaleMirrorDirectives(hbuf []byte, obj *api.Object, now time.Time) []byte {
	if rem := cdcWindowRemaining(obj, obj.StaleWhileRevalidate, now); rem > 0 {
		hbuf = append(hbuf, "public, max-age=0, stale-while-revalidate="...)
		return strconv.AppendInt(hbuf, rem, 10)
	}
	if rem := cdcWindowRemaining(obj, obj.StaleIfError, now); rem > 0 {
		hbuf = append(hbuf, "public, max-age=0, stale-while-revalidate="...)
		return strconv.AppendInt(hbuf, rem, 10)
	}
	return append(hbuf, "public, max-age=0"...)
}

// cdcWallRemaining returns whole seconds until bouine's wall (StoredAt + TTL), floored at zero.
func cdcWallRemaining(obj *api.Object, now time.Time) int64 {
	rem := obj.StoredAt.Add(obj.TTL).Sub(now)
	if rem <= 0 {
		return 0
	}
	return int64(rem / time.Second)
}

// cdcWindowRemaining returns whole seconds left in (StoredAt + TTL + window) − now; negative when
// absent or elapsed. Soft-purged objects (TTL=0, StoredAt reset) measure from the purge.
func cdcWindowRemaining(obj *api.Object, window time.Duration, now time.Time) int64 {
	if window <= 0 {
		return -1
	}
	rem := obj.StoredAt.Add(obj.TTL + window).Sub(now)
	if rem <= 0 {
		return -1
	}
	return int64(rem / time.Second)
}

// appendFillCDCDirectives appends the fill (MISS) list (ADR-0063 D4): max-age=min(origin effective,
// bouine final TTL) plus the origin's revalidation directives; storable no-cache synthesizes
// "public, no-cache" (I2 carve-out) — a clock would admit unvalidated downstream entry.
func appendFillCDCDirectives(hbuf []byte, respCC Directives, originEffective, objTTL time.Duration) []byte {
	if respCC.NoCache {
		return append(hbuf, "public, no-cache"...)
	}
	cdc := objTTL
	if originEffective > 0 && originEffective < cdc {
		cdc = originEffective
	}
	if cdc < 0 {
		cdc = 0
	}
	hbuf = append(hbuf, "public, max-age="...)
	hbuf = strconv.AppendInt(hbuf, int64(cdc/time.Second), 10)
	if respCC.MustRevalidate {
		hbuf = append(hbuf, ", must-revalidate"...)
	}
	if respCC.ProxyRevalidate {
		hbuf = append(hbuf, ", proxy-revalidate"...)
	}
	return hbuf
}

// originEffectiveMaxAge returns the origin's effective freshness: s-maxage, else max-age, else
// Expires−Date, else 0 (FreshnessLifetimeH's precedence) — for the fill cap's min() (ADR-0063 D4).
func originEffectiveMaxAge(respCC Directives, resMap header.Map) time.Duration {
	if respCC.SMaxAgeSet {
		return respCC.SMaxAge
	}
	if respCC.MaxAgeSet {
		return respCC.MaxAge
	}
	expiresAt := parseHTTPDate(resMap.Get(header.Expires))
	if expiresAt.IsZero() {
		return 0
	}
	date := parseHTTPDate(resMap.Get(header.Date))
	if date.IsZero() {
		return 0
	}
	if rem := expiresAt.Sub(date); rem > 0 {
		return rem
	}
	return 0
}

// removeCDCFamily removes the origin's RFC 9213-family and Surrogate-Control lines on sync routes
// (invariant I3: the synthesis is authoritative — never both lines). Passthrough never calls this.
func removeCDCFamily(dst *fasthttp.ResponseHeader) {
	for _, name := range header.CDCFamilyHeaders {
		dst.Del(name)
	}
}

// fillFinalTTLFor computes the fill's final TTL at header time — fillFinalTTL over the origin
// directives and corrected age — threaded into buildObject so cap and stored clock match (P2).
func (h *Handler) fillFinalTTLFor(resMap header.Map, delay time.Duration, parsed parsedResponse, now time.Time) time.Duration {
	originAge := correctedInitialAge(parseOriginAge(resMap), delay, resMap.Get(header.Date), now)
	return h.fp.fillFinalTTL(resMap, parsed.status, parsed.respCC, originAge, now)
}

// isCDCFamilyHeader reports whether k is an RFC 9213-family or Surrogate-Control name (fold-case).
func isCDCFamilyHeader(k string) bool {
	for _, name := range header.CDCFamilyHeaders {
		if strings.EqualFold(k, name) {
			return true
		}
	}
	return false
}

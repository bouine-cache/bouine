package cache

import (
	"time"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/header"
)

// isCDNCCCharForbidden reports b forbidden in a CDN-Cache-Control value (RFC 9213 §2.1: a
// Dictionary Structured Field per RFC 8941 — sf-token keys only).
func isCDNCCCharForbidden(b byte) bool {
	return b == '&' || b == '@' || b == '[' || b == ']' || b == '{' || b == '}' || b == '"'
}

// hasMeaningfulCDNCCDirective reports a caching-relevant directive in d; empty/unparseable
// targeted fields behave as absent (RFC 9213 §2.1).
func hasMeaningfulCDNCCDirective(d Directives) bool {
	return d.MaxAgeSet || d.SMaxAgeSet || d.NoStore || d.Private || d.NoCache
}

// cdnCacheControl returns the effective shared-cache directives per RFC 9213: CDN-Cache-Control
// takes precedence when present; empty or unparseable targeted fields are ignored (§2.1).
func cdnCacheControl(respHeader header.Map) (Directives, bool) {
	v := respHeader.GetAll(header.CDNCacheControl)
	if v == "" {
		return Directives{}, false
	}
	// Non-sf-token chars = parse failure: ignore the field entirely, fall back to CC (§2.1).
	for _, b := range []byte(v) {
		if b < 0x21 || b > 0x7e {
			continue // spaces / commas are legal separators
		}
		if isCDNCCCharForbidden(b) {
			// Quoted strings can't be sf-integers (§2.1 durations) — parse failure.
			return Directives{}, false
		}
	}
	d := ParseCacheControl(v)
	// No meaningful directives → treat as absent (§2.1).
	if !hasMeaningfulCDNCCDirective(d) {
		return Directives{}, false
	}
	return d, true
}

// IsCacheable determines whether an origin response should be stored; neg enables per-status
// negative caching for error statuses.
func IsCacheable(status int, reqHeader, respHeader header.Map, neg *StatusTTL) bool {
	// A 304 satisfies no later request (RFC 9110 §15.4.5): storing one from a miss fetch would
	// serve bare 304s to unconditional clients. Revalidation paths consume their 304s pre-gate.
	if status == fasthttp.StatusNotModified {
		return false
	}
	// CDN-Cache-Control overrides CC for shared-cache decisions (RFC 9213).
	var respCC Directives
	var hasCDN bool
	if cdnCC, ok := cdnCacheControl(respHeader); ok {
		respCC = cdnCC
		hasCDN = true
	} else {
		respCC = ParseCacheControl(respHeader.GetAll(header.CacheControl))
	}

	if isCacheBlocked(status, respCC, hasCDN, reqHeader, respHeader) {
		return false
	}

	// Explicit freshness.
	if respCC.MaxAgeSet || respCC.SMaxAgeSet {
		return true
	}

	// Valid Expires counts as explicit freshness; invalid Expires must not prevent
	// heuristics (RFC 9111 §4.2.1: don't use invalid Expires in calculations).
	if exp := respHeader.Get(header.Expires); exp != "" {
		if !parseHTTPDate(exp).IsZero() {
			return true
		}
	}

	// Heuristic: Last-Modified + a heuristically-cacheable status (RFC 9111 §4.2.2); public
	// opts unknown statuses (e.g. 599) in too.
	if respHeader.Get(header.LastModified) != "" && (isHeuristicStatus(status) || respCC.Public) {
		return true
	}

	// no-cache forbids reuse without validation, not storage (RFC 9111 §5.2.2.4/§3): a
	// validator-bearing no-cache response is storable at zero freshness; errors stay with neg.
	if respCC.NoCache && respHeader.Get(header.ETag) != "" && isHeuristicStatus(status) {
		return true
	}

	// Negative caching: error responses with a configured TTL.
	if neg.Cacheable(status) {
		return true
	}

	// RFC 9111 §4: a POST response MAY be stored with explicit freshness — covered above.

	return false
}

// IsCacheableWithDefault extends IsCacheable with the operator default-TTL fallback (nginx
// proxy_cache_valid semantics): freshness-less but unblocked heuristically-cacheable responses
// become eligible when ttl_default > 0. All RFC 9111 blocking directives still apply.
func IsCacheableWithDefault(status int, reqHeader, respHeader header.Map, neg *StatusTTL, defaultTTL time.Duration) bool {
	if IsCacheable(status, reqHeader, respHeader, neg) {
		return true
	}
	if defaultTTL <= 0 {
		return false
	}
	var respCC Directives
	var hasCDN bool
	if cdnCC, ok := cdnCacheControl(respHeader); ok {
		respCC = cdnCC
		hasCDN = true
	} else {
		respCC = ParseCacheControl(respHeader.GetAll(header.CacheControl))
	}
	if isCacheBlocked(status, respCC, hasCDN, reqHeader, respHeader) {
		return false
	}
	// Heuristically-cacheable statuses only: operator defaults never silently cache errors.
	return isHeuristicStatus(status)
}

// parsedResponse holds pre-parsed directives, avoiding up to 6 re-parses per miss.
type parsedResponse struct {
	reqHeader  header.Map
	respHeader header.Map
	respCC     Directives
	status     int
	hasCDN     bool
}

// newParsedResponse parses Cache-Control/CDN-Cache-Control exactly once.
func newParsedResponse(status int, reqHeader, respHeader header.Map) parsedResponse {
	p := parsedResponse{
		status:     status,
		reqHeader:  reqHeader,
		respHeader: respHeader,
	}
	if cdnCC, hasCDN := cdnCacheControl(respHeader); hasCDN {
		p.respCC = cdnCC
		p.hasCDN = hasCDN
	} else {
		p.respCC = ParseCacheControl(respHeader.GetAll(header.CacheControl))
	}
	return p
}

// isCacheable is the zero-reparse path for callers holding pre-parsed directives.
func (p *parsedResponse) isCacheable(neg *StatusTTL) bool {
	// 304s are never storable (RFC 9110 §15.4.5 — see IsCacheable).
	if p.status == fasthttp.StatusNotModified {
		return false
	}
	if isCacheBlocked(p.status, p.respCC, p.hasCDN, p.reqHeader, p.respHeader) {
		return false
	}
	if p.respCC.MaxAgeSet || p.respCC.SMaxAgeSet {
		return true
	}
	if exp := p.respHeader.Get(header.Expires); exp != "" {
		if !parseHTTPDate(exp).IsZero() {
			return true
		}
	}
	if p.respHeader.Get(header.LastModified) != "" && (isHeuristicStatus(p.status) || p.respCC.Public) {
		return true
	}
	// Validator-bearing no-cache storable at zero freshness (RFC 9111 §5.2.2.4/§3).
	if p.respCC.NoCache && p.respHeader.Get(header.ETag) != "" && isHeuristicStatus(p.status) {
		return true
	}
	return neg.Cacheable(p.status)
}

// explicitlyFresh reports an Expires or max-age/s-maxage lifetime.
func (p *parsedResponse) explicitlyFresh() bool {
	if p.respCC.MaxAgeSet || p.respCC.SMaxAgeSet {
		return true
	}
	exp := p.respHeader.Get(header.Expires)
	return exp != "" && !parseHTTPDate(exp).IsZero()
}

// isCacheableWithDefault adds the operator default-TTL fallback over pre-parsed directives.
func (p *parsedResponse) isCacheableWithDefault(neg *StatusTTL, defaultTTL time.Duration) bool {
	if p.isCacheable(neg) {
		return true
	}
	if defaultTTL <= 0 {
		return false
	}
	if isCacheBlocked(p.status, p.respCC, p.hasCDN, p.reqHeader, p.respHeader) {
		return false
	}
	return isHeuristicStatus(p.status)
}

func isCacheBlocked(status int, respCC Directives, hasCDN bool, reqHeader, respHeader header.Map) bool {
	// must-understand MAY store despite no-store, but only for understood statuses (§5.2.2.3).
	if respCC.NoStore {
		if !respCC.MustUnderstand || !isUnderstoodStatus(status) {
			return true
		}
	}
	if respCC.Private {
		return true
	}
	// Pragma only on the plain-CC path: CDN-CC replaces CC semantics entirely.
	if !hasCDN {
		if isBlockedByPragma(respCC, respHeader) {
			return true
		}
	}
	// Vary:* always fails to match (RFC 9111 §4.1); bouine refuses storage outright — this
	// is the sole gate (VariantKey returns primary for Vary:*, a no-op).
	if hasVaryStar(respHeader) {
		return true
	}
	if isBlockedByClientState(respCC, respHeader) {
		return true
	}
	if reqHeader.Get(header.Authorization) != "" {
		if !respCC.Public && !respCC.MustRevalidate && !respCC.SMaxAgeSet {
			return true
		}
	}
	return false
}

func isBlockedByPragma(respCC Directives, h header.Map) bool {
	// Pragma: no-cache blocks only without freshness info (RFC 9111 §5.4).
	return h.Get(header.Pragma) == "no-cache" &&
		!respCC.MaxAgeSet && !respCC.SMaxAgeSet &&
		h.Get(header.Expires) == "" &&
		h.Get(header.LastModified) == ""
}

func hasVaryStar(h header.Map) bool {
	// GetAll: Vary lines combine (RFC 9110 §5.2) — a "*" on any line blocks. Get missed
	// split lines (vary-syntax-empty-star-lines).
	return varyContainsStar(h.GetAll(header.Vary))
}

func isBlockedByClientState(respCC Directives, h header.Map) bool {
	if !clientStateInMap(h) {
		return false
	}
	// Set-Cookie/Set-Login (same per-user session state, ADR-0067) block unless explicitly fresh.
	return !respCC.MaxAgeSet && !respCC.SMaxAgeSet
}

// clientStateInMap reports a client-state header (ADR-0067): Set-Cookie (RFC 6265 §4.1) or
// Set-Login. Session-minted: never stored unstripped, never handed to another caller in-flight.
func clientStateInMap(m header.Map) bool {
	return m.Get(header.SetCookie) != "" || m.Get(header.SetLogin) != ""
}

// clientStateInFastHTTP is clientStateInMap over a raw fasthttp header (zero-alloc Peek).
func clientStateInFastHTTP(hdr *fasthttp.ResponseHeader) bool {
	return len(hdr.Peek(header.SetCookie)) > 0 || len(hdr.Peek(header.SetLogin)) > 0
}

// carriesClientState is clientStateInMap over a headerLookup; the in-flight sharing gates
// read it before handing a fetchResult to another caller (ADR-0067).
func carriesClientState(hl headerLookup) bool {
	return hl.Has(header.SetCookie) || hl.Has(header.SetLogin)
}

// isUnderstoodStatus reports an explicitly enumerated status this cache understands (RFC 9111
// §5.2.2.3 must-understand).
func isUnderstoodStatus(status int) bool {
	switch status {
	case 200, 203, 204, 206,
		300, 301, 302, 303, 304, 307, 308,
		400, 401, 403, 404, 405, 406, 408, 409, 410, 411, 412, 413, 414, 415, 416,
		500, 501, 502, 503, 504:
		return true
	}
	return false
}

// isHeuristicStatus reports a status permitting heuristic freshness (RFC 9110 §15); conservative,
// 5xx excluded — origin errors must not be silently cached.
func isHeuristicStatus(status int) bool {
	switch status {
	case 200, 203, 204, 206,
		300, 301, 308,
		404, 405, 410, 414, 501:
		return true
	}
	return false
}

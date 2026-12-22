// Package header defines the canonical string constants for every HTTP
// header name used by bouine. Centralising these in one place eliminates
// typo-prone string literals scattered across packages and makes header
// usage greppable.
//
// All constants use the canonical HTTP header name casing as registered
// in the IANA Message Headers registry. Go's [net/http] canonicalises
// header names on access (Get/Set/Add/Del), so comparisons are
// case-insensitive at runtime — but using these constants ensures
// consistent spelling in logs, metrics, and documentation.
//
// The package is a leaf: it imports nothing from internal/ and may be
// imported by any layer.
package header

// Standard HTTP request and response headers defined in RFC 9110
// (HTTP Semantics) and related specifications.
const (
	// Accept — RFC 9110 §12.5.1. Media types acceptable in the response.
	Accept = "Accept"

	// AcceptEncoding — RFC 9110 §12.5.3. Acceptable content encodings.
	AcceptEncoding = "Accept-Encoding"

	// AcceptLanguage — RFC 9110 §12.5.4. Preferred natural languages.
	AcceptLanguage = "Accept-Language"

	// Authorization — RFC 9110 §11.6.2. Credentials for HTTP authentication.
	Authorization = "Authorization"

	// ContentEncoding — RFC 9110 §8.4. Content codings applied to the
	// representation body.
	ContentEncoding = "Content-Encoding"

	// ContentLength — RFC 9110 §8.6. Length of the representation body
	// in octets.
	ContentLength = "Content-Length"

	// ContentLocation — RFC 9110 §8.5. URI reference for the resource
	// enclosed in the message.
	ContentLocation = "Content-Location"

	// ContentRange — RFC 9110 §14.4. Byte range of the representation
	// returned in a 206 Partial Content response.
	ContentRange = "Content-Range"

	// ContentType — RFC 9110 §8.3. Media type of the representation.
	ContentType = "Content-Type"

	// Date — RFC 9110 §6.6.1. Date and time at which the message
	// originated.
	Date = "Date"

	// ETag — RFC 9110 §8.8.3. Identifier for a specific version of a
	// resource. Stored in canonical form ("Etag") to match Go's
	// textproto.CanonicalMIMEHeaderKey so it can be used directly as an
	// http.Header map key without .Set()/.Get() canonicalization.
	ETag = "Etag"

	// Expires — RFC 9111 §5.3 (freshness calculation §4.2.1). Date/time after which
	// the response is considered stale.
	Expires = "Expires"

	// Host — RFC 9110 §7.2. Target URI host and port (also sent as a
	// header in HTTP/1.1).
	Host = "Host"

	// IfModifiedSince — RFC 9110 §13.1.3. Conditional request: 304 if
	// not modified since the given date.
	IfModifiedSince = "If-Modified-Since"

	// IfNoneMatch — RFC 9110 §13.1.2. Conditional request: 304 if the
	// current representation matches the given ETag.
	IfNoneMatch = "If-None-Match"

	// LastModified — RFC 9110 §8.8.2. Date and time the representation
	// was last modified.
	LastModified = "Last-Modified"

	// Location — RFC 9110 §10.2.2. Target resource URI for a redirect.
	Location = "Location"

	// Pragma — RFC 9111 §5.4 (obsoleted). Obsolete implementation-defined directives
	// (still used for "no-cache" in legacy clients).
	Pragma = "Pragma"

	// Range — RFC 9110 §14.2. Request a range of the representation.
	Range = "Range"

	// IfRange — RFC 9110 §13.1.5. Apply the Range only if the
	// representation is unchanged.
	IfRange = "If-Range"

	// RetryAfter — RFC 9110 §10.2.3. Time to wait before retrying a
	// request.
	RetryAfter = "Retry-After"

	// UserAgent — RFC 9110 §12.5.4. User agent initiating the request.
	// Client-controlled, spoofable input: bouine reads it only for the
	// per-route cache.bypass_on_user_agent opt-in (issue #771,
	// ADR-0055) and observability — never as a trust signal.
	UserAgent = "User-Agent"

	// Cookie — RFC 6265 §4.2. Request cookie. May appear multiple
	// times; the cache-bypass guard (ADR-0054) treats presence of any
	// value as the bypass trigger. The canonical MIME form is "Cookie"
	// (fasthttp canonicalizes identically).
	Cookie = "Cookie"

	// SetCookie — RFC 6265 §4.1. Response cookie. May appear multiple
	// times.
	SetCookie = "Set-Cookie"

	// SetLogin — WICG Sign-In Cookies proposal (wicg/sign-in-cookies).
	// Response header (`logged-in` / `logged-out`) announcing the
	// requester's login state in a credentialed fetch. Like Set-Cookie,
	// the value is per-user session state: a shared cache must never
	// serve one client's Set-Login to another (ADR-0067). Canonical
	// MIME form, as SetCookie.
	SetLogin = "Set-Login"

	// Warning — obsoleted by RFC 9111 §5.5 (formerly RFC 7234 §5.5). Additional information about
	// the status of a message.
	Warning = "Warning"

	// WWWAuthenticate — RFC 9110 §11.6.1. Challenge for HTTP authentication
	// in a 401 response.
	WWWAuthenticate = "WWW-Authenticate"
)

// Cache-specific headers defined in RFC 9111 (HTTP Caching) and related
// specifications.
const (
	// Age — RFC 9111 §5.1. The age of the response in seconds
	// (time since origin server generated it).
	Age = "Age"

	// CacheControl — RFC 9111 §5.2. Directives for
	// caches along the request/response path.
	CacheControl = "Cache-Control"

	// CDNCacheControl — RFC 9213 §3. Targeted cache directives that
	// override Cache-Control for shared caches. The canonical MIME form
	// is "Cdn-Cache-Control" (first letter uppercase, rest lowercase per
	// word); using this constant avoids canonicalize allocations on every
	// header lookup.
	CDNCacheControl = "Cdn-Cache-Control"

	// CloudflareCDNCacheControl — Cloudflare's vendor-prefixed RFC 9213
	// field. It outranks CDNCacheControl in Cloudflare's documented
	// precedence. Canonical MIME form, as above.
	CloudflareCDNCacheControl = "Cloudflare-Cdn-Cache-Control"

	// SurrogateControl — RFC 9213 §3.6 (surrogate control). Honored by
	// Fastly ahead of s-maxage/max-age; forwarded to and understood by
	// other CDNs that implement the RFC 9213 family. Canonical MIME form.
	SurrogateControl = "Surrogate-Control"

	// Vary — RFC 9110 §12.5.5. Request header fields that a cache must
	// include in the cache key to select the correct variant.
	Vary = "Vary"
)

// CDCFamilyHeaders lists the RFC 9213 targeted-cache-control family plus
// Surrogate-Control — the response headers a downstream CDN may honor in
// preference to Cache-Control (ADR-0063). Under
// downstream_freshness: sync these lines are replaced by bouine's own
// synthesized CDN-Cache-Control; under passthrough they forward
// byte-for-byte.
var CDCFamilyHeaders = []string{
	CDNCacheControl,
	CloudflareCDNCacheControl,
	SurrogateControl,
}

// Surrogate-key headers used by different CDN dialects for grouped
// invalidation. The first non-empty header wins when parsing.
const (
	// SurrogateKey — Fastly dialect for grouped invalidation labels.
	SurrogateKey = "Surrogate-Key"

	// CacheTag — Cloudflare dialect for grouped invalidation labels.
	CacheTag = "Cache-Tag"

	// XCacheTags — Varnish dialect for grouped invalidation labels.
	XCacheTags = "X-Cache-Tags"
)

// SurrogateKeyHeaders lists the response header names that different CDN
// dialects use to carry surrogate keys (Fastly: Surrogate-Key, Cloudflare:
// Cache-Tag, Varnish: X-Cache-Tags). The first non-empty header wins.
var SurrogateKeyHeaders = []string{
	SurrogateKey,
	CacheTag,
	XCacheTags,
}

// Hop-by-hop headers defined in RFC 9110 §7.6.1. These headers must be
// stripped when forwarding messages through a proxy because they apply
// only to a single transport-level connection.
const (
	// Connection — RFC 9110 §7.6.1. Controls hop-by-hop options and
	// lists headers to remove when forwarding.
	Connection = "Connection"

	// KeepAlive — Obsolete hop-by-hop header for persistent connections.
	KeepAlive = "Keep-Alive"

	// TE — RFC 9110 §10.1.4. Transfer codings acceptable in the request.
	TE = "TE"

	// Trailer — RFC 9110 §6.6.2. Header fields present in the trailer
	// of a chunked message.
	Trailer = "Trailer"

	// TransferEncoding — RFC 9112 §6.1. How the message body is
	// encoded for transfer (e.g. "chunked").
	TransferEncoding = "Transfer-Encoding"

	// Upgrade — RFC 9110 §7.8. Request to upgrade to a different
	// protocol on the same connection.
	Upgrade = "Upgrade"

	// ProxyConnection — non-standard but widely sent hop-by-hop header
	// (RFC 9110 §7.6.1 spirit); never forwarded to the origin.
	ProxyConnection = "Proxy-Connection"
)

// Bouine-specific custom headers. These carry internal metadata between
// bouine nodes or are set on responses to expose cache state to clients.
const (
	// XCache — bouine's cache result header set on every served
	// response: "HIT", "MISS", "STALE", "BYPASS", or "REVALIDATED".
	XCache = "X-Cache"

	// XCacheSourceLegacy — the pre-removal wire name of the served-source
	// header. bouine no longer emits X-Cache-Source (the source rides the
	// XBouineSource UserValue), but origin responses may still carry it,
	// so proxy-copy loops must keep filtering it out to prevent spoofing
	// a stale client-visible attribution header.
	XCacheSourceLegacy = "X-Cache-Source"

	// XBouineHost — stored on cached objects to record the request Host
	// at storage time. Used by ban/purge predicates and the dashboard.
	XBouineHost = "X-Bouine-Host"

	// XBouinePath — stored on cached objects to record the request URL
	// path at storage time. Used by ban/purge predicates and the
	// dashboard.
	XBouinePath = "X-Bouine-Path"

	// XBouineRange — stored on a cached 206 with the request Range that
	// fetched it. The partial is served only to a request repeating that
	// Range.
	XBouineRange = "X-Bouine-Range"

	// XBouineRoute — dashboard attribution key. The router sets the
	// matched route's label under this name as a fasthttp UserValue
	// (not a wire header); the metrics middleware deletes the inbound
	// header form. Prometheus metrics carry upstream_pool instead.
	XBouineRoute = "X-Bouine-Route"

	// XBouinePool — Prometheus attribution key. The router sets the
	// serving route's upstream pool under this name as a fasthttp
	// UserValue (not a wire header); the middleware uses it as the
	// upstream_pool label. The inbound header form is forwarded
	// verbatim: nothing reads it, and stripping would cost a
	// per-request header scan.
	XBouinePool = "X-Bouine-Pool"

	// XBouineTrafficClass — the router sets the request's traffic
	// class under this name as a fasthttp UserValue (not a wire
	// header); the value comes from the configured classifier, never
	// from request input. The middleware reads the UserValue only.
	XBouineTrafficClass = "X-Bouine-Traffic-Class"

	// XBouineSource — the cache layer sets the served response's
	// source (hot/warm/peer/near/origin, or empty for bouine-synthesized
	// responses) under this name as a fasthttp UserValue (not a wire
	// header); the metrics middleware reads the UserValue as the
	// source label. Keeping it off the wire removes a per-request
	// header write from every served response.
	XBouineSource = "X-Bouine-Source"

	// BouineHop — carries the current peer-fetch hop count for cluster
	// loop detection.
	BouineHop = "Bouine-Hop"

	// XBouineClusterVersion — carries the cluster protocol version for
	// negotiation during rolling upgrades.
	XBouineClusterVersion = "X-Bouine-Cluster-Version"

	// HXTrigger — htmx trigger header. Set on dashboard responses to
	// tell the client to fire a client-side event (e.g. "refreshOpsLog").
	HXTrigger = "HX-Trigger"
)

// Client-identity forwarding headers (issue #769). These are the
// industry-standard (non-RFC) X-Forwarded dialect plus the RFC 9110 §7.6.3
// Via header. bouine appends or sets them per route on origin-bound
// requests only; client-supplied values are untrusted input (threat-model
// T04) — appended to, never parsed or acted upon.
const (
	// XForwardedFor — comma-separated chain of the addresses each
	// forwarding hop received the request from. bouine appends the
	// address of its immediate peer (the edge), never the client IP it
	// cannot verify (RFC-unofficial, Varnish/nginx semantics).
	XForwardedFor = "X-Forwarded-For"

	// XForwardedProto — the scheme bouine received the request on
	// (https on a TLS listener, http otherwise). Not the scheme used
	// towards the origin.
	XForwardedProto = "X-Forwarded-Proto"

	// XForwardedHost — the Host header of the request as bouine
	// received it, so origins behind host-rewriting pools can generate
	// correct absolute URLs (relevant to cache.key.include_host: false).
	XForwardedHost = "X-Forwarded-Host"

	// Via — RFC 9110 §7.6.3. Appended by bouine as "1.1 bouine" for
	// loop detection, complementing the internal Bouine-Hop count.
	Via = "Via"
)

// XForwardedAuthorization carries the bouine admin bearer credential
// when a request arrives through the Kubernetes API-server
// services/proxy subresource: the API server owns and strips the
// Authorization header for its own authentication, so the CLI moves
// the bouine token here. Trusted by the admin server only on requests
// tagged as proxied (viaProxyKey), never on direct traffic.
const XForwardedAuthorization = "X-Forwarded-Authorization"

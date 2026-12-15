package cache

import (
	"net/url"
	"strings"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// NominalAcceptEncoding is the Accept-Encoding `bouine explain` simulates (issue #814): the browser
// dialect every realistic br-capable client sends; admin-plane display only, never the data plane.
const NominalAcceptEncoding = "gzip, deflate, br, zstd"

// EncodingBucket reports the content-coding bucket the data plane negotiates for an Accept-Encoding
// value (see encodingBucket); exported for the explain plane (issue #814) so labels cannot drift.
func EncodingBucket(v string) string {
	return encodingBucket(v)
}

// CacheableWithRouteDefaults reports whether this route would store the response: the same
// IsCacheableWithDefault call the fill path makes. Read-only; explain re-derives (issue #814).
func (h *Handler) CacheableWithRouteDefaults(status int, reqHeader, respHeader header.Map) bool {
	return IsCacheableWithDefault(status, reqHeader, respHeader, h.fp.neg, h.fp.defaultTTL)
}

// PoolName returns the route's upstream pool name, "" for pool-less routes (issue #814).
func (h *Handler) PoolName() string {
	return h.poolName
}

// VariantsOf returns the live variant keys tracked for primaryKey (the variantSets index, no store
// access), unordered; read-only introspection for the admin plane (issue #814). Unstable.
func (h *Handler) VariantsOf(primaryKey api.Key) []api.Key {
	h.variantMu.Lock()
	set := h.variantSets[primaryKey]
	var out []api.Key
	if len(set) > 0 {
		out = make([]api.Key, 0, len(set))
		for k := range set {
			out = append(out, k)
		}
	}
	h.variantMu.Unlock()
	return out
}

// StrippedParamNames returns the query-parameter names the policy strips from rawQuery, in
// first-appearance order, deduplicated — the same decision the data plane applies (issue #814).
func (p *KeyPolicy) StrippedParamNames(rawQuery string) []string {
	if p == nil || !p.HasQueryPolicy() || rawQuery == "" {
		return nil
	}
	params, _ := url.ParseQuery(rawQuery)
	order := make([]string, 0, len(params))
	for s := rawQuery; s != ""; {
		var seg string
		if i := strings.IndexByte(s, '&'); i >= 0 {
			seg, s = s[:i], s[i+1:]
		} else {
			seg, s = s, ""
		}
		k, _, _ := strings.Cut(seg, "=")
		if decoded, err := url.QueryUnescape(k); err == nil {
			k = decoded
		}
		if _, dup := containsParam(order, k); !dup {
			order = append(order, k)
		}
	}
	var out []string
	for _, k := range order {
		if p.shouldStripParamDecoded(k, params[k]) {
			out = append(out, k)
		}
	}
	return out
}

func containsParam(names []string, k string) (int, bool) {
	for i, n := range names {
		if n == k {
			return i, true
		}
	}
	return 0, false
}

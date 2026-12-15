package cache

import (
	"bytes"
	"encoding/binary"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// collapseDenied: Authorization, Cookie, or an unsafe method ⇒ never share a flight (ADR-0052/0054)
// — sharing is not storage (RFC 9111 §3.5): followers receive the leader's bytes ungated. A strict
// Credential-keyed partitioning is rejected: same Authorization does not prove interchangeability.
func collapseDenied(ri RequestInfo) bool {
	// A mutation never parks on someone else's flight; checked alloc-free (avoid GetMethod).
	if ri.Method != "" {
		if isInvalidating(ri.Method) {
			return true
		}
	} else if len(ri.methodBytes) > 0 && isInvalidatingBytes(ri.methodBytes) {
		return true
	}
	return ri.Header.Get(header.Authorization) != "" ||
		ri.Header.Get(header.Cookie) != ""
}

// collapseFlightKey: the fetch-park key; api.Key{} = fetch alone (ADR-0057). Stored object or
// variant-miss → the lookup key (the origin's declaration, RFC 9110 §12.5.5); declared dimensions →
// hashed as the storage variant key (ADR-0046); no declaration → refuse (Vary unknowable pre-fill).
func collapseFlightKey(h *Handler, primaryKey, lookupKey api.Key, obj *api.Object, ri RequestInfo) api.Key {
	if obj != nil || primaryKey != lookupKey {
		// Warm or variant-miss flight: the lookup key already encodes
		// the origin's declared surface.
		return lookupKey
	}
	if !h.policy.hasFlightDimensions() {
		// Cold flight, no declaration, no stored evidence: refuse.
		return api.Key{}
	}
	// Cold flight on a declared-dimensions route.
	vk := variantKeyCore(primaryKey, h.policy.flightVary(), mapVarySrc{flightHeaders(h, ri)}, h.policy)
	if vk == primaryKey {
		// Declared list empty or fully excluded: the primary key is
		// already a faithful flight identity.
		return primaryKey
	}
	return vk
}

// flightHeaders snapshots the declared include_headers (plus Cookie under cookie keying) into a
// fresh header.Map for the flight-key hash — fresh because other callers may still be mutating
// their maps while mapVarySrc.getValue runs.
func flightHeaders(h *Handler, ri RequestInfo) header.Map {
	policy := h.policy
	m := header.NewMap(len(policy.includeHeaders) + 1)
	for _, f := range policy.includeHeaders {
		m.Set(f, ri.Header.Get(f))
	}
	if policy.hasCookieKeying() {
		m.Set(header.Cookie, ri.Header.CookieAll())
	}
	return m
}

// fillFlightSuffix XORs a cache key into the fill-flight space so fill flights never collide with
// byte-handoff flights; the XOR is a bijection, so collisions are as (un)likely as any two keys.
const fillFlightSuffix uint64 = 0x66696c6c // "fill" in ASCII

// fillFlightKey moves primaryKey into the fill-flight key space.
func fillFlightKey(primaryKey api.Key) api.Key {
	k := primaryKey
	binary.BigEndian.PutUint64(k[:8], binary.BigEndian.Uint64(k[:8])^fillFlightSuffix)
	return k
}

// headFlightKey XORs a byte-handoff flight key into the HEAD-led space (headRevalKeySuffix's
// inflight-table analogue; bijection, disjoint from fillFlightKey): a HEAD-led flight's bodyless
// result must never reach a GET follower — the #752 poisoning shape. HEAD collapses with HEAD.
func headFlightKey(flightKey api.Key) api.Key {
	k := flightKey
	binary.BigEndian.PutUint64(k[:8], binary.BigEndian.Uint64(k[:8])^headRevalKeySuffix)
	return k
}

// headFlightMethod is the byte form of "HEAD" for isHeadFlight.
var headFlightMethod = []byte("HEAD")

// isHeadFlight reports a HEAD request, in whichever form RequestInfo carries the method.
func isHeadFlight(ri RequestInfo) bool {
	if ri.Method != "" {
		return ri.Method == "HEAD"
	}
	return len(ri.methodBytes) > 0 && bytes.Equal(ri.methodBytes, headFlightMethod)
}

// fetchFlightKey derives the miss's flight key; true = fill flight (ADR-0066). The one change from
// ADR-0057: the anonymous, safe, cold include-free miss now parks a fill flight on the primary key.
// Byte-handoff flights are method-split (#752); personal/unsafe never share (ADR-0052/0054).
func fetchFlightKey(h *Handler, primaryKey, lookupKey api.Key, obj *api.Object, ri RequestInfo) (api.Key, bool) {
	if collapseDenied(ri) {
		// Personal requests and unsafe methods never share a flight (ADR-0052/0054).
		return api.Key{}, false
	}
	sfKey := collapseFlightKey(h, primaryKey, lookupKey, obj, ri)
	if sfKey != (api.Key{}) {
		if isHeadFlight(ri) {
			sfKey = headFlightKey(sfKey)
		}
		// Byte hand-off under the ADR-0057 proven-key rule, split by leading method.
		return sfKey, false
	}
	// The follower NEVER receives the leader's bytes (ADR-0066): it waits for the store to settle,
	// then re-enters the pipeline through the sequential gates (variant selection, RFC 9111 §3.5
	// storage, freshness, conditionals). Method-mixed is safe: no bytes are ever handed off.
	return fillFlightKey(primaryKey), true
}

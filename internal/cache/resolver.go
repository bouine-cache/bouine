package cache

import (
	"context"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"

	"github.com/valyala/fasthttp"
)

// buildResolver derives the primary-key Vary resolver from the stored variant (ADR-0068): same
// headers and validators, no body — a second body copy doubled every Vary page's hot RAM (#824).
func buildResolver(variant *api.Object, primaryKey api.Key) *api.Object {
	resolver := variant.CloneForReturn(nil)
	resolver.Key = primaryKey
	// Blank by protocol: primary-key entries are never variants — the peer-fetch and fast-path
	// gates classify resolvers by the blank VaryKey (a streamed fill once leaked through them).
	resolver.VaryKey = ""
	resolver.Body = nil
	resolver.BodySize = 0
	// Names the mirrored variant; coherent by construction — a 304 freshening never changes a body.
	resolver.PairedKey = variant.Key
	return resolver
}

// shouldRegisterRefresh: Vary resolvers never register (ADR-0068) — refreshing the primary key
// would re-store a body there, resurrecting #824; the mirror variant refreshes on its own cycle.
// URI-less requests never register either (peer puts, #509): an empty url is a failure loop.
func (h *Handler) shouldRegisterRefresh(obj *api.Object, ri RequestInfo) bool {
	return h.refreshBeforeExpiry && obj.TTL >= minRefreshTTL && !obj.IsVaryResolver() &&
		ri.GetURI() != ""
}

// isPeerResolverMetadata reports a peer-fetched metadata-only Vary resolver (ADR-0068): an owner's
// answer to a bare primary-key ask. Legacy resolvers carrying bodies are withheld over the wire.
func isPeerResolverMetadata(obj *api.Object) bool {
	return obj.IsVaryResolver() && len(obj.Body) == 0
}

// transferredResolver returns the H1 fast path's fetched resolver (ADR-0068) for reuse by this
// request's slow path — only when obj == nil and xfer.Key == lookupKey: the ask must be the
// identical question (a variant-miss ask or a stored-object ask is a different question).
func transferredResolver(ctx *fasthttp.RequestCtx, obj *api.Object, lookupKey api.Key) *api.Object {
	if obj != nil {
		return nil
	}
	xfer, ok := ctx.UserValue(api.OwnerResolverContextKey).(*api.Object)
	if !ok || xfer == nil || !isPeerResolverMetadata(xfer) || xfer.Key != lookupKey {
		return nil
	}
	return xfer
}

// configDerivedVary returns the KeyPolicy-determined Vary list (ADR-0071): include_headers ∪
// cookie-presence, precomputed, normalized as effectiveVary. Non-empty only on variant-keying
// routes; an origin declaring extra Vary → 404 → two-step fallback, never a wrong body (ADR-0068).
func configDerivedVary(policy *KeyPolicy) string {
	if policy == nil {
		return ""
	}
	return policy.derivedVary
}

// serveResolverPeerVariant completes the two-step variant resolution (ADR-0068): step one fetched
// the resolver; this step asks the variant's owner. Any miss/rejection falls back to the ordinary
// origin fill — the resolver metadata is an optimization, never a requirement.
func (h *Handler) serveResolverPeerVariant(ctx *fasthttp.RequestCtx, primaryKey api.Key, resolver *api.Object, now time.Time, ri RequestInfo) bool {
	if !h.serveDerivedPeerVariant(ctx, primaryKey, resolver.VaryValue, now, ri) {
		return false
	}
	// Count completions only: rejection/stale is not convergence (zero = origin instead, ADR-0068).
	if h.onResolverTwoStep != nil {
		h.onResolverTwoStep()
	}
	return true
}

// serveDerivedPeerVariant is the step-two body shared by the wire-resolved two-step and the
// config-derived single ask (ADR-0071): derive the variant key for this request's headers and ask
// the variant's owner; a miss returns false for the caller's ordinary fallback.
func (h *Handler) serveDerivedPeerVariant(ctx *fasthttp.RequestCtx, primaryKey api.Key, varyValue string, now time.Time, ri RequestInfo) bool {
	vk := VariantKey(primaryKey, varyValue, ri.Header, h.policy)
	if vk == primaryKey {
		// Vary collapsed to the primary key: the resolver is metadata-only, nothing servable.
		return false
	}
	assertion := BuildVaryKey(varyValue, ri.Header, h.policy)
	if assertion == "" {
		return false
	}
	variant := h.getVariantForResolution(ctx, vk, assertion)
	if variant == nil {
		return false
	}
	// servePeerHit never stores; a local variant is served as-is ("peer" mislabels the cold path).
	return h.servePeerHit(ctx, vk, variant, now, ri)
}

func (h *Handler) getVariantForResolution(ctx context.Context, vk api.Key, assertion string) *api.Object {
	owner, isLocal := h.ownerFn(vk)
	if isLocal {
		variant, _, _ := h.store.Get(ctx, vk)
		return variant
	}
	variant, err := h.peerFetch(ctx, owner, vk, assertion)
	if err != nil {
		return nil
	}
	return variant
}

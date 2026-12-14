package serve

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"time"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// explainURL recomputes the cache decision chain read-only (issues #814/#816 — store
// reads via Probe); requests evaluate as the pinned nominal one; ctx is contract-only.
func explainURL(_ context.Context, rawURL string, rs *runState) admin.ExplainResult {
	now := time.Now()
	result := admin.ExplainResult{URL: rawURL}
	_, h, policy := routeForURL(rs, rawURL)
	if h != nil {
		result.Route = admin.ExplainRoute{Name: h.RouteName(), Pool: h.PoolName()}
	}
	key := cache.BuildKeyFromURL(rawURL, policy)
	result.Key.Hex = key.Hex()
	result.Key.Derivation = keyDerivation(rawURL, policy)
	result.Cluster = explainCluster(rs, key)
	if key.IsZero() {
		// cachecheck contract: zero key means the route does not cache — nothing to explain.
		result.Verdict = "bypass"
		result.CacheResult = "BYPASS"
		return result
	}
	nominal := header.NewMap(1)
	nominal.Set(header.AcceptEncoding, cache.NominalAcceptEncoding)

	st, present, banned := explainResolve(rs, key, policy, nominal, &result.Variant)
	explainStoredVariants(rs, h, key, policy, &result.Variant)
	result.Stored = explainStored(st, present)
	result.Stored.VariantsPresent = len(result.Variant.StoredVariants)
	result.Cacheable = explainCacheability(h, st, present, nominal)
	result.Bans = explainBans(rs, rawURL, key, st, present)
	explainVerdict(&result, st, present, banned, now)
	return result
}

// explainOwnerTargeted is the default cluster-view /v1/explain (issue #971): strong-mode
// non-owners fetch the owner's document over the peer RPC; failures fall back local, partial=true.
func explainOwnerTargeted(ctx context.Context, rawURL string, rs *runState) admin.ExplainResult {
	local := func() admin.ExplainResult { return explainURL(ctx, rawURL, rs) }
	if rs.clusterNode == nil || rs.peerFetcher == nil {
		return local()
	}
	if rs.clusterNode.Mode() != config.ClusterModeStrong {
		return local()
	}
	_, _, policy := routeForURL(rs, rawURL)
	key := cache.BuildKeyFromURL(rawURL, policy)
	if key.IsZero() || rs.clusterNode.IsLocal(key) {
		return local()
	}
	owner := rs.clusterNode.Owner(key)
	if owner.Name == "" {
		res := local()
		res.Partial = true
		res.PeerError = "ring empty, owner unknown"
		return res
	}
	// Detached deadline: the reused request object would be re-read by a parented timer.
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cluster.PeerFetchTimeout)
	defer cancel()
	body, err := rs.peerFetcher.QueryExplain(pctx, owner, rawURL)
	if err != nil {
		res := local()
		res.Partial = true
		res.PeerError = err.Error()
		return res
	}
	var doc admin.ExplainResult
	if err := json.Unmarshal(body, &doc); err != nil {
		res := local()
		res.Partial = true
		res.PeerError = "owner returned an undecodable document: " + err.Error()
		return res
	}
	return doc
}

// explainResolve mirrors the data plane's two-step lookup over Probe, filling the
// variant section; nil on variant-absent/not-stored/banned (banned = next-lookup miss).
func explainResolve(rs *runState, key api.Key, policy *cache.KeyPolicy, nominal header.Map, out *admin.ExplainVariant) (st api.KeyState, present, banned bool) {
	primary, ok := rs.store.Probe(key)
	if !ok {
		return api.KeyState{}, false, false
	}
	if primary.Banned {
		// Lazily banned = next-lookup miss, but it still sits in the tier — keep its freshness.
		return primary, true, true
	}
	if primary.Vary == "" {
		return primary, true, false
	}
	out.Vary = primary.Vary
	if isAcceptEncodingOnly(primary.Vary) {
		out.RequestBucket = cache.EncodingBucket(cache.NominalAcceptEncoding)
	}
	vk := cache.VariantKey(key, primary.Vary, nominal, policy)
	if vk == key {
		return primary, true, false
	}
	out.RequestKeyHex = vk.Hex()
	variant, ok := rs.store.Probe(vk)
	out.Matched = ok && !variant.Banned
	if !ok {
		// Variant absent: resolver stays for validators, but never selectable for this request.
		return api.KeyState{}, false, false
	}
	if variant.Banned {
		return variant, true, true
	}
	return variant, true, false
}

// explainStoredVariants lists live variants via the handler index + Probe (never a store scan).
func explainStoredVariants(rs *runState, h *cache.Handler, key api.Key, policy *cache.KeyPolicy, out *admin.ExplainVariant) {
	if h == nil {
		return
	}
	now := time.Now()
	for _, vk := range h.VariantsOf(key) {
		vst, ok := rs.store.Probe(vk)
		if !ok || vst.Banned {
			continue
		}
		sv := admin.ExplainStoredVariant{
			KeyHex:   vk.Hex(),
			Tier:     vst.Tier,
			Fresh:    explainStateFresh(vst, now),
			Age:      explainStateAge(vst, now),
			Lifetime: lifetimeString(vst),
		}
		if out.Vary != "" {
			sv.Bucket = probeVariantBucket(out.Vary, vst.VaryKey, policy)
		}
		out.StoredVariants = append(out.StoredVariants, sv)
	}
}

// probeVariantBucket labels a variant via its stored assertion key (cannot lie); O(4), cold path.
func probeVariantBucket(vary, varyKey string, policy *cache.KeyPolicy) string {
	if !isAcceptEncodingOnly(vary) {
		return ""
	}
	for _, cand := range []string{"br", "zstd", "gzip", "identity"} {
		m := header.NewMap(1)
		m.Set(header.AcceptEncoding, cand)
		if cache.BuildVaryKey(vary, m, policy) == varyKey {
			return cache.EncodingBucket(cand)
		}
	}
	return ""
}

// explainStored reports tier/size/KeepGrace; absent entries report present=false.
func explainStored(st api.KeyState, present bool) admin.ExplainStored {
	out := admin.ExplainStored{Present: present}
	if !present {
		return out
	}
	out.Tier = st.Tier
	out.SizeBytes = st.SizeBytes
	out.Protected = st.KeepGrace
	return out
}

// explainCacheability re-derives storability with the fill path's own call (ADR-0053);
// nothing stored or no route → "unknown" (explain never fetches a response).
func explainCacheability(h *cache.Handler, st api.KeyState, present bool, nominal header.Map) admin.ExplainCacheability {
	out := admin.ExplainCacheability{Verdict: "unknown"}
	if !present || h == nil {
		return out
	}
	out.Directives = st.CacheControl
	respHeader := header.NewMap(1)
	respHeader.Set(header.CacheControl, st.CacheControl)
	if h.CacheableWithRouteDefaults(int(st.StatusCode), nominal, respHeader) {
		out.Verdict = "cacheable"
	} else {
		out.Verdict = "not-cacheable"
	}
	return out
}

// explainBans reports the URL's active lazy bans; when the eager scan already deleted the
// entry, a zero-StoredAt candidate stands in; surrogate bans match only while stored.
func explainBans(rs *runState, rawURL string, key api.Key, st api.KeyState, present bool) []admin.ExplainBan {
	candidate := urlCandidateObject(rawURL, key)
	if candidate == nil {
		return nil
	}
	if present {
		// Real StoredAt keeps the ban exemptions; now() would read as post-ban fill, wrongly exempt.
		if storedAt, err := time.Parse(time.RFC3339, st.StoredAt); err == nil {
			candidate.StoredAt = storedAt
		}
		candidate.SurrogateKeys = st.SurrogateKeys
	}
	matches := rs.store.MatchingBans(candidate)
	if len(matches) == 0 {
		return nil
	}
	out := make([]admin.ExplainBan, 0, len(matches))
	for _, m := range matches {
		out = append(out, admin.ExplainBan{
			HostRegex:    m.HostRegex,
			PathRegex:    m.PathRegex,
			SurrogateKey: m.SurrogateKey,
			CreatedAt:    admin.FormatExplainTime(m.CreatedAt),
			ExpiresAt:    admin.FormatExplainTime(m.ExpiresAt),
		})
	}
	return out
}

// explainCluster names the ring owner and answering node (issue #971); no ring = we own all.
func explainCluster(rs *runState, key api.Key) admin.ExplainCluster {
	node := ""
	if rs.rings != nil {
		node = rs.rings.NodeName
	}
	out := admin.ExplainCluster{Node: node}
	if rs.clusterNode == nil {
		return admin.ExplainCluster{Node: node, Local: true}
	}
	owner := rs.clusterNode.Owner(key)
	if owner.Name == "" {
		return admin.ExplainCluster{Node: node, Local: true}
	}
	out.OwnerPeer = owner.Name + " (" + owner.DataAddr + ")"
	out.Local = rs.clusterNode.IsLocal(key)
	return out
}

// explainVerdict folds freshness in data-plane order: banned or expired → miss, fresh →
// hit, stale-in-window → stale-hit; freshness always reported, even for banned entries.
func explainVerdict(result *admin.ExplainResult, st api.KeyState, present, banned bool, now time.Time) {
	if present {
		result.TTL = explainTTL(st, now)
	}
	switch {
	case banned:
		// Next lookup evicts, so miss is honest; freshness still shows life — not the problem.
		result.Verdict = "miss"
		result.CacheResult = "MISS"
		result.Reason = "banned"
	case !present && len(result.Bans) > 0:
		result.Verdict = "miss"
		result.CacheResult = "MISS"
		result.Reason = "banned"
	case !present && result.Variant.RequestKeyHex != "":
		result.Verdict = "miss"
		result.CacheResult = "MISS"
		result.Reason = "variant-absent"
	case !present:
		result.Verdict = "miss"
		result.CacheResult = "MISS"
		result.Reason = "not-stored"
	case result.Cacheable.Verdict == "not-cacheable":
		result.Verdict = "miss"
		result.CacheResult = "MISS"
		result.Reason = "not-cacheable"
	case result.TTL.Verdict == "fresh":
		result.Verdict = "hit"
		result.CacheResult = "HIT"
	case result.TTL.Verdict == "stale-swr" || result.TTL.Verdict == "stale-sie":
		result.Verdict = "stale-hit"
		result.CacheResult = "STALE"
	default:
		result.Verdict = "miss"
		result.CacheResult = "MISS"
		result.Reason = "expired"
	}
}

// explainTTL renders the freshness lifecycle; the age math and clock live here, not KeyState.
func explainTTL(st api.KeyState, now time.Time) admin.ExplainTTL {
	ttl := time.Duration(st.TTLSeconds) * time.Second
	swr := time.Duration(st.SWRSeconds) * time.Second
	sie := time.Duration(st.SIESeconds) * time.Second
	storedAt, err := time.Parse(time.RFC3339, st.StoredAt)
	if err != nil {
		return admin.ExplainTTL{}
	}
	age := now.Sub(storedAt)
	expiry := storedAt.Add(ttl)
	out := admin.ExplainTTL{
		Age:       age.Truncate(time.Second).String(),
		Lifetime:  ttl.Truncate(time.Second).String(),
		SWR:       swr.Truncate(time.Second).String(),
		SIE:       sie.Truncate(time.Second).String(),
		ExpiresAt: admin.FormatExplainTime(expiry),
	}
	switch {
	case age < ttl:
		out.Verdict = "fresh"
		out.FreshFor = expiry.Sub(now).Truncate(time.Second).String()
	case swr > 0 && age < ttl+swr:
		out.Verdict = "stale-swr"
		out.FreshFor = expiry.Add(swr).Sub(now).Truncate(time.Second).String()
	case sie > 0 && age < ttl+sie:
		out.Verdict = "stale-sie"
		out.FreshFor = expiry.Add(sie).Sub(now).Truncate(time.Second).String()
	default:
		out.Verdict = "dead"
	}
	return out
}

// explainStateFresh: within the ttl window at now — Object.Fresh's comparison on probe facts.
func explainStateFresh(st api.KeyState, now time.Time) bool {
	storedAt, err := time.Parse(time.RFC3339, st.StoredAt)
	if err != nil {
		return false
	}
	return now.Sub(storedAt) < time.Duration(st.TTLSeconds)*time.Second
}

// explainStateAge renders a probed entry's age for the freshness row.
func explainStateAge(st api.KeyState, now time.Time) string {
	storedAt, err := time.Parse(time.RFC3339, st.StoredAt)
	if err != nil {
		return ""
	}
	return now.Sub(storedAt).Truncate(time.Second).String()
}

// lifetimeString renders a probed entry's stamped lifetime.
func lifetimeString(st api.KeyState) string {
	return (time.Duration(st.TTLSeconds) * time.Second).Truncate(time.Second).String()
}

// keyDerivation reports replayable key inputs via the policy's own predicate (cannot drift).
func keyDerivation(rawURL string, policy *cache.KeyPolicy) []admin.ExplainKeyStep {
	u, err := url.Parse(rawURL)
	if err != nil {
		return []admin.ExplainKeyStep{{Step: "url", Value: rawURL}}
	}
	steps := []admin.ExplainKeyStep{
		{Step: "host", Value: u.Host},
		{Step: "path", Value: u.Path},
	}
	if u.RawQuery != "" {
		steps = append(steps, admin.ExplainKeyStep{Step: "query", Value: u.RawQuery})
	}
	if stripped := policy.StrippedParamNames(u.RawQuery); len(stripped) > 0 {
		steps = append(steps, admin.ExplainKeyStep{Step: "query_policy", Stripped: stripped})
	}
	return steps
}

// urlCandidateObject synthesizes the object a URL-shaped ban predicate evaluates against.
func urlCandidateObject(rawURL string, key api.Key) *api.Object {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil
	}
	m := header.NewMap(2)
	m.Set(header.XBouineHost, u.Host)
	m.Set(header.XBouinePath, u.Path)
	return &api.Object{Key: key, Header: m}
}

// isAcceptEncodingOnly: does the Vary name Accept-Encoding alone (the only labelable shape)?
func isAcceptEncodingOnly(vary string) bool {
	return strings.EqualFold(strings.TrimSpace(vary), header.AcceptEncoding)
}

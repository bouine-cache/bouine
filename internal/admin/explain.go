package admin

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"time"

	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// ExplainResult is the JSON document served by GET /v1/explain and
// rendered by `bouine explain` (issue #814): the full decision chain
// for one URL, recomputed on demand against this node's stored view.
// Nothing on the data plane records decisions — every field here is
// re-derived by the engine from the same pure functions and the
// side-effect-free store Peek the issue pins.
//
// Verdict values: "hit" (fresh), "stale-hit" (inside the swr/sie
// window), "miss", or "bypass" (a cache-disabled route). Reason
// values for a miss: "banned", "expired", "variant-absent",
// "not-stored", "not-cacheable"; empty for hits.
//
// Unstable: the admin-surface epic (#812..#817) may still adjust
// sections additively.
//
//nolint:govet // fieldalignment: field order mirrors the wire JSON order
type ExplainResult struct {
	URL         string              `json:"url"`
	Verdict     string              `json:"verdict"`
	CacheResult string              `json:"cache_result"`
	Reason      string              `json:"reason,omitempty"`
	Key         ExplainKey          `json:"key"`
	Route       ExplainRoute        `json:"route"`
	Variant     ExplainVariant      `json:"variant"`
	Cacheable   ExplainCacheability `json:"cacheability"`
	TTL         ExplainTTL          `json:"ttl"`
	Bans        []ExplainBan        `json:"bans"`
	Cluster     ExplainCluster      `json:"cluster"`
	Stored      ExplainStored       `json:"stored"`
	// Partial marks a cluster-targeted (default) document that could
	// not be answered from the ring owner: the document is the
	// answering node's local view, not the authoritative one (the
	// owner unreachable / too old to serve the peer explain RPC).
	// Node-local (node=true) documents are never partial. Issue #971.
	Partial bool `json:"partial,omitempty"`
	// PeerError carries the owner-query failure when Partial is set;
	// the local document is still served — a peer outage must not
	// hide local state.
	PeerError string `json:"peer_error,omitempty"`
}

// ExplainKey is the cache key the data plane computes for this URL
// and the derivation an operator can replay by hand.
type ExplainKey struct {
	Hex        string           `json:"hex"`
	Derivation []ExplainKeyStep `json:"derivation"`
}

// ExplainKeyStep is one derivation input: host, path, the raw query,
// and the query policy's effect (the parameter names it strips).
type ExplainKeyStep struct {
	Step     string   `json:"step"`
	Value    string   `json:"value,omitempty"`
	Stripped []string `json:"stripped,omitempty"`
}

// ExplainRoute names the matched route and its upstream pool. Both
// empty when no route matches (the default key policy applies).
type ExplainRoute struct {
	Name string `json:"name,omitempty"`
	Pool string `json:"pool,omitempty"`
}

// ExplainVariant reports the variant selection under explain's
// pinned nominal request (browser-default Accept-Encoding, no other
// Vary-affecting headers): the stored response's Vary header, the
// bucket the nominal request selects, and every stored variant of
// this primary key resolved through the variant index (O(variants),
// never a store scan). Bucket is empty when the assertion is not one
// of the derivable encoding buckets.
type ExplainVariant struct {
	Vary           string                 `json:"vary,omitempty"`
	RequestBucket  string                 `json:"request_bucket,omitempty"`
	RequestKeyHex  string                 `json:"request_key_hex,omitempty"`
	StoredVariants []ExplainStoredVariant `json:"stored_variants,omitempty"`
	Matched        bool                   `json:"matched"`
}

// ExplainStoredVariant is one stored variant of the primary key:
// its assertion key, the derivable bucket label, tier, and freshness
// (age and lifetime power the miss-by-variant freshness row).
type ExplainStoredVariant struct {
	KeyHex   string `json:"key_hex"`
	Bucket   string `json:"bucket,omitempty"`
	Tier     string `json:"tier,omitempty"`
	Age      string `json:"age,omitempty"`
	Lifetime string `json:"lifetime,omitempty"`
	Fresh    bool   `json:"fresh"`
}

// ExplainCacheability re-derives whether this route would store a
// response like the stored one (or, when nothing is stored, reports
// "unknown" — cacheability is a property of a response, and explain
// never fetches one). Directives is the stored Cache-Control verbatim.
type ExplainCacheability struct {
	Verdict    string `json:"verdict"`
	Directives string `json:"directives,omitempty"`
}

// ExplainTTL is the freshness lifecycle of the explained object.
// Durations are Go duration strings; timestamps RFC3339. Verdict:
// "fresh", "stale-swr", "stale-sie", "dead", or "" when nothing is
// stored. FreshFor counts down inside the current zone (remaining
// ttl inside fresh, remaining window inside swr/sie).
type ExplainTTL struct {
	Verdict   string `json:"verdict"`
	FreshFor  string `json:"fresh_for,omitempty"`
	Age       string `json:"age,omitempty"`
	Lifetime  string `json:"lifetime,omitempty"`
	SWR       string `json:"swr,omitempty"`
	SIE       string `json:"sie,omitempty"`
	ExpiresAt string `json:"expires_at,omitempty"`
}

// ExplainStored is the stored view of the explained object: tier,
// size, variant count from the handler's variant index, and the
// KeepGrace protection flag.
type ExplainStored struct {
	Tier            string `json:"tier,omitempty"`
	SizeBytes       int64  `json:"size_bytes,omitempty"`
	VariantsPresent int    `json:"variants_present,omitempty"`
	Present         bool   `json:"present"`
	Protected       bool   `json:"protected,omitempty"`
}

// ExplainBan is one active lazy ban the explained URL (or its stored
// object) is subject to. The engine maps it from the storage layer's
// descriptor — admin keeps no storage imports.
type ExplainBan struct {
	HostRegex    string `json:"host_regex,omitempty"`
	PathRegex    string `json:"path_regex,omitempty"`
	SurrogateKey string `json:"surrogate_key,omitempty"`
	CreatedAt    string `json:"created_at"`
	ExpiresAt    string `json:"expires_at,omitempty"`
}

// ExplainCluster reports which peer owns the key on the ring and
// which node produced this document (issue #971: behind a
// load-balanced admin Service the answering pod is arbitrary, so the
// document must name it).
type ExplainCluster struct {
	// Node is the node that produced the document. On a forwarded
	// (cluster-default) answer this is the ring owner, because the
	// owner produced the document.
	Node      string `json:"node,omitempty"`
	OwnerPeer string `json:"owner_peer,omitempty"`
	Local     bool   `json:"local"`
}

// FormatExplainTime renders a time as RFC3339 for the wire, or ""
// when zero — the same convention FormatStatusTime pins.
func FormatExplainTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// Explain builds the local explain document (issue #814): route resolution,
// key derivation, stored state, variants, bans, TTL, and the verdict.
func Explain(st *DaemonState, ctx context.Context, rawURL string) ExplainResult {
	now := time.Now()
	result := ExplainResult{URL: rawURL}
	_, h, policy := ResolveRoute(st, rawURL)
	if h != nil {
		result.Route = ExplainRoute{Name: h.RouteName(), Pool: h.PoolName()}
	}
	key := cache.BuildKeyFromURL(rawURL, policy)
	result.Key.Hex = key.Hex()
	result.Key.Derivation = keyDerivation(rawURL, policy)
	result.Cluster = explainCluster(st, key)
	if key.IsZero() {
		// cachecheck contract: zero key means the route does not cache — nothing to explain.
		result.Verdict = "bypass"
		result.CacheResult = "BYPASS"
		return result
	}
	nominal := header.NewMap(1)
	nominal.Set(header.AcceptEncoding, cache.NominalAcceptEncoding)

	state, present, banned := explainResolve(st, key, policy, nominal, &result.Variant)
	explainStoredVariants(st, h, key, policy, &result.Variant)
	result.Stored = explainStored(state, present)
	result.Stored.VariantsPresent = len(result.Variant.StoredVariants)
	result.Cacheable = explainCacheability(h, state, present, nominal)
	result.Bans = explainBans(st, rawURL, key, state, present)
	explainVerdict(&result, state, present, banned, now)
	return result
}

// ExplainOwnerTargeted is the default cluster-view /v1/explain (issue #971): strong-mode
// non-owners fetch the owner's document over the peer RPC; failures fall back local, partial=true.
func ExplainOwnerTargeted(st *DaemonState, ctx context.Context, rawURL string) ExplainResult {
	local := func() ExplainResult { return Explain(st, ctx, rawURL) }
	if st.Cluster == nil || st.PeerFetch == nil {
		return local()
	}
	if st.Cluster.Mode() != config.ClusterModeStrong {
		return local()
	}
	_, _, policy := ResolveRoute(st, rawURL)
	key := cache.BuildKeyFromURL(rawURL, policy)
	if key.IsZero() || st.Cluster.IsLocal(key) {
		return local()
	}
	owner := st.Cluster.Owner(key)
	if owner.Name == "" {
		res := local()
		res.Partial = true
		res.PeerError = "ring empty, owner unknown"
		return res
	}
	// Detached deadline: the reused request object would be re-read by a parented timer.
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cluster.PeerFetchTimeout)
	defer cancel()
	body, err := st.PeerFetch.QueryExplain(pctx, owner, rawURL)
	if err != nil {
		res := local()
		res.Partial = true
		res.PeerError = err.Error()
		return res
	}
	var doc ExplainResult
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
func explainResolve(d *DaemonState, key api.Key, policy *cache.KeyPolicy, nominal header.Map, out *ExplainVariant) (st api.KeyState, present, banned bool) {
	primary, ok := d.Store.Probe(key)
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
	variant, ok := d.Store.Probe(vk)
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
func explainStoredVariants(st *DaemonState, h *cache.Handler, key api.Key, policy *cache.KeyPolicy, out *ExplainVariant) {
	if h == nil {
		return
	}
	now := time.Now()
	for _, vk := range h.VariantsOf(key) {
		vst, ok := st.Store.Probe(vk)
		if !ok || vst.Banned {
			continue
		}
		sv := ExplainStoredVariant{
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
func explainStored(st api.KeyState, present bool) ExplainStored {
	out := ExplainStored{Present: present}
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
func explainCacheability(h *cache.Handler, st api.KeyState, present bool, nominal header.Map) ExplainCacheability {
	out := ExplainCacheability{Verdict: "unknown"}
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
func explainBans(d *DaemonState, rawURL string, key api.Key, st api.KeyState, present bool) []ExplainBan {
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
	matches := d.Store.MatchingBans(candidate)
	if len(matches) == 0 {
		return nil
	}
	out := make([]ExplainBan, 0, len(matches))
	for _, m := range matches {
		out = append(out, ExplainBan{
			HostRegex:    m.HostRegex,
			PathRegex:    m.PathRegex,
			SurrogateKey: m.SurrogateKey,
			CreatedAt:    FormatExplainTime(m.CreatedAt),
			ExpiresAt:    FormatExplainTime(m.ExpiresAt),
		})
	}
	return out
}

// explainCluster names the ring owner and answering node (issue #971); no ring = we own all.
func explainCluster(st *DaemonState, key api.Key) ExplainCluster {
	node := ""
	if st.Rings != nil {
		node = st.Rings.NodeName
	}
	out := ExplainCluster{Node: node}
	if st.Cluster == nil {
		return ExplainCluster{Node: node, Local: true}
	}
	owner := st.Cluster.Owner(key)
	if owner.Name == "" {
		return ExplainCluster{Node: node, Local: true}
	}
	out.OwnerPeer = owner.Name + " (" + owner.DataAddr + ")"
	out.Local = st.Cluster.IsLocal(key)
	return out
}

// explainVerdict folds freshness in data-plane order: banned or expired → miss, fresh →
// hit, stale-in-window → stale-hit; freshness always reported, even for banned entries.
func explainVerdict(result *ExplainResult, st api.KeyState, present, banned bool, now time.Time) {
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
func explainTTL(st api.KeyState, now time.Time) ExplainTTL {
	ttl := time.Duration(st.TTLSeconds) * time.Second
	swr := time.Duration(st.SWRSeconds) * time.Second
	sie := time.Duration(st.SIESeconds) * time.Second
	storedAt, err := time.Parse(time.RFC3339, st.StoredAt)
	if err != nil {
		return ExplainTTL{}
	}
	age := now.Sub(storedAt)
	expiry := storedAt.Add(ttl)
	out := ExplainTTL{
		Age:       age.Truncate(time.Second).String(),
		Lifetime:  ttl.Truncate(time.Second).String(),
		SWR:       swr.Truncate(time.Second).String(),
		SIE:       sie.Truncate(time.Second).String(),
		ExpiresAt: FormatExplainTime(expiry),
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
func keyDerivation(rawURL string, policy *cache.KeyPolicy) []ExplainKeyStep {
	u, err := url.Parse(rawURL)
	if err != nil {
		return []ExplainKeyStep{{Step: "url", Value: rawURL}}
	}
	steps := []ExplainKeyStep{
		{Step: "host", Value: u.Host},
		{Step: "path", Value: u.Path},
	}
	if u.RawQuery != "" {
		steps = append(steps, ExplainKeyStep{Step: "query", Value: u.RawQuery})
	}
	if stripped := policy.StrippedParamNames(u.RawQuery); len(stripped) > 0 {
		steps = append(steps, ExplainKeyStep{Step: "query_policy", Stripped: stripped})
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

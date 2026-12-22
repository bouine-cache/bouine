package cloudflare

import (
	"context"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/pkg/api"
)

// The batch classes of the Cloudflare purge API. A kind keeps its value for the life of the
// process: it indexes the table Target.Kinds returns.
const (
	KindURLs cdn.Kind = iota
	KindTags
	KindPrefixes
	KindHosts
)

// maxPerCall is the largest number of operations the Cloudflare purge API documents for one
// request on every plan and for every purge type.
const maxPerCall = 100

// ProviderName is the key of the configuration block and the prefix of the metric family.
const ProviderName = "cloudflare"

var kindTable = []cdn.KindSpec{
	{Name: "urls", MaxPerCall: maxPerCall, FlushOp: cdn.OpPurge, ExternalName: "urls"},
	{Name: "tags", MaxPerCall: maxPerCall, FlushOp: cdn.OpBan, ExternalName: "tags"},
	{Name: "prefixes", MaxPerCall: maxPerCall, FlushOp: cdn.OpBan, ExternalName: "prefixes"},
	{Name: "hosts", MaxPerCall: maxPerCall, FlushOp: cdn.OpBan, ExternalName: "hosts"},
}

// Target maps bouine invalidations onto the Cloudflare Cache Purge API and sends them through
// an Invalidator.
type Target struct {
	inv    Invalidator
	tokens *TokenMetrics
}

// NewTarget creates the target of a client and registers the token metrics in registry.
func NewTarget(inv Invalidator, registry prometheus.Registerer) (*Target, error) {
	tokens, err := newTokenMetrics(registry)
	if err != nil {
		return nil, err
	}
	t := &Target{inv: inv, tokens: tokens}
	if client, ok := inv.(*Client); ok && client != nil {
		if pool := client.TokenPool(); pool != nil {
			tokens.Available.Set(float64(pool.AvailableCount()))
			pool.OnRotate(func(int) {
				tokens.Rotated.Inc()
				tokens.Available.Set(float64(pool.AvailableCount()))
			})
		} else {
			tokens.Available.Set(1)
		}
	}
	return t, nil
}

// Name returns the provider.
func (t *Target) Name() string { return ProviderName }

// Scope returns the zone the target purges, which is not a secret.
func (t *Target) Scope() string {
	if client, ok := t.inv.(*Client); ok && client != nil {
		return client.ZoneID()
	}
	return ""
}

// TokenCount returns how many API tokens the client holds.
func (t *Target) TokenCount() int {
	client, ok := t.inv.(*Client)
	if !ok || client == nil {
		return 0
	}
	if pool := client.TokenPool(); pool != nil {
		return pool.Len()
	}
	return 1
}

// Kinds returns the batch classes of the purge API.
func (t *Target) Kinds() []cdn.KindSpec { return kindTable }

// Plan maps an event onto the purge operations of the Cloudflare API.
func (t *Target) Plan(ev cdn.Event) cdn.Plan {
	switch ev.Op {
	case cdn.OpPurge, cdn.OpRefresh, cdn.OpWrite:
		return planMapResult(MapURL(ev.URL))
	case cdn.OpRefreshSurrogate:
		return planMapResult(MapSurrogateKey(ev.Ban.SurrogateKey))
	case cdn.OpBan:
		return planMapResult(banMapResult(*ev.Ban))
	default:
		return cdn.Plan{}
	}
}

// banMapResult maps a ban expression. Cloudflare has no compound predicate, so a ban on a host
// and on a path is over-purged as a prefix purge and a hostname purge side by side. An empty
// expression maps to nothing and is not reported.
func banMapResult(expr api.BanExpr) MapResult {
	switch {
	case expr.SurrogateKey != "":
		return MapSurrogateKey(expr.SurrogateKey)
	case expr.PathRegex != "" && expr.HostRegex != "":
		result := MergeResults(MapPathRegex(expr.PathRegex), MapHostRegex(expr.HostRegex))
		if result.Skipped {
			result.SkipReason = "compound ban (host AND path): " + result.SkipReason
		}
		return result
	case expr.PathRegex != "":
		return MapPathRegex(expr.PathRegex)
	case expr.HostRegex != "":
		return MapHostRegex(expr.HostRegex)
	default:
		return MapResult{}
	}
}

// planMapResult turns a mapping into a plan. A mapping that could not be made in full still
// gives the operations of the part that could. The plan of a single operation, which is
// every purge, refresh and write, allocates nothing.
func planMapResult(result MapResult) cdn.Plan {
	var skip cdn.Skip
	if result.Skipped {
		skip = cdn.Skip{Reason: SkipCategory(result.SkipReason), Detail: result.SkipReason}
	}
	if result.Empty() {
		return cdn.None(skip)
	}
	if result.Len() == 1 {
		plan := cdn.One(firstItem(result))
		if skip.Reason != "" {
			plan.Skip = &skip
		}
		return plan
	}
	var items []cdn.Item
	appendKind := func(kind cdn.Kind, values []string) {
		for _, value := range values {
			items = append(items, cdn.Item{Kind: kind, Value: value})
		}
	}
	appendKind(KindURLs, result.URLs)
	appendKind(KindTags, result.Tags)
	appendKind(KindPrefixes, result.Prefixes)
	appendKind(KindHosts, result.Hosts)
	return cdn.Many(items, skip)
}

// firstItem returns the one operation of a mapping that holds exactly one.
func firstItem(result MapResult) cdn.Item {
	switch {
	case len(result.URLs) == 1:
		return cdn.Item{Kind: KindURLs, Value: result.URLs[0]}
	case len(result.Tags) == 1:
		return cdn.Item{Kind: KindTags, Value: result.Tags[0]}
	case len(result.Prefixes) == 1:
		return cdn.Item{Kind: KindPrefixes, Value: result.Prefixes[0]}
	default:
		return cdn.Item{Kind: KindHosts, Value: result.Hosts[0]}
	}
}

// Flush sends the items of one kind to the Cloudflare API.
func (t *Target) Flush(ctx context.Context, kind cdn.Kind, items []string) ([]string, error) {
	var err error
	switch kind {
	case KindURLs:
		err = t.inv.PurgeURLs(ctx, items)
	case KindTags:
		err = t.inv.PurgeTags(ctx, items)
	case KindPrefixes:
		err = t.inv.PurgePrefixes(ctx, items)
	case KindHosts:
		err = t.inv.PurgeHosts(ctx, items)
	default:
		err = fmt.Errorf("cloudflare: unknown purge kind %d", kind)
	}
	if err != nil {
		return items, err
	}
	return nil, nil
}

// Classify names the kind of a delivery error.
func (t *Target) Classify(err error) string { return ErrorType(err) }

// TokenMetrics observe the rotation of the client's API tokens.
type TokenMetrics struct {
	// Rotated counts the tokens set aside for hitting the rate limit.
	Rotated prometheus.Counter
	// Available is the number of tokens not set aside.
	Available prometheus.Gauge
}

func newTokenMetrics(registry prometheus.Registerer) (*TokenMetrics, error) {
	m := &TokenMetrics{
		Rotated: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      ProviderName + "_token_rotated_total",
			Help:      "Number of times a Cloudflare API token was marked as rate-limited and rotated.",
		}),
		Available: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "bouine",
			Name:      ProviderName + "_token_available",
			Help:      "Number of Cloudflare API tokens currently available (not in cooldown).",
		}),
	}
	if err := registry.Register(m.Rotated); err != nil {
		return nil, err
	}
	if err := registry.Register(m.Available); err != nil {
		return nil, err
	}
	return m, nil
}

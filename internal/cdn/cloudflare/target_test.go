package cloudflare

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/pkg/api"
)

// recordingInvalidator records every purge call by kind.
type recordingInvalidator struct {
	mu    sync.Mutex
	calls []fakeCall
	err   error
}

type fakeCall struct {
	kind  cdn.Kind
	items []string
}

func (r *recordingInvalidator) record(kind cdn.Kind, items []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, fakeCall{kind: kind, items: slices.Clone(items)})
	return r.err
}

func (r *recordingInvalidator) PurgeURLs(_ context.Context, urls []string) error {
	return r.record(KindURLs, urls)
}

func (r *recordingInvalidator) PurgeTags(_ context.Context, tags []string) error {
	return r.record(KindTags, tags)
}

func (r *recordingInvalidator) PurgePrefixes(_ context.Context, prefixes []string) error {
	return r.record(KindPrefixes, prefixes)
}

func (r *recordingInvalidator) PurgeHosts(_ context.Context, hosts []string) error {
	return r.record(KindHosts, hosts)
}

func (r *recordingInvalidator) recorded() []fakeCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func newTestTarget(t *testing.T, inv Invalidator) *Target {
	t.Helper()
	target, err := NewTarget(inv, prometheus.NewRegistry())
	require.NoError(t, err)
	return target
}

func TestTarget_Plan(t *testing.T) {
	t.Parallel()
	target := newTestTarget(t, &recordingInvalidator{})
	purge := cdn.Event{Op: cdn.OpPurge, URL: "https://example.com/a"}
	ban := func(expr api.BanExpr) cdn.Event { return cdn.Event{Op: cdn.OpBan, Ban: &expr} }
	cases := []struct {
		name  string
		event cdn.Event
		items []cdn.Item
		skip  cdn.Skip
	}{
		{"purge", purge, []cdn.Item{{Kind: KindURLs, Value: "https://example.com/a"}}, cdn.Skip{}},
		{"refresh", cdn.Event{Op: cdn.OpRefresh, URL: "https://example.com/a"}, []cdn.Item{{Kind: KindURLs, Value: "https://example.com/a"}}, cdn.Skip{}},
		{"write", cdn.Event{Op: cdn.OpWrite, URL: "https://example.com/a"}, []cdn.Item{{Kind: KindURLs, Value: "https://example.com/a"}}, cdn.Skip{}},
		{"refresh surrogate", cdn.Event{Op: cdn.OpRefreshSurrogate, Ban: &api.BanExpr{SurrogateKey: "product-456"}}, []cdn.Item{{Kind: KindTags, Value: "product-456"}}, cdn.Skip{}},
		{"ban by surrogate key", ban(api.BanExpr{SurrogateKey: "product-456"}), []cdn.Item{{Kind: KindTags, Value: "product-456"}}, cdn.Skip{}},
		{"ban by path", ban(api.BanExpr{PathRegex: "^/api/v1/"}), []cdn.Item{{Kind: KindPrefixes, Value: "/api/v1/"}}, cdn.Skip{}},
		{"ban by host", ban(api.BanExpr{HostRegex: "www.example.com"}), []cdn.Item{{Kind: KindHosts, Value: "www.example.com"}}, cdn.Skip{}},
		{
			"ban by path and host",
			ban(api.BanExpr{PathRegex: "^/api/", HostRegex: "www.example.com"}),
			[]cdn.Item{{Kind: KindPrefixes, Value: "/api/"}, {Kind: KindHosts, Value: "www.example.com"}},
			cdn.Skip{},
		},
		{
			"ban by path with metacharacters",
			ban(api.BanExpr{PathRegex: "^/api/[a-z]+"}),
			nil,
			cdn.Skip{Reason: "path_regex_metacharacters", Detail: "path_regex contains metacharacters — cannot map to CF prefix: ^/api/[a-z]+"},
		},
		{"empty purge", cdn.Event{Op: cdn.OpPurge, URL: ""}, nil, cdn.Skip{Reason: "empty_input", Detail: "empty URL"}},
		{"empty ban", ban(api.BanExpr{}), nil, cdn.Skip{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := target.Plan(tc.event)

			assert.Equal(t, tc.items, planItems(plan))
			assert.Equal(t, tc.skip, planSkip(plan))
		})
	}
}

func TestTarget_PlanReportsTheUnmappableSideOfACompoundBan(t *testing.T) {
	t.Parallel()
	target := newTestTarget(t, &recordingInvalidator{})

	plan := target.Plan(cdn.Event{Op: cdn.OpBan, Ban: &api.BanExpr{PathRegex: "^/api/", HostRegex: `.*\.example\.com`}})

	assert.Equal(t, []cdn.Item{{Kind: KindPrefixes, Value: "/api/"}}, planItems(plan), "the mappable side is still forwarded")
	require.NotNil(t, plan.Skip)
	assert.Equal(t, "compound_ban", plan.Skip.Reason)
	assert.Contains(t, plan.Skip.Detail, "compound ban (host AND path)")
}

// TestTarget_PlanOfSeveralRequests pins the shape of a plan that holds several requests:
// the first one by value, the others in a slice.
func TestTarget_PlanOfSeveralRequests(t *testing.T) {
	t.Parallel()
	target := newTestTarget(t, &recordingInvalidator{})

	plan := target.Plan(cdn.Event{Op: cdn.OpBan, Ban: &api.BanExpr{PathRegex: "^/api/", HostRegex: "www.example.com"}})

	assert.Equal(t, 2, plan.Count)
	assert.Equal(t, cdn.Item{Kind: KindPrefixes, Value: "/api/"}, plan.First)
	assert.Equal(t, []cdn.Item{{Kind: KindHosts, Value: "www.example.com"}}, plan.More)
	assert.Nil(t, plan.Skip)
}

// TestTarget_PlanOfOneRequestHoldsNoSlice pins that the common case, one request, carries no
// slice and no extra request: a plan must not make the data plane allocate.
func TestTarget_PlanOfOneRequestHoldsNoSlice(t *testing.T) {
	t.Parallel()
	target := newTestTarget(t, &recordingInvalidator{})

	plan := target.Plan(cdn.Event{Op: cdn.OpPurge, URL: "https://example.com/a"})

	assert.Equal(t, 1, plan.Count)
	assert.Equal(t, cdn.Item{Kind: KindURLs, Value: "https://example.com/a"}, plan.First)
	assert.Nil(t, plan.More)
}

func TestTarget_FlushRoutesEachKindToItsPurgeCall(t *testing.T) {
	t.Parallel()
	inv := &recordingInvalidator{}
	target := newTestTarget(t, inv)
	ctx := context.Background()

	failed, err := target.Flush(ctx, KindURLs, []string{"https://example.com/a"})
	require.NoError(t, err)
	assert.Empty(t, failed)
	_, _ = target.Flush(ctx, KindTags, []string{"t"})
	_, _ = target.Flush(ctx, KindPrefixes, []string{"/p/"})
	_, _ = target.Flush(ctx, KindHosts, []string{"example.com"})

	calls := inv.recorded()
	require.Len(t, calls, 4)
	assert.Equal(t, KindURLs, calls[0].kind)
	assert.Equal(t, KindTags, calls[1].kind)
	assert.Equal(t, KindPrefixes, calls[2].kind)
	assert.Equal(t, KindHosts, calls[3].kind)
}

func TestTarget_FlushReportsEveryItemFailed(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	target := newTestTarget(t, &recordingInvalidator{err: boom})

	failed, err := target.Flush(context.Background(), KindTags, []string{"a", "b"})

	assert.Equal(t, []string{"a", "b"}, failed)
	assert.ErrorIs(t, err, boom)
}

func TestTarget_FlushRejectsAnUnknownKind(t *testing.T) {
	t.Parallel()
	inv := &recordingInvalidator{}
	target := newTestTarget(t, inv)

	failed, err := target.Flush(context.Background(), cdn.Kind(9), []string{"a"})

	assert.Equal(t, []string{"a"}, failed)
	require.Error(t, err)
	assert.Empty(t, inv.recorded())
}

func TestTarget_Kinds(t *testing.T) {
	t.Parallel()
	target := newTestTarget(t, &recordingInvalidator{})

	kinds := target.Kinds()

	require.Len(t, kinds, 4)
	assert.Equal(t, "urls", kinds[KindURLs].Name)
	assert.Equal(t, 100, kinds[KindURLs].MaxPerCall)
	assert.Equal(t, cdn.OpPurge, kinds[KindURLs].FlushOp)
	assert.Equal(t, "urls", kinds[KindURLs].ExternalName)
	for _, kind := range kinds[1:] {
		assert.Equal(t, 100, kind.MaxPerCall)
		assert.Equal(t, cdn.OpBan, kind.FlushOp)
	}
	assert.Equal(t, []string{"tags", "prefixes", "hosts"}, []string{kinds[KindTags].ExternalName, kinds[KindPrefixes].ExternalName, kinds[KindHosts].ExternalName})
}

func TestTarget_DescribesTheClient(t *testing.T) {
	t.Parallel()
	client, err := New(Config{ZoneID: "zone-1", APIToken: "token"})
	require.NoError(t, err)
	target := newTestTarget(t, client)

	assert.Equal(t, "cloudflare", target.Name())
	assert.Equal(t, "zone-1", target.Scope())
	assert.Equal(t, 1, target.TokenCount())
	assert.Equal(t, "zone_config", target.Classify(&ZoneConfigError{}))
}

func TestTarget_DescribesAClientItDoesNotKnow(t *testing.T) {
	t.Parallel()
	target := newTestTarget(t, &recordingInvalidator{})

	assert.Equal(t, "", target.Scope())
	assert.Equal(t, 0, target.TokenCount())
	assert.Equal(t, "network_error", target.Classify(errors.New("boom")))
}

func TestNewTarget_TokenMetricsFollowThePool(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	client, err := New(Config{ZoneID: "zone-1", APIToken: "one", APITokens: []string{"two"}})
	require.NoError(t, err)

	target, err := NewTarget(client, reg)
	require.NoError(t, err)

	pool := client.TokenPool()
	require.NotNil(t, pool)
	assert.Equal(t, 2, target.TokenCount())
	families, err := reg.Gather()
	require.NoError(t, err)
	assert.Equal(t, 2.0, familyValue(t, families, "bouine_cloudflare_token_available"))
	assert.Equal(t, 0.0, familyValue(t, families, "bouine_cloudflare_token_rotated_total"))

	pool.MarkRateLimited(0, time.Minute)

	families, err = reg.Gather()
	require.NoError(t, err)
	assert.Equal(t, 1.0, familyValue(t, families, "bouine_cloudflare_token_available"))
	assert.Equal(t, 1.0, familyValue(t, families, "bouine_cloudflare_token_rotated_total"))
}

// familyValue reads the first sample of a counter or gauge family.
func familyValue(t *testing.T, families []*dto.MetricFamily, name string) float64 {
	t.Helper()
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		require.Len(t, family.GetMetric(), 1)
		sample := family.GetMetric()[0]
		if counter := sample.GetCounter(); counter != nil {
			return counter.GetValue()
		}
		return sample.GetGauge().GetValue()
	}
	t.Fatalf("metric %s is not registered", name)
	return 0
}

func TestNewTarget_RefusesASecondRegistration(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	_, err := NewTarget(&recordingInvalidator{}, reg)
	require.NoError(t, err)

	_, err = NewTarget(&recordingInvalidator{}, reg)

	require.Error(t, err)
}

// planSkip is the skip of a plan, or the zero Skip when the plan has none.
func planSkip(plan cdn.Plan) cdn.Skip {
	if plan.Skip == nil {
		return cdn.Skip{}
	}
	return *plan.Skip
}

// planItems lists the requests of a plan, the first one first.
func planItems(plan cdn.Plan) []cdn.Item {
	if plan.Count == 0 {
		return nil
	}
	return append([]cdn.Item{plan.First}, plan.More...)
}

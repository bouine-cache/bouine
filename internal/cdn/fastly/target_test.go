package fastly

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/pkg/api"
)

func TestTarget_Plan(t *testing.T) {
	t.Parallel()
	target := NewTarget(mustClient(t))
	ban := func(expr api.BanExpr) cdn.Event { return cdn.Event{Op: cdn.OpBan, Ban: &expr} }
	cases := []struct {
		name  string
		event cdn.Event
		items []cdn.Item
		skip  cdn.Skip
	}{
		{"purge", cdn.Event{Op: cdn.OpPurge, URL: "https://example.com/a"}, []cdn.Item{{Kind: KindURLs, Value: "https://example.com/a"}}, cdn.Skip{}},
		{"write", cdn.Event{Op: cdn.OpWrite, URL: "https://example.com/a"}, []cdn.Item{{Kind: KindURLs, Value: "https://example.com/a"}}, cdn.Skip{}},
		{"refresh", cdn.Event{Op: cdn.OpRefresh, URL: "https://example.com/a"}, []cdn.Item{{Kind: KindSoftURLs, Value: "https://example.com/a"}}, cdn.Skip{}},
		{"ban by surrogate key", ban(api.BanExpr{SurrogateKey: "product-1"}), []cdn.Item{{Kind: KindKeys, Value: "product-1"}}, cdn.Skip{}},
		{"refresh surrogate", cdn.Event{Op: cdn.OpRefreshSurrogate, Ban: &api.BanExpr{SurrogateKey: "product-1"}}, []cdn.Item{{Kind: KindSoftKeys, Value: "product-1"}}, cdn.Skip{}},
		{"ban by path", ban(api.BanExpr{PathRegex: "^/api/"}), nil, cdn.Skip{Reason: SkipUnsupportedBan, Detail: "Fastly has no purge by path or by host", Recurring: true}},
		{"ban by host", ban(api.BanExpr{HostRegex: "example.com"}), nil, cdn.Skip{Reason: SkipUnsupportedBan, Detail: "Fastly has no purge by path or by host", Recurring: true}},
		{"empty ban", ban(api.BanExpr{}), nil, cdn.Skip{}},
		{"empty purge", cdn.Event{Op: cdn.OpPurge, URL: ""}, nil, cdn.Skip{Reason: SkipEmptyInput, Detail: "empty URL"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := target.Plan(tc.event)

			assert.Equal(t, tc.items, planItems(plan), tc.name)
			assert.Equal(t, tc.skip, planSkip(plan), tc.name)
		})
	}
}

func TestTarget_FlushSendsOneRequestPerURL(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{byTarget: map[string]response{"/b": {status: 404}}}
	target := NewTarget(fakeTLSClient(t, api, testAPIConfig(), "fastly.test"))

	failed, err := target.Flush(context.Background(), KindURLs, []string{"https://fastly.test/a", "https://fastly.test/b", "https://fastly.test/c"})

	require.Len(t, api.recorded(), 3, "every URL is sent although one of them fails")
	assert.Equal(t, []string{"https://fastly.test/b"}, failed, "only the URL that was not purged is reported")
	require.Error(t, err)
	assert.Equal(t, ErrTypeClientError, target.Classify(err))
}

// TestTarget_URLPurgesStayWithinTheConnectionLimit pins the width of a batch of URL purges:
// several are in flight at once, never more than the connections the client keeps to a host.
func TestTarget_URLPurgesStayWithinTheConnectionLimit(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{delay: 5 * time.Millisecond}
	target := NewTarget(fakeTLSClient(t, api, testAPIConfig(), "fastly.test"))
	urls := make([]string, 4*purgeWorkers)
	for i := range urls {
		urls[i] = "https://fastly.test/" + strconv.Itoa(i)
	}

	failed, err := target.Flush(context.Background(), KindURLs, urls)

	require.NoError(t, err)
	assert.Empty(t, failed)
	assert.Len(t, api.recorded(), len(urls))
	assert.LessOrEqual(t, api.peak.Load(), int64(purgeWorkers))
	assert.Greater(t, api.peak.Load(), int64(1), "the purges overlap")
}

func TestTarget_FlushChunksKeysPerRequest(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{responses: []response{{status: 200}, {status: 200}}}
	target := NewTarget(fakeTLSClient(t, api, testAPIConfig(), "fastly.test"))
	keys := make([]string, maxKeysPerCall+10)
	for i := range keys {
		keys[i] = "key-" + string(rune('a'+i%26)) + string(rune('a'+i/26))
	}

	failed, err := target.Flush(context.Background(), KindKeys, keys)

	require.NoError(t, err)
	assert.Empty(t, failed)
	requests := api.recorded()
	require.Len(t, requests, 2)
}

func TestTarget_FlushReportsTheKeysOfAFailedRequest(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{responses: []response{
		{status: 500}, {status: 500}, {status: 500},
	}}
	target := NewTarget(fakeTLSClient(t, api, testAPIConfig(), "fastly.test"))
	keys := make([]string, maxKeysPerCall+2)
	for i := range keys {
		keys[i] = "key-" + strconv.Itoa(i)
	}

	failed, err := target.Flush(context.Background(), KindKeys, keys)

	require.Error(t, err)
	assert.Len(t, failed, maxKeysPerCall, "only the keys of the failed request are reported")
}

func TestTarget_FlushRejectsAnUnknownKind(t *testing.T) {
	t.Parallel()
	target := NewTarget(mustClient(t))

	failed, err := target.Flush(context.Background(), cdn.Kind(9), []string{"a"})

	assert.Equal(t, []string{"a"}, failed)
	require.Error(t, err)
}

func TestTarget_DescribesTheService(t *testing.T) {
	t.Parallel()
	target := NewTarget(mustClient(t))

	assert.Equal(t, ProviderName, target.Name())
	assert.Equal(t, "service-1", target.Scope())
	assert.Equal(t, 1, target.TokenCount())
}

func TestTarget_Kinds(t *testing.T) {
	t.Parallel()
	kinds := NewTarget(mustClient(t)).Kinds()

	require.Len(t, kinds, 4)
	assert.Equal(t, "urls", kinds[KindURLs].Name)
	assert.Equal(t, 0, kinds[KindURLs].MaxPerCall, "a URL purge is one request whatever the batch")
	assert.Equal(t, "urls", kinds[KindURLs].ExternalName)
	assert.Equal(t, cdn.OpPurge, kinds[KindURLs].FlushOp)
	assert.Equal(t, cdn.OpRefresh, kinds[KindSoftURLs].FlushOp)
	assert.Equal(t, maxKeysPerCall, kinds[KindKeys].MaxPerCall)
	assert.Equal(t, "tags", kinds[KindKeys].ExternalName)
	assert.Equal(t, cdn.OpRefreshSurrogate, kinds[KindSoftKeys].FlushOp)
	assert.Equal(t, "", kinds[KindSoftKeys].ExternalName, "a soft purge is not an external kind")
}

// TestTarget_PlansHoldOneRequest pins that every Fastly plan holds one request and no
// slice: a plan must not make the data plane allocate.
func TestTarget_PlansHoldOneRequest(t *testing.T) {
	t.Parallel()
	target := NewTarget(mustClient(t))
	for _, ev := range []cdn.Event{
		{Op: cdn.OpPurge, URL: "https://example.com/a"},
		{Op: cdn.OpWrite, URL: "https://example.com/a"},
		{Op: cdn.OpRefresh, URL: "https://example.com/a"},
		{Op: cdn.OpRefreshSurrogate, Ban: &api.BanExpr{SurrogateKey: "k"}},
		{Op: cdn.OpBan, Ban: &api.BanExpr{SurrogateKey: "k"}},
	} {
		plan := target.Plan(ev)

		assert.Equal(t, 1, plan.Count, "op %v", ev.Op)
		assert.NotEmpty(t, plan.First.Value, "op %v", ev.Op)
		assert.Nil(t, plan.More, "op %v", ev.Op)
	}
}

func mustClient(t *testing.T) *Client {
	t.Helper()
	client, err := New(okConfig())
	require.NoError(t, err)
	return client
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

package fastly

import (
	"context"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/bouine-cache/bouine/internal/cdn"
)

// The batch classes of the Fastly purge API. A kind keeps its value for the life of the
// process: it indexes the table Target.Kinds returns.
const (
	KindURLs cdn.Kind = iota
	KindSoftURLs
	KindKeys
	KindSoftKeys
)

// Skip reasons, which become metric label values.
const (
	// SkipUnsupportedBan is a ban Fastly has no purge for: one by path or by host.
	SkipUnsupportedBan = "unsupported_ban"
	// SkipEmptyInput is a purge or a refresh with no URL.
	SkipEmptyInput = "empty_input"
)

var kindTable = []cdn.KindSpec{
	{Name: "urls", FlushOp: cdn.OpPurge, ExternalName: "urls"},
	{Name: "soft_urls", FlushOp: cdn.OpRefresh},
	{Name: "keys", MaxPerCall: maxKeysPerCall, FlushOp: cdn.OpBan, ExternalName: "tags"},
	{Name: "soft_keys", MaxPerCall: maxKeysPerCall, FlushOp: cdn.OpRefreshSurrogate},
}

// Target maps bouine invalidations onto the Fastly purge API.
//
// Unstable.
type Target struct {
	client *Client
}

// NewTarget creates the target of a client.
func NewTarget(client *Client) *Target {
	return &Target{client: client}
}

// Name returns the provider.
func (t *Target) Name() string { return ProviderName }

// Scope returns the service the target purges, which is not a secret.
func (t *Target) Scope() string { return t.client.ServiceID() }

// TokenCount returns the number of API tokens the client holds.
func (t *Target) TokenCount() int { return 1 }

// Kinds returns the batch classes of the purge API.
func (t *Target) Kinds() []cdn.KindSpec { return kindTable }

// Plan maps an event onto the purge requests of the Fastly API. A refresh is a soft purge.
// A ban by surrogate key purges the key; a ban by path or by host has no Fastly equivalent
// and is reported as skipped. An empty ban maps to nothing and is not reported.
func (t *Target) Plan(ev cdn.Event) cdn.Plan {
	isURLEvent := ev.Op == cdn.OpPurge || ev.Op == cdn.OpRefresh || ev.Op == cdn.OpWrite
	if isURLEvent && ev.URL == "" {
		return cdn.None(cdn.Skip{Reason: SkipEmptyInput, Detail: "empty URL"})
	}
	switch ev.Op {
	case cdn.OpPurge, cdn.OpWrite:
		return cdn.One(cdn.Item{Kind: KindURLs, Value: ev.URL})
	case cdn.OpRefresh:
		return cdn.One(cdn.Item{Kind: KindSoftURLs, Value: ev.URL})
	case cdn.OpRefreshSurrogate:
		return cdn.One(cdn.Item{Kind: KindSoftKeys, Value: ev.Ban.SurrogateKey})
	case cdn.OpBan:
		if ev.Ban.SurrogateKey != "" {
			return cdn.One(cdn.Item{Kind: KindKeys, Value: ev.Ban.SurrogateKey})
		}
		if ev.Ban.PathRegex == "" && ev.Ban.HostRegex == "" {
			return cdn.None(cdn.Skip{})
		}
		return cdn.None(cdn.Skip{Reason: SkipUnsupportedBan, Recurring: true, Detail: "Fastly has no purge by path or by host"})
	default:
		return cdn.None(cdn.Skip{})
	}
}

// Flush sends the items of one kind to the Fastly API and returns those it did not purge.
func (t *Target) Flush(ctx context.Context, kind cdn.Kind, items []string) ([]string, error) {
	switch kind {
	case KindURLs, KindSoftURLs:
		return t.purgeURLs(ctx, items, kind == KindSoftURLs)
	case KindKeys, KindSoftKeys:
		return t.purgeKeys(ctx, items, kind == KindSoftKeys)
	default:
		return items, &ConfigError{Msg: "fastly: unknown purge kind"}
	}
}

// purgeWorkers bounds the URL purges in flight: Fastly takes one request per URL, and the
// client keeps maxConnsPerHost connections to a host.
const purgeWorkers = maxConnsPerHost

// purgeURLs sends one request per URL, at most purgeWorkers at a time, and names the URLs a
// request did not purge.
func (t *Target) purgeURLs(ctx context.Context, urls []string, soft bool) ([]string, error) {
	var (
		failed   []string
		firstErr error
		mu       sync.Mutex
	)
	group := &errgroup.Group{}
	group.SetLimit(purgeWorkers)
	for _, url := range urls {
		group.Go(func() error {
			if err := t.client.PurgeURL(ctx, url, soft); err != nil {
				mu.Lock()
				failed = append(failed, url)
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
			return nil
		})
	}
	_ = group.Wait()
	return failed, firstErr
}

// purgeKeys sends the keys in requests of at most maxKeysPerCall and names the keys of a
// request that failed.
func (t *Target) purgeKeys(ctx context.Context, keys []string, soft bool) ([]string, error) {
	var failed []string
	var firstErr error
	for start := 0; start < len(keys); start += maxKeysPerCall {
		end := min(start+maxKeysPerCall, len(keys))
		if err := t.client.PurgeKeys(ctx, keys[start:end], soft); err != nil {
			failed = append(failed, keys[start:end]...)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return failed, firstErr
}

// Classify names the kind of a delivery error.
func (t *Target) Classify(err error) string { return ErrorType(err) }

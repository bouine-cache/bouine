package serve

import (
	"context"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/pkg/api"

	"github.com/valyala/fasthttp"
)

// invalidationOps provides shared purge/ban/refresh closures used by
// both the admin API and the dashboard, eliminating duplication.
type invalidationOps struct {
	PurgeFn   func(ctx context.Context, url string) error
	BanFn     func(ctx context.Context, hostRegex, pathRegex string) (int, error)
	RefreshFn func(ctx context.Context, url string) error
}

// wireGossipInvalidator registers the purge/ban/refresh callbacks that
// apply gossip-received invalidations to rs. Called AFTER buildDataPlane
// completes: the callbacks iterate rs.handlers, which buildRouter is
// still appending during initSubsystems, and registering earlier lets a
// frame arriving in that window race the append. Before Join a node
// receives no peer frames, so registering here drops nothing.
func (rs *runState) wireGossipInvalidator() {
	if rs.clusterNode == nil {
		return
	}
	rs.clusterNode.SetInvalidator(cluster.Invalidator{
		PurgeFn: func(ctx context.Context, evt api.PurgeEvent) error {
			return rs.purgeKey(ctx, evt.Key)
		},
		BanFn: func(ctx context.Context, evt api.BanEvent) error {
			_, err := rs.store.Ban(ctx, evt.Predicate)
			return err
		},
		RefreshFn: func(ctx context.Context, evt api.RefreshEvent) error {
			_, err := rs.softPurgeKey(ctx, evt.Key)
			return err
		},
		RefreshSurrogateFn: func(ctx context.Context, evt api.RefreshSurrogateEvent) error {
			_, err := rs.softPurgeSurrogate(ctx, evt.SurrogateKey)
			return err
		},
	})
}

// adminPurgeFn builds the admin purge closure: one local purge pass
// plus the cluster broadcast. Split from swapAdminHandler to keep
// that builder under the line budget.
func (e *engine) adminPurgeFn(rs *runState, ctx context.Context) func(key api.Key) error {
	return func(key api.Key) error {
		if err := rs.purgeKey(ctx, key); err != nil {
			return err
		}
		if rs.broadcaster != nil {
			rs.broadcaster.BroadcastPurge(ctx, key, "")
		}
		return nil
	}
}

// adminBanFn builds the admin ban closure: local ban plus the cluster
// broadcast. Split from swapAdminHandler to keep that builder under
// the line budget, mirroring adminPurgeFn.
func (e *engine) adminBanFn(rs *runState, ctx context.Context) func(expr api.BanExpr) (int, error) {
	return func(expr api.BanExpr) (int, error) {
		n, err := rs.store.Ban(ctx, expr)
		if err != nil {
			return n, err
		}
		if rs.broadcaster != nil {
			rs.broadcaster.BroadcastBan(ctx, expr)
		}
		return n, nil
	}
}

// adminRefreshFn builds the admin refresh closure: local soft purge
// plus the cluster broadcast. Split from swapAdminHandler to keep that
// builder under the line budget, mirroring adminPurgeFn.
func (e *engine) adminRefreshFn(rs *runState, ctx context.Context) func(key api.Key) error {
	return func(key api.Key) error {
		if _, err := rs.softPurgeKey(ctx, key); err != nil {
			return err
		}
		if rs.broadcaster != nil {
			rs.broadcaster.BroadcastRefresh(ctx, key)
		}
		return nil
	}
}

// adminRefreshSurrogateFn builds the admin surrogate refresh closure:
// local soft purge plus the cluster broadcast. Split from
// swapAdminHandler to keep that builder under the line budget,
// mirroring adminPurgeFn.
func (e *engine) adminRefreshSurrogateFn(rs *runState, ctx context.Context) func(sk string) (int, error) {
	return func(sk string) (int, error) {
		n, err := rs.softPurgeSurrogate(ctx, sk)
		if err != nil {
			return n, err
		}
		if rs.broadcaster != nil {
			rs.broadcaster.BroadcastRefreshSurrogate(ctx, sk)
		}
		return n, nil
	}
}

// purgeKey purges a key and its Vary variants from the shared store,
// consulting EVERY cache handler: variant tracking is per-handler
// (a variant filled under route k's handler is tracked there; peer-put
// registrations land on handlers[0], ADR-0068), so stopping at the
// first owner — the old behaviour — left variants stored, servable,
// and unkillable (RFC 9111 §4.4). The primary delete is idempotent;
// cluster broadcast is the caller's responsibility.
func (rs *runState) purgeKey(ctx context.Context, key api.Key) error {
	for _, h := range rs.handlers {
		if _, err := h.Purge(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

// dataPlanePurgeBroadcast builds the cache handler hook that fans a
// data-plane invalidation (POST/PUT/DELETE, RFC 9111 §4.4) out to
// cluster peers. Wired in every cluster mode: only the owner stores
// the key in strong mode, and every node caches independently in
// eventual mode, so a local-only purge fixes exactly one node either
// way.
//
// The hook uses BroadcastPurgeAsync — enqueue-only: it fires inside a
// proxied client request, where a synchronous flush would tax every
// invalidating request with the cluster's slowest peer. The flush loop
// delivers within broadcastBatchFlushInterval (10 ms, ADR-0044). The
// admin API keeps the synchronous variant for its
// purge-has-fanned-out contract. Nil when single-node.
func (rs *runState) dataPlanePurgeBroadcast() func(key api.Key) {
	if rs.broadcaster == nil {
		return nil
	}
	b := rs.broadcaster
	return func(key api.Key) {
		b.BroadcastPurgeAsync(key, "")
	}
}

// softPurgeKey marks the cached object stale across all handlers —
// the refresh/soft-purge semantic: the object stays servable while
// stale-while-revalidate refetches it in the background. Reports
// whether any handler still held the key.
func (rs *runState) softPurgeKey(ctx context.Context, key api.Key) (bool, error) {
	owned := false
	for _, h := range rs.handlers {
		o, err := h.SoftPurge(ctx, key)
		if err != nil {
			return owned, err
		}
		owned = owned || o
	}
	return owned, nil
}

// maxSurrogateRefreshKeys caps how many keys one surrogate refresh
// resolves per call. The admin API returns count = min(matches, cap),
// which is honest about being a lower bound when the cap binds; the
// admin/peer layer still refreshes exactly the returned set. 100k keys
// covers any realistic tag while bounding the per-call work and memory.
const maxSurrogateRefreshKeys = 100 << 10

// softPurgeSurrogate resolves a surrogate key against the local store
// and soft-purges every matching key up to maxSurrogateRefreshKeys
// (plus its Vary variants via SoftPurge). It returns how many distinct
// primary keys were refreshed (the response count = refreshed, a lower
// bound when the cap binds). Admin path only: never on the hit path.
func (rs *runState) softPurgeSurrogate(ctx context.Context, surrogateKey string) (int, error) {
	keys := rs.store.KeysBySurrogate(ctx, surrogateKey, maxSurrogateRefreshKeys)
	refreshed := 0
	for _, key := range keys {
		owned, err := rs.softPurgeKey(ctx, key)
		if err != nil {
			return refreshed, err
		}
		if owned {
			refreshed++
		}
	}
	return refreshed, nil
}

// purgeKeysBatch purges every key locally, then fans the whole batch
// out to peers in one broadcast (ADR-0044). It backs the admin
// /v1/purge/batch endpoint: N keys cost one local pass and one POST
// per peer instead of N of each. ok[i] reports which keys were purged
// locally so the caller can skip Cloudflare propagation for failures.
func (rs *runState) purgeKeysBatch(ctx context.Context, keys []api.Key) (purged, failed int, ok []bool) {
	ok = make([]bool, len(keys))
	for i, key := range keys {
		if err := rs.purgeKey(ctx, key); err != nil {
			failed++
			continue
		}
		ok[i] = true
		purged++
	}
	if rs.broadcaster != nil {
		rs.broadcaster.BroadcastPurges(ctx, keys)
	}
	return purged, failed, ok
}

// buildInvalidationOps creates the shared purge/ban/refresh closures.
// The broadcaster internally detaches from the engine's root context so
// peer fan-out survives shutdown; local store operations use dCtx.
func (e *engine) buildInvalidationOps(ctx context.Context, rs *runState) invalidationOps {
	return invalidationOps{
		PurgeFn: func(dCtx context.Context, urlStr string) error {
			key := cache.BuildKeyFromURL(urlStr, policyForURL(rs, urlStr))
			if err := rs.purgeKey(dCtx, key); err != nil {
				return err
			}
			if rs.broadcaster != nil {
				rs.broadcaster.BroadcastPurge(ctx, key, "")
			}
			rs.cfProp.PropagateForPurge(dCtx, urlStr)
			return nil
		},
		BanFn: func(dCtx context.Context, hostRegex, pathRegex string) (int, error) {
			expr := api.BanExpr{HostRegex: hostRegex, PathRegex: pathRegex}
			n, err := rs.store.Ban(dCtx, expr)
			if err != nil {
				return n, err
			}
			if rs.broadcaster != nil {
				rs.broadcaster.BroadcastBan(ctx, expr)
			}
			rs.cfProp.PropagateForBan(dCtx, expr)
			return n, nil
		},
		RefreshFn: func(dCtx context.Context, urlStr string) error {
			key := cache.BuildKeyFromURL(urlStr, policyForURL(rs, urlStr))
			if _, err := rs.softPurgeKey(dCtx, key); err != nil {
				return err
			}
			if rs.broadcaster != nil {
				rs.broadcaster.BroadcastRefresh(ctx, key)
			}
			rs.cfProp.PropagateForRefresh(dCtx, urlStr)
			return nil
		},
	}
}

// peerPurgeApply returns the peer purge applier: deduped via the
// per-issuer seq tracker (ADR-0044) before reaching the store, so a
// purge delivered by both HTTP fan-out and gossip applies once.
func (e *engine) peerPurgeApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerPurgeHandler(func(evt api.PurgeEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		return rs.purgeKey(ctx, evt.Key)
	})
}

// purgeBatchFn builds the admin /v1/purge/batch applier: one local
// purge pass plus one batched cluster broadcast (ADR-0044). Cloudflare
// propagation stays per-URL for successfully purged entries; the CF
// batcher coalesces them into ≤30-item API calls.
func (e *engine) purgeBatchFn(rs *runState, ctx context.Context) func(urls []string) (int, int) {
	return func(urls []string) (int, int) {
		keys := make([]api.Key, len(urls))
		for i, u := range urls {
			keys[i] = cache.BuildKeyFromURL(u, policyForURL(rs, u))
		}
		purged, failed, ok := rs.purgeKeysBatch(ctx, keys)
		for i, u := range urls {
			if ok[i] {
				rs.cfProp.PropagateForPurge(ctx, u)
			}
		}
		return purged, failed
	}
}

// peerBanApply returns the peer ban applier (deduped; see peerPurgeApply).
func (e *engine) peerBanApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerBanHandler(func(evt api.BanEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		_, err := rs.store.Ban(ctx, evt.Predicate)
		return err
	})
}

// peerRefreshApply returns the peer refresh applier (deduped; see
// peerPurgeApply). The batch endpoints share it: dedup makes batched
// and unbatched deliveries interchangeable.
func (e *engine) peerRefreshApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerRefreshHandler(func(evt api.RefreshEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		_, err := rs.softPurgeKey(ctx, evt.Key)
		return err
	})
}

// peerPurgeBatchApply returns the peer batched-purge applier
// (deduped; see peerPurgeApply).
func (e *engine) peerPurgeBatchApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerPurgeBatchHandler(func(evt api.PurgeEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		return rs.purgeKey(ctx, evt.Key)
	})
}

// peerRefreshBatchApply returns the peer batched-refresh applier
// (deduped; see peerPurgeApply).
func (e *engine) peerRefreshBatchApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerRefreshBatchHandler(func(evt api.RefreshEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		_, err := rs.softPurgeKey(ctx, evt.Key)
		return err
	})
}

// peerRefreshSurrogateApply returns the peer surrogate-key refresh
// applier (deduped; see peerPurgeApply). The peer resolves the tag
// against its own store, so it refreshes only what it holds.
func (e *engine) peerRefreshSurrogateApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerRefreshSurrogateHandler(func(evt api.RefreshSurrogateEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		_, err := rs.softPurgeSurrogate(ctx, evt.SurrogateKey)
		return err
	})
}

// peerHotSetApply returns the POST /v1/peer/config/hot applier for
// knob sets fanned out by a peer's broadcaster: the shared registry's
// validation, normalization, and audit, with the issuing node
// attributed, never re-broadcast (no loop). Idempotent (last value
// wins), hence no seq dedup.
func (e *engine) peerHotSetApply(rs *runState) fasthttp.RequestHandler {
	return cluster.NewPeerHotSetHandler(func(evt api.HotSetEvent) error {
		_, err := e.hotApplyLocal(func() []hotKnob { return e.hotKnobList(rs) }, rs.hotSets,
			admin.HotSetRequest{Key: evt.Key, Value: evt.Value}, evt.Issuer)
		return err
	})
}

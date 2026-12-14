package serve

import (
	"context"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/pkg/api"

	"github.com/valyala/fasthttp"
)

// invalidationOps holds the shared purge/ban/refresh closures used by admin and dashboard.
type invalidationOps struct {
	PurgeFn   func(ctx context.Context, url string) error
	BanFn     func(ctx context.Context, hostRegex, pathRegex string) (int, error)
	RefreshFn func(ctx context.Context, url string) error
}

// wireGossipInvalidator registers gossip invalidation callbacks; called after
// buildDataPlane so rs.handlers is complete (no peer frames arrive pre-Join).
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

// adminPurgeFn builds the admin purge closure: local purge plus cluster broadcast.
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

// adminBanFn builds the admin ban closure: local ban plus cluster broadcast.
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

// adminRefreshFn builds the admin refresh closure: local soft purge plus broadcast.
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

// adminRefreshSurrogateFn: admin surrogate refresh — local soft purge plus broadcast.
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

// purgeKey purges key+variants across EVERY handler — variant tracking is per-handler
// (ADR-0068; RFC 9111 §4.4); broadcast is the caller's job.
func (rs *runState) purgeKey(ctx context.Context, key api.Key) error {
	for _, h := range rs.handlers {
		if _, err := h.Purge(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

// dataPlanePurgeBroadcast fans data-plane invalidations (RFC 9111 §4.4) out to peers;
// async-only so proxied requests never block (ADR-0044). Nil when single-node.
func (rs *runState) dataPlanePurgeBroadcast() func(key api.Key) {
	if rs.broadcaster == nil {
		return nil
	}
	b := rs.broadcaster
	return func(key api.Key) {
		b.BroadcastPurgeAsync(key, "")
	}
}

// softPurgeKey stale-marks across all handlers (SWR refetches); reports whether any held the key.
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

// maxSurrogateRefreshKeys caps one surrogate refresh; count = min(matches, cap), a lower bound.
const maxSurrogateRefreshKeys = 100 << 10

// softPurgeSurrogate soft-purges tag matches up to the cap; returns refreshed count (admin-only).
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

// purgeKeysBatch: local purge pass + one batched broadcast (ADR-0044); ok[i] marks local success.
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

// buildInvalidationOps builds the shared closures; broadcaster fan-out survives shutdown.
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

// peerPurgeApply: the peer purge applier, deduped per-issuer (ADR-0044).
func (e *engine) peerPurgeApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerPurgeHandler(func(evt api.PurgeEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		return rs.purgeKey(ctx, evt.Key)
	})
}

// purgeBatchFn: /v1/purge/batch; one batched broadcast (ADR-0044), CF per-URL coalesced.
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

// peerRefreshApply: the peer refresh applier (deduped; see peerPurgeApply).
func (e *engine) peerRefreshApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerRefreshHandler(func(evt api.RefreshEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		_, err := rs.softPurgeKey(ctx, evt.Key)
		return err
	})
}

// peerPurgeBatchApply: the batched-purge applier (deduped; see peerPurgeApply).
func (e *engine) peerPurgeBatchApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerPurgeBatchHandler(func(evt api.PurgeEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		return rs.purgeKey(ctx, evt.Key)
	})
}

// peerRefreshBatchApply: the batched-refresh applier (deduped; see peerPurgeApply).
func (e *engine) peerRefreshBatchApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerRefreshBatchHandler(func(evt api.RefreshEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		_, err := rs.softPurgeKey(ctx, evt.Key)
		return err
	})
}

// peerRefreshSurrogateApply: each peer resolves the tag on its own store, deduped.
func (e *engine) peerRefreshSurrogateApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerRefreshSurrogateHandler(func(evt api.RefreshSurrogateEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		_, err := rs.softPurgeSurrogate(ctx, evt.SurrogateKey)
		return err
	})
}

// peerHotSetApply applies a peer-fanned hot knob set: shared registry validation
// + audit, issuer-attributed, never re-broadcast; idempotent, no seq dedup.
func (e *engine) peerHotSetApply(rs *runState) fasthttp.RequestHandler {
	return cluster.NewPeerHotSetHandler(func(evt api.HotSetEvent) error {
		_, err := e.hotApplyLocal(func() []hotKnob { return e.hotKnobList(rs) }, rs.hotSets,
			admin.HotSetRequest{Key: evt.Key, Value: evt.Value}, evt.Issuer)
		return err
	})
}

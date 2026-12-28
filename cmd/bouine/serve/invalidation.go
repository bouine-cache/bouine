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
			// The near cache evaluates the same ban state as the main
			// store (ADR-0088): apply to both so a near copy of a banned
			// object dies with the owner's copy.
			rs.nearCache.Ban(ctx, evt.Predicate)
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
		rs.nearCache.Ban(ctx, expr)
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

func (rs *runState) purgeKey(ctx context.Context, key api.Key) error {
	return admin.PurgeKey(&admin.DaemonState{Handlers: rs.handlers}, ctx, key)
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

func (rs *runState) softPurgeKey(ctx context.Context, key api.Key) (bool, error) {
	return admin.SoftPurgeKey(&admin.DaemonState{Handlers: rs.handlers}, ctx, key)
}

func (rs *runState) softPurgeSurrogate(ctx context.Context, surrogateKey string) (int, error) {
	return admin.SoftPurgeSurrogate(
		&admin.DaemonState{Handlers: rs.handlers, Store: rs.store, NearCache: rs.nearCache}, ctx, surrogateKey)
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
			keys := e.urlKeys(rs, urlStr)
			for _, key := range keys {
				if err := rs.purgeKey(dCtx, key); err != nil {
					return err
				}
			}
			if rs.broadcaster != nil {
				rs.broadcaster.BroadcastPurges(ctx, keys)
			}
			rs.cdn.PropagateForPurge(dCtx, urlStr)
			return nil
		},
		BanFn: func(dCtx context.Context, hostRegex, pathRegex string) (int, error) {
			expr := api.BanExpr{HostRegex: hostRegex, PathRegex: pathRegex}
			// Near cache ban parity (ADR-0088): the local apply precedes
			// the broadcast, so this node's near entries die immediately
			// and the peers' on delivery.
			rs.nearCache.Ban(dCtx, expr)
			n, err := rs.store.Ban(dCtx, expr)
			if err != nil {
				return n, err
			}
			if rs.broadcaster != nil {
				rs.broadcaster.BroadcastBan(ctx, expr)
			}
			rs.cdn.PropagateForBan(dCtx, expr)
			return n, nil
		},
		RefreshFn: func(dCtx context.Context, urlStr string) error {
			keys := e.urlKeys(rs, urlStr)
			for _, key := range keys {
				if _, err := rs.softPurgeKey(dCtx, key); err != nil {
					return err
				}
			}
			if rs.broadcaster != nil {
				for _, key := range keys {
					rs.broadcaster.BroadcastRefresh(ctx, key)
				}
			}
			rs.cdn.PropagateForRefresh(dCtx, urlStr)
			return nil
		},
	}
}

// urlKeys returns the two keys of a URL, one per scheme bouine serves, for an invalidation
// that is addressed by URL. A key starts with the scheme the request arrived on, so behind a
// proxy that terminates TLS the response sits under a scheme the caller does not name.
func (e *engine) urlKeys(rs *runState, rawURL string) []api.Key {
	key, other := cache.BuildKeysFromURL(rawURL, admin.PolicyForURL(e.daemonState(rs), rawURL))
	return []api.Key{key, other}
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

// purgeBatchFn: /v1/purge/batch; one batched broadcast (ADR-0044), CDN propagation per purged URL.
func (e *engine) purgeBatchFn(rs *runState, ctx context.Context) func(urls []string) (int, int) {
	return func(urls []string) (int, int) {
		// Two keys per URL, one per scheme bouine serves: behind a proxy that terminates
		// TLS the response sits under a scheme the URL does not name.
		keys := make([]api.Key, 0, 2*len(urls))
		for _, u := range urls {
			keys = append(keys, e.urlKeys(rs, u)...)
		}
		_, _, ok := rs.purgeKeysBatch(ctx, keys)
		purged, failed := 0, 0
		for i, u := range urls {
			if ok[2*i] && ok[2*i+1] {
				purged++
				rs.cdn.PropagateForPurge(ctx, u)
				continue
			}
			failed++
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
		rs.nearCache.Ban(ctx, evt.Predicate)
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

package serve

import (
	"context"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cache"
)

// adminState builds the daemon-state slice the explain and cachecheck
// providers read (no engine surfaces); rebuilt per request so reloads show.
func adminState(rs *runState) *admin.DaemonState {
	if rs == nil {
		return &admin.DaemonState{}
	}
	st := &admin.DaemonState{
		Handlers:  rs.handlers,
		Store:     rs.store,
		Rings:     rs.rings,
		Cluster:   rs.clusterNode,
		PeerFetch: rs.peerFetcher,
	}
	if rs.router != nil {
		st.MatchRoute = rs.router.MatchByHostPath
	}
	return st
}

// explainURL serves the local explain document over the admin builder.
func explainURL(ctx context.Context, rawURL string, rs *runState) admin.ExplainResult {
	return admin.Explain(adminState(rs), ctx, rawURL)
}

// explainOwnerTargeted serves the cluster-view explain document over the admin builder.
func explainOwnerTargeted(ctx context.Context, rawURL string, rs *runState) admin.ExplainResult {
	return admin.ExplainOwnerTargeted(adminState(rs), ctx, rawURL)
}

// explainFn builds the admin explain closure (issue #814): default (node=false)
// forwards to the ring owner (issue #971); node=true serves the local document.
func explainFn(rs *runState) func(ctx context.Context, rawURL string, node bool) admin.ExplainResult {
	return func(ctx context.Context, rawURL string, node bool) admin.ExplainResult {
		if node {
			return explainURL(ctx, rawURL, rs)
		}
		return admin.ExplainOwnerTargeted(adminState(rs), ctx, rawURL)
	}
}

// policyForURL resolves the matched route's key policy (test path; the
// invalidation glue calls the admin builder directly).
func policyForURL(rs *runState, rawURL string) *cache.KeyPolicy {
	return admin.PolicyForURL(adminState(rs), rawURL)
}

// cacheCheck serves /v1/debug/cachecheck over the admin builder.
func cacheCheck(ctx context.Context, rawURL string, rs *runState) admin.CacheCheckResult {
	return admin.CacheCheck(adminState(rs), ctx, rawURL)
}

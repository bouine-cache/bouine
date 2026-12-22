package admin

import (
	"context"

	"github.com/bouine-cache/bouine/pkg/api"
)

// PurgeKey purges key+variants across EVERY handler — variant tracking is per-handler
// (ADR-0068; RFC 9111 §4.4); broadcast is the caller's job.
func PurgeKey(st *DaemonState, ctx context.Context, key api.Key) error {
	for _, h := range st.Handlers {
		if _, err := h.Purge(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

// SoftPurgeKey stale-marks across all handlers (SWR refetches); reports whether any held the key.
func SoftPurgeKey(st *DaemonState, ctx context.Context, key api.Key) (bool, error) {
	owned := false
	for _, h := range st.Handlers {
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

// SoftPurgeSurrogate soft-purges tag matches up to the cap and removes the near copies that carry
// the tag; returns the refreshed count of the main store (admin-only).
func SoftPurgeSurrogate(st *DaemonState, ctx context.Context, surrogateKey string) (int, error) {
	// Near copies of keys this node does not own are not in Store, so the
	// key list below never names them.
	st.NearCache.RefreshSurrogate(ctx, surrogateKey, maxSurrogateRefreshKeys)

	keys := st.Store.KeysBySurrogate(ctx, surrogateKey, maxSurrogateRefreshKeys)
	refreshed := 0
	for _, key := range keys {
		owned, err := SoftPurgeKey(st, ctx, key)
		if err != nil {
			return refreshed, err
		}
		if owned {
			refreshed++
		}
	}
	return refreshed, nil
}

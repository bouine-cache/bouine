package serve

import (
	"context"
	"fmt"
	"time"

	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/internal/runtime/supervised"
	"github.com/bouine-cache/bouine/pkg/api"

	"golang.org/x/sync/errgroup"
)

func (e *engine) startBackgroundTasks(g *supervised.Group, rs *runState) {
	g.Go("rings", func(rCtx context.Context) error {
		rs.rings.Start(rCtx, rs.snapshotPath)
		return nil
	})
	// Poll store stats every 15s: keeps gauges current without per-request overhead.
	g.Go("store-metrics", func(rCtx context.Context) error {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		var lastEvictions int64
		var lastWarmSelfHeals int64
		var lastGraceHolds int64
		var lastGraceSkips int64
		for {
			select {
			case <-rCtx.Done():
				return nil
			case <-ticker.C:
				s := rs.store.Stats()
				rs.dpMetrics.HotStoreBytes.Set(float64(s.HotBytes))
				rs.dpMetrics.HotStoreEntries.Set(float64(s.HotEntries))
				// Counter: add the delta since last poll.
				delta := s.Evictions - lastEvictions
				if delta > 0 {
					rs.dpMetrics.HotStoreEvictions.Add(float64(delta))
					lastEvictions = s.Evictions
				}
				// Grace holds: delta-added; non-zero during stayin_alive outages (ADR-0051).
				updateReaperGraceHoldMetric(rs.dpMetrics, s, &lastGraceHolds)
				updateGraceEvictSkipMetric(rs.dpMetrics, s, &lastGraceSkips)
				rs.dpMetrics.WarmStoreBytes.Set(float64(s.WarmBytes))
				rs.dpMetrics.WarmStoreEntries.Set(float64(s.WarmEntries))
				// disk_bytes = live+tombstones+superseded; max_bytes static, only disk_bytes polls.
				if rs.warmMetrics != nil {
					rs.warmMetrics.SetDiskBytes(s.WarmDiskBytes)
				}
				warmHealDelta := s.WarmSelfHeals - lastWarmSelfHeals
				if warmHealDelta > 0 {
					rs.dpMetrics.WarmStoreSelfHeals.Add(float64(warmHealDelta))
					lastWarmSelfHeals = s.WarmSelfHeals
				}
				updateStreamingBufferGauge(rs)
				updateWALGauges(rs)
				updateWarmTierGauges(rs)
				updateRefreshGauges(rs)
			}
		}
	})
}

// updateStreamingBufferGauge aggregates streaming buffer bytes across handlers.
func updateStreamingBufferGauge(rs *runState) {
	var streamBufBytes int64
	for _, h := range rs.handlers {
		streamBufBytes += h.StreamingBufferBytes()
	}
	rs.dpMetrics.StreamingBufferBytes.Set(float64(streamBufBytes))
}

// updateWALGauges polls WAL dropped/sync/queue-depth stats when the store exposes them.
func updateWALGauges(rs *runState) {
	if walStore, ok := rs.store.(interface {
		WALStats() (int64, time.Time)
	}); ok {
		dropped, lastSync := walStore.WALStats()
		if dropped > 0 {
			rs.dpMetrics.WALDroppedEntries.Add(float64(dropped))
		}
		if !lastSync.IsZero() {
			rs.dpMetrics.WALLastSyncTimestamp.Set(float64(lastSync.UnixNano()) / 1e9)
		}
	}
	if walStore, ok := rs.store.(interface {
		WALQueueDepth() int
	}); ok {
		rs.walMetrics.SetQueueDepth(walStore.WALQueueDepth())
	}
}

// updateWarmTierGauges polls warm over-budget bytes and mmap resident stats when configured.
func updateWarmTierGauges(rs *runState) {
	if rs.warmMetrics == nil {
		return
	}
	if warmStore, ok := rs.store.(interface {
		OverBudgetBytes() int64
	}); ok {
		rs.warmMetrics.SetOverBudgetBytes(warmStore.OverBudgetBytes())
	}
	if warmStore, ok := rs.store.(interface {
		MmapStats() (int64, int64)
	}); ok {
		residentBytes, residentPageDelta := warmStore.MmapStats()
		rs.warmMetrics.SetMmapResidentBytes(residentBytes)
		if residentPageDelta > 0 {
			rs.warmMetrics.IncMmapResidentPageDelta(residentPageDelta)
		}
	}
}

// updateRefreshGauges polls refresh heap/registry sizes per enabled route.
func updateRefreshGauges(rs *runState) {
	for _, h := range rs.handlers {
		if !h.RefreshEnabled() {
			continue
		}
		scheduled, registry := h.RefreshStats()
		route := h.RouteName()
		if route != "" && rs.dpMetrics.RefreshScheduled != nil {
			rs.dpMetrics.RefreshScheduled.WithLabelValues(route).Set(float64(scheduled))
			rs.dpMetrics.RefreshRegistrySize.WithLabelValues(route).Set(float64(registry))
		}
	}
}

// updateReaperGraceHoldMetric delta-adds the grace-hold counter (ADR-0051), updating last.
func updateReaperGraceHoldMetric(m *observability.DataPlaneMetrics, s api.Stats, last *int64) {
	if d := s.ReaperGraceHolds - *last; d > 0 {
		m.HotStoreReaperGraceHolds.Add(float64(d))
		*last = s.ReaperGraceHolds
	}
}

// updateGraceEvictSkipMetric delta-adds the grace-evict-skip counter (issue #947).
func updateGraceEvictSkipMetric(m *observability.DataPlaneMetrics, s api.Stats, last *int64) {
	if d := s.GraceEvictSkips - *last; d > 0 {
		m.HotStoreGraceEvictSkips.Add(float64(d))
		*last = s.GraceEvictSkips
	}
}

// clusterDisabledReason explains a nil peersFn for a 503, not a bare 404 (issue #815).
func (e *engine) clusterDisabledReason(rs *runState) string {
	if rs.peersFn != nil {
		return ""
	}
	if e.cfg.Listen.Cluster == "" {
		return "cluster is disabled: set listen.cluster to enable the gossip cluster"
	}
	return "cluster is disabled: cluster init failed (see daemon logs)"
}

func (e *engine) startHealthChecks(g *supervised.Group, pools map[string]*origin.Pool) {
	for _, pc := range e.cfg.UpstreamPools {
		if pc.Health.Active.Path == "" {
			continue
		}
		p := pools[pc.Name]
		if p == nil {
			continue
		}
		hc := origin.NewActiveHealthChecker(p, origin.ActiveHealthConfig{
			Path:               pc.Health.Active.Path,
			Method:             pc.Health.Active.Method,
			Interval:           pc.Health.Active.Interval,
			Timeout:            pc.Health.Active.Timeout,
			HealthyThreshold:   pc.Health.Active.HealthyThreshold,
			UnhealthyThreshold: pc.Health.Active.UnhealthyThreshold,
			ExpectedCodes:      pc.Health.Active.ExpectedStatusCodes,
		}, e.logger)
		g.Go("health-"+pc.Name, hc.Run)
	}
}

// startEjectReapers runs the window reaper for pools with a positive restore window.
func (e *engine) startEjectReapers(g *supervised.Group, pools map[string]*origin.Pool) {
	for _, pc := range e.cfg.UpstreamPools {
		p := pools[pc.Name]
		if p == nil {
			continue
		}
		reaper := origin.NewEjectReaper(p)
		if reaper == nil {
			continue
		}
		g.Go("eject-reaper-"+pc.Name, reaper.Run)
	}
}

func (e *engine) startClusterJoin(g *supervised.Group, rs *runState) {
	if rs.clusterNode == nil || len(e.cfg.Cluster.Join) == 0 {
		return
	}

	joinTimeout := e.cfg.Cluster.JoinTimeout
	if joinTimeout == 0 {
		joinTimeout = defaultJoinTimeout
	}

	g.Go("cluster-join", func(joinCtx context.Context) error {
		err := e.joinWithRetry(joinCtx, rs.clusterNode, joinTimeout)

		if err == nil {
			e.logger.Info("cluster join succeeded", "members", len(rs.clusterNode.Members()))
			return nil
		}

		e.logger.Warn("cluster join: initial attempt failed, continuing background retry",
			"error", err)

		// Background retry: peers may come up later (rolling update, sequential pod starts).
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-joinCtx.Done():
				return nil
			case <-ticker.C:
				if _, jErr := rs.clusterNode.Join(e.cfg.Cluster.Join); jErr == nil {
					if len(rs.clusterNode.Members()) > 1 {
						e.logger.Info("cluster join succeeded (background retry)",
							"members", len(rs.clusterNode.Members()))
						return nil
					}
				}
			}
		}
	})
}

func (e *engine) registerShutdownSteps(g *supervised.Group, rs *runState) {
	// Cluster leave before listener teardown, else closed-UDP-socket noise from gossip goroutines.
	if rs.clusterNode != nil {
		if rs.peerFetcher != nil {
			rs.seq.AddStep("drain-peer-fetcher", 5*time.Second, func(ctx context.Context) error {
				return rs.peerFetcher.Close(ctx)
			})
		}
		if rs.broadcaster != nil {
			// Flush invalidation batches pre-leave so final purges reach peers (ADR-0044).
			rs.seq.AddStep("drain-broadcaster", 5*time.Second, func(_ context.Context) error {
				rs.broadcaster.Close()
				return nil
			})
		}
		rs.seq.AddStep("cluster-leave", 10*time.Second, func(ctx context.Context) error {
			return rs.clusterNode.Leave(context.WithoutCancel(ctx))
		})
	}
	rs.seq.AddStep("mark-not-ready", 15*time.Second, func(ctx context.Context) error {
		var wg errgroup.Group
		for _, ln := range rs.listeners {
			wg.Go(func() error { return ln.Shutdown(ctx) })
		}
		return wg.Wait()
	})
	// Close refresh handlers before the store: in-flight refreshes must not Put to a closed store.
	if len(rs.handlers) > 0 {
		rs.seq.AddStep("drain-refresh-handlers", 10*time.Second, func(ctx context.Context) error {
			var wg errgroup.Group
			for _, h := range rs.handlers {
				if !h.RefreshEnabled() {
					continue
				}
				wg.Go(func() error { return h.Close(ctx) })
			}
			// Swapped-out handlers (issue #951 decision 10) already Closed; join their in-flight refreshes.
			for _, h := range rs.swappedOut() {
				wg.Go(func() error { return h.Close(ctx) })
			}
			return wg.Wait()
		})
	}
	rs.seq.AddStep("flush-store", 10*time.Second, func(ctx context.Context) error {
		if err := rs.store.Close(ctx); err != nil {
			return err
		}
		return rs.nearCache.Close(ctx)
	})
	if rs.cfProp != nil {
		rs.seq.AddStep("drain-cloudflare", 5*time.Second, func(ctx context.Context) error {
			rs.cfCancel()
			return rs.cfProp.Close(ctx)
		})
	}
	g.Go("shutdown-sequencer", func(sqCtx context.Context) error {
		<-sqCtx.Done()
		rs.seq.Execute(context.WithoutCancel(sqCtx))
		return nil
	})
}

// joinWithRetry joins every 2s up to joinTimeout; nil on success, error past the deadline.
func (e *engine) joinWithRetry(ctx context.Context, c *cluster.Cluster, joinTimeout time.Duration) error {
	seeds := e.cfg.Cluster.Join
	ticker := time.NewTicker(joinRetryInterval)
	defer ticker.Stop()

	deadline := time.After(joinTimeout)
	for {
		_, err := c.Join(seeds)
		if err != nil {
			e.logger.Debug("cluster join attempt failed, retrying", "error", err)
		}
		if len(c.Members()) > 1 {
			e.logger.Info("cluster join succeeded", "members", len(c.Members()))
			return nil
		}

		select {
		case <-ctx.Done():
			return nil
		case <-deadline:
			return fmt.Errorf("cluster join: gave up after %s, running with local member only", joinTimeout)
		case <-ticker.C:
		}
	}
}

// trackHandler records route identity -> handler for reload reuse (issue #951).
func (rs *runState) trackHandler(identity string, h *cache.Handler) {
	rs.handlerMu.Lock()
	if rs.handlersByRoute == nil {
		rs.handlersByRoute = map[string]*cache.Handler{}
	}
	rs.handlersByRoute[identity] = h
	rs.handlerMu.Unlock()
}

// lastHandler returns the most recently appended rs.handlers entry.
func lastHandler(rs *runState) *cache.Handler {
	if len(rs.handlers) == 0 {
		return nil
	}
	return rs.handlers[len(rs.handlers)-1]
}

// startPoolGoroutines starts probe/reaper goroutines for reload-ADDED pools under
// reloadG (decision 11); boot pools keep theirs on the run group.
func (e *engine) startPoolGoroutines(rs *runState, newCfg *config.Config, newPools map[string]*origin.Pool, oldPools map[string]*origin.Pool) {
	if rs.reloadG == nil {
		return
	}
	for _, pc := range newCfg.UpstreamPools {
		if _, existed := oldPools[pc.Name]; existed {
			continue
		}
		p := newPools[pc.Name]
		if p == nil {
			continue
		}
		if pc.Health.Active.Path != "" {
			hc := origin.NewActiveHealthChecker(p, origin.ActiveHealthConfig{
				Path:               pc.Health.Active.Path,
				Method:             pc.Health.Active.Method,
				Interval:           pc.Health.Active.Interval,
				Timeout:            pc.Health.Active.Timeout,
				HealthyThreshold:   pc.Health.Active.HealthyThreshold,
				UnhealthyThreshold: pc.Health.Active.UnhealthyThreshold,
				ExpectedCodes:      pc.Health.Active.ExpectedStatusCodes,
			}, e.logger)
			rs.reloadG.Go("health-"+pc.Name, hc.Run)
		}
		if reaper := origin.NewEjectReaper(p); reaper != nil {
			rs.reloadG.Go("eject-reaper-"+pc.Name, reaper.Run)
		}
	}
}

// wireRejoinCatchup pushes the current gen+hash to joining peers (issue #951 decision 13);
// joiners apply only on hash match — divergence alerts via ConfigGen skew.
func (e *engine) wireRejoinCatchup(ctx context.Context, rs *runState) {
	if rs.clusterNode == nil || rs.broadcaster == nil {
		return
	}
	rs.clusterNode.SetOnPeerJoined(func(peer api.PeerInfo) {
		snap := rs.snapshot.Load()
		if snap == nil {
			return
		}
		go func() {
			//nolint:contextcheck // detached: the push must survive the memberlist event goroutine
			ack, err := rs.broadcaster.PushConfigReloadToPeer(ctx, peer, snap.gen, resolvedConfigSHA256(snap.cfg))
			if err != nil {
				e.logger.Warn("rejoin catch-up push failed", "peer", peer.Name, "error", err)
				return
			}
			e.logger.Info("rejoin catch-up pushed", "peer", peer.Name, "gen", snap.gen, "ack", ack.Status)
		}()
	})
}

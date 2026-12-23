package serve

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"gopkg.in/yaml.v3"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cli"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/internal/server"
)

// reloadFn serves POST /v1/config/reload (issue #817): a parse/validate failure
// leaves the daemon untouched; knob refusals apply the rest under needs_restart.
func (e *engine) reloadFn(rs *runState, reloads *prometheus.CounterVec) func(context.Context, admin.ConfigReloadRequest) (admin.ConfigReloadResult, error) {
	return func(ctx context.Context, req admin.ConfigReloadRequest) (admin.ConfigReloadResult, error) {
		if !e.cfg.Experimental.ConfigReload {
			return admin.ConfigReloadResult{}, admin.ErrReloadDisabled
		}
		// Decision 5: only the boot path reloads; a differing path 400s (silently ignoring is worse).
		newCfg, err := e.loadBootConfig(req, reloads)
		if err != nil {
			return admin.ConfigReloadResult{Path: e.configPath}, err
		}
		for _, w := range newCfg.Warnings {
			e.logger.Warn("config advisory after reload", "path", w.Path, "message", w.Message)
		}

		// Hash BEFORE the swap mutates state (issue #951); peers re-resolve their boot file likewise.
		hash := resolvedConfigSHA256(newCfg)
		res, gen, keyFormChange := e.applyConfigReload(ctx, rs, newCfg, reloads)
		res.Path = e.configPath
		e.hotCfg.Store(newCfg)

		e.fanoutAndReport(rs, reloads, ctx, &res, hash, gen, keyFormChange)
		return res, nil
	}
}

// loadBootConfig enforces decision 5 (boot path only) and loads+validates, counting rejections.
func (e *engine) loadBootConfig(req admin.ConfigReloadRequest, reloads *prometheus.CounterVec) (*config.Config, error) {
	if req.Path != "" && req.Path != e.configPath {
		reloads.WithLabelValues("rejected").Inc()
		return nil, fmt.Errorf("reload path %q is not the boot config %q: only the daemon's startup file can be reloaded", req.Path, e.configPath)
	}
	newCfg, err := config.Load(e.configPath)
	if err != nil {
		reloads.WithLabelValues("rejected").Inc()
		return nil, fmt.Errorf("reload %s: %w", e.configPath, err)
	}
	return newCfg, nil
}

// fanoutAndReport: cluster fan-out, fold acks, key-form downgrade (decision 7), metric+audit.
func (e *engine) fanoutAndReport(rs *runState, reloads *prometheus.CounterVec, ctx context.Context, res *admin.ConfigReloadResult, hash string, gen uint64, keyFormChange bool) {
	result := res.Result
	if result == "" {
		result = "noop"
		if len(res.Applied) > 0 {
			result = "applied"
		}
	}
	if rs.broadcaster != nil && gen > 0 {
		peerResults := rs.broadcaster.BroadcastConfigReload(ctx, gen, hash)
		for _, pr := range peerResults {
			ack := admin.PeerReloadAck{Peer: pr.Peer, Status: pr.Status}
			if pr.Err != nil {
				ack.Status = "error"
				ack.Error = pr.Err.Error()
			}
			res.Peers = append(res.Peers, ack)
		}
		if keyFormChange && result == "applied_all" && !allPeersAcked(peerResults) {
			result = "applied_local_only"
			res.Result = result
		}
	}
	reloads.WithLabelValues(result).Inc()
	e.logger.Info("config reload",
		"path", e.configPath,
		"result", result,
		"gen", gen,
		"applied", len(res.Applied),
		"unchanged", len(res.Unchanged),
		"needs_restart", len(res.NeedsRestart),
		"peers", len(res.Peers))
}

// allPeersAcked: every peer answered applied or current (decision 7's gate).
func allPeersAcked(results []cluster.ConfigReloadPeerResult) bool {
	for _, pr := range results {
		if pr.Status != "applied" && pr.Status != "current" {
			return false
		}
	}
	return true
}

// applyReload applies the hot-appliable subset and classifies the rest; pre-validating
// first keeps the hot subset atomic; the cold diff compares against boot e.cfg.
func (e *engine) applyReload(rs *runState, newCfg *config.Config) admin.ConfigReloadResult {
	var res admin.ConfigReloadResult
	type pending struct {
		knob hotKnob
		old  string
		new  string
	}
	var toApply []pending
	for _, k := range e.hotKnobsFor(newCfg, rs) {
		live := k.get()
		if live == k.fileValue {
			res.Unchanged = append(res.Unchanged, k.key)
			continue
		}
		normalized, err := k.set(k.fileValue, false)
		if err != nil {
			res.NeedsRestart = append(res.NeedsRestart, k.key+": "+err.Error())
			continue
		}
		toApply = append(toApply, pending{knob: k, old: live, new: normalized})
	}
	for _, p := range toApply {
		if _, err := p.knob.set(p.new, true); err != nil {
			res.NeedsRestart = append(res.NeedsRestart, p.knob.key+": "+err.Error())
			continue
		}
		res.Applied = append(res.Applied, admin.ConfigReloadChange{
			Key: p.knob.key, Old: p.old, New: p.new,
		})
	}

	// Cold diff against boot e.cfg (cold fields never change); coverage is name-keyed both sides.
	// A secret is diffed like any other field, but its values never reach the answer: the rows
	// of the redacted configurations say which values may be shown.
	covered := reloadCoveredPaths(newCfg, rs, oldSnapshotCfg(e, rs))
	bootRedacted, filedRedacted := e.cfg.Redacted(), newCfg.Redacted()
	redactedRows := map[string]cli.Row{}
	for _, row := range cli.Configs(&bootRedacted, &filedRedacted) {
		redactedRows[row.Path] = row
	}
	for _, row := range cli.Configs(e.cfg, newCfg) {
		if coveredPath(row.Path, covered) {
			continue
		}
		if redacted, visible := redactedRows[row.Path]; !visible || redacted.A != row.A || redacted.B != row.B {
			res.NeedsRestart = append(res.NeedsRestart, row.Path+": <redacted> -> <redacted>")
			continue
		}
		res.NeedsRestart = append(res.NeedsRestart,
			fmt.Sprintf("%s: %s -> %s", row.Path, row.A, row.B))
	}
	sort.Strings(res.NeedsRestart)
	return res
}

// oldSnapshotCfg returns the snapshot's config when available (issue #951), else boot.
func oldSnapshotCfg(e *engine, rs *runState) *config.Config {
	if snap := rs.snapshot.Load(); snap != nil && snap.cfg != nil {
		return snap.cfg
	}
	return e.cfg
}

// coveredPath: exact match or child of a covered container (routes[], upstream_pools[]).
func coveredPath(path string, covered map[string]struct{}) bool {
	if _, ok := covered[path]; ok {
		return true
	}
	for prefix := range covered {
		if strings.HasPrefix(path, prefix+"[") || strings.HasPrefix(path, prefix+".") {
			return true
		}
	}
	return false
}

// reloadCoveredPaths: global knob paths, passive health of pools in BOTH configs, and
// all of routes[]/upstream_pools[] (issue #951); name-keyed so index shifts don't misclassify.
func reloadCoveredPaths(cfg *config.Config, rs *runState, oldCfg *config.Config) map[string]struct{} {
	covered := map[string]struct{}{
		"cluster.ban_ttl":      {},
		"url_ring_sample_rate": {},
		// Phase 2: routes and pool membership/targets swap hot.
		"routes":         {},
		"upstream_pools": {},
	}
	oldNames := make(map[string]struct{}, len(oldCfg.UpstreamPools))
	for _, p := range oldCfg.UpstreamPools {
		oldNames[p.Name] = struct{}{}
	}
	for i, pool := range cfg.UpstreamPools {
		if _, live := rs.pools[pool.Name]; live {
			if _, wasOld := oldNames[pool.Name]; wasOld {
				covered[fmt.Sprintf("upstream_pools[%d].health.passive.consecutive_5xx", i)] = struct{}{}
				covered[fmt.Sprintf("upstream_pools[%d].health.passive.eject_for", i)] = struct{}{}
			}
		}
	}
	return covered
}

// reloadMetrics registers the config-reload audit counter.
func (e *engine) reloadMetrics() *prometheus.CounterVec {
	reloads := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bouine_config_reloads_total",
		Help: "Config reloads via POST /v1/config/reload, by result (applied, noop, rejected).",
	}, []string{"result"})
	e.metrics.Registry.MustRegister(reloads)
	return reloads
}

// configSnapshot is the immutable hot-swapped state (issue #951): route table, pool registry,
// last-applied config, gen; swapped whole so a failed build leaves the running one (decision 2).
type configSnapshot struct {
	// resolved config that produced this snapshot; drift reporting and fan-out hash read it.
	cfg *config.Config
	// pools in both snapshots are the same object (targets swapped in place); removed closed at swap.
	pools map[string]*origin.Pool
	// immutable router table; unchanged routes reuse the old routeEntry (decision 10).
	routes *server.RouteTable
	// route identity -> live handler, for swap Close and the shutdown drain.
	handlersByRoute map[string]*cache.Handler
	// config generation: boot = 1, each applied reload increments; exposed for convergence checks.
	gen uint64
}

// routeIdentity: name + match predicate (decision 12), mirroring Validate's uniqueness check.
func routeIdentity(rc config.Route) string {
	return rc.Name + "|" + rc.Match.Host + "|" + rc.Match.PathLabel() + "|" + fmt.Sprintf("%v", rc.Match.Methods)
}

// keyFormFingerprint: the key-form subset of a route (decision 7's all-peers-ack gate).
func keyFormFingerprint(rc config.Route) string {
	k := rc.Cache.Key
	b, _ := json.Marshal([]any{
		k.IncludeHost, k.VerbatimEncoding, k.IncludeHeaders, k.ExcludeHeaders,
		k.CookiePresence, k.CookieValues, k.StripQueryParams, k.KeepQueryParams,
		k.StripQueryPrefix, k.StripEmptyParams, k.DedupQueryParams,
	})
	return string(b)
}

// keyFormSet maps route identity -> key-form fingerprint.
func keyFormSet(routes []config.Route) map[string]string {
	m := make(map[string]string, len(routes))
	for _, rc := range routes {
		m[routeIdentity(rc)] = keyFormFingerprint(rc)
	}
	return m
}

// keyFormChanged: does the (identity -> key form) set differ, incl. add/remove/rename?
func keyFormChanged(oldCfg, newCfg *config.Config) bool {
	oldSet := keyFormSet(oldCfg.Routes)
	newSet := keyFormSet(newCfg.Routes)
	if len(oldSet) != len(newSet) {
		return true
	}
	for id, fp := range newSet {
		if oldFP, ok := oldSet[id]; !ok || oldFP != fp {
			return true
		}
	}
	return false
}

// resolvedConfigSHA256 hashes the canonical YAML of the RESOLVED config (decision 8) — never
// file bytes (per-daemon ${VAR}); per-node listen/cluster fields zeroed, they legitimately differ.
func resolvedConfigSHA256(cfg *config.Config) string {
	c := *cfg
	c.Listen = config.Listen{}
	c.Cluster.NodeName = ""
	c.Cluster.Join = nil
	cfg = &c
	b, err := yaml.Marshal(cfg)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// swapPools reconciles the registry (decisions 1+11): common pools keep their object, targets
// swapped in place; added built fresh, removed returned for Close; connect/active-health stay cold.
func (e *engine) swapPools(newCfg *config.Config, oldPools map[string]*origin.Pool, metrics *origin.Metrics) (map[string]*origin.Pool, []*origin.Pool, error) {
	newPools := make(map[string]*origin.Pool, len(newCfg.UpstreamPools))
	var removed []*origin.Pool
	for _, pc := range newCfg.UpstreamPools {
		if old, ok := oldPools[pc.Name]; ok {
			targets, err := mergeTargets(old, pc.Targets, metrics)
			if err != nil {
				return nil, nil, fmt.Errorf("pool %q: %w", pc.Name, err)
			}
			old.SetTargets(targets)
			newPools[pc.Name] = old
			continue
		}
		p, err := origin.NewPool(buildPoolConfig(pc, e.logger, metrics))
		if err != nil {
			return nil, nil, err
		}
		newPools[pc.Name] = p
	}
	for name, p := range oldPools {
		if _, ok := newPools[name]; !ok {
			removed = append(removed, p)
		}
	}
	sort.Slice(removed, func(i, j int) bool { return removed[i].Name < removed[j].Name })
	return newPools, removed, nil
}

// mergeTargets: same-addr targets reused (eject/error state preserved); new addrs get fresh ones.
func mergeTargets(p *origin.Pool, addrs []string, metrics *origin.Metrics) ([]*origin.Target, error) {
	out := make([]*origin.Target, 0, len(addrs))
	for _, addr := range addrs {
		if t := p.TargetByAddr(addr); t != nil {
			out = append(out, t)
			continue
		}
		t, err := origin.NewTargetForReload(addr, metrics)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, nil
}

// applyConfigReload swaps the snapshot, then applies hot knobs; build errors leave it untouched.
func (e *engine) applyConfigReload(ctx context.Context, rs *runState, newCfg *config.Config, reloads *prometheus.CounterVec) (admin.ConfigReloadResult, uint64, bool) {
	old := rs.snapshot.Load()
	oldCfg := old.cfg

	newGen := old.gen + 1
	res := admin.ConfigReloadResult{Path: e.configPath}
	res.Gen = newGen

	// (a) pool reconciliation: add new pools, swap common targets, collect removed.
	newPools, removedPools, err := e.swapPools(newCfg, old.pools, rs.originMetrics)
	if err != nil {
		reloads.WithLabelValues("rejected").Inc()
		res.NeedsRestart = append(res.NeedsRestart, "routes/pools build failed: "+err.Error())
		return res, old.gen, false
	}

	// (b)+(c) route table build; done BEFORE the store so a failure leaves the snapshot untouched.
	tb, newHandlers, changedHandlers, ok := e.buildRouteTableForReload(rs, oldCfg, newCfg, old, newPools, reloads, &res)
	if !ok {
		return res, old.gen, false
	}

	// key-form gate (decision 7): refused unless every live peer acks.
	keyFormChange := keyFormChanged(oldCfg, newCfg)

	// (d) one atomic store.
	newSnap := &configSnapshot{
		cfg:             newCfg,
		gen:             newGen,
		pools:           newPools,
		routes:          tb.Table(),
		handlersByRoute: newHandlers,
	}
	rs.router.SetTable(newSnap.routes)
	rs.snapshot.Store(newSnap)

	// Close-at-swap (decision 10): changed handlers Closed; drained set joined by shutdown.
	for _, h := range changedHandlers {
		_ = h.Close(ctx)
		rs.drainSwapped(h)
	}
	// Removed pools Close; in-flight fetches finish — post-swap no route references them.
	for _, p := range removedPools {
		_ = p.Close(ctx)
	}
	// Added pools: probe + reaper goroutines on the supervised group (decision 11).
	e.startPoolGoroutines(rs, newCfg, newPools, old.pools)

	// Hot knobs still apply on top (phase 1 subset).
	knobRes := e.applyReload(rs, newCfg)
	res.Applied = append(res.Applied, knobRes.Applied...)
	res.Unchanged = append(res.Unchanged, knobRes.Unchanged...)
	res.NeedsRestart = append(res.NeedsRestart, knobRes.NeedsRestart...)

	result := "applied"
	if keyFormChange {
		result = "applied_all"
	}
	res.Result = result
	reloads.WithLabelValues(result).Inc()
	return res, newGen, keyFormChange
}

// routeHotConfigEqual: every hot-swappable route field unchanged (identity matched).
func routeHotConfigEqual(old, new config.Route) bool {
	a, _ := json.Marshal(old)
	b, _ := json.Marshal(new)
	return string(a) == string(b)
}

// publishBootSnapshot builds the initial snapshot (gen = 1) as the reload/fan-out baseline.
func (e *engine) publishBootSnapshot(rs *runState) {
	if rs.router == nil {
		return
	}
	rs.router.Freeze()
	rs.snapshot.Store(&configSnapshot{
		cfg:             e.cfg,
		gen:             1,
		pools:           rs.pools,
		routes:          rs.router.LiveTable(),
		handlersByRoute: rs.handlersByRoute,
	})
}

// buildRouteTableForReload: unchanged routes reuse their entry, changed routes rebuild against
// the new pools; failures record needs_restart and return ok=false (snapshot untouched).
func (e *engine) buildRouteTableForReload(rs *runState, oldCfg, newCfg *config.Config, old *configSnapshot, newPools map[string]*origin.Pool, reloads *prometheus.CounterVec, res *admin.ConfigReloadResult) (*server.TableBuilder, map[string]*cache.Handler, []*cache.Handler, bool) {
	tb := server.NewTableBuilder()
	newHandlers := make(map[string]*cache.Handler, len(newCfg.Routes))
	var changedHandlers []*cache.Handler
	oldByIdentity := make(map[string]config.Route, len(oldCfg.Routes))
	for _, rc := range oldCfg.Routes {
		oldByIdentity[routeIdentity(rc)] = rc
	}
	for _, rc := range newCfg.Routes {
		id := routeIdentity(rc)
		if oldEntry, ok := old.routes.EntryByIdentity(id); ok && routeHotConfigEqual(oldByIdentity[id], rc) {
			methods := make([]string, 0, len(oldEntry.Methods))
			for m := range oldEntry.Methods {
				methods = append(methods, m)
			}
			sort.Strings(methods)
			if perr := tb.WithIdentity(id).Add(server.RouteSpec{
				Host: oldEntry.Host, PathPrefix: oldEntry.PathPrefix, Path: oldEntry.Path,
				Label: oldEntry.Label, Pool: oldEntry.Pool, Methods: methods,
				Handler: oldEntry.Handler, FastPath: oldEntry.FastPath,
			}); perr != nil {
				reloads.WithLabelValues("rejected").Inc()
				res.NeedsRestart = append(res.NeedsRestart, perr.Error())
				return nil, nil, nil, false
			}
			newHandlers[id] = old.handlersByRoute[id]
			continue
		}
		handler, fp, perr := e.buildRouteHandlerForReload(rs, rc, newPools)
		if perr != nil {
			reloads.WithLabelValues("rejected").Inc()
			res.NeedsRestart = append(res.NeedsRestart, fmt.Sprintf("route %q build failed: %s", rc.Name, perr))
			return nil, nil, nil, false
		}
		if handler == nil {
			continue
		}
		if perr := tb.WithIdentity(id).Add(server.RouteSpec{
			Host: rc.Match.Host, PathPrefix: rc.Match.PathPrefix, Path: rc.Match.Path,
			Label: rc.Name, Pool: rc.Pool, Methods: rc.Match.Methods,
			Handler: handler, FastPath: fp,
		}); perr != nil {
			reloads.WithLabelValues("rejected").Inc()
			res.NeedsRestart = append(res.NeedsRestart, fmt.Sprintf("route %q: %s", rc.Name, perr))
			return nil, nil, nil, false
		}
		if h := old.handlersByRoute[id]; h != nil {
			changedHandlers = append(changedHandlers, h)
		}
		newHandlers[id] = rs.handlersByRoute[id]
	}
	return tb, newHandlers, changedHandlers, true
}

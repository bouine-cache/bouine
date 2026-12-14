package serve

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/internal/storage"
)

// hotKnob is one runtime-tunable knob (#815): get/set are engine-owned closures;
// set validates, normalizes, and applies atomically, returning the normalized value.
//
//nolint:govet // fieldalignment: admin-plane type, not on any hot path
type hotKnob struct {
	key         string
	description string
	// built-in default; what the boot config falls back to at zero.
	def string
	// effective boot value (default, not "0", when unset) so drift rows read truthfully.
	fileValue string
	// whether the boot config set the knob explicitly.
	fromFile bool
	get      func() string
	// validates/normalizes; apply=false (dry-run) must not mutate live state.
	set func(value string, apply bool) (string, error)
}

// source: "file" = explicit boot value, "default" = file left it, "runtime" = drifted.
func (k hotKnob) source(value string) string {
	if value == k.fileValue {
		if k.fromFile {
			return "file"
		}
		return "default"
	}
	return "runtime"
}

// hotKnobsFn builds the GET /v1/config/hot document: live value, source, restart value.
func (e *engine) hotKnobsFn(knobs func() []hotKnob) func() []admin.HotKnob {
	return func() []admin.HotKnob {
		list := knobs()
		out := make([]admin.HotKnob, 0, len(list))
		for _, k := range list {
			value := k.get()
			out = append(out, admin.HotKnob{
				Key:         k.key,
				Value:       value,
				Source:      k.source(value),
				FileValue:   k.fileValue,
				Default:     k.def,
				Description: k.description,
			})
		}
		return out
	}
}

// hotApplyLocal applies one knob via the registry; never fans out — only the admin
// surface propagates (keeps fan-out loop-free); issuer names the audit origin.
func (e *engine) hotApplyLocal(knobs func() []hotKnob, sets *prometheus.CounterVec, req admin.HotSetRequest, issuer string) (admin.HotSetResult, error) {
	for _, k := range knobs() {
		if k.key != req.Key {
			continue
		}
		res, err := applyHotKnob(k, req, sets)
		if err != nil {
			return admin.HotSetResult{}, err
		}
		e.logger.Info("hot config set",
			"key", req.Key,
			"old", res.OldValue,
			"new", res.NewValue,
			"dry_run", req.DryRun,
			"issuer", issuer)
		return res, nil
	}
	return admin.HotSetResult{}, unknownHotKeyError(req.Key)
}

// unknownHotKeyError names the cold-only per-route namespace so operators get the fix.
func unknownHotKeyError(key string) error {
	if strings.HasPrefix(key, "route:") {
		return fmt.Errorf("per-route values are not hot-appliable: route tables are built at startup; set the route in your YAML and redeploy")
	}
	return fmt.Errorf("unknown hot config key %q; run 'bouine config get' to list keys", key)
}

// hotSetFn: local apply + synchronous fan-out (issue #815); dry runs never fan out.
func (e *engine) hotSetFn(knobs func() []hotKnob, sets *prometheus.CounterVec, broadcast func(context.Context, string, string) int) func(context.Context, admin.HotSetRequest) (admin.HotSetResult, error) {
	return func(ctx context.Context, req admin.HotSetRequest) (admin.HotSetResult, error) {
		res, err := e.hotApplyLocal(knobs, sets, req, "")
		if err != nil || req.DryRun || broadcast == nil {
			return res, err
		}
		res.Peers = broadcast(ctx, req.Key, req.Value)
		return res, nil
	}
}

// hotBroadcastFn adapts the broadcaster to hotSetFn's signature; nil without a cluster.
func (e *engine) hotBroadcastFn(rs *runState) func(context.Context, string, string) int {
	if rs.broadcaster == nil {
		return nil
	}
	return rs.broadcaster.BroadcastHotSet
}

func applyHotKnob(k hotKnob, req admin.HotSetRequest, sets *prometheus.CounterVec) (admin.HotSetResult, error) {
	old := k.get()
	normalized, err := k.set(req.Value, !req.DryRun)
	if err != nil {
		sets.WithLabelValues("rejected").Inc()
		return admin.HotSetResult{}, err
	}
	res := admin.HotSetResult{
		Key:      req.Key,
		OldValue: old,
		NewValue: normalized,
		Applied:  !req.DryRun,
		Warning:  admin.HotSetWarning,
	}
	if req.DryRun {
		sets.WithLabelValues("dry_run").Inc()
		return res, nil
	}
	sets.WithLabelValues("applied").Inc()
	return res, nil
}

// hotKnobList builds the knob set over the live components (issue #815); missing
// components report unavailable; file values from hotCfg keep drift truthful.
func (e *engine) hotKnobList(rs *runState) []hotKnob {
	return e.hotKnobsFor(e.hotCfg.Load(), rs)
}

// hotKnobsFor builds the registry against cfg; get/set bind live components (issue #817).
func (e *engine) hotKnobsFor(cfg *config.Config, rs *runState) []hotKnob {
	knobs := []hotKnob{
		banTTLKnob(cfg.Cluster.BanTTL, rs.store),
		urlRingSampleRateKnob(cfg.URLRingSampleRate,
			rs.rings.URL.SampleRate, rs.rings.URL.SetSampleRate),
	}
	return append(knobs, poolKnobs(cfg, e.cfg, rs.pools)...)
}

// poolKnobs builds per-pool knobs, name-sorted (issue #815); bootCfg answers
// capability only — which eject_for reapers boot started (issue #817).
func poolKnobs(cfg *config.Config, bootCfg *config.Config, pools map[string]*origin.Pool) []hotKnob {
	fileValues := make(map[string]config.HealthPolicy, len(cfg.UpstreamPools))
	for _, pool := range cfg.UpstreamPools {
		fileValues[pool.Name] = pool.Health
	}
	bootValues := make(map[string]config.HealthPolicy, len(bootCfg.UpstreamPools))
	for _, pool := range bootCfg.UpstreamPools {
		bootValues[pool.Name] = pool.Health
	}
	names := make([]string, 0, len(pools))
	for name := range pools {
		names = append(names, name)
	}
	sort.Strings(names)
	knobs := make([]hotKnob, 0, 2*len(names))
	for _, name := range names {
		health, present := fileValues[name]
		if !present {
			// Pool absent from the reloaded file: membership is cold-only, so a needs_restart row.
			continue
		}
		bootHealth := bootValues[name]
		knobs = append(knobs,
			poolConsecutive5xxKnob(name, health.Passive.Consecutive5xx, pools[name]),
			poolEjectForKnob(name, health.Passive.EjectFor, bootHealth.Passive.EjectFor, bootHealth.Passive.Consecutive5xx, pools[name]),
		)
	}
	return knobs
}

// hotSetsMetric registers the hot-config audit counter.
func (e *engine) hotSetsMetric() *prometheus.CounterVec {
	sets := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bouine_config_hot_sets_total",
		Help: "Hot config point mutations via POST /v1/config/hot, by result (applied, dry_run, rejected).",
	}, []string{"result"})
	e.metrics.Registry.MustRegister(sets)
	return sets
}

// banTTLKnob builds cluster.ban_ttl over stores exposing the setter.
func banTTLKnob(fileValue time.Duration, store any) hotKnob {
	// Zero in config means DefaultBanTTL applies — the shown default, not 0s.
	effective := storage.DefaultBanTTL
	if fileValue > 0 {
		effective = fileValue
	}
	return hotKnob{
		key:         "cluster.ban_ttl",
		description: "how long a lazy invalidation ban stays active before prune paths drop it; 0 applies the built-in 24h default",
		def:         storage.DefaultBanTTL.String(),
		fileValue:   effective.String(),
		fromFile:    fileValue > 0,
		get: func() string {
			if ts, ok := store.(interface {
				SetBanTTL(time.Duration)
				BanTTL() time.Duration
			}); ok {
				return ts.BanTTL().String()
			}
			return effective.String()
		},
		set: func(value string, apply bool) (string, error) {
			d, err := parseHotDuration(value)
			if err != nil {
				return "", fmt.Errorf("invalid duration %q: %w", value, err)
			}
			// Capability check before apply so dry runs report the same error.
			ts, ok := store.(interface {
				SetBanTTL(time.Duration)
				BanTTL() time.Duration
			})
			if !ok {
				return "", fmt.Errorf("cluster.ban_ttl is not hot-appliable on this store")
			}
			if apply {
				ts.SetBanTTL(d)
			}
			return d.String(), nil
		},
	}
}

// urlRingSampleRateKnob builds the ring sample-rate knob (default 0 = record all).
func urlRingSampleRateKnob(fileValue int, get func() int, set func(int)) hotKnob {
	return hotKnob{
		key:         "url_ring_sample_rate",
		description: "1-in-N sampling for the dashboard URL ring; 0 records every non-HIT request, 100 records 1 in 100",
		def:         "0",
		fileValue:   strconv.Itoa(fileValue),
		fromFile:    fileValue > 0,
		get: func() string {
			return strconv.Itoa(get())
		},
		set: func(value string, apply bool) (string, error) {
			n, err := strconv.Atoi(value)
			if err != nil {
				return "", fmt.Errorf("invalid integer %q", value)
			}
			if n < 0 {
				return "", fmt.Errorf("sample rate must be >= 0, got %d", n)
			}
			if apply {
				set(n)
			}
			return strconv.Itoa(n), nil
		},
	}
}

// poolConsecutive5xxKnob: consecutive-5xx eject threshold, fully hot (read per request).
func poolConsecutive5xxKnob(poolName string, fileValue int, p *origin.Pool) hotKnob {
	return hotKnob{
		key:         "pool:" + poolName + ".health.passive.consecutive_5xx",
		description: "consecutive failed fetches before a target of this pool is passively ejected; 0 disables passive ejection",
		def:         "0",
		fileValue:   strconv.Itoa(fileValue),
		fromFile:    fileValue > 0,
		get:         func() string { return strconv.Itoa(p.Consecutive5xx()) },
		set: func(value string, apply bool) (string, error) {
			n, err := strconv.Atoi(value)
			if err != nil {
				return "", fmt.Errorf("invalid integer %q", value)
			}
			if n < 0 {
				return "", fmt.Errorf("threshold must be >= 0, got %d", n)
			}
			if apply {
				p.SetConsecutive5xx(n)
			}
			return strconv.Itoa(n), nil
		},
	}
}

// poolEjectForKnob: how long an ejected target stays out; the reaper must have
// started at boot, so reaper-less pools fail dry runs and real sets alike.
func poolEjectForKnob(poolName string, fileValue, bootValue time.Duration, bootConsecutive5xx int, p *origin.Pool) hotKnob {
	// Reapers start once at boot — capability derives from BOOT values, not the reloaded file.
	reaperRuns := bootValue > 0 || bootConsecutive5xx > 0
	return hotKnob{
		key: "pool:" + poolName + ".health.passive.eject_for",
		description: "how long a passively ejected target of this pool stays out before the reaper restores it; " +
			"leaving it unset uses the built-in 30s default on pools with passive health, while a runtime set of 0 disables restore until changed back; " +
			"runtime changes need the reaper started at boot (eject_for set, or passive health enabled)",
		def:       "30s",
		fileValue: fileValue.String(),
		fromFile:  reaperRuns,
		get:       func() string { return p.EjectFor().String() },
		set: func(value string, apply bool) (string, error) {
			if !reaperRuns {
				return "", fmt.Errorf("eject_for reaper is not running for pool %q: the boot config left health.passive.eject_for unset and passive health disabled, "+
					"so no reaper would honor a runtime change; set eject_for in your YAML and restart", poolName)
			}
			d, err := parseHotDuration(value)
			if err != nil {
				return "", fmt.Errorf("invalid duration %q: %w", value, err)
			}
			if apply {
				p.SetEjectFor(d)
			}
			return d.String(), nil
		},
	}
}

// parseHotDuration accepts Go duration syntax or a bare integer read as seconds.
func parseHotDuration(value string) (time.Duration, error) {
	if secs, err := strconv.Atoi(value); err == nil {
		if secs < 0 {
			return 0, fmt.Errorf("negative durations are not allowed")
		}
		return time.Duration(secs) * time.Second, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, err
	}
	if d < 0 {
		return 0, fmt.Errorf("negative durations are not allowed")
	}
	return d, nil
}

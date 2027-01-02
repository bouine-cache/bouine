package cluster

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/bouine-cache/bouine/internal/config"
)

// Metrics holds Prometheus counters for cluster-level events. Nil pointers
// are safe — Inc/Add/Set are no-ops when the collector is nil — so
// single-node mode can skip registration entirely.
//
// Stable.
type Metrics struct {
	// ModeInfo is a constant gauge set to 1 for the active cluster
	// mode label. Registers once at startup.
	ModeInfo *prometheus.GaugeVec
	// InvalidationsGossip tracks invalidation events received via
	// gossip (both purge and ban, all modes).
	InvalidationsGossip *prometheus.CounterVec
	// InvalidationsHTTP tracks invalidation events sent via HTTP
	// fan-out (strong mode only).
	InvalidationsHTTP *prometheus.CounterVec
	// BroadcastFailures counts HTTP fan-out failures by type, labelled by
	// reason (dial, timeout, 5xx). Non-zero means peers may have missed an
	// invalidation; gossip provides redundant delivery.
	BroadcastFailures *prometheus.CounterVec
	// GossipDrops counts memberlist "handler queue full" warnings — messages
	// dropped when the receiving node's handoff queue overflowed. Non-zero
	// means HandoffQueueDepth may need tuning or bursts throttling (issue #201).
	GossipDrops prometheus.Counter
	// RingEmpty counts Owner calls with a zero-vnode ring. Non-zero is a
	// correctness regression: the node is failing open to single-node
	// ownership (issue #305).
	RingEmpty prometheus.Counter
	// BroadcastOverflows counts batcher queue overflows: events bypass
	// batching for unbatched delivery (delivery preserved, batching win lost).
	// ADR-0044.
	BroadcastOverflows prometheus.Counter
	// GossipOversizedDrops counts gossip frames dropped because they cannot
	// fit memberlist's UDP window even in an empty round. Batches are split
	// at enqueue time, so non-zero indicates a bug or a pathological single
	// event (issue #754).
	GossipOversizedDrops prometheus.Counter
	// GossipBoundedDrops counts gossip frames evicted from the head of the
	// bounded pending queue (gossipQueueCap): the enqueue rate exceeded the
	// drain rate memberlist's gossip rounds can sustain, so the oldest
	// redundant frame gives way to the newest. In strong mode the HTTP
	// fan-out is the primary delivery path and has already delivered them;
	// a sustained non-zero rate means the gossip backlog is saturated and
	// redundant coverage is being shed — operators tune the invalidation
	// rate or accept it.
	GossipBoundedDrops prometheus.Counter
	// PeerFetchVariantMismatch counts peer-fetch RPCs rejected by the RFC 9111
	// §4.1 variant-assertion gate, by side: "server" (the owner answered a
	// requested variant with another variant's body or the primary-key Vary
	// resolver) or "consumer" (the fetched object's stored variant does not
	// select the local request). Sustained non-zero indicates a mixed-version
	// fleet or a peer serving wrong-variant content (issue #633).
	PeerFetchVariantMismatch *prometheus.CounterVec
	// PeerFetchResolverAnswers counts the ADR-0068 resolver-metadata answer
	// class, by side: "server" (the owner answered a blank-assertion ask with
	// the metadata-only Vary resolver so the requester can derive the Vary
	// list) or "consumer" (the requester completed the two-step resolution
	// and served the routed variant). Zero consumer-side means Vary cold
	// misses on non-owners go to origin instead of converging through the
	// owner — e.g. a mixed-version fleet.
	PeerFetchResolverAnswers *prometheus.CounterVec
	// PeerFetchDerivedFallback counts ADR-0071 config-derived Vary derivations
	// that proved wrong: the bare ask's metadata carried a Vary list beyond
	// the policy-derived one, so the route fell back to the ADR-0068 two-step
	// at one extra peer RPC per Vary cold miss. Sustained non-zero means a
	// route's origin declares Vary fields outside its cache.key include list.
	PeerFetchDerivedFallback prometheus.Counter

	// broadcastFailuresTotal is a lock-free total of all broadcast failures,
	// used by the dashboard insights engine without reading Prometheus dto.
	broadcastFailuresTotal atomic.Int64
	// peerFetchVariantMismatchTotal is a lock-free total across both sides,
	// exposed via PeerFetchVariantMismatchCount for the insights engine.
	peerFetchVariantMismatchTotal atomic.Int64
}

// RegisterMetrics creates and registers the cluster metrics on the given
// registry; nil disables metrics (single-node mode).
func RegisterMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return &Metrics{}
	}
	m := &Metrics{
		ModeInfo: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "bouine",
			Name:      "cluster_mode_info",
			Help:      "Cluster consistency mode. Always 1; the label identifies the mode (strong, eventual).",
		}, []string{"mode"}),
		InvalidationsGossip: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "cluster_invalidations_gossip_total",
			Help:      "Invalidation events received via gossip, by type (purge, ban).",
		}, []string{"type"}),
		InvalidationsHTTP: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "cluster_invalidations_http_total",
			Help:      "Invalidation events sent via HTTP fan-out, by type (purge, ban). Strong mode only.",
		}, []string{"type"}),
		BroadcastFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "cluster_broadcast_failures_total",
			Help:      "HTTP fan-out failures by invalidation type and reason. Gossip provides redundant delivery.",
		}, []string{"type", "reason"}),
		GossipDrops: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "cluster_gossip_drops_total",
			Help:      "Memberlist handler queue full warnings — messages dropped because the receiving node's handoff queue overflowed.",
		}),
		RingEmpty: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "cluster_ring_empty_total",
			Help:      "Number of times Owner was called with an empty consistent-hash ring. Non-zero indicates a silent correctness regression.",
		}),
		BroadcastOverflows: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "cluster_broadcast_overflows_total",
			Help:      "Invalidation batcher queue overflows. Events fall back to unbatched delivery; delivery is preserved.",
		}),
		GossipOversizedDrops: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "cluster_gossip_oversized_drops_total",
			Help:      "Gossip frames dropped because they cannot fit the UDP gossip window. Non-zero indicates a bug or a pathological event; see issue #754.",
		}),
		GossipBoundedDrops: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "cluster_gossip_bounded_drops_total",
			Help:      "Gossip frames evicted from the bounded pending queue (oldest first) because the enqueue rate exceeds what gossip rounds drain. HTTP fan-out already delivered them; sustained non-zero means the gossip backlog is saturated.",
		}),
		PeerFetchVariantMismatch: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "peer_fetch_variant_mismatch_total",
			Help:      "Peer-fetch RPCs rejected by the RFC 9111 variant-assertion gate, by side (server, consumer). Sustained non-zero rate indicates a mixed-version fleet or a peer serving wrong-variant content.",
		}, []string{"side"}),
		PeerFetchResolverAnswers: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "peer_fetch_resolver_answers_total",
			Help:      "Metadata-only Vary resolver answers served over peer fetch, by side (server, consumer). Zero consumer-side means Vary cold misses on non-owners bypass owner convergence (ADR-0068).",
		}, []string{"side"}),
		PeerFetchDerivedFallback: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "peer_fetch_derived_fallback_total",
			Help:      "Config-derived Vary derivations (ADR-0071) that proved wrong: the bare ask's metadata carried a Vary list beyond the policy-derived one, so the route fell back to the ADR-0068 two-step at one extra peer RPC per Vary cold miss. Sustained non-zero means a route's origin declares Vary fields outside its cache.key include list; the warn log carries the route and both lists.",
		}),
	}
	reg.MustRegister(
		m.ModeInfo,
		m.InvalidationsGossip,
		m.InvalidationsHTTP,
		m.BroadcastFailures,
		m.GossipDrops,
		m.RingEmpty,
		m.BroadcastOverflows,
		m.GossipOversizedDrops,
		m.GossipBoundedDrops,
		m.PeerFetchVariantMismatch,
		m.PeerFetchResolverAnswers,
		m.PeerFetchDerivedFallback,
	)
	return m
}

// SetMode sets the cluster_mode_info gauge to 1 for the given mode and
// resets the other mode to 0.
func (m *Metrics) SetMode(mode string) {
	if m == nil || m.ModeInfo == nil {
		return
	}
	for _, label := range []string{string(config.ClusterModeStrong), string(config.ClusterModeEventual)} {
		if label == mode {
			m.ModeInfo.WithLabelValues(label).Set(1)
		} else {
			m.ModeInfo.WithLabelValues(label).Set(0)
		}
	}
}

// IncGossipInvalidation increments the gossip invalidation counter for the
// given type ("purge" or "ban").
func (m *Metrics) IncGossipInvalidation(typ string) {
	if m == nil || m.InvalidationsGossip == nil {
		return
	}
	m.InvalidationsGossip.WithLabelValues(typ).Inc()
}

// IncHTTPInvalidation increments the HTTP fan-out invalidation counter for
// the given type ("purge" or "ban").
func (m *Metrics) IncHTTPInvalidation(typ string) {
	if m == nil || m.InvalidationsHTTP == nil {
		return
	}
	m.InvalidationsHTTP.WithLabelValues(typ).Inc()
}

// IncBroadcastFailure increments the broadcast-failure counter for the given
// type and reason ("dial", "timeout", "5xx", "marshal").
func (m *Metrics) IncBroadcastFailure(typ, reason string) {
	if m == nil || m.BroadcastFailures == nil {
		return
	}
	m.BroadcastFailures.WithLabelValues(typ, reason).Inc()
	m.broadcastFailuresTotal.Add(1)
}

// IncGossipDrop increments the gossip-drops counter (memberlist "handler
// queue full" warning).
func (m *Metrics) IncGossipDrop() {
	if m == nil || m.GossipDrops == nil {
		return
	}
	m.GossipDrops.Inc()
}

// IncBroadcastOverflow increments the batcher-overflow counter.
func (m *Metrics) IncBroadcastOverflow() {
	if m == nil || m.BroadcastOverflows == nil {
		return
	}
	m.BroadcastOverflows.Inc()
}

// IncGossipOversizedDrop increments the oversized-frame drop counter.
func (m *Metrics) IncGossipOversizedDrop() {
	if m == nil || m.GossipOversizedDrops == nil {
		return
	}
	m.GossipOversizedDrops.Inc()
}

// IncGossipBoundedDrop increments the bounded-queue eviction counter: the
// pending gossip backlog hit gossipQueueCap and the oldest redundant frame
// gave way to the newest enqueue.
func (m *Metrics) IncGossipBoundedDrop() {
	if m == nil || m.GossipBoundedDrops == nil {
		return
	}
	m.GossipBoundedDrops.Inc()
}

// IncPeerFetchVariantMismatch increments the variant-mismatch counter for
// the given side ("server" or "consumer"); nil-safe (single-node mode never
// registers the vec).
func (m *Metrics) IncPeerFetchVariantMismatch(side string) {
	if m == nil || m.PeerFetchVariantMismatch == nil {
		return
	}
	m.PeerFetchVariantMismatch.WithLabelValues(side).Inc()
	m.peerFetchVariantMismatchTotal.Add(1)
}

// PeerFetchVariantMismatchCount returns the total variant mismatches across
// both sides; used by the dashboard insights engine.
func (m *Metrics) PeerFetchVariantMismatchCount() int64 {
	if m == nil {
		return 0
	}
	return m.peerFetchVariantMismatchTotal.Load()
}

// IncPeerFetchResolverAnswer increments the resolver-answer counter for the
// given side; nil-safe (single-node mode never registers the vec).
func (m *Metrics) IncPeerFetchResolverAnswer(side string) {
	if m == nil || m.PeerFetchResolverAnswers == nil {
		return
	}
	m.PeerFetchResolverAnswers.WithLabelValues(side).Inc()
}

// IncPeerFetchDerivedFallback increments the derived-fallback counter: a
// config-derived Vary derivation (ADR-0071) proved wrong and the route fell
// back to the ADR-0068 two-step. Nil-safe.
func (m *Metrics) IncPeerFetchDerivedFallback() {
	if m == nil || m.PeerFetchDerivedFallback == nil {
		return
	}
	m.PeerFetchDerivedFallback.Inc()
}

// IncRingEmpty increments the ring-empty counter (Owner called with a
// zero-member ring).
func (m *Metrics) IncRingEmpty() {
	if m == nil || m.RingEmpty == nil {
		return
	}
	m.RingEmpty.Inc()
}

// BroadcastFailuresCount returns the total broadcast failures across all
// types and reasons; used by the dashboard insights engine.
func (m *Metrics) BroadcastFailuresCount() int64 {
	if m == nil {
		return 0
	}
	return m.broadcastFailuresTotal.Load()
}

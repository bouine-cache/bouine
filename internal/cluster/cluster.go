package cluster

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/xxhash/v3"
	"github.com/hashicorp/memberlist"

	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/pkg/api"
)

// defaultHandoffQueueDepth is the memberlist per-peer message buffer depth.
// memberlist@v0.6.0's default is 1024 (config.go:335); bouine uses 4096 to
// absorb production bursts of cache invalidations (issue #201).
const defaultHandoffQueueDepth = 4096

// MaxHandoffQueueDepth is the upper bound for HandoffQueueDepth. Each slot
// costs a pointer + message header in memberlist's per-peer list;
// 1<<20 × 50 peers ≈ 50 M entries worst case. config.maxHandoffQueueDepth
// mirrors this value for YAML validation.
const MaxHandoffQueueDepth = 1 << 20 // 1,048,576

// DefaultPushPullInterval is the memberlist push/pull sync interval used
// when the config leaves it unset (replaces memberlist's 30s default so
// invalidations propagate promptly). Also surfaced on the dashboard.
const DefaultPushPullInterval = 5 * time.Second

// DefaultReconcileInterval is how often the background reconcile pass
// self-heals the ring from memberlist's live member view — it backs up the
// NotifyJoin/NotifyLeave delegates and the push/pull prune, which can both
// miss a peer that restarted without a delivered event.
const DefaultReconcileInterval = 30 * time.Second

// Config controls the cluster membership layer.
//
// Stable.
type Config struct {
	// PeerInfo is the metadata this node broadcasts to peers.
	PeerInfo api.PeerInfo
	// Logger receives gossip and lifecycle records. Defaults to
	// a SampledLogger wrapping slog.Default().
	Logger observability.Logger
	// NodeName is the unique identifier for this node (pod name).
	// Defaults to the hostname if empty.
	NodeName string
	// BindAddr is the gossip listener address (host:port).
	BindAddr string
	// AdvertiseAddr is the address announced to peers (optional;
	// useful behind NAT or in K8s where the pod IP differs).
	AdvertiseAddr string
	// Mode determines how cache keys are distributed: strong uses a
	// consistent hash ring with peer fetch on miss; eventual caches locally
	// with no peer fetch, invalidation by gossip. Defaults to strong for
	// backward compatibility.
	Mode config.ClusterMode
	// Join is the list of seed addresses for bootstrapping.
	Join []string
	// VirtualNodes is the number of virtual nodes per real node on
	// the consistent hash ring. Default 256.
	VirtualNodes int
	// PushPullInterval is the interval between push/pull sync rounds; lower
	// accelerates convergence at the cost of network traffic. Default 5s;
	// zero uses memberlist's default (30s).
	PushPullInterval time.Duration
	// GossipApplyTimeout bounds how long a received gossip event may spend
	// applying to the local store — it protects memberlist's dispatch
	// goroutine from stalling on a slow store and causing false failure
	// detection. Default 100ms.
	GossipApplyTimeout time.Duration
	// HandoffQueueDepth sets memberlist's per-peer handoff queue depth: when
	// the receiving handler is busy, messages buffer up to this depth before
	// being dropped. Zero applies defaultHandoffQueueDepth (4096, 4× the
	// upstream 1024, issue #201).
	HandoffQueueDepth int
	// ReconcileInterval is how often the background reconcile pass prunes
	// dead ring entries and refreshes stale peer addresses. Default 30s;
	// negative disables the loop (the push/pull merge prune still runs).
	ReconcileInterval time.Duration
}

// Invalidator holds callbacks for applying purge, ban, and refresh events
// received via gossip; set via SetInvalidator after cluster creation.
type Invalidator struct {
	PurgeFn   func(ctx context.Context, evt api.PurgeEvent) error
	BanFn     func(ctx context.Context, evt api.BanEvent) error
	RefreshFn func(ctx context.Context, evt api.RefreshEvent) error
	// RefreshSurrogateFn applies a surrogate-key refresh received via
	// gossip. nil disables the msgType; older peers never send it.
	RefreshSurrogateFn func(ctx context.Context, evt api.RefreshSurrogateEvent) error
}

// Member holds runtime state about a peer node in the cluster.
//
// Stable.
type Member struct {
	Info api.PeerInfo
}

// Cluster manages gossip membership and the consistent-hash ring.
//
// Stable.
type Cluster struct {
	local api.PeerInfo
	// inv is stored atomically: memberlist's packet-handler goroutine (started
	// inside memberlist.Create, before SetInvalidator can be called) reads
	// the callbacks on every gossip frame — a plain field raced with
	// SetInvalidator under -race in the integration suite (same reason the
	// slogAdapter and metrics fields hold atomics).
	inv atomic.Pointer[Invalidator]
	// ml is stored atomically for the same reason as inv: memberlist's stream
	// listener answers a peer's push/pull through the delegate before
	// memberlist.Create returns and the handle can be stored. Nil until
	// then; MergeRemoteState skips an exchange arriving in that window.
	ml     atomic.Pointer[memberlist.Memberlist]
	logger observability.Logger
	ring   *ring
	peers  map[string]*Member // keyed by NodeName
	// metrics is stored atomically: memberlist goroutines (gossip dispatch,
	// reconcile loop) read it and memberlist.Create starts them before
	// SetMetrics can be called — same reason the slogAdapter holds an
	// atomic.Pointer.
	metrics atomic.Pointer[Metrics]
	adapter *slogAdapter
	// done is closed by Leave to stop the reconcile loop; closeOnce makes
	// repeated Leave calls safe. Liveness fields grouped at the tail so
	// small values pack after the mutexes instead of padding before pointers.
	done chan struct{}
	// seqs dedups received invalidation events by (Issuer, Seq) per ADR-0044:
	// strong mode double-delivers (HTTP + gossip) and both paths share this
	// tracker so each event applies exactly once.
	seqs *seqTracker
	// onPeerRetired, when set, receives peer addresses that stopped
	// being current (peer left, or restarted at a new address). Set
	// via SetOnPeerRetired before Join.
	onPeerRetired atomic.Pointer[func(addr string)]
	// onPeerUnretired, when set, receives an address the moment the ring
	// learns it is current again (a peer added or re-added at that address);
	// the PeerFetcher uses it to lift a previous retirement. Both callbacks
	// are stored atomically: memberlist's event goroutines (started inside
	// memberlist.Create, before the engine can call SetOnPeerRetired) invoke
	// them from addPeer/removePeer — plain fields raced with
	// SetOnPeerRetired under -race in the integration suite. Set via
	// SetOnPeerRetired before Join.
	onPeerUnretired atomic.Pointer[func(addr string)]
	// onPeerJoined, when set, receives the PeerInfo of a newly joined peer
	// after addPeer (issue #951 decision 13: the rejoin catch-up pushes the
	// current (gen, resolvedHash) to the joiner). Stored atomically for the
	// same reason as onPeerUnretired.
	onPeerJoined atomic.Pointer[func(api.PeerInfo)]
	// gossipQueue holds pending broadcast messages to be delivered via
	// memberlist's compound-message gossip protocol.
	gossipQueue []gossipBroadcast
	// applyCh hands surrogate-refresh gossip events from memberlist's
	// packet-handler goroutine to the applyLoop worker, so a full-store tag
	// resolution never runs on the gossip receive path. Bounded; overflow
	// drops (see New).
	applyCh chan api.RefreshSurrogateEvent
	applyWg *sync.WaitGroup
	cfg     Config
	mu      sync.RWMutex
	// gossipMu guards gossipQueue.
	gossipMu      sync.Mutex
	closeOnce     sync.Once
	reconcileLive atomic.Bool
	reconcileWg   sync.WaitGroup
}

// gossipSurrogateApplyQueue bounds the pending surrogate-refresh gossip
// applies; 64 slots absorb a refresh storm while bounding memory.
const gossipSurrogateApplyQueue = 64

// New creates a Cluster and starts the gossip listener. Call Join
// afterwards to connect to existing peers.
//
// Stable.
func New(cfg Config) (*Cluster, error) {
	cfg.Logger = observability.ResolveLogger(cfg.Logger)
	if cfg.VirtualNodes <= 0 {
		cfg.VirtualNodes = 256
	}
	if cfg.GossipApplyTimeout <= 0 {
		cfg.GossipApplyTimeout = 100 * time.Millisecond
	}
	if cfg.HandoffQueueDepth == 0 {
		cfg.HandoffQueueDepth = defaultHandoffQueueDepth
	}
	if cfg.HandoffQueueDepth < 0 {
		return nil, fmt.Errorf("cluster: HandoffQueueDepth must be >= 0, got %d", cfg.HandoffQueueDepth)
	}
	if cfg.HandoffQueueDepth > MaxHandoffQueueDepth {
		return nil, fmt.Errorf("cluster: HandoffQueueDepth must be <= %d, got %d (each slot costs a pointer + message header per peer)",
			MaxHandoffQueueDepth, cfg.HandoffQueueDepth)
	}

	c := &Cluster{
		cfg:     cfg,
		peers:   make(map[string]*Member),
		local:   cfg.PeerInfo,
		logger:  cfg.Logger,
		ring:    newRing(cfg.VirtualNodes),
		seqs:    newSeqTracker(),
		done:    make(chan struct{}),
		applyCh: make(chan api.RefreshSurrogateEvent, gossipSurrogateApplyQueue),
		applyWg: &sync.WaitGroup{},
	}
	c.startApplyLoop()

	mlCfg := memberlist.DefaultLANConfig()
	mlCfg.Name = cfg.NodeName
	mlCfg.HandoffQueueDepth = cfg.HandoffQueueDepth
	// Bridge memberlist's stdlib log output into slog. The adapter holds an
	// atomic.Pointer[Metrics] so SetMetrics can be called concurrently with
	// memberlist's logging goroutine (started inside memberlist.Create,
	// before the caller can call SetMetrics).
	adapter := newSlogAdapter(c.logger)
	mlCfg.LogOutput = adapter
	c.adapter = adapter
	mlCfg.Delegate = c
	mlCfg.Events = c
	// Use the configured PushPullInterval if set (integration tests use 2 s
	// for fast convergence); zero falls back to 5 s instead of memberlist's
	// 30 s so invalidations propagate promptly.
	if cfg.PushPullInterval > 0 {
		mlCfg.PushPullInterval = cfg.PushPullInterval
	} else {
		mlCfg.PushPullInterval = DefaultPushPullInterval
	}

	if cfg.BindAddr != "" {
		host, portStr, err := net.SplitHostPort(cfg.BindAddr)
		if err != nil {
			return nil, fmt.Errorf("cluster: bad bind addr %q: %w", cfg.BindAddr, err)
		}
		var port int
		if _, err := fmt.Sscanf(portStr, "%d", &port); err != nil {
			return nil, fmt.Errorf("cluster: bad port in bind addr %q: %w", cfg.BindAddr, err)
		}
		mlCfg.BindAddr = host
		mlCfg.BindPort = port
	}
	if cfg.AdvertiseAddr != "" {
		host, portStr, err := net.SplitHostPort(cfg.AdvertiseAddr)
		if err != nil {
			return nil, fmt.Errorf("cluster: bad advertise addr %q: %w", cfg.AdvertiseAddr, err)
		}
		var port int
		if _, err := fmt.Sscanf(portStr, "%d", &port); err != nil {
			return nil, fmt.Errorf("cluster: bad port in %q: %w", cfg.AdvertiseAddr, err)
		}
		mlCfg.AdvertiseAddr = host
		mlCfg.AdvertisePort = port
	} else if cfg.BindAddr != "" {
		// Advertise what we bind. Without this, memberlist announces its
		// default advertise address (interface IP : 7946) for every node;
		// two clusters whose nodes share names but bind different ports
		// then reconcile each other's membership over that address
		// (observed in the integration suite: two stacks merged into one
		// memberlist cluster and a booting node received a foreign purge
		// frame mid-build).
		mlCfg.AdvertiseAddr, mlCfg.AdvertisePort = mlCfg.BindAddr, mlCfg.BindPort
	}

	ml, err := memberlist.Create(mlCfg)
	if err != nil {
		return nil, fmt.Errorf("cluster: create memberlist: %w", err)
	}
	c.ml.Store(ml)
	c.addPeer(cfg.NodeName, cfg.PeerInfo)
	c.startReconcileLoop(cfg.ReconcileInterval)
	return c, nil
}

// startReconcileLoop starts the background reconcile loop unless interval
// is negative (disabled); zero applies the default interval.
func (c *Cluster) startReconcileLoop(interval time.Duration) {
	if interval < 0 {
		return
	}
	if interval == 0 {
		interval = DefaultReconcileInterval
	}
	c.reconcileLive.Store(true)
	c.reconcileWg.Add(1)
	go c.reconcileLoop(interval)
}

// Join connects to the given seed addresses.
func (c *Cluster) Join(seeds []string) (int, error) {
	if len(seeds) == 0 {
		return 0, nil
	}
	n, err := c.ml.Load().Join(seeds)
	if err != nil {
		return n, fmt.Errorf("cluster: join %v: %w", seeds, err)
	}
	c.logger.Info("cluster joined", "peers", n, "seeds", seeds)
	return n, nil
}

// Members returns a snapshot of all known live peers.
func (c *Cluster) Members() []api.PeerInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]api.PeerInfo, 0, len(c.peers))
	for _, m := range c.peers {
		out = append(out, m.Info)
	}
	return out
}

// Owner returns the PeerInfo of the ring owner of key; the local node when
// the cluster has one member. A zero PeerInfo when the ring is empty (all
// peers removed) — the caller must treat that as "unknown owner" and fall
// back to origin.
func (c *Cluster) Owner(key api.Key) api.PeerInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	name := c.ring.get(key)
	if name == "" {
		c.metrics.Load().IncRingEmpty()
		c.logger.Warn("cluster: ring empty, cannot determine owner",
			"key", key, "peers", len(c.peers))
		return api.PeerInfo{}
	}
	if m, ok := c.peers[name]; ok {
		return m.Info
	}
	return c.local
}

// IsLocal reports whether the given cache key is owned by this node.
func (c *Cluster) IsLocal(key api.Key) bool {
	return c.Owner(key).Name == c.cfg.NodeName
}

// Digest returns the ring digest for gossip comparison.
func (c *Cluster) Digest() api.RingDigest {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.ring.digest()
}

// Leave announces departure and shuts down the gossip layer.
func (c *Cluster) Leave(ctx context.Context) error {
	c.closeOnce.Do(func() { close(c.done) })
	c.reconcileWg.Wait()
	if c.applyWg != nil {
		c.applyWg.Wait()
	}
	c.adapter.markClosing()
	ml := c.ml.Load()
	if err := ml.Leave(0); err != nil {
		c.logger.Warn("cluster leave error", "error", err)
	}
	return ml.Shutdown()
}

// ---- memberlist.Delegate interface ----

// NodeMeta serialises PeerInfo as the node's user metadata. Oversized
// payloads are dropped whole: a truncated frame fails decoding on every
// receiver and a decode failure means the peer cannot be added to the ring
// at all, so sending nothing is no worse than sending garbage. The drop is
// logged so the misconfiguration is visible at the node that causes it.
func (c *Cluster) NodeMeta(limit int) []byte {
	b, err := EncodePeerInfoMeta(c.local)
	if err != nil {
		c.logger.Error("cluster: cannot encode node meta, joining without peer metadata",
			"error", err)
		return nil
	}
	if len(b) > limit {
		c.logger.Error("cluster: encoded node meta exceeds memberlist limit, dropping",
			"size", len(b), "limit", limit,
			"hint", "shorten PeerInfo strings (name, addresses, version)")
		return nil
	}
	return b
}

// NotifyMsg handles incoming gossip user messages (purge/ban events),
// dispatched by the msgType byte; malformed or unrecognised payloads are
// logged and skipped.
func (c *Cluster) NotifyMsg(msg []byte) {
	if IsBinaryFrame(msg) {
		c.handleBinaryGossip(msg)
		return
	}
	c.logger.Debug("cluster: unrecognized gossip message", "len", len(msg))
}

// SeenFromPeer reports whether an invalidation event from issuer with the
// given Seq has already been applied, and records it otherwise. The HTTP
// peer endpoints use it to dedup the gossip fallback copy of each event
// (ADR-0044). False for events without an issuer, so legacy senders are
// never dropped.
func (c *Cluster) SeenFromPeer(issuer string, seq uint64) bool {
	return c.seqs.seen(issuer, seq)
}

// seenFromPeer is the nil-safe internal form used by the gossip receive
// path; clusters constructed outside New (tests) have a nil tracker and
// never dedup.
func (c *Cluster) seenFromPeer(issuer string, seq uint64) bool {
	if c.seqs == nil {
		return false
	}
	return c.seqs.seen(issuer, seq)
}

// peekFromPeer reports whether (issuer, seq) was already recorded without
// recording it. Used by the surrogate-refresh gossip path, which may drop
// an event on a full apply queue: recording on receive would dedup that
// drop forever, silencing the eventual-mode redelivery.
func (c *Cluster) peekFromPeer(issuer string, seq uint64) bool {
	if c.seqs == nil {
		return false
	}
	return c.seqs.peek(issuer, seq)
}

func (c *Cluster) handleBinaryGossip(msg []byte) {
	switch GossipMsgType(msg) {
	case msgTypePurge:
		c.handleGossipPurge(msg)
	case msgTypePurgeBatch:
		c.handleGossipPurgeBatch(msg)
	case msgTypeBan:
		c.handleGossipBan(msg)
	case msgTypeRefresh:
		c.handleGossipRefresh(msg)
	case msgTypeRefreshBatch:
		c.handleGossipRefreshBatch(msg)
	case msgTypeRefreshSurrogate:
		c.handleGossipRefreshSurrogate(msg)
	default:
		c.logger.Debug("cluster: unrecognized binary gossip msgType", "msgType", GossipMsgType(msg), "len", len(msg))
	}
}

// handleGossipPurge applies a single purge gossip frame.
func (c *Cluster) handleGossipPurge(msg []byte) {
	inv := c.inv.Load()
	if inv == nil || inv.PurgeFn == nil {
		return
	}
	evt, err := DecodePurgeGossip(msg)
	if err != nil {
		c.logger.Warn("cluster: gossip purge decode failed", "error", err)
		return
	}
	if c.seenFromPeer(evt.Issuer, evt.Seq) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.GossipApplyTimeout)
	defer cancel()
	if err := inv.PurgeFn(ctx, evt); err != nil {
		c.logger.Warn("cluster: gossip purge apply failed", "error", err)
		return
	}
	c.metrics.Load().IncGossipInvalidation("purge")
	c.logger.Info("received purge from peer",
		"key", evt.Key,
		"issuer", evt.Issuer,
		"seq", evt.Seq,
	)
}

// handleGossipPurgeBatch applies a batched purge gossip frame, deduping
// events already delivered via the HTTP fan-out path (ADR-0044).
func (c *Cluster) handleGossipPurgeBatch(msg []byte) {
	inv := c.inv.Load()
	if inv == nil || inv.PurgeFn == nil {
		return
	}
	evts, err := DecodePurgeBatchGossip(msg)
	if err != nil {
		c.logger.Warn("cluster: gossip purge batch decode failed", "error", err)
		return
	}
	applied := 0
	for _, evt := range evts {
		if c.seenFromPeer(evt.Issuer, evt.Seq) {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), c.cfg.GossipApplyTimeout)
		err := inv.PurgeFn(ctx, evt)
		cancel()
		if err != nil {
			c.logger.Warn("cluster: gossip purge batch apply failed", "error", err, "issuer", evt.Issuer, "seq", evt.Seq)
			continue
		}
		applied++
	}
	if applied > 0 {
		c.metrics.Load().IncGossipInvalidation("purge_batch")
		c.logger.Info("received purge batch from peer", "events", len(evts), "applied", applied)
	}
}

// handleGossipBan applies a single ban gossip frame.
func (c *Cluster) handleGossipBan(msg []byte) {
	inv := c.inv.Load()
	if inv == nil || inv.BanFn == nil {
		return
	}
	evt, err := DecodeBanGossip(msg)
	if err != nil {
		c.logger.Warn("cluster: gossip ban decode failed", "error", err)
		return
	}
	if c.seenFromPeer(evt.Issuer, evt.Seq) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.GossipApplyTimeout)
	defer cancel()
	if err := inv.BanFn(ctx, evt); err != nil {
		c.logger.Warn("cluster: gossip ban apply failed", "error", err)
		return
	}
	c.metrics.Load().IncGossipInvalidation("ban")
	c.logger.Info("received ban from peer",
		"issuer", evt.Issuer,
		"seq", evt.Seq,
	)
}

// handleGossipRefresh applies a single refresh gossip frame.
func (c *Cluster) handleGossipRefresh(msg []byte) {
	inv := c.inv.Load()
	if inv == nil || inv.RefreshFn == nil {
		return
	}
	evt, err := DecodeRefreshGossip(msg)
	if err != nil {
		c.logger.Warn("cluster: gossip refresh decode failed", "error", err)
		return
	}
	if c.seenFromPeer(evt.Issuer, evt.Seq) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.GossipApplyTimeout)
	defer cancel()
	if err := inv.RefreshFn(ctx, evt); err != nil {
		c.logger.Warn("cluster: gossip refresh apply failed", "error", err)
		return
	}
	c.metrics.Load().IncGossipInvalidation("refresh")
	c.logger.Info("received refresh from peer",
		"key", evt.Key,
		"issuer", evt.Issuer,
		"seq", evt.Seq,
	)
}

// handleGossipRefreshSurrogate applies a single surrogate-key refresh gossip
// frame — same dedup and timeout contract as handleGossipRefresh; the
// receiver resolves the tag against its own store.
func (c *Cluster) handleGossipRefreshSurrogate(msg []byte) {
	if c.inv.Load() == nil || c.inv.Load().RefreshSurrogateFn == nil {
		return
	}
	evt, err := DecodeRefreshSurrogateGossip(msg)
	if err != nil {
		c.logger.Warn("cluster: gossip refresh-surrogate decode failed", "error", err)
		return
	}
	if !validPeerSurrogateKey(evt.SurrogateKey) {
		c.logger.Warn("cluster: gossip refresh-surrogate with invalid surrogate_key dropped",
			"issuer", evt.Issuer, "seq", evt.Seq)
		return
	}
	// Peek only: the seq is recorded in the apply loop once the event is
	// actually taken off the queue — recording here would dedup a dropped
	// (queue-full) event forever, and an eventual-mode redelivery on the
	// next push/pull would be silently swallowed.
	if c.peekFromPeer(evt.Issuer, evt.Seq) {
		return
	}
	// Hand the event to the apply worker: resolving the tag scans the whole
	// store and must not run on memberlist's packet-handler goroutine (one
	// refresh would stall all gossip reception). Overflow drops without
	// recording the seq — strong mode also delivers over HTTP, and eventual
	// mode re-delivers on the next push/pull.
	select {
	case c.applyCh <- evt:
	default:
		c.logger.Warn("cluster: gossip refresh-surrogate apply queue full, dropping",
			"surrogate_key", evt.SurrogateKey, "issuer", evt.Issuer, "seq", evt.Seq)
	}
}

// startApplyLoop runs gossip-driven surrogate-refresh applies off
// memberlist's packet-handler goroutine: resolving a tag scans the whole
// store and must never block gossip reception. The queue is bounded;
// overflow drops the event — the issuer's HTTP fan-out in strong mode is
// the primary delivery, and eventual mode re-delivers on the next push/pull.
func (c *Cluster) startApplyLoop() {
	c.applyWg.Add(1)
	go c.applyLoop(c.applyCh, c.applyWg)
}

// applyLoop drains surrogate-refresh gossip events off the packet handler
// and applies them with the GossipApplyTimeout budget. The seq is recorded
// here, when the event is actually taken off the queue, so a queue-full
// drop leaves the seq unseen and a redelivery can still be applied. Exits
// when the cluster is done; pending events are abandoned (their IDs were
// never recorded, so a redelivery after restart applies again — a refresh
// is idempotent).
func (c *Cluster) applyLoop(ch chan api.RefreshSurrogateEvent, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case <-c.done:
			return
		case evt := <-ch:
			inv := c.inv.Load()
			if inv == nil || inv.RefreshSurrogateFn == nil {
				continue
			}
			if c.seenFromPeer(evt.Issuer, evt.Seq) {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), c.cfg.GossipApplyTimeout)
			if err := inv.RefreshSurrogateFn(ctx, evt); err != nil {
				c.logger.Warn("cluster: gossip refresh-surrogate apply failed", "error", err)
			} else {
				c.metrics.Load().IncGossipInvalidation("refresh_surrogate")
				c.logger.Info("received surrogate refresh from peer",
					"surrogate_key", evt.SurrogateKey,
					"issuer", evt.Issuer,
					"seq", evt.Seq,
				)
			}
			cancel()
		}
	}
}

// handleGossipRefreshBatch applies a batched refresh gossip frame, deduping
// events already delivered via the HTTP fan-out path.
func (c *Cluster) handleGossipRefreshBatch(msg []byte) {
	inv := c.inv.Load()
	if inv == nil || inv.RefreshFn == nil {
		return
	}
	evts, err := DecodeRefreshBatchGossip(msg)
	if err != nil {
		c.logger.Warn("cluster: gossip refresh batch decode failed", "error", err)
		return
	}
	applied := 0
	for _, evt := range evts {
		if c.seenFromPeer(evt.Issuer, evt.Seq) {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), c.cfg.GossipApplyTimeout)
		err := inv.RefreshFn(ctx, evt)
		cancel()
		if err != nil {
			c.logger.Warn("cluster: gossip refresh batch apply failed", "error", err, "issuer", evt.Issuer, "seq", evt.Seq)
			continue
		}
		applied++
	}
	if applied > 0 {
		c.metrics.Load().IncGossipInvalidation("refresh_batch")
		c.logger.Info("received refresh batch from peer", "events", len(evts), "applied", applied)
	}
}

// QueueBroadcast enqueues a message for gossip delivery: sent to all peers
// by memberlist's compound-message protocol alongside heartbeat traffic —
// a reliable secondary delivery path even when a peer's admin HTTP port is
// temporarily unreachable.
func (c *Cluster) QueueBroadcast(msg []byte) {
	c.gossipMu.Lock()
	if len(c.gossipQueue) >= gossipQueueCap {
		// The pending queue is bounded (gossipQueueCap): under sustained
		// invalidation load the enqueue rate can exceed what memberlist's
		// gossip rounds drain, and an unbounded queue made every drain walk
		// O(depth) while its memory grew without end (v0.9.1 cf-3n
		// profiles: the per-round rebuild was ~30% of all allocation
		// volume). Evict the OLDEST frame — the HTTP fan-out in strong mode
		// is the primary delivery path and already delivered it; the
		// freshest invalidations stay gossip-visible. The bounded-drop
		// counter carries the signal; no per-frame log (saturation is an
		// expected operating state, not a fault).
		c.metrics.Load().IncGossipBoundedDrop()
		copy(c.gossipQueue, c.gossipQueue[1:])
		c.gossipQueue = c.gossipQueue[:len(c.gossipQueue)-1]
	}
	c.gossipQueue = append(c.gossipQueue, gossipBroadcast{data: msg})
	c.gossipMu.Unlock()
	// In strong mode HTTP fan-out is the primary delivery path, so the direct
	// SendBestEffort is redundant (memberlist's gossip protocol propagates
	// the message as a fallback) — skipping it halves invalidation network
	// traffic. In eventual mode there is no HTTP fan-out and the direct
	// SendBestEffort remains the primary path.
	if ml := c.ml.Load(); ml != nil && c.cfg.Mode != config.ClusterModeStrong {
		for _, n := range ml.Members() {
			_ = ml.SendBestEffort(n, msg)
		}
	}
}

// gossipMaxFrame is the largest frame data the memberlist delegate drain can
// ever deliver in one gossip round: memberlist calls GetBroadcasts with
// UDPBufferSize (1400, DefaultLANConfig) minus compound-header (2) and label
// (0) overheads, charging each frame compoundOverhead+userMsgOverhead (3):
// 1400-2-0-3 = 1395. Larger frames can never fit any round and are dropped
// at drain time rather than re-queued forever (issue #754). Update alongside
// the pinned memberlist version and the DefaultLANConfig in New.
const gossipMaxFrame = 1395

// gossipQueueCap bounds the pending gossip frame queue. A frame is at most
// gossipMaxFrame bytes of data plus slice bookkeeping, so the backlog is
// bounded to ~21 MB of transient memory worst case (~4% of a 512 MiB hot
// tier). The enqueue side evicts the oldest frame at the cap (see
// QueueBroadcast); a deep queue means gossip rounds cannot keep up with the
// invalidation rate, which no amount of queue memory fixes — the HTTP
// fan-out already delivered those frames. Sized to absorb a large transient
// invalidation wave (~16k frames ≈ 340k batched purge events) on top of
// sustained background load, at 4x the batcher's broadcastQueueCap scale
// (ADR-0044): minutes of gossip rounds, not a memory hazard.
const gossipQueueCap = 16384

// GetBroadcasts returns pending broadcast messages up to the byte limit;
// memberlist calls this every gossip round. A frame that can never fit even
// a full round is dropped with a metric instead of re-queued forever —
// memberlist has no escape hatch for oversized delegate frames, so
// re-queuing would wedge the queue (issue #754). The batcher splits batch
// frames at enqueue time (EncodePurgeBatchGossipBudgeted), so this valve
// only fires on regressions or pathological single events. Frames that fit
// a full round but not this round's remaining budget are re-queued. The
// queue is compacted in place: kept frames slide to the front of the same
// backing array, so a saturated backlog costs one right-sized allocation
// per drain, not a full rebuild (see gossipQueueCap).
func (c *Cluster) GetBroadcasts(overhead, limit int) [][]byte {
	c.gossipMu.Lock()
	defer c.gossipMu.Unlock()
	queue := c.gossipQueue
	if len(queue) == 0 {
		return nil
	}
	// In-place compaction: kept frames slide to the front of the same
	// backing array (writes always trail the read index), so the leftover
	// queue is never rebuilt from nil. Under sustained invalidation load
	// the queue sits at its bound and every gossip round walks it — a
	// per-round rebuild made that walk ~30% of all allocation volume on the
	// v0.9.1 cf-3n profile (41.6 GB/30s across three pods); compaction
	// leaves the per-round allocation to the drained-frames slice alone.
	var out [][]byte
	used := 0
	kept := queue[:0]
	for _, b := range queue {
		switch {
		case len(b.data) > gossipMaxFrame:
			// Cannot fit any gossip round; waiting cannot change that.
			// Drop and count it.
			c.metrics.Load().IncGossipOversizedDrop()
			c.logger.Warn("cluster: dropping oversized gossip frame",
				"bytes", len(b.data),
				"cap", gossipMaxFrame,
			)
		case used+overhead+len(b.data) > limit:
			kept = append(kept, b)
		default:
			out = append(out, b.data)
			used += overhead + len(b.data)
		}
	}
	// Zero the overwritten tail: sent and dropped frames' buffers must not
	// stay reachable through the spare capacity until later enqueues
	// overwrite those slots.
	clear(queue[len(kept):])
	c.gossipQueue = kept
	if len(out) == 0 {
		return nil
	}
	return out
}

// gossipBroadcast is a single pending gossip message.
type gossipBroadcast struct {
	data []byte
}

// LocalState serialises the ring digest for peer reconciliation; peers
// exchange digests on every push/pull cycle and re-reconcile their peer
// tables when they differ. The join flag is true on the first sync after
// joining.
func (c *Cluster) LocalState(_ bool) []byte {
	digest := c.Digest()
	return EncodeRingDigestState(digest)
}

// MergeRemoteState reconciles a remote node's ring digest with the local
// peer table:
//
//   - Add path (digest mismatch only): if the remote reports peers this
//     node doesn't know about, re-parse their NodeMeta as PeerInfo and add
//     them to the ring so ownership stays consistent across restarts
//     (matching digests imply identical peer sets, so the add loop skips).
//   - Prune path (always): remove peers present locally but absent from
//     memberlist's live member set — dead peers evicted during partition
//     recovery would otherwise stay in the ring forever, routing keys to
//     dead nodes (issue #305). The prune must run even when digests match:
//     when every peer holds the same stale ring (e.g. after an HPA
//     scale-down where push/pull resurrected the dead node during the
//     convergence window), matching digests are precisely the equilibrium
//     that prevents cleanup (issue #648).
func (c *Cluster) MergeRemoteState(buf []byte, join bool) {
	if len(buf) == 0 {
		return
	}
	ml := c.ml.Load()
	if ml == nil {
		// The handle is not stored yet (see the ml field): the peer reached
		// this node's listener while New is still inside memberlist.Create.
		// Nothing is lost by skipping: the remote digest is only compared,
		// never stored, and the node has no peer to prune yet.
		return
	}
	remote, err := DecodeRingDigestState(buf)
	if err != nil {
		c.logger.Debug("cluster: bad remote state", "error", err)
		return
	}
	liveMembers := ml.Members()
	local := c.Digest()
	if local.Hash != remote.Hash {
		c.logger.Debug("cluster: ring digest mismatch, re-syncing",
			"local", local.Hash, "remote", remote.Hash,
			"join", join)
		for _, n := range liveMembers {
			c.mu.RLock()
			_, ok := c.peers[n.Name]
			c.mu.RUnlock()
			if !ok {
				c.NotifyJoin(n)
			}
		}
	}
	c.pruneStalePeers(liveMembers)
}

// pruneStalePeers removes ring entries absent from the given memberlist
// live member set (issue #305, #648). Callers pass c.ml.Members() so the
// prune reflects this node's own liveness view, not a remote ring's.
func (c *Cluster) pruneStalePeers(liveMembers []*memberlist.Node) {
	liveSet := make(map[string]struct{}, len(liveMembers))
	for _, n := range liveMembers {
		liveSet[n.Name] = struct{}{}
	}
	c.mu.RLock()
	stale := make([]string, 0, len(c.peers))
	for name := range c.peers {
		if _, ok := liveSet[name]; !ok {
			stale = append(stale, name)
		}
	}
	c.mu.RUnlock()
	for _, name := range stale {
		c.removePeer(name)
		c.logger.Info("cluster: pruned stale peer", "name", name)
	}
}

// reconcileOnce self-heals the local peer set from memberlist's live member
// view, complementing the event delegates (NotifyJoin/Leave) and the push/pull
// merge prune, which only run on memberlist events. Two failure modes are
// healed here:
//
//   - A peer that left without a delivered NotifyLeave (a pod killed
//     mid-partition, or a resurrected-then-dead entry from issue #648)
//     lingers in the ring between merges, and every peer-fetch routed to it
//     pays a full dial timeout.
//   - A live member whose recorded PeerInfo still carries a pre-restart
//     address (observed after rolling restarts: memberlist reports the node
//     alive at its new address, but the ring entry keeps the old AdminAddr,
//     so peer fetches dial a dead IP indefinitely). The entry is re-read
//     from the memberlist node metadata and refreshed in place.
func (c *Cluster) reconcileOnce() {
	liveMembers := c.ml.Load().Members()
	c.pruneStalePeers(liveMembers)
	for _, n := range liveMembers {
		info, err := DecodePeerInfoMeta(n.Meta)
		if err != nil {
			c.logger.Warn("cluster: undecodable peer meta, skipping reconcile",
				"node", n.Name, "error", err)
			continue
		}
		info.Name = n.Name
		c.mu.RLock()
		existing, ok := c.peers[n.Name]
		c.mu.RUnlock()
		if !ok {
			c.addPeer(n.Name, info)
			continue
		}
		old := existing.Info
		if info.Addr != old.Addr || info.AdminAddr != old.AdminAddr || info.DataAddr != old.DataAddr {
			c.addPeer(n.Name, info)
			c.logger.Info("cluster: refreshed stale peer address from memberlist",
				"name", n.Name, "addr", info.Addr, "admin_addr", info.AdminAddr,
				"old_admin_addr", old.AdminAddr)
		}
	}
}

// reconcileLoop periodically runs reconcileOnce so stale ring state heals
// within one interval regardless of memberlist event delivery or push/pull
// timing; started by New when ReconcileInterval is not negative, stopped by
// Leave.
func (c *Cluster) reconcileLoop(interval time.Duration) {
	defer c.reconcileWg.Done()
	defer c.reconcileLive.Store(false)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			c.reconcileOnce()
		}
	}
}

// reconcileRunning reports whether the reconcile loop goroutine is still
// registered (tests verify shutdown).
func (c *Cluster) reconcileRunning() bool {
	return c.reconcileLive.Load()
}

// ---- memberlist.EventDelegate ----

// NotifyJoin is called when a new node joins.
func (c *Cluster) NotifyJoin(n *memberlist.Node) {
	info, err := DecodePeerInfoMeta(n.Meta)
	if err != nil {
		// A meta we cannot decode carries no usable data addresses; adding a
		// fallback peer would put it in the ring and route peer-fetches to an
		// address that cannot serve them. Skip it — reconcile and future
		// NotifyUpdate events retry with fresh metadata.
		c.logger.Warn("cluster: undecodable peer meta, not adding peer",
			"node", n.Name, "error", err)
		return
	}
	c.addPeer(n.Name, info)
	c.logger.Info("cluster peer joined", "name", n.Name, "addr", info.Addr)
	if fn := c.onPeerJoined.Load(); fn != nil && n.Name != c.cfg.NodeName {
		(*fn)(info)
	}
}

// SetOnPeerJoined registers a callback invoked with the PeerInfo of every
// newly joined peer (issue #951 decision 13: rejoin catch-up). Called
// before Join; the callback runs on memberlist's event goroutine, so it
// must not block.
func (c *Cluster) SetOnPeerJoined(fn func(api.PeerInfo)) { c.onPeerJoined.Store(&fn) }

// NotifyLeave is called when a node leaves or fails. The local node is
// never removed from its own ring — memberlist calls NotifyLeave for self
// during graceful Leave(), and removing self would empty the ring and cause
// Owner to fail open to single-node ownership (issue #305).
func (c *Cluster) NotifyLeave(n *memberlist.Node) {
	if n.Name == c.cfg.NodeName {
		c.logger.Debug("cluster: ignoring self-leave notification")
		return
	}
	c.removePeer(n.Name)
	c.logger.Info("cluster peer left", "name", n.Name)
}

// NotifyUpdate is called when a node updates its metadata.
func (c *Cluster) NotifyUpdate(n *memberlist.Node) {
	c.NotifyJoin(n)
}

func (c *Cluster) addPeer(name string, info api.PeerInfo) {
	c.mu.Lock()
	old, existed := c.peers[name]
	c.peers[name] = &Member{Info: info}
	// Remove any existing vnodes first so the ring doesn't accumulate
	// duplicates on resurrection cycles (issue #648): ring.add appends without
	// checking, so a re-add without remove would grow r.nodes unboundedly
	// across HPA scale-up/down cycles.
	c.ring.remove(name)
	c.ring.add(name, c.cfg.VirtualNodes)
	c.mu.Unlock()
	// The address is current the moment the ring carries it: lift any previous
	// retirement. This — not getPipelineClient — is the only place a
	// retirement may be lifted: a fetch can hold a stale owner PeerInfo from
	// before a ring change, and clearing the mark from the fetch path would
	// resurrect a client for a dead address.
	if addr := peerAddr(info); addr != "" {
		if cb := c.onPeerUnretired.Load(); cb != nil {
			(*cb)(addr)
		}
	}
	// A peer restarting at a new address leaves its old address dead: retire
	// the old PipelineClient so its worker stops dialing it (fasthttp cannot
	// stop a worker whose dial fails — see PeerFetcher.RetireAddress).
	if existed && name != c.cfg.NodeName {
		if oldAddr, newAddr := peerAddr(old.Info), peerAddr(info); oldAddr != "" && oldAddr != newAddr {
			if cb := c.onPeerRetired.Load(); cb != nil {
				(*cb)(oldAddr)
			}
		}
	}
}

func (c *Cluster) removePeer(name string) {
	c.mu.Lock()
	old, existed := c.peers[name]
	delete(c.peers, name)
	c.ring.remove(name)
	c.mu.Unlock()
	if existed && name != c.cfg.NodeName {
		if addr := peerAddr(old.Info); addr != "" {
			if cb := c.onPeerRetired.Load(); cb != nil {
				(*cb)(addr)
			}
		}
	}
}

// ---- Consistent-hash ring ----

type ring struct {
	owners map[uint64]string // virtual hash → real node name
	nodes  []uint64          // sorted virtual node hashes
	vnodes int
}

func newRing(vnodes int) *ring {
	return &ring{
		vnodes: vnodes,
		owners: make(map[uint64]string),
	}
}

func (r *ring) add(name string, vnodes int) {
	for i := range vnodes {
		h := xxhash.Sum64String(fmt.Sprintf("%s-%d", name, i))
		r.nodes = append(r.nodes, h)
		r.owners[h] = name
	}
	slices.Sort(r.nodes)
}

func (r *ring) remove(name string) {
	newNodes := r.nodes[:0]
	for _, h := range r.nodes {
		if r.owners[h] == name {
			delete(r.owners, h)
		} else {
			newNodes = append(newNodes, h)
		}
	}
	r.nodes = newNodes
}

func (r *ring) get(key api.Key) string {
	if len(r.nodes) == 0 {
		return ""
	}
	h := key.Hash64()
	idx := sort.Search(len(r.nodes), func(i int) bool {
		return r.nodes[i] >= h
	})
	if idx == len(r.nodes) {
		idx = 0
	}
	return r.owners[r.nodes[idx]]
}

func (r *ring) digest() api.RingDigest {
	h := xxhash.New()
	for _, n := range r.nodes {
		b := [8]byte{
			byte(n >> 56), byte(n >> 48), byte(n >> 40), byte(n >> 32), //nolint:gosec // byte truncation intentional for hash input
			byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n), //nolint:gosec // byte truncation intentional for hash input
		}
		_, _ = h.Write(b[:])
	}
	return api.RingDigest{
		Hash: h.Sum64(),
		Size: len(r.owners) / r.vnodes,
	}
}

// RingSegments returns the proportional hash-space ownership for every
// real node in the ring, suitable for a visual ring-band diagram; nil when
// the cluster has no members.
//
// Stable.
func (c *Cluster) RingSegments() []api.RingSegment {
	c.mu.RLock()
	segs := c.ring.segments()
	c.mu.RUnlock()
	return segs
}

// segments computes per-node hash-space ownership fractions summing to 1.0.
func (r *ring) segments() []api.RingSegment {
	if len(r.nodes) == 0 {
		return nil
	}
	const maxU64 = float64(1<<64 - 1)
	fracs := make(map[string]float64, len(r.owners)/max(r.vnodes, 1))
	for i, h := range r.nodes {
		var next uint64
		if i+1 < len(r.nodes) {
			next = r.nodes[i+1]
		} else {
			next = ^uint64(0)
		}
		var arc float64
		if next >= h {
			arc = float64(next - h)
		} else {
			arc = float64(^uint64(0)-h) + float64(next) // wrap-around
		}
		fracs[r.owners[h]] += arc / maxU64
	}
	out := make([]api.RingSegment, 0, len(fracs))
	for name, frac := range fracs {
		out = append(out, api.RingSegment{NodeName: name, Frac: frac})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].NodeName < out[j].NodeName
	})
	return out
}

// Config returns the cluster configuration, useful for dashboard metadata.
func (c *Cluster) Config() Config {
	return c.cfg
}

// Mode returns the cluster consistency mode (strong or eventual).
func (c *Cluster) Mode() config.ClusterMode { return c.cfg.Mode }

// SetMetrics registers cluster-level Prometheus counters; must be called
// before Join. Nil receiver is a no-op. Safe to call concurrently with
// memberlist's logging goroutine — the adapter stores the pointer atomically.
func (c *Cluster) SetMetrics(m *Metrics) {
	c.metrics.Store(m)
	if c.adapter != nil {
		c.adapter.setMetrics(m)
	}
}

// SetInvalidator registers callbacks for applying purge and ban events
// received via gossip. Safe to call after New: memberlist's packet handlers
// read the callbacks through the atomic pointer, so a bootstrap-phase
// SetInvalidator cannot race a gossip frame received before the call.
func (c *Cluster) SetInvalidator(inv Invalidator) { c.inv.Store(&inv) }

// SetOnPeerRetired registers the retire/unretire callbacks. retire is
// invoked with a peer's address when it stops being current (peer left the
// ring, or restarted at a different address); the PeerFetcher uses it to
// evict and park the stale PipelineClient (fasthttp's worker would
// otherwise re-dial the dead address forever). unretire is invoked when the
// ring learns an address is current again, lifting a previous retirement.
// Must be called before Join; the callbacks must not call back into the
// Cluster.
func (c *Cluster) SetOnPeerRetired(retire, unretire func(addr string)) {
	c.onPeerRetired.Store(&retire)
	c.onPeerUnretired.Store(&unretire)
}

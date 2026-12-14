package serve

import (
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/platform"
	"github.com/bouine-cache/bouine/internal/runtime/supervised"
	"github.com/bouine-cache/bouine/internal/server"
	"github.com/bouine-cache/bouine/pkg/api"

	"github.com/valyala/fasthttp"
)

// buildDataPlane assembles the data-plane handler chain.
func (e *engine) buildDataPlane(rs *runState) fasthttp.RequestHandler {
	return e.buildHandler(rs)
}

// resolveListenerOptions resolves the tri-state listener socket-option
// knobs into the concrete booleans ListenerConfig takes. TCP Fast Open
// is opt-in: an unset listen.tcp_fast_open stays disabled, matching the
// outbound surfaces (outboundFastOpenDialControl). TCP_DEFER_ACCEPT
// defaults on. SO_REUSEPORT defaults to the platform's support.
func resolveListenerOptions(l config.Listen) (fastOpen, deferAccept, reusePort bool) {
	fastOpen = boolDefault(l.TCPFastOpen, false)
	deferAccept = boolDefault(l.TCPDeferAccept, true)
	reusePort = boolDefault(l.ReusePort, platform.ReusePortSupported)
	return fastOpen, deferAccept, reusePort
}

func (e *engine) startListeners(g *supervised.Group, handler fasthttp.RequestHandler, rs *runState) {
	tcpFastOpen, tcpDeferAccept, reusePort := resolveListenerOptions(e.cfg.Listen)

	var fastPathHandler api.FastPathHandler
	// The H1 fast path is the default path (ADR-0069): built whenever
	// a store exists, regardless of the retired experimental flags.
	if rs.store != nil {
		fastPathHandler = e.buildFastPath(rs)
	}

	if e.cfg.Listen.HTTP != "" {
		srv := server.NewHTTP(server.ListenerConfig{
			Addr:           e.cfg.Listen.HTTP,
			Handler:        handler,
			Logger:         e.logger,
			MaxConnections: e.cfg.Listen.MaxConnections,
			IdleTimeout:    e.cfg.Listen.IdleTimeout,
			ReadTimeout:    e.cfg.Listen.ReadTimeout,
			MaxRequestBody: int(e.cfg.Listen.MaxRequestBody.Bytes()),
			TCPFastOpen:    tcpFastOpen,
			TCPDeferAccept: tcpDeferAccept,
			ReusePort:      reusePort,
			FastPath:       fastPathHandler,
			FastMetrics:    rs.dpMetrics,
			Scheme:         "http",
		})
		rs.listeners = append(rs.listeners, srv)
		g.Go("listener-http", srv.Serve)
	}

	if e.cfg.Listen.HTTPS != "" {
		tlsCfg, err := buildTLSConfig(e.cfg)
		if err != nil {
			e.logger.Error("TLS config failed", "error", err)
			return
		}
		srv := server.NewHTTPS(server.ListenerConfig{
			Addr:           e.cfg.Listen.HTTPS,
			Handler:        handler,
			Logger:         e.logger,
			TLSConfig:      tlsCfg,
			MaxConnections: e.cfg.Listen.MaxConnections,
			IdleTimeout:    e.cfg.Listen.IdleTimeout,
			ReadTimeout:    e.cfg.Listen.ReadTimeout,
			MaxRequestBody: int(e.cfg.Listen.MaxRequestBody.Bytes()),
			TCPFastOpen:    tcpFastOpen,
			TCPDeferAccept: tcpDeferAccept,
			ReusePort:      reusePort,
			FastPath:       fastPathHandler,
			FastMetrics:    rs.dpMetrics,
			Scheme:         "https",
		})
		rs.listeners = append(rs.listeners, srv)
		g.Go("listener-https", srv.Serve)
	}
}

// buildFastPath wires the H1 fast path for the listeners from the route
// handlers built in buildRouter (issue #696): fast-path hits land in the
// route's upstream_pool series and the peer variant gate runs under the
// route's KeyPolicy, matching the slow path. Nil when no fast path exists.
func (e *engine) buildFastPath(rs *runState) api.FastPathHandler {
	// SWR: wire onStale per route through that route's own cache
	// Handler, so background revalidation fetches from the route's
	// upstream and applies the route's TTL/rewrite config (the old
	// store-level wiring used one handler for every route).
	// triggerBgRevalidate's revalSem bounds concurrency per handler.
	for _, fp := range rs.fastPathHandlers {
		owner := fp.Owner()
		if owner == nil {
			// Store-constructed handlers (NewFastPathHandlerFromStore)
			// have no owning route handler to revalidate through; wire
			// SWR only for handlers that carry one.
			continue
		}
		fp.WithOnStale(owner.TriggerBgRevalidateFromFastPath)
		// Peer-served STALE objects are refreshed by the serving node
		// and forwarded to the owner (issue #857).
		fp.WithOnPeerStale(owner.TriggerBgRevalidateFromPeerStale)
	}
	e.wireFastPathPeerFetch(rs)

	// The router owns route semantics: the routed wrapper picks the
	// per-route handler by the first-match-wins table, and the release
	// target may be any per-route handler because responses return to
	// global sync.Pools regardless of receiver (pinned by
	// TestRoutedFastPath_ReleaseCrossInstance).
	var release api.FastPathHandler
	if len(rs.fastPathHandlers) > 0 {
		release = rs.fastPathHandlers[0]
	}
	if r := rs.router; r != nil && release != nil {
		e.logger.Info("H1 fast path enabled")
		return server.NewRoutedFastPath(r, release)
	}
	if release == nil {
		// No cache-enabled route exists: no fast path — nothing is
		// stored through a cache handler, so hits are impossible.
		e.logger.Info("H1 fast path disabled: no cache-enabled route")
		return nil
	}
	// Defensive: buildRouter always runs before startListeners
	// (buildDataPlane → buildHandler → buildRouter), so a missing
	// router is a wiring bug, not a config state — log it loudly.
	e.logger.Error("H1 fast path disabled: router not built (engine wiring bug)")
	return nil
}

// wireFastPathPeerFetch wires the cluster peer branch (issue #636):
// on a local miss the fast path asks the key's owner before the slow
// path, using the slow path's closures (applyClusterClosures) so both
// hit the same ring and fetcher. Always attempted (ADR-0069): the slow
// path has always fetched owner-first in strong mode. Blocking is
// per-connection by design (TryHit runs on the connection's h1parser
// goroutine). No strong-mode cluster means nothing to wire (Debug,
// not Error: a normal deployment shape).
func (e *engine) wireFastPathPeerFetch(rs *runState) {
	fpOwnerFn, fpPeerFetch := clusterFastPathClosures(e, rs)
	if fpOwnerFn == nil || fpPeerFetch == nil {
		e.logger.Debug("H1 fast path peer branch not wired: no cluster in strong mode")
		return
	}
	for _, fp := range rs.fastPathHandlers {
		fp.WithPeerFetch(fpOwnerFn, fpPeerFetch)
	}
	e.logger.Info("H1 fast path peer fetch enabled")
}

func boolDefault(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
}

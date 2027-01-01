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

// resolveListenerOptions resolves the tri-state socket knobs: TFO opt-in (matching
// the outbound surfaces), DEFER_ACCEPT on, SO_REUSEPORT per platform support.
func resolveListenerOptions(l config.Listen) (fastOpen, deferAccept, reusePort bool) {
	fastOpen = boolDefault(l.TCPFastOpen, false)
	deferAccept = boolDefault(l.TCPDeferAccept, true)
	reusePort = boolDefault(l.ReusePort, platform.ReusePortSupported)
	return fastOpen, deferAccept, reusePort
}

func (e *engine) startListeners(g *supervised.Group, handler fasthttp.RequestHandler, rs *runState) {
	tcpFastOpen, tcpDeferAccept, reusePort := resolveListenerOptions(e.cfg.Listen)

	var fastPathHandler api.FastPathHandler
	enableHTTP2 := boolDefault(e.cfg.Listen.EnableHTTP2, false)
	// H1 fast path is the default (ADR-0069): built whenever a store exists.
	// HTTP/2 rides along: the fast-path accept loop dispatches per connection
	// (ALPN on TLS, client preface on cleartext) and hands h2 connections to
	// fasthttp's http2.ServeConn.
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
			EnableHTTP2:    enableHTTP2,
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
			EnableHTTP2:    enableHTTP2,
		})
		rs.listeners = append(rs.listeners, srv)
		g.Go("listener-https", srv.Serve)
	}
}

// buildFastPath wires the H1 fast path from the route handlers (issue #696) so
// hits match the slow path's pool series and KeyPolicy; nil when none exists.
func (e *engine) buildFastPath(rs *runState) api.FastPathHandler {
	// SWR per route: revalidation fetches from the route's upstream under its TTL/rewrite config.
	for _, fp := range rs.fastPathHandlers {
		owner := fp.Owner()
		// Store-constructed handlers have no owning route to revalidate through.
		if owner == nil {
			continue
		}
		fp.WithOnStale(owner.TriggerBgRevalidateFromFastPath)
		// Serving node refreshes peer-served STALE and forwards to the owner (issue #857).
		fp.WithOnPeerStale(owner.TriggerBgRevalidateFromPeerStale)
	}
	e.wireFastPathPeerFetch(rs)

	// Router owns route semantics; any per-route handler works as release target (global sync.Pools).
	var release api.FastPathHandler
	if len(rs.fastPathHandlers) > 0 {
		release = rs.fastPathHandlers[0]
	}
	if r := rs.router; r != nil && release != nil {
		e.logger.Info("H1 fast path enabled")
		return server.NewRoutedFastPath(r, release)
	}
	if release == nil {
		// No cache-enabled route: nothing is stored via a cache handler, so hits are impossible.
		e.logger.Info("H1 fast path disabled: no cache-enabled route")
		return nil
	}
	// Defensive: a missing router is a wiring bug, not config state — log loudly.
	e.logger.Error("H1 fast path disabled: router not built (engine wiring bug)")
	return nil
}

// wireFastPathPeerFetch wires the fast path's owner-first peer branch (issue #636,
// ADR-0069), sharing the slow path's closures; nothing to wire without strong mode.
func (e *engine) wireFastPathPeerFetch(rs *runState) {
	fpOwnerFn, fpPeerFetch := clusterFastPathClosures(e, rs)
	if fpOwnerFn == nil || fpPeerFetch == nil {
		e.logger.Debug("H1 fast path peer branch not wired: no cluster in strong mode")
		return
	}
	for _, fp := range rs.fastPathHandlers {
		fp.WithPeerFetch(fpOwnerFn, fpPeerFetch)
		// Near-cache scoping (ADR-0088 am #2): route-constructed fast
		// paths inherited their route's SCOPED instance at construction
		// (the Handler was built with nearCacheFor(route)); nothing to
		// re-wire here, and setting the shared instance would override
		// an out-of-scope route's nil with the live one. Store-
		// constructed handlers carry no route identity to scope, so
		// they keep the disabled (nil) default — fail-closed.
	}
	e.logger.Info("H1 fast path peer fetch enabled")
}

func boolDefault(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
}

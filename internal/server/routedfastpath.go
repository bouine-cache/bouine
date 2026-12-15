package server

import (
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
)

// RoutedFastPath adapts a Router into an api.FastPathHandler for the H1
// listeners: the router owns route semantics (first-match-wins over host,
// path prefix or regex, methods), so a fast path keyed on anything less
// serves hits the slow path would never route the same way — wrong content,
// not just wrong metrics (issue #696). TryHit resolves the route with the
// router's table and delegates; no match, or a route without a fast path,
// declines. Release is route-agnostic by design: the h1parser calls it after
// the response is written, once the request buffer (and the route inputs)
// has been reused, so the route cannot be re-resolved — the injected release
// must accept responses from any route's handler (cache's global sync.Pool
// Release qualifies; the wrapper is stateless, safe across parser goroutines).
//
// Unstable.
type RoutedFastPath struct {
	router  *Router
	release api.FastPathHandler // Release target; TryHit never called on it
}

// NewRoutedFastPath wraps a Router; release must implement the
// receiver-agnostic Release contract above. The router must be fully built
// (AddRoute calls done) before requests are served.
func NewRoutedFastPath(rt *Router, release api.FastPathHandler) *RoutedFastPath {
	return &RoutedFastPath{
		router:  rt,
		release: release,
	}
}

// TryHit implements api.FastPathHandler: it resolves the route via the
// router's shared matchRoute and delegates — the same authority as
// ServeRequest — returning (nil, false) when no route matches or the route
// has no fast path. The traffic class is stamped in the same pass (empty
// when no classifier is configured, read as "unclassified" by metrics).
func (r *RoutedFastPath) TryHit(req *api.RawRequest, now time.Time) (*api.FastPathResponse, bool) {
	re := r.router.matchRoute(req.Host, req.Path, req.Method)
	if re == nil || re.fastPath == nil {
		return nil, false
	}
	resp, ok := re.fastPath.TryHit(req, now)
	if !ok || resp == nil {
		return resp, ok
	}
	if r.router.trafficClassify != nil {
		resp.TrafficClass = r.router.trafficClassify.Classify(req.Host)
	}
	return resp, true
}

// Release implements api.FastPathHandler; the response may come from any
// route's handler — see the type doc for why routing is not re-attempted.
func (r *RoutedFastPath) Release(resp *api.FastPathResponse) {
	if resp == nil {
		return
	}
	r.release.Release(resp)
}

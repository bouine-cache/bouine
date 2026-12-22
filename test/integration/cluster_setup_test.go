//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/bouine-cache/bouine/test/integration/driver"
	"go.uber.org/goleak"
)

// Shared cluster stacks: one per consistency mode, started once.
var (
	clusterMu     sync.Mutex
	clusterStacks = map[string]*driver.ClusterStack{}
	clusterClean  []func()
)

func sharedCluster(t *testing.T, mode string) *driver.ClusterStack {
	t.Helper()
	clusterMu.Lock()
	defer clusterMu.Unlock()
	if s, ok := clusterStacks[mode]; ok {
		return s
	}
	s := driver.BootCluster(t, driver.ClusterOptions{
		Mode:          mode,
		NoAutoCleanup: true,
	})
	clusterClean = append(clusterClean, s.Down)
	clusterStacks[mode] = s
	return s
}

// sharedFastPeerCluster boots (once) a dedicated strong-mode stack for
// the fast-path peer-branch tests (issue #636). Since ADR-0069 the H1
// fast path and its peer branch are always enabled, so no experimental
// flags are needed — but the dedicated stack keeps this suite's origin
// counters isolated from other strong-mode tests.
func sharedFastPeerCluster(t *testing.T) *driver.ClusterStack {
	t.Helper()
	const key = "strong+fastpeer"
	clusterMu.Lock()
	defer clusterMu.Unlock()
	if s, ok := clusterStacks[key]; ok {
		return s
	}
	s := driver.BootCluster(t, driver.ClusterOptions{
		Mode:          "strong",
		NoAutoCleanup: true,
	})
	clusterClean = append(clusterClean, s.Down)
	clusterStacks[key] = s
	return s
}

// sharedNearCacheCluster boots (once) a dedicated strong-mode stack with
// the near cache enabled on every node (ADR-0088). The near-cache tests
// need it, and no other stack may hold near copies.
func sharedNearCacheCluster(t *testing.T) *driver.ClusterStack {
	t.Helper()
	const key = "strong+nearcache"
	clusterMu.Lock()
	defer clusterMu.Unlock()
	if s, ok := clusterStacks[key]; ok {
		return s
	}
	s := driver.BootCluster(t, driver.ClusterOptions{
		Mode:          "strong",
		NearCache:     true,
		NoAutoCleanup: true,
	})
	clusterClean = append(clusterClean, s.Down)
	clusterStacks[key] = s
	return s
}

// sharedReloadCluster boots (once) a dedicated strong-mode stack for the
// config-reload tests (issue #951). Those tests edit the nodes' boot
// config and reload it, and the edits outlive the test: on the shared
// strong stack, TestStrong_ConfigReloadFanoutConverges left an
// unreachable pool target (127.0.0.1:1) on every node, and the test
// config enables no passive health, so the pool kept round-robining
// into it and about half of the origin fetches of every later test on
// that stack answered 502.
func sharedReloadCluster(t *testing.T) *driver.ClusterStack {
	t.Helper()
	const key = "strong+reload"
	clusterMu.Lock()
	defer clusterMu.Unlock()
	if s, ok := clusterStacks[key]; ok {
		return s
	}
	s := driver.BootCluster(t, driver.ClusterOptions{
		Mode:          "strong",
		NoAutoCleanup: true,
	})
	clusterClean = append(clusterClean, s.Down)
	clusterStacks[key] = s
	return s
}

func TestMain(m *testing.M) {
	code := m.Run()
	clusterMu.Lock()
	for _, fn := range clusterClean {
		fn()
	}
	clusterMu.Unlock()
	if code == 0 {
		// memberlist.Shutdown() returns before all internal goroutines
		// (probe, gossip, schedule) have fully exited. goleak.Find polls
		// with backoff, but memberlist's cleanup can take a few seconds
		// on slow CI runners. Give the goroutines time to drain.
		time.Sleep(3 * time.Second)
		// fasthttp.Do uses a package-level default Client and per-host
		// HostClients whose background goroutines (mCleaner, connsCleaner,
		// pipelineConnClient worker/reader/writer, TCPDialer tcpAddrsClean,
		// updateServerDate) never exit — there is no Close method.
		// Ignore them so they don't trigger false-positive goleak failures.
		if err := goleak.Find(
			goleak.IgnoreAnyFunction("github.com/valyala/fasthttp.(*Client).mCleaner"),
			goleak.IgnoreAnyFunction("github.com/valyala/fasthttp.(*HostClient).connsCleaner"),
			goleak.IgnoreAnyFunction("github.com/valyala/fasthttp.(*pipelineConnClient).worker"),
			goleak.IgnoreAnyFunction("github.com/valyala/fasthttp.(*pipelineConnClient).reader"),
			goleak.IgnoreAnyFunction("github.com/valyala/fasthttp.(*pipelineConnClient).writer"),
			goleak.IgnoreAnyFunction("github.com/valyala/fasthttp.(*TCPDialer).tcpAddrsClean"),
			goleak.IgnoreAnyFunction("github.com/valyala/fasthttp.updateServerDate.func1"),
			goleak.IgnoreAnyFunction("github.com/valyala/fasthttp.(*workerPool).Start.func2"),
		); err != nil {
			fmt.Fprintf(os.Stderr, "goleak: %v\n", err)
			code = 1
		}
	}
	os.Exit(code)
}

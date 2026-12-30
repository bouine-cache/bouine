//go:build integration

// Package driver boots bouine nodes in-process for integration tests.
// No Docker required — each node is a goroutine running engine.run().
package driver

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/cmd/bouine/serve"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/testutil/poll"
	"github.com/bouine-cache/bouine/pkg/api"
)

const (
	IntegrationToken = "inttest-token"
	CrossNodeHost    = "testhost:8080"

	// GossipConvergence is the max time for gossip to propagate
	// invalidations across the in-process cluster.
	GossipConvergence = 15 * time.Second

	// WarmUpBudget is the max time for a cold key to become a HIT after the
	// first request: in strong mode the serving node does not own the key, so
	// the owner stores it via an asynchronous peer-put and the caller polls
	// until the owner holds the object. 2x GossipConvergence so the warm-up
	// stays green under -race on loaded runners (TestStrong_VaryDriftRotation
	// flaked at exactly 15s there).
	WarmUpBudget = 2 * GossipConvergence
)

// HeaderMap is a map of response headers with a Get method compatible
// with the http.Header API used by test callers.
type HeaderMap map[string]string

func (h HeaderMap) Get(key string) string { return h[key] }

// Response is a minimal response type returned by driver HTTP methods,
// replacing *http.Response. It carries the status code, headers, and body.
type Response struct {
	StatusCode int
	Header     HeaderMap
	Body       []byte
}

// ClusterNode describes one bouine node.
type ClusterNode struct {
	Name       string
	HTTPAddr   string
	HTTPSAddr  string // empty when TLS is not configured
	AdminAddr  string
	GossipAddr string // host:port for cluster gossip
	Token      string
	cfgPath    string // path to config YAML (for RestartNode)
}

// ClusterStack holds a live in-process 3-node cluster + origin.
type ClusterStack struct {
	Mode      string
	Nodes     [3]ClusterNode
	OriginURL string

	origin    *fasthttpTestServer
	originCtl *originControl
	cancels   [3]context.CancelFunc
	errChs    [3]chan error
	paused    [3]atomic.Bool // per-node application-level pause gate
	configDir string
	// hotMaxBytes retains the per-node hot-tier budget so RestartNode
	// rebuilds the same config BootCluster originally wrote.
	hotMaxBytes string
	// preserveHost retains the pool's connect.preserve_host setting so
	// RestartNode rebuilds the same config BootCluster originally wrote.
	preserveHost bool
	// refresh retains the Refresh option so RestartNode rebuilds the
	// same config BootCluster originally wrote.
	refresh RefreshOptions
	// warmEnabled retains the WarmTier option so RestartNode rebuilds
	// the same config BootCluster originally wrote (warm_dir and the
	// per-node warm directory persist across restarts under configDir).
	warmEnabled bool
	// maxVariants retains the MaxVariants option so RestartNode rebuilds
	// the same config BootCluster originally wrote.
	maxVariants int
	// cookieValuesRoute retains the CookieValuesRoute option so
	// RestartNode rebuilds the same config BootCluster originally wrote.
	cookieValuesRoute bool
	// nearCache retains the NearCache option so RestartNode rebuilds the
	// same config BootCluster originally wrote.
	nearCache bool
}

// OriginRequests returns the total number of requests the stack's
// shared origin has handled. Snapshot it before a request and compare
// after to prove the request was served without an origin fetch.
func (s *ClusterStack) OriginRequests() int64 {
	return s.originCtl.Requests()
}

// OriginHost returns the bare host:port of the stack's shared origin,
// which is the pool-target Host a default (non-preserve_host) pool
// presents to the origin. Integration tests assert against it.
func (s *ClusterStack) OriginHost() string {
	return s.origin.addr
}

// OriginHosts returns the Host headers the shared origin has received
// for path, in arrival order — the foreground fill first, then any
// background refresh fetches. Tests use it to assert which Host each
// origin-bound fetch carried (preserve_host pools, refresh replays).
func (s *ClusterStack) OriginHosts(path string) []string {
	return s.originCtl.HostsFor(path)
}

// ClusterOptions configures BootCluster.
type ClusterOptions struct {
	Mode          string
	NoAutoCleanup bool
	TLS           TLSOptions
	// HotMaxBytes overrides each node's storage.hot_max_bytes (e.g. "2MiB"
	// to force constant SIEVE eviction in eviction-pressure scenarios).
	// Empty keeps the driver default (128MiB).
	HotMaxBytes string
	// PreserveHost sets connect.preserve_host on the origin pool of
	// every node, so integration tests can cover the origin-bound Host
	// header behaviour (the origin echoes its Host on /host-echo).
	PreserveHost bool
	// Refresh, when Enabled, turns on cache.refresh_before_expiry on
	// the default route of every node, so integration tests can drive a
	// full background-refresh cycle (fill registers the entry, the
	// scheduler fires the conditional fetch at TTL - margin) within
	// test time. The knobs land on the same route. Set TTL to the
	// desired object lifetime: it renders cache.ttl_override, which is
	// also the margin basis (applyRefreshConfig), so the margin lands
	// inside the object's actual TTL instead of scheduling in the past
	// — with the default 60s ttl_default and a 6s origin TTL, a 50%
	// margin would otherwise fire the fetch instantly on a hot loop.
	// Keep TTL above the cache layer's 5s minRefreshTTL floor.
	Refresh RefreshOptions
	// MaxVariants, when > 0, sets cache.max_variants on the default
	// route of every node — the Vary DoS cap (RFC 9110 §12.5.5). Tests
	// that spray more variants than this exercise the cap's storage
	// refusal on local fills and the past-cap tracking of peer-puts
	// (ADR-0068).
	MaxVariants int
	// CookieValuesRoute adds an /ssr-values/ route on every node with
	// cache.key.cookie_values: [locale] (issue #870) — the cookie-value
	// keying e2e surface: same URL + same locale value must resolve to
	// one variant cluster-wide (peer fetches included), different
	// values to distinct variants, and a primary-key purge must clear
	// them all.
	CookieValuesRoute bool
	// WarmTier enables storage.warm_dir on every node (per-node warm
	// directory under the stack's config dir, surviving RestartNode),
	// so fleet-restart tests cover the warm-reload routing restoration
	// ADR-0068 pins at storage level and legacy-blob tests can inject
	// pre-upgrade warm blobs into a killed node.
	WarmTier bool
	// CompressionRoute adds a /compressed/ route on every node with
	// cache.compression enabled (fill-path edge compression,
	// docs/plans/edge-compression.md): identity-encoded HTML fills under
	// this prefix are stored compressed in the negotiated AE bucket.
	CompressionRoute bool
	// NearCache enables experimental.near_cache on the catch-all route of
	// every node (ADR-0088), so integration tests can drive the near-cache
	// path: a peer answer kept on a node that does not own the key.
	NearCache bool
}

// RefreshOptions configures refresh-before-expiry on the default route
// when ClusterOptions.Refresh is Enabled. Zero values keep the driver
// defaults: TTL 6s (above the 5s minRefreshTTL floor), margin 50% of TTL
// (validation caps it at 50), no popularity gate on the post-refresh
// re-schedule.
type RefreshOptions struct {
	Enabled       bool
	TTL           time.Duration // cache.ttl_override on the default route; also the RefreshMargin basis
	MarginPercent int           // cache.refresh_margin_percent; 0 = driver default 50
	MinHits       int           // cache.refresh_min_hits; 0 = omit
}

// TLSOptions configures data-plane TLS for the cluster. When Enabled is
// true, each node gets a listen.https address and the provided cert/key
// pair is referenced in the tls.certs config section. ExtraCerts adds
// additional cert entries for SNI-based selection.
type TLSOptions struct {
	Enabled    bool
	CertFile   string
	KeyFile    string
	SNI        []string // optional SNI matches; empty = match all
	MinVersion string   // optional: "1.2" (default) or "1.3"
	ExtraCerts []TLSCertEntry
}

// TLSCertEntry is an additional cert/key pair for SNI selection.
type TLSCertEntry struct {
	CertFile string
	KeyFile  string
	SNI      []string
}

// freePort returns a port on localhost for a node to bind. Where the
// kernel's ephemeral range is known (procfs), the port is drawn from a
// band just below that range and its probe sockets are held open until
// releasePorts is called for it, right before the node starts:
//
//   - Nothing but an explicit bind can take such a port. An ephemeral
//     port asked from the kernel (:0) carries no such guarantee: the
//     kernel hands those out as source ports of outgoing connections,
//     and one taken as the source port of a peer connection before
//     the node bound it made the node's data listener fail with
//     "address already in use". The stack then never came up.
//   - Held, the port is also visible as taken to another process
//     probing the same band; probed and left free, it was handed to a
//     node of each of two suites running side by side.
//
// Where the range is unknown the ephemeral picker is kept.
//
// The gossip bind is UDP, and TCP and UDP port numberspaces are
// independent: the port is probed on both, so a number already in use
// by another stack's gossip socket (a memberlist node bound to it
// would receive that stack's frames; observed as a data race between
// the booting node's buildRouter and a foreign purge frame) is never
// returned.
func freePort(t *testing.T) int {
	t.Helper()
	if low, ok := ephemeralPortLow(); ok {
		if port, ok := bandPort(low); ok {
			return port
		}
		t.Fatalf("freePort: no free port in [%d, %d)", low-portBand, low)
	}
	return ephemeralPort(t)
}

// portBand is the width of the band below the ephemeral range that
// freePort draws from. A full integration run issues a few hundred
// ports.
const portBand = 4096

// ephemeralPortLow returns the lower bound of the kernel's ephemeral
// port range (net.ipv4.ip_local_port_range) when it leaves room for
// the band: false wherever procfs is unavailable or says otherwise.
func ephemeralPortLow() (int, bool) {
	data, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range")
	if err != nil {
		return 0, false
	}
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return 0, false
	}
	low, err := strconv.Atoi(fields[0])
	if err != nil || low <= portBand {
		return 0, false
	}
	return low, true
}

// portReservation holds a port's probe sockets until releasePorts
// closes them for the node that binds the port.
type portReservation struct {
	tcp net.Listener
	udp net.PacketConn
}

// issuedMu guards issued: every port freePort returned, with the probe
// sockets it holds until the port's node starts. A later call probing
// the band must not hand one out twice, before or after the release.
var (
	issuedMu sync.Mutex
	issued   = map[int]*portReservation{}
)

// bandPort returns a port of [low-portBand, low) whose probe sockets it
// holds open, probing from a random start so that consecutive stacks
// do not line up behind the same occupied port. false when the band is
// exhausted.
func bandPort(low int) (int, bool) {
	issuedMu.Lock()
	defer issuedMu.Unlock()
	start := rand.IntN(portBand)
	for i := range portBand {
		port := low - portBand + (start+i)%portBand
		if _, done := issued[port]; done {
			continue
		}
		tcpLn, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			continue
		}
		udpLn, err := net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			_ = tcpLn.Close()
			continue
		}
		issued[port] = &portReservation{tcp: tcpLn, udp: udpLn}
		return port, true
	}
	return 0, false
}

// releasePorts closes the probe sockets held for ports so that the
// node configured with them can bind them. It is called right before
// that node starts, the last moment at which the ports can be held.
func releasePorts(ports ...int) {
	issuedMu.Lock()
	defer issuedMu.Unlock()
	for _, port := range ports {
		if port == 0 {
			continue
		}
		r, ok := issued[port]
		if !ok {
			continue
		}
		if r.udp != nil {
			_ = r.udp.Close()
			r.udp = nil
		}
		if r.tcp != nil {
			_ = r.tcp.Close()
			r.tcp = nil
		}
	}
}

// ephemeralPort asks the kernel for an ephemeral port and checks that
// its number is free on UDP too (see freePort).
func ephemeralPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	udpln, err := net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		// The UDP number is taken by a live stack's gossip socket:
		// pick another port rather than sharing gossip traffic.
		return freePort(t)
	}
	_ = udpln.Close()
	return port
}

// formatCertEntry renders a single tls.certs entry in YAML.
func formatCertEntry(certFile, keyFile string, sni []string) string {
	entry := fmt.Sprintf("    - cert_file: %q\n      key_file: %q", certFile, keyFile)
	if len(sni) > 0 {
		quoted := make([]string, len(sni))
		for i, s := range sni {
			quoted[i] = fmt.Sprintf("%q", s)
		}
		entry += "\n      sni: [" + strings.Join(quoted, ", ") + "]"
	}
	return entry + "\n"
}

// nodeConfigParams holds the parameters for generating a bouine node's
// YAML config file. It is shared by BootCluster, RestartNode, and
// RestartNodeWithTLS to keep the config template in one place.
type nodeConfigParams struct {
	name        string
	mode        string
	httpPort    int
	httpsPort   int // 0 when TLS is not configured
	adminPort   int
	gossipPort  int
	seedList    string
	originAddr  string
	hotMaxBytes string
	tls         *TLSOptions // nil when TLS is not configured
	// preserveHost renders connect.preserve_host on the origin pool.
	preserveHost bool
	// refresh renders the refresh-before-expiry knobs on the default
	// route when Enabled (zero value = omit, engine defaults apply).
	refresh RefreshOptions
	// maxVariants renders cache.max_variants on the default route when
	// > 0 (0 = omit, engine default applies).
	maxVariants int
	// warmDir renders storage.warm_dir when non-empty.
	warmDir string
	// cookieValuesRoute renders the /ssr-values/ cookie-values-keyed
	// route (issue #870) when true.
	cookieValuesRoute bool
	// compressionRoute renders the /compressed/ edge-compression route
	// when true.
	compressionRoute bool
	// nearCache renders experimental.near_cache for the catch-all route
	// when true.
	nearCache bool
}

// buildNodeConfig renders the YAML config for a single bouine node.
// When tls is non-nil, the https listener and tls section are included.
func buildNodeConfig(p nodeConfigParams) string {
	var b strings.Builder
	fmt.Fprintf(&b, `listen:
  http: "127.0.0.1:%d"
`, p.httpPort)
	if p.tls != nil {
		fmt.Fprintf(&b, "  https: \"127.0.0.1:%d\"\n", p.httpsPort)
	}
	warmLine := ""
	if p.warmDir != "" {
		warmLine = fmt.Sprintf("  warm_dir: %q\n", p.warmDir)
	}
	maxVariantsLine := ""
	if p.maxVariants > 0 {
		maxVariantsLine = fmt.Sprintf("      max_variants: %d\n", p.maxVariants)
	}
	cookieValuesLine := ""
	if p.cookieValuesRoute {
		cookieValuesLine = `  - match:
      path_prefix: /ssr-values/
    pool: origin
    cache:
      ttl_default: 60s
      key:
        cookie_values: [locale]
`
	}
	refreshLines := ""
	if p.refresh.Enabled {
		ttl := p.refresh.TTL
		if ttl <= 0 {
			ttl = 6 * time.Second
		}
		margin := p.refresh.MarginPercent
		if margin == 0 {
			margin = 50
		}
		refreshLines = fmt.Sprintf("      ttl_override: %s\n      refresh_before_expiry: true\n      refresh_margin_percent: %d\n", ttl, margin)
		if p.refresh.MinHits > 0 {
			refreshLines += fmt.Sprintf("      refresh_min_hits: %d\n", p.refresh.MinHits)
		}
	}
	compressionLine := ""
	if p.compressionRoute {
		compressionLine = `  - match:
      path_prefix: /compressed/
    pool: origin
    cache:
      ttl_default: 60s
      compression:
        enabled: true
        content_types: [text/html, text/*]
    request:
      path_rewrite:
        match: ^/compressed/(.*)$
        replace: /$1
`
	}
	nearCacheLines := ""
	if p.nearCache {
		nearCacheLines = `  near_cache:
    enabled: true
    routes: ["_catch-all"]
`
	}
	fmt.Fprintf(&b, `  admin: "127.0.0.1:%d"
  cluster: "127.0.0.1:%d"
admin:
  token: %s
storage:
  hot_max_bytes: %s
%scluster:
  node_name: %s
  mode: %s
  join: %s
  hop_limit: 2
experimental:
  config_reload: true
%supstream_pools:
  - name: origin
    targets: [%q]
    connect:
      preserve_host: %t
routes:
  - match:
      path_prefix: /api/v1/
    pool: origin
    cache:
      ttl_default: 60s
    request:
      strip_prefix: /api/v1
  - match:
      path_prefix: /public/webhook/
    pool: origin
    cache:
      ttl_default: 60s
    request:
      path_rewrite:
        # Rewrites the public callback prefix onto the origin's /echo
        # endpoint so integration tests can assert on the exact URI
        # the origin received (it echoes "uri <path>"). e.g.
        # /public/webhook/echo?x=1 -> /echo?x=1.
        match: ^/public/webhook/(.*)$
        replace: /$1
%s%s  - match: {}
    pool: origin
    cache:
      ttl_default: 60s
%s%s`,
		p.adminPort, p.gossipPort, IntegrationToken, hotMaxBytesOrDefault(p.hotMaxBytes), warmLine, p.name, p.mode, p.seedList,
		nearCacheLines, p.originAddr, p.preserveHost, cookieValuesLine, compressionLine, refreshLines, maxVariantsLine)

	if p.tls != nil {
		minVer := p.tls.MinVersion
		if minVer == "" {
			minVer = "1.2"
		}
		b.WriteString("tls:\n  min_version: " + fmt.Sprintf("%q", minVer) + "\n  certs:\n")
		b.WriteString(formatCertEntry(p.tls.CertFile, p.tls.KeyFile, p.tls.SNI))
		for _, ec := range p.tls.ExtraCerts {
			b.WriteString(formatCertEntry(ec.CertFile, ec.KeyFile, ec.SNI))
		}
	}
	return b.String()
}

// hotMaxBytesOrDefault renders the hot-tier budget for a node config,
// defaulting to the pre-option 128MiB when unset.
func hotMaxBytesOrDefault(v string) string {
	if v == "" {
		return "128MiB"
	}
	return v
}

// BootCluster starts a 3-node in-process bouine cluster with a fasthttp origin.
func BootCluster(t *testing.T, opts ClusterOptions) *ClusterStack {
	t.Helper()
	if opts.Mode == "" {
		opts.Mode = "strong"
	}

	origin, originCtl := startOriginWithControl()

	// Allocate ports for all nodes upfront so gossip seeds are known.
	type nodePorts struct {
		http, https, admin, gossip int
	}
	ports := [3]nodePorts{}
	for i := range ports {
		ports[i] = nodePorts{
			http:   freePort(t),
			admin:  freePort(t),
			gossip: freePort(t),
		}
		if opts.TLS.Enabled {
			ports[i].https = freePort(t)
		}
	}

	// Build gossip seed list.
	var seeds []string
	for _, p := range ports {
		seeds = append(seeds, fmt.Sprintf("127.0.0.1:%d", p.gossip))
	}
	seedList := `["` + strings.Join(seeds, `","`) + `"]`

	configDir, err := os.MkdirTemp("", "bouine-integration-*")
	if err != nil {
		t.Fatalf("create config dir: %v", err)
	}
	s := &ClusterStack{
		Mode:        opts.Mode,
		OriginURL:   origin.url,
		origin:      origin,
		originCtl:   originCtl,
		configDir:   configDir,
		hotMaxBytes: opts.HotMaxBytes,
	}
	s.preserveHost = opts.PreserveHost
	s.refresh = opts.Refresh
	s.warmEnabled = opts.WarmTier
	s.maxVariants = opts.MaxVariants
	s.cookieValuesRoute = opts.CookieValuesRoute
	s.nearCache = opts.NearCache

	// Write configs and start each node.
	for i := range 3 {
		p := ports[i]
		name := fmt.Sprintf("bouine-%d", i+1)

		var tlsOpts *TLSOptions
		if opts.TLS.Enabled {
			tlsOpts = &opts.TLS
		}
		cfg := buildNodeConfig(nodeConfigParams{
			name:              name,
			mode:              opts.Mode,
			httpPort:          p.http,
			httpsPort:         p.https,
			adminPort:         p.admin,
			gossipPort:        p.gossip,
			seedList:          seedList,
			originAddr:        origin.addr,
			hotMaxBytes:       opts.HotMaxBytes,
			tls:               tlsOpts,
			preserveHost:      opts.PreserveHost,
			refresh:           opts.Refresh,
			maxVariants:       opts.MaxVariants,
			warmDir:           s.warmDirFor(name),
			cookieValuesRoute: opts.CookieValuesRoute,
			compressionRoute:  opts.CompressionRoute,
			nearCache:         opts.NearCache,
		})

		cfgPath := filepath.Join(s.configDir, name+".yaml")
		if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
			t.Fatalf("write config %s: %v", name, err)
		}

		s.Nodes[i] = ClusterNode{
			Name:       name,
			HTTPAddr:   fmt.Sprintf("http://127.0.0.1:%d", p.http),
			AdminAddr:  fmt.Sprintf("http://127.0.0.1:%d", p.admin),
			GossipAddr: fmt.Sprintf("127.0.0.1:%d", p.gossip),
			Token:      IntegrationToken,
			cfgPath:    cfgPath,
		}
		if opts.TLS.Enabled {
			s.Nodes[i].HTTPSAddr = fmt.Sprintf("https://127.0.0.1:%d", p.https)
		}

		ctx, cancel := context.WithCancel(context.Background())
		s.cancels[i] = cancel
		s.errChs[i] = make(chan error, 1)

		releasePorts(p.http, p.https, p.admin, p.gossip)
		serveCmd := serve.New()
		// Like the bouine root, a failed start reports to the harness only.
		serveCmd.SilenceUsage = true
		serveCmd.SilenceErrors = true
		serveCmd.SetArgs([]string{"--config", cfgPath, "--log-level", "warn"})
		go func(ch chan error) {
			ch <- serveCmd.ExecuteContext(ctx)
		}(s.errChs[i])
	}

	if !opts.NoAutoCleanup {
		t.Cleanup(func() { s.Down() })
	}

	// Wait for all nodes to be healthy.
	s.waitHealthy(t, 30*time.Second)
	s.waitMembership(t, 30*time.Second, 3)

	t.Logf("cluster: %s stack ready — %s %s %s (origin: %s)",
		opts.Mode, s.Nodes[0].HTTPAddr, s.Nodes[1].HTTPAddr, s.Nodes[2].HTTPAddr, origin.url)
	return s
}

func (s *ClusterStack) waitHealthy(t *testing.T, timeout time.Duration) {
	t.Helper()
	for _, node := range s.Nodes {
		ep := node.AdminAddr + "/readyz"
		poll.Eventually(t, timeout, 50*time.Millisecond, func() bool {
			req := fasthttp.AcquireRequest()
			resp := fasthttp.AcquireResponse()
			defer fasthttp.ReleaseRequest(req)
			defer fasthttp.ReleaseResponse(resp)
			req.SetRequestURI(ep)
			if err := fasthttp.Do(req, resp); err != nil {
				return false
			}
			return resp.StatusCode() == 200
		})
	}
}

// IsAlive reports whether node n is currently running.
func (s *ClusterStack) IsAlive(n int) bool {
	return s.cancels[n] != nil
}

// AliveNodes returns the indices of nodes that are currently running.
func (s *ClusterStack) AliveNodes() []int {
	var out []int
	for i := range s.Nodes {
		if s.IsAlive(i) {
			out = append(out, i)
		}
	}
	return out
}

func (s *ClusterStack) waitMembership(t *testing.T, timeout time.Duration, expected int) {
	t.Helper()
	poll.Eventually(t, timeout, 200*time.Millisecond, func() bool {
		for _, i := range s.AliveNodes() {
			peers := s.Peers(t, i)
			if len(peers) < expected {
				return false
			}
		}
		return true
	})
}

// WaitNodeReady polls node n's admin /readyz until it reports healthy
// or the timeout expires. Restarts do not wait for health themselves;
// tests that KillNode + RestartNode must gate on this before driving
// traffic, or the first request races the node's listeners.
func (s *ClusterStack) WaitNodeReady(t *testing.T, n int, timeout time.Duration) {
	t.Helper()
	RetryUntil(t, timeout, 50*time.Millisecond, func() bool {
		req := fasthttp.AcquireRequest()
		resp := fasthttp.AcquireResponse()
		defer fasthttp.ReleaseRequest(req)
		defer fasthttp.ReleaseResponse(resp)
		req.SetRequestURI(s.Nodes[n].AdminAddr + "/readyz")
		if err := fasthttp.Do(req, resp); err != nil {
			return false
		}
		return resp.StatusCode() == 200
	})
}

// warmDirFor returns node name's warm directory under the stack's
// config dir, or "" when the WarmTier option is off. The path is
// stable across restarts (configDir lives until Down), which is what
// lets RestartNode reload the same warm tier.
func (s *ClusterStack) warmDirFor(name string) string {
	if !s.warmEnabled {
		return ""
	}
	return filepath.Join(s.configDir, "warm-"+name)
}

// NodeWarmDir returns node n's warm directory ("" when the WarmTier
// option is off). Tests use it to inject pre-upgrade blobs into a
// KILLED node's warm tier before RestartNode reloads them.
func (s *ClusterStack) NodeWarmDir(n int) string {
	return s.warmDirFor(s.Nodes[n].Name)
}

// SetVaryDrift flips the shared origin's /vary-drift generation: the
// route's Vary list rotates from X-A (gen 1) to X-B (gen 2) and back,
// with the generation stamped into the body so tests can detect which
// world a served variant came from. Drift tests use it to rotate the
// origin's Vary declaration under a live cluster.
func (s *ClusterStack) SetVaryDrift(on bool) {
	s.originCtl.varyDrift.Store(on)
}

// Down stops all nodes and the origin.
func (s *ClusterStack) Down() {
	for i, cancel := range s.cancels {
		if cancel != nil {
			cancel()
			select {
			case <-s.errChs[i]:
			case <-time.After(5 * time.Second):
			}
			s.cancels[i] = nil
		}
	}
	if s.origin != nil {
		s.origin.Close()
		s.origin = nil
	}
	if s.configDir != "" {
		_ = os.RemoveAll(s.configDir)
		s.configDir = ""
	}
}

// Dump is a no-op for in-process nodes (logs go to stderr).
func (s *ClusterStack) Dump(_ *testing.T) {}

// RestartNode re-boots a previously killed node with fresh ports to
// avoid bind conflicts from lingering sockets.
func (s *ClusterStack) RestartNode(t *testing.T, n int) {
	s.restartNode(t, n, nil)
}

// RestartNodeWithTLS re-boots a killed node with fresh ports and a new
// TLS cert/key pair. This is used for certificate-rotation tests.
func (s *ClusterStack) RestartNodeWithTLS(t *testing.T, n int, tlsOpts TLSOptions) {
	s.restartNode(t, n, &tlsOpts)
}

// restartNode is the shared implementation for RestartNode and
// RestartNodeWithTLS. When tlsOpts is non-nil, the node is configured
// with an HTTPS listener and the provided cert/key pair.
func (s *ClusterStack) restartNode(t *testing.T, n int, tlsOpts *TLSOptions) {
	t.Helper()
	if s.cancels[n] != nil {
		return
	}

	httpPort := freePort(t)
	adminPort := freePort(t)
	gossipPort := freePort(t)

	name := s.Nodes[n].Name
	seedList := s.gossipSeeds()

	var httpsPort int
	if tlsOpts != nil {
		httpsPort = freePort(t)
	}

	cfg := buildNodeConfig(nodeConfigParams{
		name:              name,
		mode:              s.Mode,
		httpPort:          httpPort,
		httpsPort:         httpsPort,
		adminPort:         adminPort,
		gossipPort:        gossipPort,
		seedList:          seedList,
		originAddr:        s.origin.addr,
		hotMaxBytes:       s.hotMaxBytes,
		tls:               tlsOpts,
		preserveHost:      s.preserveHost,
		refresh:           s.refresh,
		maxVariants:       s.maxVariants,
		warmDir:           s.warmDirFor(name),
		cookieValuesRoute: s.cookieValuesRoute,
		nearCache:         s.nearCache,
	})

	suffix := "-restart"
	if tlsOpts != nil {
		suffix = "-restart-tls"
	}
	cfgPath := filepath.Join(s.configDir, name+suffix+".yaml")
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatalf("write restart config: %v", err)
	}

	s.Nodes[n].HTTPAddr = fmt.Sprintf("http://127.0.0.1:%d", httpPort)
	s.Nodes[n].HTTPSAddr = ""
	if tlsOpts != nil {
		s.Nodes[n].HTTPSAddr = fmt.Sprintf("https://127.0.0.1:%d", httpsPort)
	}
	s.Nodes[n].AdminAddr = fmt.Sprintf("http://127.0.0.1:%d", adminPort)
	s.Nodes[n].GossipAddr = fmt.Sprintf("127.0.0.1:%d", gossipPort)
	s.Nodes[n].cfgPath = cfgPath

	ctx, cancel := context.WithCancel(context.Background())
	s.cancels[n] = cancel
	s.errChs[n] = make(chan error, 1)

	releasePorts(httpPort, httpsPort, adminPort, gossipPort)
	serveCmd := serve.New()
	serveCmd.SilenceUsage = true
	serveCmd.SilenceErrors = true
	serveCmd.SetArgs([]string{"--config", cfgPath, "--log-level", "warn"})
	go func(ch chan error) {
		ch <- serveCmd.ExecuteContext(ctx)
	}(s.errChs[n])

	poll.Eventually(t, 30*time.Second, 50*time.Millisecond, func() bool {
		req := fasthttp.AcquireRequest()
		resp := fasthttp.AcquireResponse()
		defer fasthttp.ReleaseRequest(req)
		defer fasthttp.ReleaseResponse(resp)
		req.SetRequestURI(s.Nodes[n].AdminAddr + "/readyz")
		if err := fasthttp.Do(req, resp); err != nil {
			return false
		}
		ok := resp.StatusCode() == 200
		if ok {
			t.Logf("cluster: restarted %s on %s", name, s.Nodes[n].HTTPAddr)
		}
		return ok
	})
}

// gossipSeeds returns the gossip join list from live nodes.
func (s *ClusterStack) gossipSeeds() string {
	var seeds []string
	for i := range s.Nodes {
		if s.cancels[i] != nil && s.Nodes[i].GossipAddr != "" {
			seeds = append(seeds, s.Nodes[i].GossipAddr)
		}
	}
	if len(seeds) == 0 {
		return `[]`
	}
	return `["` + strings.Join(seeds, `","`) + `"]`
}

// PauseNode sets a per-node gate that blocks the origin from responding,
// simulating application-level partition.
func (s *ClusterStack) PauseNode(_ *testing.T, n int) {
	s.paused[n].Store(true)
}

// UnpauseNode clears the pause gate.
func (s *ClusterStack) UnpauseNode(_ *testing.T, n int) {
	s.paused[n].Store(false)
}

// FlapOrigin toggles origin errors n times with a pause between each flap.
func (s *ClusterStack) FlapOrigin(t *testing.T, n int, pause time.Duration) {
	t.Helper()
	for i := range n {
		s.originCtl.forceErr.Store(true)
		time.Sleep(pause)
		s.originCtl.forceErr.Store(false)
		t.Logf("origin flap %d/%d: toggled error→ok", i+1, n)
		time.Sleep(pause)
	}
}

// ScaleOriginLatency injects ms of latency into every origin response.
// Pass 0 to disable.
func (s *ClusterStack) ScaleOriginLatency(ms int) error {
	s.originCtl.latencyMs.Store(int64(ms))
	return nil
}

// SetOriginError forces the origin to return 503 for all requests.
func (s *ClusterStack) SetOriginError(on bool) {
	s.originCtl.forceErr.Store(on)
}

// KillNode cancels the context of node n, stopping it.
func (s *ClusterStack) KillNode(t *testing.T, n int) {
	t.Helper()
	if s.cancels[n] != nil {
		s.cancels[n]()
		select {
		case <-s.errChs[n]:
		case <-time.After(5 * time.Second):
		}
		s.cancels[n] = nil
		t.Logf("cluster: killed %s", s.Nodes[n].Name)
	}
}

// doGet performs a GET request and returns a Response.
func doGet(url, host string) (*Response, error) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI(url)
	if host != "" {
		// UseHostHeader keeps the dial target from the URL while the
		// Host header is overridden. The header must be set via
		// req.Header.SetHost — req.SetHost overwrites the URI host and
		// the client would dial the override value (e.g. "testhost",
		// which resolves to nothing).
		req.UseHostHeader = true
		req.Header.SetHost(host)
	}
	if err := fasthttp.Do(req, resp); err != nil {
		return nil, err
	}
	return responseFromFastHTTP(resp), nil
}

// GetWithHeaders performs a GET with extra request headers.
func (s *ClusterStack) GetWithHeaders(t *testing.T, n int, path string, headers map[string]string) *Response {
	t.Helper()
	url := s.Nodes[n].HTTPAddr + path
	resp, err := doGetWithHeaders(url, "", headers)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return resp
}

// GetWithHostAndHeaders performs a GET with a specific Host header and
// extra request headers. Use with CrossNodeHost so every node derives
// the same cache key from the same request (see PurgeBatch).
func (s *ClusterStack) GetWithHostAndHeaders(t *testing.T, n int, path, host string, headers map[string]string) *Response {
	t.Helper()
	url := s.Nodes[n].HTTPAddr + path
	resp, err := doGetWithHeaders(url, host, headers)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return resp
}

// GetServedFromCache requests path from node n until an answer is served
// as a cache HIT without an origin request, and returns that answer.
// On a strong-mode stack a node that does not own the key fetches the
// origin itself and hands the object to the owner through a background
// RPC; a request sent before that hand-off lands misses at the owner and
// fetches the origin again. Both are idempotent, so every node settles
// to serving from the cache (local or peer) within the poll. Tests use
// it where a single request used to be required to HIT, which a loaded
// runner can answer with a MISS.
func (s *ClusterStack) GetServedFromCache(t *testing.T, n int, path, host string, headers map[string]string) *Response {
	t.Helper()
	var resp *Response
	poll.Eventually(t, 5*time.Second, 100*time.Millisecond, func() bool {
		before := s.OriginRequests()
		resp = s.GetWithHostAndHeaders(t, n, path, host, headers)
		return resp.Header.Get("X-Cache") == "HIT" && s.OriginRequests() == before
	})
	return resp
}

// doGetWithHeaders performs a GET with extra request headers.
func doGetWithHeaders(url, host string, headers map[string]string) (*Response, error) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI(url)
	if host != "" {
		req.UseHostHeader = true
		req.Header.SetHost(host)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if err := fasthttp.Do(req, resp); err != nil {
		return nil, err
	}
	return responseFromFastHTTP(resp), nil
}

// doGetWithClient performs a GET using a pre-allocated client.
func doGetWithClient(client *fasthttp.Client, url, host string) (*Response, error) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI(url)
	if host != "" {
		// Same as doGet: override the Host header, not the dial target.
		req.UseHostHeader = true
		req.Header.SetHost(host)
	}
	if err := client.Do(req, resp); err != nil {
		return nil, err
	}
	return responseFromFastHTTP(resp), nil
}

// responseFromFastHTTP copies relevant fields from a fasthttp.Response
// into a Response. The caller must not use the fasthttp.Response after
// this call (it may have been released).
func responseFromFastHTTP(resp *fasthttp.Response) *Response {
	hdr := HeaderMap{}
	resp.Header.VisitAll(func(k, v []byte) {
		hdr[string(k)] = string(v)
	})
	return &Response{
		StatusCode: resp.StatusCode(),
		Header:     hdr,
		Body:       append([]byte(nil), resp.Body()...),
	}
}

// Get performs a GET request against node n.
func (s *ClusterStack) Get(t *testing.T, n int, path string) *Response {
	t.Helper()
	return s.GetWithHost(t, n, path, "")
}

// GetWithHost performs a GET with a specific Host header.
func (s *ClusterStack) GetWithHost(t *testing.T, n int, path string, host string) *Response {
	t.Helper()
	url := s.Nodes[n].HTTPAddr + path
	resp, err := doGet(url, host)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return resp
}

// GetBody performs a GET and returns both the response and body.
func (s *ClusterStack) GetBody(t *testing.T, n int, path string) (*Response, string) {
	t.Helper()
	url := s.Nodes[n].HTTPAddr + path
	resp, err := doGet(url, "")
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return resp, string(resp.Body)
}

// Purge sends POST /v1/purge to node n.
func (s *ClusterStack) Purge(t *testing.T, n int, targetURL string) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"url": targetURL})
	s.adminPost(t, n, "/v1/purge", body)
}

// PostWithHost performs a data-plane POST against node n's /hit path,
// optionally overriding the Host header (use driver.CrossNodeHost so
// every node derives the same cache key). The origin echoes
// "post <timestamp>" on /hit.
func (s *ClusterStack) PostWithHost(t *testing.T, n int, path, host string) *Response {
	t.Helper()
	url := s.Nodes[n].HTTPAddr + path
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI(url)
	req.Header.SetMethod(fasthttp.MethodPost)
	if host != "" {
		req.UseHostHeader = true
		req.Header.SetHost(host)
	}
	if err := fasthttp.Do(req, resp); err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	return responseFromFastHTTP(resp)
}

// Ban sends POST /v1/ban to node n.
func (s *ClusterStack) Ban(t *testing.T, n int, hostRegex, pathRegex string) {
	t.Helper()
	payload := map[string]string{}
	if hostRegex != "" {
		payload["host_regex"] = hostRegex
	}
	if pathRegex != "" {
		payload["path_regex"] = pathRegex
	}
	body, _ := json.Marshal(payload)
	s.adminPost(t, n, "/v1/ban", body)
}

// ConfigReload sends POST /v1/config/reload to node n and returns the
// decoded result (issue #951 phase 2 integration surface).
func (s *ClusterStack) ConfigReload(t *testing.T, n int) map[string]any {
	t.Helper()
	body := []byte(`{}`)
	code, raw := s.adminPostWithCode(t, n, "/v1/config/reload", body)
	if code != 200 {
		t.Fatalf("config reload on node %d: status %d body %s", n, code, raw)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		t.Fatalf("decode reload result: %v (body %s)", err, raw)
	}
	return out
}

// EditNodeConfig rewrites node n's boot config file in place (the
// operator workflow behind config reload, issue #951 decision 5).
func (s *ClusterStack) EditNodeConfig(t *testing.T, n int, mutate func(string) string) {
	t.Helper()
	raw, err := os.ReadFile(s.Nodes[n].cfgPath)
	if err != nil {
		t.Fatalf("read node config: %v", err)
	}
	if err := os.WriteFile(s.Nodes[n].cfgPath, []byte(mutate(string(raw))), 0o600); err != nil {
		t.Fatalf("write node config: %v", err)
	}
}

// PeerPurge sends a local-only purge to node n via /v1/peer/purge.
// Unlike Purge, this does not broadcast to other peers.
func (s *ClusterStack) PeerPurge(t *testing.T, n int, evt api.PurgeEvent) {
	t.Helper()
	body, _ := cluster.EncodePurgeHTTP(evt)
	s.peerPost(t, n, "/v1/peer/purge", body)
}

func (s *ClusterStack) peerPost(t *testing.T, n int, path string, body []byte) {
	t.Helper()
	url := s.Nodes[n].AdminAddr + path
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI(url)
	req.Header.SetMethod("POST")
	req.SetBody(body)
	req.Header.SetContentType("application/octet-stream")
	req.Header.Set("Authorization", "Bearer "+s.Nodes[n].Token)
	if err := fasthttp.Do(req, resp); err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	if resp.StatusCode() >= 300 {
		t.Fatalf("POST %s: status %d body: %s", url, resp.StatusCode(), string(resp.Body()))
	}
}

func (s *ClusterStack) adminPost(t *testing.T, n int, path string, body []byte) {
	t.Helper()
	url := s.Nodes[n].AdminAddr + path
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI(url)
	req.Header.SetMethod("POST")
	req.SetBody(body)
	req.Header.SetContentType("application/json")
	req.Header.Set("Authorization", "Bearer "+s.Nodes[n].Token)
	if err := fasthttp.Do(req, resp); err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	if resp.StatusCode() >= 300 {
		t.Fatalf("POST %s: status %d body: %s", url, resp.StatusCode(), string(resp.Body()))
	}
}

// AdminPost is adminPost without the fatal-on-error check; it returns the
// status code and body so tests can assert on them.
func (s *ClusterStack) AdminPost(t *testing.T, n int, path string, body []byte) (int, []byte) {
	t.Helper()
	return s.adminPostWithCode(t, n, path, body)
}

// AdminPostWithCode is the non-fatal admin POST variant used by validation
// tests.
func (s *ClusterStack) AdminPostWithCode(t *testing.T, n int, path string, body []byte) (int, []byte) {
	t.Helper()
	return s.adminPostWithCode(t, n, path, body)
}

func (s *ClusterStack) adminPostWithCode(t *testing.T, n int, path string, body []byte) (int, []byte) {
	t.Helper()
	url := s.Nodes[n].AdminAddr + path
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI(url)
	req.Header.SetMethod("POST")
	req.SetBody(body)
	req.Header.SetContentType("application/json")
	req.Header.Set("Authorization", "Bearer "+s.Nodes[n].Token)
	if err := fasthttp.Do(req, resp); err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	return resp.StatusCode(), append([]byte(nil), resp.Body()...)
}

// Peers returns the cluster peers from node n's admin API.
func (s *ClusterStack) Peers(t *testing.T, n int) []map[string]any {
	t.Helper()
	url := s.Nodes[n].AdminAddr + "/v1/cluster/peers"
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI(url)
	req.Header.Set("Authorization", "Bearer "+s.Nodes[n].Token)
	if err := fasthttp.Do(req, resp); err != nil {
		t.Fatalf("peers GET: %v", err)
	}
	var peers []map[string]any
	_ = json.Unmarshal(resp.Body(), &peers)
	return peers
}

// MetricValue reads a Prometheus metric value from node n.
func (s *ClusterStack) MetricValue(t *testing.T, n int, metric string) float64 {
	t.Helper()
	url := s.Nodes[n].AdminAddr + "/metrics"
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI(url)
	if err := fasthttp.Do(req, resp); err != nil {
		t.Fatalf("metrics GET: %v", err)
	}
	raw := resp.Body()
	var total float64
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		if !strings.HasPrefix(line, metric) {
			continue
		}
		rest := line[len(metric):]
		if rest == "" || rest[0] == '{' || rest[0] == ' ' {
			parts := strings.Fields(line)
			if len(parts) >= 2 {
				v, _ := strconv.ParseFloat(parts[len(parts)-1], 64)
				total += v
			}
		}
	}
	return total
}

// MetricValueWithLabels reads the summed value of a Prometheus metric
// from node n, counting only the series whose sample line contains
// mustContain (e.g. `side="consumer"`). Label-agnostic series are
// missed by MetricValue when a vec carries several sides; this variant
// lets tests assert the resolver-answer counter per side (ADR-0068).
func (s *ClusterStack) MetricValueWithLabels(t *testing.T, n int, metric, mustContain string) float64 {
	t.Helper()
	url := s.Nodes[n].AdminAddr + "/metrics"
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI(url)
	if err := fasthttp.Do(req, resp); err != nil {
		t.Fatalf("metrics GET: %v", err)
	}
	var total float64
	for _, line := range strings.Split(string(resp.Body()), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		if !strings.HasPrefix(line, metric) {
			continue
		}
		rest := line[len(metric):]
		if rest == "" || rest[0] == '{' || rest[0] == ' ' {
			if !strings.Contains(line, mustContain) {
				continue
			}
			parts := strings.Fields(line)
			if len(parts) >= 2 {
				v, _ := strconv.ParseFloat(parts[len(parts)-1], 64)
				total += v
			}
		}
	}
	return total
}

// RetryUntil polls f until it returns true or deadline expires.
func RetryUntil(t *testing.T, deadline time.Duration, interval time.Duration, f func() bool) {
	t.Helper()
	poll.Eventually(t, deadline, interval, f)
}

// XCache returns the X-Cache header value.
func XCache(resp *Response) string {
	return resp.Header.Get("X-Cache")
}

// httpsClient returns a fasthttp client configured for HTTPS with
// InsecureSkipVerify (test certs are self-signed).
func (s *ClusterStack) httpsClient() *fasthttp.Client {
	return &fasthttp.Client{
		TLSConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test
	}
}

// GetTLS performs a GET request over HTTPS against node n.
func (s *ClusterStack) GetTLS(t *testing.T, n int, path string) *Response {
	t.Helper()
	r, err := s.GetTLSWithHost(t, n, path, "")
	if err != nil {
		t.Fatalf("GET %s%s: %v", s.Nodes[n].HTTPSAddr, path, err)
	}
	return r
}

// GetTLSWithHost performs a GET over HTTPS with a specific Host header
// (also used as SNI for the TLS handshake).
func (s *ClusterStack) GetTLSWithHost(t *testing.T, n int, path string, host string) (*Response, error) {
	t.Helper()
	url := s.Nodes[n].HTTPSAddr + path
	return doGetWithClient(s.httpsClient(), url, host)
}

// GetTLSResponse performs a GET over HTTPS and returns the raw response
// without draining the body. The caller is responsible for closing the body.
func (s *ClusterStack) GetTLSResponse(t *testing.T, n int, path string) *Response {
	t.Helper()
	url := s.Nodes[n].HTTPSAddr + path
	resp, err := doGetWithClient(s.httpsClient(), url, "")
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return resp
}

// TLSServerCerts returns the peer certificates from a TLS connection to
// node n. This is used to verify SNI-based cert selection.
func (s *ClusterStack) TLSServerCerts(t *testing.T, n int, serverName string) []*x509.Certificate {
	t.Helper()
	hostPort := strings.TrimPrefix(s.Nodes[n].HTTPSAddr, "https://")
	conf := &tls.Config{
		InsecureSkipVerify: true, //nolint:gosec // test
		ServerName:         serverName,
		NextProtos:         []string{"h2", "http/1.1"},
	}
	// Retry the TLS dial a few times. The admin /readyz check confirms
	// the node process is up, but the TLS listener on the data port may
	// not be accepting connections yet under CI load.
	var conn *tls.Conn
	var err error
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	for range 5 {
		conn, err = tls.DialWithDialer(dialer, "tcp", hostPort, conf)
		if err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("TLS dial %s (SNI=%s): %v", hostPort, serverName, err)
	}
	defer conn.Close()
	return conn.ConnectionState().PeerCertificates
}

// PurgeBatch sends POST /v1/purge/batch to node n with the given URLs.
func (s *ClusterStack) PurgeBatch(t *testing.T, n int, urls []string) {
	t.Helper()
	body, _ := json.Marshal(map[string][]string{"urls": urls})
	s.adminPost(t, n, "/v1/purge/batch", body)
}

// AdminGet performs an authenticated GET against node n's admin API
// and returns (status code, body).
func (s *ClusterStack) AdminGet(t *testing.T, n int, path string) (int, []byte) {
	t.Helper()
	url := s.Nodes[n].AdminAddr + path
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI(url)
	req.Header.SetMethod("GET")
	req.Header.Set("Authorization", "Bearer "+IntegrationToken)
	if err := fasthttp.Do(req, resp); err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return resp.StatusCode(), append([]byte(nil), resp.Body()...)
}

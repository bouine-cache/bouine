<p align="center">
  <img src="docs/assets/logo_font.png" alt="bouine" width="280">
</p>

<p align="center">
  <em>pronounce: /bwin/</em>
</p>

<p align="center">
  <a href="https://github.com/bouine-cache/bouine/actions/workflows/ci.yml"><img src="https://github.com/bouine-cache/bouine/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://codecov.io/github/bouine-cache/bouine"><img src="https://codecov.io/github/bouine-cache/bouine/graph/badge.svg?token=1GDSEX7MNA" alt="codecov"></a>
  <a href="https://github.com/bouine-cache/bouine/actions/workflows/release.yml"><img src="https://github.com/bouine-cache/bouine/actions/workflows/release.yml/badge.svg" alt="Release"></a>
  <a href="https://github.com/bouine-cache/bouine/releases/latest"><img src="https://img.shields.io/github/v/release/bouine-cache/bouine" alt="Latest Release"></a>
  <a href="https://hub.docker.com/r/bouinecache/bouine"><img src="https://img.shields.io/docker/pulls/bouinecache/bouine" alt="Docker Pulls"></a>
  <a href="https://hub.docker.com/r/bouinecache/bouine/tags"><img src="https://img.shields.io/badge/docker%20image-0.7.6-blue?logo=docker&logoColor=blue" alt="Docker"></a>
  <a href="https://hub.docker.com/r/bouinecache/bouine/tags"><img src="https://img.shields.io/docker/image-size/bouinecache/bouine/latest?logo=docker&logoColor=blue&color=blue" alt="Docker Image Size"></a>
  <a href="https://artifacthub.io/packages/helm/bouine/bouine"><img src="https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/bouine" alt="Artifact Hub"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue" alt="License"></a>
  <a href="https://www.bestpractices.dev/projects/14035"><img src="https://www.bestpractices.dev/projects/14035/badge" alt="OpenSSF Best Practices"></a>
</p>

bouine is a cloud-native HTTP cache in Go — RFC 9111
compliant, zero-alloc hit path, gossip clustering, no external K/V store.
It targets the same problem space as a classic HTTP cache but is designed from day one for Kubernetes, multi-instance clustering, and first-class observability.

> Status: **v1.0-rc** — core caching, clustering, negative caching,
> jittered TTLs, soft-purge, and the Go SDK are shipped. Validated on k3s
> with 3-node gossip cluster.
> `make conformance` scores **349/365 (95.6%)** on
> [`http-tests/cache-tests`](https://github.com/http-tests/cache-tests).
> See [`CHANGELOG.md`](CHANGELOG.md) for what's shipped and what's deferred
> (prefetching, HTTP/3, VCL shim, and AI insights are not yet implemented).

---

## Highlights

- **Protocols**: HTTP/1.1 on the data plane (fasthttp, ADR-0034);
  the admin port runs on the same stack. HTTP/2 is available as an
  experimental opt-in (`listen.enable_http2`, backed by the fasthttp
  HTTP/2 branch, valyala/fasthttp#2347); HTTP/3 is not supported.
- **Embedded storage**: sharded in-RAM hot tier + mmap warm tier. No
  external KV.
- **Clustering**: gossip membership + consistent hash + peer fetch. K8s
  StatefulSet friendly.
- **Compliance**: **95.6 % on [`http-tests/cache-tests`](https://github.com/http-tests/cache-tests)**
  (349/365). Covers RFC 9111 freshness, stale-while-revalidate, stale-if-error, CDN-Cache-Control,
  heuristic caching, Vary, conditional requests, and `must-understand`.
- **Performance**: zero-alloc hit path, benchmark-gated CI.
- **Observability**: Prometheus, OpenTelemetry, slog, pprof.
- **Migration**: NGINX and Varnish migration guides, on the
  [documentation site](https://bouine.org/docs/guides/).

### Why bouine?

| | bouine | Varnish | NGINX |
|---|---|---|---|
| Architecture | Reverse-proxy cache | Reverse-proxy cache | Reverse proxy + cache |
| Clustering | Gossip + consistent hash (built-in) | Commercial (Varnish Plus) or external orchestration | Upstream hash (no cluster state) |
| Cache invalidation | Purge + ban (predicate) + soft-purge | Purge + ban | Purge only (no ban) |
| Observability | Prometheus + OTel + slog (built-in) | Vmod-based | Third-party or NGINX plus |
| Config | YAML (declarative) | VCL (imperative) | NGINX.conf |
| Kubernetes | StatefulSet + Helm chart, first-class | Sidecar / external | Ingress controller pattern |

### Architecture

```
                    ┌─────────────────────────────────────────┐
  Client ── HTTP──► │                 bouine                  │  ──►  Origin
                    │  ┌───────────┐   ┌───────────┐          │
                    │  │ Hot tier  │   │ Warm tier  │         │
                    │  │ (RAM)     │   │ (mmap disk)│         │
                    │  └───────────┘   └───────────┘          │
                    │  ┌────────────────────────────┐         │
                    │  │ Cache engine (RFC 9111)    │         │
                    │  │ Vary · SWR · SIE · purge   │         │
                    │  └────────────────────────────┘         │
                    └──────────┬──────────┬──────────┬────────┘
                          gossip   peer fetch   metrics / traces
                              │         │          │
                     ┌────────▼───┐     │     ┌────▼─────┐
                     │  peers     │◄────┘     │  Prom    │
                     │ (cluster)  │           │  OTel    │
                     └────────────┘           └──────────┘
```

---

## Quick Start

Run bouine with Docker and cache a request in under a minute.

Create a minimal config. It needs a storage size: without one, bouine
keeps nothing and every request goes to the origin.

```bash
cat > bouine.yaml <<EOF
listen:
  http: ":8080"
  admin: ":9000"

storage:
  hot_max_bytes: 256MiB

upstream_pools:
  - name: origin
    targets: ["httpbin.org:80"]

routes:
  - match: {}
    pool: origin
    cache:
      ttl_default: 60s
EOF
```

Run bouine:

```bash
docker run -d --name bouine -p 8080:8080 -p 9000:9000 \
  -v "$PWD/bouine.yaml:/etc/bouine/config.yaml" \
  bouinecache/bouine:latest serve --config /etc/bouine/config.yaml
```

Test it: the first request is a MISS, the second is a HIT.

```bash
curl -s -D - -o /dev/null http://localhost:8080/get | grep -i x-cache
# X-Cache: MISS

curl -s -D - -o /dev/null http://localhost:8080/get | grep -i x-cache
# X-Cache: HIT
```

Check the admin endpoint:

```bash
curl -s http://localhost:9000/healthz
# {"status":"ok"}
```

<details>
<summary>Demo: first request is a MISS, second is a HIT</summary>

The commands fetch the page and print only its headers. A `HEAD`
request does not put the response in the cache.

```
$ curl -s -D - -o /dev/null http://localhost:8080/get
HTTP/1.1 200 OK
Content-Type: application/json
X-Cache: MISS
Age: 0

$ curl -s -D - -o /dev/null http://localhost:8080/get
HTTP/1.1 200 OK
Content-Type: application/json
X-Cache: HIT
Age: 0
```

</details>

### Install

```bash
# Homebrew (macOS)
brew install bouine-cache/bouine/bouine

# Prebuilt binary (from releases). Pick the file for your platform on
# https://github.com/bouine-cache/bouine/releases/latest, for example:
curl -L https://github.com/bouine-cache/bouine/releases/latest/download/bouine-v0.7.6-linux-amd64 -o bouine
chmod +x bouine

# or via Go
go install github.com/bouine-cache/bouine/cmd/bouine@latest

# or Docker
docker pull bouinecache/bouine:latest
```

### Building from source

```bash
git clone https://github.com/bouine-cache/bouine.git
cd bouine
make build   # -> ./bin/bouine
./bin/bouine serve --config bouine.yaml
```

See [`CONTRIBUTING.md`](CONTRIBUTING.md) for the full development setup.

### Administering a cache with the CLI

Every admin-plane subcommand (`status`, `purge`, `ban`, `refresh`,
`cluster peers`, `config get/set/diff`, `keys find/top/recent`,
`version`)
accepts the global flags
`--server`, `--token`, and
`--format text|json`. Values resolve **flag > environment > default**, so
scripts usually export the connection once:

```bash
export BOUINE_SERVER=127.0.0.1:9000        # admin listener
export BOUINE_TOKEN=<admin bearer token>     # prefer env: never lands in shell history
bouine purge http://example.com/img.png
bouine cluster peers --format json
```

**One-glance overview.** `bouine status` renders five sections — node
(version, uptime, readiness), cache (hit ratio, tier fill), origins
(per-target health and probe streaks), cluster (peers, peer-fetch
stats), and insights (the dashboard's evaluated rules) — in one
round-trip to `GET /v1/status`. The default is the cluster view (one
peer-metrics fan-out adds per-peer request counters, so a
load-balanced admin Service yields one deterministic report):

```bash
bouine status                # cluster aggregate (one peer fan-out)
bouine status --node         # the answering node only; no peer traffic
bouine status --watch        # fullscreen TUI on a terminal; Ctrl-C aborts the in-flight fetch
```

(`--cluster` still parses as a deprecated no-op for one release.)
On a terminal, one-shot `status` prints the styled frame inline
(colors, tier bars) and exits; `--watch` enters a fullscreen
alternate-screen TUI with `q`/`Esc`/Ctrl-C (quit), `r` (refresh),
and `c` (toggle node-local) keys. Piped output and `--format json`
never take the TUI path, so scripts never see escape sequences.

**Tuning a running daemon.** `bouine config` reads and changes
hot-config knobs without a restart. Runtime changes are ephemeral —
lost at the next restart — so every `set` prints a warning and
`config diff` shows what is at risk:

```bash
bouine config get                          # every knob: value + source (file/default/runtime)
bouine config set cluster.ban_ttl 90m     # validated point mutation, applied live
bouine config set cluster.ban_ttl 90m --dry-run   # validate and report, change nothing
bouine config set pool:api.health.passive.consecutive_5xx 10   # per-pool scoped knob
bouine config diff                         # knobs a restart would lose
bouine config diff prod.yaml staging.yaml  # deploy preview: effective-config diff
```

On a strong-mode cluster an applied set is broadcast to every live
peer (the CLI reports the acknowledged count), so runtime overrides
stay identical across the fleet.

**Reloading the whole file (experimental).** With
`experimental.config_reload: true`, `bouine config reload` reads the
config file the daemon started with again, applies the changes that
can take effect while it runs, and reports what needs a restart. Edit
that file in place first; parse failures change nothing:

```bash
bouine config reload
# reloaded /etc/bouine/config.yaml
# applied   cluster.ban_ttl: 24h0m0s -> 45m0s
# NEEDS RESTART (restart required to activate):
#   listen.http: 127.0.0.1:9000 -> 127.0.0.1:9001
```

**Cache-key queries.** `bouine keys` answers cache questions without
storage enumeration: `find` computes the key for a URL exactly the
way the data plane does and reports the object's state on the
answering node, and `top`/`recent` replay the URL ring's sampled
non-HIT traffic — where misses concentrate:

```bash
bouine keys find http://example.com/pages/p?x=1    # key + tier/size/TTL/ban state on this pod
bouine keys find http://example.com/pages/p --peer # cluster: also ask the ring owner
bouine keys top --limit 20                          # most-requested prefixes, cluster-merged by default
bouine keys top --class miss                        # keep only prefixes with misses
bouine keys top --node                              # the answering pod's ring only
bouine keys recent                                  # latest-active prefixes
```

The listing is a request-traffic view, not a storage inventory: the
ring samples non-HIT requests (`url_ring_sample_rate`), keeps the
first three path segments per prefix, and holds at most 512
prefixes. URL→key is deterministic; key→URL is impossible (the hash
is irreversible), which is why there is no object listing. `find` is
node-local (`--peer` additionally asks the ring owner); `top`/`recent`
merge every peer's ring by default so a load-balanced admin Service
yields one cluster-wide listing — `--node` reads a single pod's ring.

**Targeting a pod in Kubernetes.** The admin port is deliberately never
exposed by a LoadBalancer (the admin Service is ClusterIP, and the image
is distroless so there is no shell to `kubectl exec` into). Use
port-forward against a named pod:

```bash
kubectl -n cache port-forward pod/bouine-0 9000:9000 &
export BOUINE_SERVER=127.0.0.1:9000
export BOUINE_TOKEN="$(kubectl -n cache get secret bouine-admin-token \
  -o jsonpath='{.data.token}' | base64 -d)"
bouine cluster peers
```

Caveats:

- Port-forward works because `listen.admin` binds `:9000` on all
  interfaces; RBAC on `pods/portforward` gates access.
- The ClusterIP admin Service picks a **random pod per connection** —
  fine for broadcast operations (`purge`, `ban`, `refresh` propagate
  cluster-wide) but wrong for node-local output. Target named pods via
  port-forward or the StatefulSet headless DNS
  (`bouine-0.bouine-headless.<namespace>.svc:9000`).
- Do not expose the admin port via Ingress/LoadBalancer: token-only
  auth is too thin for a public listener.

**Without port-forward (API-server proxy).** When the chart is installed
with `adminProxy.rbac.create: true`, operators listed in
`adminProxy.rbac.subjects` can reach the admin API through the Kubernetes
API server's `services/proxy` subresource — no tunnel to manage:

```yaml
# ~/.config/bouine/config.yaml
remotes:
  - name: prod
    server: kube://cache/bouine-admin:9000
    token-env: BOUINE_TOKEN_PROD
    labels: {tier: edge}
```

```bash
bouine ban path_regex=^/api -l tier=edge --dry-run   # then for real
```

The API-server hop is TLS and audited per user identity; the bouine bearer
token is still required end-to-end. When `networkPolicy.enabled: true`, set
`networkPolicy.adminApiServerCIDRs` to the API server's egress CIDRs
(`helm values` comment has the fallback for NATed managed clusters).
See ADR-0076/ADR-0077 and `docs/runbook/20-purge-ban.md`.

`--remote` and `-l/--selector k=v` choose the server for every command. For
the commands that work on one server (`status`, `config`, `keys`, `explain`,
`cluster peers`), the selector must match exactly one remote. When it matches
several, the command refuses and lists them.

### Verifying release signatures

All releases are cryptographically signed using [cosign](https://github.com/sigstore/cosign)
with keyless signing (Sigstore, via GitHub Actions OIDC). The private key
is never stored on any distribution server — signatures are generated in
CI using ephemeral credentials tied to the GitHub workflow.

**Verify a binary release:**

```bash
# Download the release assets
curl -L -O https://github.com/bouine-cache/bouine/releases/latest/download/SHA256SUMS
curl -L -O https://github.com/bouine-cache/bouine/releases/latest/download/SHA256SUMS.sig
curl -L -O https://github.com/bouine-cache/bouine/releases/latest/download/SHA256SUMS.pem

# Verify the checksums signature. Replace v0.7.6 with the tag of the
# release you are verifying.
cosign verify-blob \
  --certificate SHA256SUMS.pem \
  --signature SHA256SUMS.sig \
  --certificate-identity https://github.com/bouine-cache/bouine/.github/workflows/release.yml@refs/tags/v0.7.6 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  SHA256SUMS

# Verify the binary matches the checksums
sha256sum -c SHA256SUMS
```

**Verify the Docker image:**

```bash
cosign verify --certificate-identity-regexp "https://github.com/bouine-cache/bouine/.github/workflows/release.yml@refs/tags/" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  bouinecache/bouine:latest
```

The signing certificate's identity is tied to the `release.yml` workflow
in the `bouine-cache/bouine` repository, so only releases built by the
official CI pipeline can produce valid signatures.

---

## Kubernetes

```bash
helm repo add bouine https://charts.bouine.org
helm repo update

helm install bouine bouine/bouine \
  --namespace bouine --create-namespace \
  --set "config.upstream_pools[0].name=app" \
  --set "config.upstream_pools[0].targets[0]=app.default.svc:8080" \
  --set "config.routes[0].pool=app" \
  --set config.cluster.enabled=true
```

The chart deploys a 3-replica StatefulSet with gossip clustering,
a headless Service for peer discovery, and a PodDisruptionBudget.
See [`deploy/helm/bouine/values.yaml`](deploy/helm/bouine/values.yaml)
for all options.

---

## Documentation

📖 **Full documentation: [bouine.org](https://bouine.org)**
(getting started, configuration, operations, guides). The guides live
on the site; the documents below are the ones kept in this repository.

| Topic                            | Where                                                 |
|----------------------------------|--------------------------------------------------------|
| Getting started & install        | [bouine.org/docs/getting-started](https://bouine.org/docs/getting-started/) |
| Example configurations           | [`examples/`](examples/)                               |
| Architecture reference           | [`docs/architecture.md`](docs/architecture.md)        |
| Roadmap                          | [`ROADMAP.md`](ROADMAP.md)                            |
| Configuration reference          | [bouine.org/docs/configuration](https://bouine.org/docs/configuration/) |
| Migration from NGINX             | [bouine.org/docs/guides/nginx-migration](https://bouine.org/docs/guides/nginx-migration/) |
| Migration from Varnish           | [bouine.org/docs/guides/varnish-migration](https://bouine.org/docs/guides/varnish-migration/) |
| Contributing                     | [`CONTRIBUTING.md`](CONTRIBUTING.md)                  |
| Governance                       | [`GOVERNANCE.md`](GOVERNANCE.md)                      |
| Changelog                        | [`CHANGELOG.md`](CHANGELOG.md)                        |
| Security policy & disclosure     | [`SECURITY.md`](SECURITY.md)                          |
| Discussions & community          | [GitHub Discussions](https://github.com/bouine-cache/bouine/discussions) |

---

## License

[Apache License 2.0](LICENSE).

## Contributing

All contributors are bound by [`AGENTS.md`](AGENTS.md). Humans should
start at [`CONTRIBUTING.md`](CONTRIBUTING.md); AI agents start at
[`AGENTS.md`](AGENTS.md). Security issues go through
[`SECURITY.md`](SECURITY.md), never public issues.

## Community

- **[GitHub Discussions](https://github.com/bouine-cache/bouine/discussions)** —
  ask questions, share configs, and discuss design decisions.
- **[GitHub Issues](https://github.com/bouine-cache/bouine/issues)** —
  bug reports and feature requests (use the issue templates).
- **[Security advisories](https://github.com/bouine-cache/bouine/security/advisories/new)** —
  private vulnerability reporting.

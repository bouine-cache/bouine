# bouine — Makefile
#
# Source of truth for local build/test/lint flows. Every target listed in
# AGENTS.md §14.1 is implemented here. Targets are intentionally thin —
# they call the underlying tool, no scripting embedded.

GO            ?= go
GOFLAGS       ?=
BIN_DIR       ?= bin
BIN           := $(BIN_DIR)/bouine
PKGS          ?= ./...
PREFIX        ?= /usr/local
DESTDIR       ?=
VERSION       ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT        ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
# DATE: defaults to the current time.  For reproducible builds, set
# SOURCE_DATE_EPOCH (seconds since Unix epoch) and the Makefile will
# derive a stable timestamp from it, producing bit-for-bit identical
# binaries across runs.
ifdef SOURCE_DATE_EPOCH
DATE          ?= $(shell date -u -d "@$(SOURCE_DATE_EPOCH)" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -r $(SOURCE_DATE_EPOCH) +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || echo 1970-01-01T00:00:00Z)
else
DATE          ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
endif
# Strip flags — can be overridden to preserve debug symbols.
# Use `make build STRIPFLAGS=` or `STRIPFLAGS= make build` to keep
# DWARF debug info and the symbol table for debugging or hardening audits.
STRIPFLAGS    ?= -s -w
# Project-specific Go linker flags (injected via -ldflags).  We append
# to any caller-provided LDFLAGS rather than replacing them, so that
# distribution hardening flags or ASAN-related linker options are honored.
LDFLAGS       += $(STRIPFLAGS) \
                 -X github.com/bouine-cache/bouine/internal/buildinfo.Version=$(VERSION) \
                 -X github.com/bouine-cache/bouine/internal/buildinfo.Commit=$(COMMIT) \
                 -X github.com/bouine-cache/bouine/internal/buildinfo.Date=$(DATE)

.PHONY: help
help: ## Show this help.
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  %-18s %s\n", $$1, $$2}'

.PHONY: all
all: lint test build ## Lint, test, and build.

.PHONY: build
build: ## Build the bouine binary to ./bin/bouine.
	@mkdir -p $(BIN_DIR)
	$(GO) build $(GOFLAGS) -trimpath -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/bouine

.PHONY: install
install: build ## Install the bouine binary to PREFIX (default /usr/local). Honors DESTDIR.
	install -d $(DESTDIR)$(PREFIX)/bin
	install -m 0755 $(BIN) $(DESTDIR)$(PREFIX)/bin/bouine

.PHONY: uninstall
uninstall: ## Uninstall the bouine binary from PREFIX (default /usr/local). Honors DESTDIR.
	rm -f $(DESTDIR)$(PREFIX)/bin/bouine

.PHONY: test
test: ## Run unit tests with the race detector.
	$(GO) test -race -count=1 -timeout=60s -parallel=8 $(PKGS)

.PHONY: test-short
test-short: ## Run unit tests with -short (used by prek).
	$(GO) test -race -count=1 -timeout=30s -short -parallel=8 $(PKGS)

.PHONY: lint
lint: ## Run golangci-lint.
	golangci-lint run

.PHONY: lint-fix
lint-fix: ## Run golangci-lint --fix (safe: disables fieldalignment to prevent comment stripping).
	@tmp=$$(mktemp /tmp/golangci.XXXXXX.yaml); \
	sed '/- fieldalignment/d' .golangci.yaml > $$tmp; \
	golangci-lint run --fix --config=$$tmp; \
	status=$$?; rm -f $$tmp; exit $$status

.PHONY: vet
vet: ## Run go vet across all packages.
	$(GO) vet ./...

.PHONY: integration
integration: test-integration-cluster test-integration-tls-h2 ## Alias: run the cluster + TLS/H2 integration suite.

.PHONY: chaos
chaos: test-chaos ## Alias: run the chaos scenarios.


.PHONY: bench-gate
bench-gate: ## Run the gating benchmark suite and compare against the committed baseline.
	bash bench/run.sh gate

.PHONY: bench-all
bench-all: ## Run every benchmark in cache/storage/h1parser (slow — for deep analysis, not the gate).
	bash bench/run.sh all

.PHONY: pgo-capture
pgo-capture: ## Capture CPU profiles from the three PGO traffic legs (hit/miss/mixed).
	bash bench/pgo/run.sh capture

.PHONY: pgo-merge
pgo-merge: ## Merge captured leg profiles into ./default.pgo (run after pgo-capture).
	bash bench/pgo/run.sh merge

.PHONY: pgo-refresh
pgo-refresh: ## Capture + merge + sanity-check the committed default.pgo (used by CI).
	bash bench/pgo/run.sh refresh

.PHONY: pgo-verify
pgo-verify: ## Build with/without default.pgo and compare binary sizes (sanity, not a gate).
	bash bench/pgo/run.sh verify

.PHONY: conformance
conformance: build ## Run the http-tests/cache-tests conformance harness.
	bash test/cachetests/run.sh

.PHONY: conformance-cluster
conformance-cluster: build ## Run cache-tests conformance against a 3-node strong-mode cluster (min score across nodes).
	bash test/cachetests/run-cluster.sh

.PHONY: conformance-view
conformance-view: build ## Run conformance tests then open the comparison UI in a browser.
	bash test/cachetests/view.sh

.PHONY: test-integration-cluster
test-integration-cluster: test-integration-cluster-common test-integration-cluster-strong test-integration-cluster-eventual ## Run all cluster consistency mode tests sequentially.

.PHONY: test-integration-tls-h2
test-integration-tls-h2: ## Run TLS and HTTP/2 integration tests.
	@echo ">>> Integration: TLS + HTTP/2"
	go test -v -race -count=1 -timeout=5m -tags=integration \
	    -run 'TestTLS_|TestH2_|TestH2C_' ./test/integration/...

.PHONY: test-integration-cluster-common
test-integration-cluster-common: ## Run cluster-wide tests (formation, single-node failure).
	@echo ">>> Cluster integration: COMMON (formation + failure)"
	go test -v -race -count=1 -timeout=5m -tags=integration \
	    -run TestCluster ./test/integration/...

.PHONY: test-integration-cluster-strong
test-integration-cluster-strong: ## Run strong-mode cluster integration tests.
	@echo ">>> Cluster integration: STRONG mode"
	go test -v -race -count=1 -timeout=3m -tags=integration \
	    -run TestStrong ./test/integration/...

.PHONY: test-integration-cluster-eventual
test-integration-cluster-eventual: ## Run eventual-mode cluster integration tests.
	@echo ">>> Cluster integration: EVENTUAL mode"
	go test -v -race -count=1 -timeout=3m -tags=integration \
	    -run TestEventual ./test/integration/...

.PHONY: test-chaos
test-chaos: ## Run chaos test scenarios in-process (one test per process to avoid registry collisions).
	@echo ">>> Chaos test suite"
	@for test in PeerKill OriginFlap PartialPartition SlowOrigin RollingRestart OriginDown ConcurrentPurgeUnderLoad NodeRejoinAfterLongPartition; do \
		echo "  $$test"; \
		go test -v -race -count=1 -timeout=5m -tags=integration -run "TestChaos_$$test" ./test/chaos/... || exit 1; \
		sleep 3; \
	done
	@echo ">>> All chaos tests passed"

.PHONY: soak
soak: ## Run a 24-hour (default) soak against a live cluster. Override with DURATION_H=N RPS=N.
	@echo ">>> Soak test ($(DURATION_H)h @ $(RPS) rps)"
	@test/chaos/soak.sh

.PHONY: testcerts
testcerts: ## Generate ephemeral TLS certificates for integration tests.
	@mkdir -p test/integration/.tls
	@$(GO) run ./scripts/gen-testcerts -out test/integration/.tls
	@echo "test certs written to test/integration/.tls"

.PHONY: templ
templ: ## Regenerate dashboard _templ.go files from *.templ sources.
	go generate ./internal/dashboard/templates/

.PHONY: schema-sync
schema-sync: ## Sync embedded schema from the Helm chart.
	cp deploy/helm/bouine/values.schema.json cmd/bouine/cmd/embedded/values.schema.json

.PHONY: schema-check
schema-check: ## Verify embedded schema is in sync with the Helm chart.
	@diff -q deploy/helm/bouine/values.schema.json cmd/bouine/cmd/embedded/values.schema.json || \
		{ echo "ERROR: embedded schema out of sync. Run: make schema-sync"; exit 1; }

.PHONY: hooks
hooks: ## Install prek hooks (commit + commit-msg + pre-push).
	@command -v prek >/dev/null || { \
		echo "prek is required. Install with: brew install prek"; \
		exit 1; \
	}
	prek install
	prek install --hook-type commit-msg
	prek install --hook-type pre-push
	@echo "prek hooks installed."

.PHONY: bump-go-stamp
bump-go-stamp: ## Update GO_VERSION_STAMP in .pre-commit-config.yaml from go.mod.
## The stamp keys the CI prek cache (see .pre-commit-config.yaml header);
## run this after any Go toolchain bump so the cached hook environments
## (golangci-lint & friends) are rebuilt with the new toolchain instead
## of failing with a stale-binary error.
	@set -euo pipefail; \
	go_version=$$(sed -n 's/^go //p' go.mod | tr -d '[:space:]'); \
	sed -i '' "s|^# GO_VERSION_STAMP: .*|# GO_VERSION_STAMP: $$go_version|" .pre-commit-config.yaml; \
	echo "GO_VERSION_STAMP updated to $$go_version"

.PHONY: setup-dev
setup-dev: ## Install all development tools and hooks. Run this once after cloning.
	@echo ">>> Installing Go development tools..."
	@command -v golangci-lint >/dev/null || go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest
	@command -v govulncheck >/dev/null || go install golang.org/x/vuln/cmd/govulncheck@latest
	@command -v gitleaks >/dev/null || go install github.com/gitleaks/gitleaks@latest
	@command -v templ >/dev/null || go install github.com/a-h/templ/cmd/templ@latest
	@command -v kubeconform >/dev/null || go install github.com/yannh/kubeconform/cmd/kubeconform@latest
	@echo ">>> Downloading Go module dependencies..."
	go mod download
	@echo ">>> Installing prek hooks..."
	@$(MAKE) hooks
	@echo ">>> Verifying build..."
	@$(MAKE) build
	@echo ">>> Running short tests..."
	@$(MAKE) test-short
	@echo ""
	@echo "Setup complete! You can now:"
	@echo "  make build    - build the binary"
	@echo "  make test     - run all tests"
	@echo "  make lint     - run golangci-lint"
	@echo "  make lint-fix - run golangci-lint --fix (disables fieldalignment to protect comments)"
	@echo "  make ci       - run the full CI gate locally"

.PHONY: hooks-run
hooks-run: ## Run prek on all files (mirrors CI's first stage).
	prek run --all-files --show-diff-on-failure

.PHONY: govulncheck
govulncheck: ## Run govulncheck.
	@command -v govulncheck >/dev/null || $(GO) install golang.org/x/vuln/cmd/govulncheck@latest
	govulncheck $(PKGS)

.PHONY: ci
ci: lint test-short build hooks-run ## Run the CI gate locally (lint, test, build, hooks).

.PHONY: test-k8s-setup
test-k8s-setup: build ensure-buildx ## Build images and deploy bouine + test origin on Kubernetes.
	DOCKER_BUILDKIT=1 docker build -t bouine:dev .
	DOCKER_BUILDKIT=1 docker build -t bouine-test-origin:dev test/integration/origin/
	@# When running inside the load-test-k8s ARC pod, the pod mounts the
	@# node's containerd socket at /run/containerd/containerd.sock. Export
	@# freshly built images into the k3s containerd so pullPolicy=Never pods
	@# can start. No-op when the socket is absent (bare-metal/kind setups).
	@if [ -S /run/containerd/containerd.sock ]; then \
		echo "importing images into node containerd via mounted socket"; \
		docker save bouine:dev bouine-test-origin:dev \
			| ctr -a /run/containerd/containerd.sock -n k8s.io images import -; \
	else \
		echo "no containerd socket mounted; assuming images are node-local"; \
	fi
	-kubectl create namespace bouine-test 2>/dev/null
	-kubectl -n bouine-test delete pod origin --force 2>/dev/null
	-kubectl -n bouine-test delete svc origin 2>/dev/null
	kubectl -n bouine-test run origin --image=bouine-test-origin:dev --image-pull-policy=Never --port=8080
	kubectl -n bouine-test expose pod origin --port=8080
	kubectl -n bouine-test wait --for=condition=ready pod/origin --timeout=60s
	helm upgrade --install bouine deploy/helm/bouine \
		--namespace bouine-test \
		--set image.repository=bouine \
		--set image.tag=dev \
		--set image.pullPolicy=Never \
		--set replicaCount=3 \
		--set config.listen.https="" \
		--set config.listen.http3="" \
		--set config.storage.hot_max_bytes=256MiB \
		--set config.storage.warm_dir="" \
		--set warmVolume.enabled=false \
		--set topologySpreadConstraints="" \
		--set config.cluster.enabled=true \
		--set "config.upstream_pools[0].name=origin" \
		--set "config.upstream_pools[0].targets[0]=origin.bouine-test.svc:8080" \
		--set "config.routes[0].pool=origin"
	kubectl -n bouine-test rollout status statefulset/bouine --timeout=120s
	@echo ""
	@echo ">>> bouine deployed. Run tests with:"
	@echo ">>>   kubectl -n bouine-test port-forward svc/bouine 8080:80 &"
	@echo ">>>   curl -sI http://localhost:8080/hit"
	@echo ">>> See test/integration/TESTPLAN.md for all scenarios."

.PHONY: test-k8s-teardown
test-k8s-teardown: ## Remove bouine + test origin from Kubernetes.
	-helm uninstall bouine --namespace bouine-test
	-kubectl delete namespace bouine-test

.PHONY: clean
clean: ## Remove build artifacts.
	rm -rf $(BIN_DIR) coverage.* cover.html

.PHONY: admin-token
admin-token: ## Show the admin bearer token (usage: make admin-token CONFIG=config.yaml).
	@CONFIG=$${CONFIG:-config/default.yaml}; \
	if [ ! -f "$$CONFIG" ]; then \
		echo "Config not found: $$CONFIG  (override with CONFIG=path/to/config.yaml)"; \
		echo "If bouine is running without a config token, check its logs:"; \
		echo "  ./bin/bouine serve ... 2>&1 | grep 'admin token'"; \
		exit 1; \
	fi; \
	TOKEN=$$(grep -E '^\s*token:' "$$CONFIG" | head -1 | sed 's/.*token:[[:space:]]*//' | tr -d '"' | tr -d "'"); \
	if [ -z "$$TOKEN" ]; then \
		echo "No token set in $$CONFIG."; \
		echo "bouine auto-generates one at startup — check logs:"; \
		echo "  ./bin/bouine serve --config $$CONFIG 2>&1 | grep 'admin token'"; \
		echo "Or set it explicitly:"; \
		echo "  admin:"; \
		echo "    token: your-secret-token"; \
	else \
		echo "$$TOKEN"; \
	fi

# ---------------------------------------------------------------------------
# Load-test targets
# ---------------------------------------------------------------------------

LOADTEST_DIR := bench/loadtest
RESULTS_DIR  := $(LOADTEST_DIR)/results
CHARTS_DIR   := $(RESULTS_DIR)/charts
PYTHON       ?= python3
# Nightly single-node scenario list. 3.1's high-rate legs are the
# default casualty of the 120-min job budget: they duplicate 3.2's
# sustained 50k measurement at 8 extra minutes. Override on demand:
#   make loadtest-scenarios SCENARIOS="3.4_working_set_overflow 3.2_hit_only"
# 3.7 stays in the nightly: it is the only scenario validating payload
# bytes (data-integrity net), not just status codes and latency.
SCENARIOS    ?= 3.1_throughput_ramp 3.2_hit_only 3.3_miss_storm \
                3.5_vary_blowup 3.6_mixed_realistic 3.7_payload_integrity

# BUILDX_VERSION pins the docker buildx CLI plugin that loadtest-setup
# installs on demand. The load-test runner image ships docker without
# the plugin, and the legacy builder cannot expand the $BUILDPLATFORM /
# TARGETOS / TARGETARCH ARGs the main Dockerfile relies on — it fails
# with "failed to parse platform : '' is an invalid OS component".
BUILDX_VERSION := v0.30.0

# ensure-buildx installs the docker buildx CLI plugin to the invoking
# user's plugin directory (~/.docker/cli-plugins — no sudo needed) when
# `docker buildx` is unavailable. Idempotent: a no-op once installed.
.PHONY: ensure-buildx
ensure-buildx:
	@if docker buildx version >/dev/null 2>&1; then \
		echo "buildx plugin present"; \
	else \
		echo "installing docker buildx $(BUILDX_VERSION) to ~/.docker/cli-plugins"; \
		mkdir -p "$$HOME/.docker/cli-plugins"; \
		curl -fsSL "https://github.com/docker/buildx/releases/download/$(BUILDX_VERSION)/buildx-$(BUILDX_VERSION).linux-$$(uname -m | sed 's/aarch64/arm64/;s/x86_64/amd64/')" \
			-o "$$HOME/.docker/cli-plugins/docker-buildx"; \
		chmod +x "$$HOME/.docker/cli-plugins/docker-buildx"; \
		docker buildx version; \
	fi

.PHONY: loadtest-setup
loadtest-setup: build ensure-buildx ## Build all TUT images + origin for load testing.
	DOCKER_BUILDKIT=1 docker build -t bouine:loadtest .
	DOCKER_BUILDKIT=1 docker build -t bouine-test-origin:loadtest test/integration/origin/
	DOCKER_BUILDKIT=1 docker build -t bouine-load-gen:bash -f $(LOADTEST_DIR)/load-gen.Dockerfile $(LOADTEST_DIR)
	@echo "bouine:loadtest, bouine-test-origin:loadtest and bouine-load-gen:bash images built."
	@echo "Pull NGINX/Varnish/Envoy base images:"
	docker compose -f $(LOADTEST_DIR)/docker-compose.yaml pull nginx varnish envoy 2>/dev/null || true

.PHONY: loadtest-cluster
loadtest-cluster: ## Run cluster and stress scenarios (requires K8s).
	@mkdir -p $(RESULTS_DIR)
	@for scenario in 4.1_cluster_scaling 4.2_gossip_convergence 4.3_peer_fetch_pressure \
	                  4.4_hedging 4.5_rolling_update \
	                  5.1_connection_exhaustion 5.2_large_body 5.3_slow_origin \
	                  5.4_request_collapsing 5.5_purge_broadcast; do \
		echo "--- Running $$scenario ---"; \
		bash $(LOADTEST_DIR)/scenarios/$$scenario/run.sh; \
	done

.PHONY: loadtest-dashboard
loadtest-dashboard: ## Run dashboard-under-load scenarios.
	@mkdir -p $(RESULTS_DIR)
	@for scenario in 5.6a_dashboard_polling 5.6b_fanout_saturation \
	                  5.6c_dashboard_invalidation; do \
		echo "--- Running $$scenario ---"; \
		bash $(LOADTEST_DIR)/scenarios/$$scenario/run.sh; \
	done
	@echo "Note: the 6h ring test must be run manually:"
	@echo "  RING_TEST_DURATION=6h bash $(LOADTEST_DIR)/scenarios/5.6e_ring_memory_pressure/run.sh"

.PHONY: loadtest-clean
loadtest-clean: ## Remove load-test result files and charts.
	rm -rf $(RESULTS_DIR)
	@echo "Load test results cleaned."

.PHONY: loadtest-scenarios
loadtest-scenarios: ## Run the §3.1–§3.6 single-node scenarios against the compose stack.
	@mkdir -p $(RESULTS_DIR)
	docker compose --progress quiet -f $(LOADTEST_DIR)/docker-compose.yaml up -d bouine nginx varnish envoy origin
	@echo "Waiting for services to be healthy..."
	@sleep 5
	@# A scenario's k6 thresholds run against whichever TUT the loop is
	@# driving — including nginx/varnish/envoy, whose revalidation and
	@# timeout semantics legitimately differ (the 3.6 script itself notes
	@# varnish counts grace-served hits differently). One competitor
	@# crossing a threshold must not kill the suite: every scenario runs
	@# and all four TUTs' results land in $(RESULTS_DIR). Regression
	@# gating on bouine is the nightly workflow's own p99 check on these
	@# files — not the k6 exit code.
	@#
	@# 3.4_working_set_overflow is deliberately absent from the nightly
	@# default (SCENARIOS): 20 minutes of storage-eviction pressure that
	@# no report verdict reads and that nothing in this suite gates on.
	@# Run it on demand when touching storage/eviction:
	@#   make loadtest-scenarios SCENARIOS=3.4_working_set_overflow
	@for scenario in $(SCENARIOS); do \
		echo "--- Running $$scenario ---"; \
		docker compose --progress quiet -f $(LOADTEST_DIR)/docker-compose.yaml run --rm load-gen \
			bash /scenarios/$$scenario/run.sh || \
		echo "WARNING: $$scenario exited non-zero (details in its results log); continuing"; \
	done
	docker compose --progress quiet -f $(LOADTEST_DIR)/docker-compose.yaml down

.PHONY: loadtest-report
loadtest-report: ## Generate charts and REPORT.md from existing load-test results.
	@command -v $(PYTHON) >/dev/null || { echo "python3 is required"; exit 1; }
	@$(PYTHON) -c "import plotly, kaleido" 2>/dev/null || \
		$(PYTHON) -m pip install -q plotly kaleido
	mkdir -p $(CHARTS_DIR)
	cd $(LOADTEST_DIR) && $(PYTHON) analysis/plot.py \
		--results-dir results \
		--output-dir results/charts
	cd $(LOADTEST_DIR) && $(PYTHON) analysis/report.py \
		--results-dir results \
		--charts-dir results/charts \
		--output REPORT.md
	@echo "Report: $(LOADTEST_DIR)/REPORT.md"
	@echo "Charts: $(CHARTS_DIR)/"

.PHONY: loadtest
loadtest: loadtest-setup loadtest-scenarios loadtest-report ## Run single-node scenarios and generate report.

.PHONY: release
release: ## Create a GitHub release. Requires TAG=v0.X.Y and a git tag on main.
## Prerequisites (all must be done before running this target):
##   1. Bump version + appVersion in deploy/helm/bouine/Chart.yaml
##   2. Commit: git add deploy/helm/bouine/Chart.yaml && git commit -m "chore(helm): bump chart version"
##   3. Merge to main (PR or fast-forward — the release targets main)
##   4. Tag: git tag v0.X.Y && git push origin v0.X.Y
##   5. Run: make release TAG=v0.X.Y
	@test -n "$(TAG)" || { echo "usage: make release TAG=v0.1.0"; echo ""; echo "Prerequisites:"; echo "  1. Bump version + appVersion in deploy/helm/bouine/Chart.yaml"; echo "  2. Commit and merge to main"; echo "  3. Tag: git tag v0.X.Y && git push origin v0.X.Y"; echo "  4. Run: make release TAG=v0.X.Y"; exit 1; }
	@command -v gh >/dev/null || { echo "gh CLI is required: https://cli.github.com"; exit 1; }
	@chart_ver=$$(sed -n 's/^version: //p' deploy/helm/bouine/Chart.yaml); \
	published_ver=$$(git show origin/gh-pages:index.yaml 2>/dev/null \
		| grep -m1 '^[[:space:]]*version:' | sed 's/^[[:space:]]*version:[[:space:]]*//'); \
	if [ "$$chart_ver" = "$$published_ver" ]; then \
		echo "ERROR: Chart.yaml version $$chart_ver is already published on gh-pages."; \
		echo "Bump version and appVersion in deploy/helm/bouine/Chart.yaml before tagging."; \
		exit 1; \
	fi
	@if ! git rev-parse -q --verify "refs/tags/$(TAG)" >/dev/null 2>&1; then \
		echo "ERROR: Tag $(TAG) does not exist locally."; \
		echo "Create it first: git tag $(TAG) && git push origin $(TAG)"; \
		exit 1; \
	fi
	@if ! git merge-base --is-ancestor "$(TAG)^{commit}" origin/main 2>/dev/null; then \
		echo "ERROR: Tag $(TAG) is not on origin/main."; \
		echo "Merge the commit to main first, then retag if necessary."; \
		exit 1; \
	fi
	@printf "Release description (one line): "; \
	read -r DESC; \
	REPO=$$(gh repo view --json nameWithOwner -q .nameWithOwner); \
	PREV=$$(git describe --tags --abbrev=0 HEAD~ 2>/dev/null || echo ""); \
	if [ -n "$$PREV" ]; then \
		COMMITS=$$(git log --format='- %s ([%h](https://github.com/'"$$REPO"'/commit/%H))' $$PREV..HEAD --no-merges); \
	else \
		COMMITS=$$(git log --format='- %s ([%h](https://github.com/'"$$REPO"'/commit/%H))' --no-merges); \
	fi; \
	NOTES=$$(printf "%s\n\n### Changes\n\n%s" "$$DESC" "$$COMMITS"); \
	gh release create $(TAG) --target main \
		--title "$(TAG)" \
		--notes "$$NOTES"

.PHONY: prerelease
prerelease: ## Build and push a pre-release Docker image from a PR branch. Requires PR=<number>.
## Triggers the prerelease.yml workflow_dispatch from main (where the
## workflow file lives), passing the PR's head SHA as the ref to build.
## The image is tagged as pr-<number>-<short-sha>. The workflow is
## restricted to @bouine-cache/maintainers via the "maintainers" environment.
## Usage:
##   make prerelease PR=42
##   make prerelease PR=42 SKIP_TRIVY=true
	@test -n "$(PR)" || { echo "usage: make prerelease PR=42 [SKIP_TRIVY=true]"; exit 1; }
	@command -v gh >/dev/null || { echo "gh CLI is required: https://cli.github.com"; exit 1; }
	@set -euo pipefail; \
	BRANCH=$$(gh pr view $(PR) --json headRefName -q .headRefName 2>/dev/null) || { \
		echo "ERROR: Could not fetch PR #$(PR). Check the number and your gh auth."; exit 1; \
	}; \
	if [ -z "$$BRANCH" ]; then \
		echo "ERROR: PR #$(PR) head branch was deleted (already merged?). Use the branch name directly with:"; \
		echo "  gh workflow run prerelease.yml -f tag=pr-$(PR)-manual -f ref=<branch>"; \
		exit 1; \
	fi; \
	SHA=$$(gh pr view $(PR) --json headRefOid -q .headRefOid 2>/dev/null); \
	SHORT_SHA=$$(echo "$$SHA" | cut -c1-12); \
	TAG="pr-$(PR)-$$SHORT_SHA"; \
	echo ">>> PR #$(PR)  branch: $$BRANCH  sha: $$SHA"; \
	echo ">>> Docker tag: $$TAG"; \
	ARGS="-f tag=$$TAG -f ref=$$SHA"; \
	if [ "$(SKIP_TRIVY)" = "true" ]; then ARGS="$$ARGS -f skip_trivy=true"; fi; \
	gh workflow run prerelease.yml $$ARGS; \
	echo ">>> Workflow triggered. Watch:"; \
	echo "    gh run list --workflow prerelease.yml --limit 1 --json url --jq '.[0].url'"

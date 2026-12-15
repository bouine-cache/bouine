// Package admin is the L6 control plane: the admin API, health/readiness
// probes, metrics, and the dashboard SPA. The admin surface MUST stay on its
// own listener, never the data-plane port (docs/architecture.md §8); it runs on
// fasthttp with pprof isolated behind pprofwrapper (ADR-0034).
package admin

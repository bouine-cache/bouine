// Package observability wires Prometheus metrics, slog logging, and OTel tracing
// for every layer and feeds the dashboard's in-memory ring buffers. All data-plane
// request metrics live here, namespaced bouine_* under a bounded label-cardinality
// budget (AGENTS.md §9).
package observability

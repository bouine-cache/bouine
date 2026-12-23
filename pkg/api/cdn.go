package api

// CDNStatus is the state of the invalidation propagation towards one CDN provider, as
// returned by GET /v1/cdn/status.
//
// Stable.
type CDNStatus struct {
	LastError     *string `json:"last_error"`
	LastSuccessAt *string `json:"last_success_at"`
	Provider      string  `json:"provider"`
	// ScopeID identifies what the provider purges: a zone or a service. It is not a secret.
	ScopeID string `json:"scope_id,omitempty"`
	// CircuitState is "closed", "open" or "half_open"; empty without a circuit breaker.
	CircuitState string `json:"circuit_state,omitempty"`
	Enabled      bool   `json:"enabled"`
	Async        bool   `json:"async"`
	BatchEnabled bool   `json:"batch_enabled,omitempty"`
	// DLQDepth is the number of items waiting to be sent again.
	DLQDepth   int `json:"dlq_depth,omitempty"`
	TokenCount int `json:"token_count,omitempty"`
	// LastLagMs is how long the latest successful call to the provider took, in milliseconds.
	// With batching on, the time an item waited for its batch is not part of it.
	LastLagMs int64 `json:"last_lag_ms,omitempty"`
}

// CDNPropagateRequest is the body of POST /v1/cdn/propagate: items to purge through a kind
// of the provider's API, such as "urls" or "tags".
//
// Stable.
type CDNPropagateRequest struct {
	Kind  string   `json:"kind"`
	Items []string `json:"items"`
}

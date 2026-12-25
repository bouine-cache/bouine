Warn on strong-mode-only options set in eventual or single-node mode.
Options like `cluster.hop_limit`, `cluster.peer_fetch_concurrency`,
`cluster.peer_max_conns_per_host`, `cluster.peer_max_idle_conn_duration`,
`cluster.peer_tcp_fast_open`, `cluster.tls`, and
`experimental.near_cache.enabled` are silently inert outside strong
consistency mode — peer fetch never runs, HTTP invalidation fan-out
never fires, and the near-cache branch lives inside the peer-ask path.
These now surface as non-fatal config advisories (`Config.Warnings`)
logged at startup and on config reload, plus matching dashboard
insights, instead of being silently ignored. The previous one-off
`hop_limit` log warning in `initCluster` is removed in favour of the
unified validation path.

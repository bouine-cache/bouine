# ADR-0041: epoll reactor for batch hit-path serving

- **Status**: Superseded by [ADR-0082](0082-remove-h1-epoll-reactor.md)
- **Date**: 2026-08-30

A shared epoll reactor serving hit-path requests in batches to dodge
per-connection goroutine overhead. No measured win ever materialized
on the canonical benchmark, and the reactor cost complexity and
syscall accounting everywhere it touched. ADR-0082 removed it; the
blocking per-connection goroutine model won. Kept as the record of
why the reactor exists only in git history.

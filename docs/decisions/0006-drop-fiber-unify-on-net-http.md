# ADR-0006: Drop Fiber, unify admin on net/http

- **Status**: Superseded by [ADR-0034](0034-reverse-adr-0006-adopt-fasthttp.md)
- **Date**: 2026-05-19

Drop the Fiber framework and run the admin API on stdlib `net/http`,
trading Fiber's routing sugar for one fewer dependency and stdlib
observability. Reversed eight weeks later by ADR-0034, which adopted
fasthttp for both planes; the dependency-reduction motive carried
over. Full design detail retired with the stack it described.

# ADR-0004: One `*http.Server` per listener

- **Status**: Superseded (by [ADR-0006](0006-drop-fiber-unify-on-net-http.md), then [ADR-0034](0034-reverse-adr-0006-adopt-fasthttp.md))
- **Date**: 2026-05-19

One `*http.Server` per listener so the data plane and admin port fail
independently. The per-listener independence survives; the `net/http`
stack does not — Fiber was dropped by ADR-0006 and the whole tree
moved to fasthttp by ADR-0034. Kept as a stub: the decision it records
was about process topology, and that idea lives on in ADR-0034's
listener model.

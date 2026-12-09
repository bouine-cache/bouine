Streaming fills now run the same Vary drift detection the buffered
fill paths run. A declaration change on the origin that purged the
Vary resolver when the response arrived buffered previously left the
resolver live when the same response arrived streamed, so variant
keys kept being derived from the abandoned variation surface. Drift
on a streaming fill now purges the resolver and the tracked variant
set, and the fresh fill re-stores under the fresh declaration — the
same ADR-0058 contract the buffered gates enforce.

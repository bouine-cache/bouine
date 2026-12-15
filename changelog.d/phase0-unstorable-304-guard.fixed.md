The unstorable-fill memo no longer arms on a 304 response. A 304 is
only ever valid in reply to a conditional request, so its directives
describe the reply shape rather than the resource's storage policy;
previously a 304 carrying `no-store` suppressed fill flights for the
key for the whole memo window even though the verdict said nothing
about what a normal GET fill would store.

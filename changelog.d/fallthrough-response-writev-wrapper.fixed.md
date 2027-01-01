Every buffered miss/invalidating response was written as two Write syscalls
and two TCP segments (headers, then body) instead of the single writev the
fall-through path was designed for: the trackedConn connection wrapper
defeats net.Buffers.WriteTo's writev fast-path type assertion, the same
class as the hit-path and TLS-detection regressions fixed alongside it, but
on a code path that only existed in the merged series (the rebase could not
carry the hit-path unwrap onto it). Beyond the lost syscall saving, clients
that issue a single read per response could observe header-only responses,
which is what made the fast-path integration tests fail at a high rate on
Linux CI after the merge. The fall-through write now goes through the
unwrapped connection, restoring the single-writev framing.

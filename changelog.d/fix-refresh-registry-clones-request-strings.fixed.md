A background refresh (refresh-before-expiry) could read the request URL,
method or Host from memory the connection's read buffer had already been
reused for: the direct fast-path miss builds zero-copy strings over that
buffer, and the refresh registry kept them without copying, so the next
keep-alive request on the same connection raced the refresh fetch (found by
the race detector in the integration suite). The registry now clones every
string it retains, so a scheduled refresh always replays the triggering
request's own bytes.

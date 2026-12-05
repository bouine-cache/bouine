A node no longer crashes at startup when a peer's first membership
exchange lands in the instant between its gossip listener opening and
the node registering that listener. Siblings that boot together (a
StatefulSet start, the integration suite) hit it now and then, and the
process went down before it had served a request. The exchange is now
skipped and repeated by the next one.

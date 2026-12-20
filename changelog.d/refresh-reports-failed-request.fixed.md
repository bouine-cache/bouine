`bouine refresh` crashed when the daemon rejected the request or
could not answer it, for example with an unauthorized error. It now
reports that error, as `purge` and `ban` do.

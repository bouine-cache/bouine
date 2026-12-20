`bouine version` ignored `--format json` and always printed text. It
now prints one JSON document in that format. The CLI's own version is
under `cli`. When a remote is selected, each remote has an entry under
`daemons` with the daemon's version, the node that answered and the
version of every peer. A peer whose version differs from the daemon's
is marked `mismatch`.

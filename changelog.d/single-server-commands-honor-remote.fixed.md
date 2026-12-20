`status`, `config`, `keys`, `explain` and `cluster peers` ignored
`--remote` and `--selector`. They used `--server`, the environment
variables or the file's current remote instead, so a command could report
on, or change, a server other than the one it named. These commands now
use the remote named with `--remote`. With `--selector`, a command uses
the remote the selector matches and refuses when the selector matches
several, listing them. Giving `--server` together with `--remote` or
`--selector` on the same command is now an error.

`--server` now takes the same addresses for these commands as it does for
`purge`, `ban` and `refresh`: a `host:port`, an `http://` or `https://` URL,
or a `kube://` address. A daemon reached through a `kube://` remote now gets
the version check that those commands and `version` apply: a daemon that
predates the proxy support is refused with an error that says so.

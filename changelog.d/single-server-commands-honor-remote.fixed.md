`status`, `config`, `keys`, `explain` and `cluster peers` ignored
`--remote` and `--selector`. They used `--server`, the environment
variables or the file's current remote instead, so a command could report
on, or change, a server other than the one it named. These commands now
use the remote named with `--remote`. With `--selector`, a command uses
the remote the selector matches and refuses when the selector matches
several, listing them. Giving `--server` together with `--remote` or
`--selector` on the same command is now an error.

`bouine config set` and `bouine config reload` sent the admin token and
the change over plain HTTP to any server, including a server outside the
loopback interface, where `purge`, `ban` and `refresh` refuse to. Both now
refuse such a write unless the remote sets `allow-insecure: true`.
`config set --dry-run` is refused as well, because it sends the token. A
server named with `--server` or `BOUINE_SERVER` cannot set `allow-insecure`;
reach it over `https://` or as a `kube://` remote.

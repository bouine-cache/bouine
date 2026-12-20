`allow-insecure: true` in the remotes file had no effect: a write to a
remote outside the loopback interface over plain HTTP was always
refused. The setting is now honored, so a remote that opts in can be
written to over plain HTTP.

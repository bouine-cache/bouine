A named remote whose `token-env` variable is not set was used without a
token, so the daemon answered with an authorization error that said
nothing about the cause. The command now stops before it contacts any
remote and names the variable to set.

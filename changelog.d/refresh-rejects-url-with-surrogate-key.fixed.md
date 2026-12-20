`bouine refresh` accepted a URL and `--surrogate-key` together and
refreshed the key, although its help text says that exactly one of
the two must be given. It now refuses the combination with an error.

The answer of `POST /v1/config/reload` listed the old and the new value
of every cold field that changed, tokens and TLS keys included. It now
names the path alone and shows `<redacted>` in place of the values, as
the configuration view already did.

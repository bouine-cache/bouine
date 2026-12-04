# Request body limit (`listen.max_request_body`)

The request body cap and the body read deadline, and what to change when
uploads fail.

## What the cap does

`listen.max_request_body` caps the body of one request on the
data-plane listeners (default 100 MiB). A request body is read into
memory before the cache or the origin sees it, so the cap bounds what a
single request can make bouine allocate. An over-limit request is
answered with

```
HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n
```

and its connection is closed.

A request waiting for `100 Continue` is refused before it sends any
body. Any other over-limit request may still be sending when its
connection closes, and some clients then report a connection reset
instead of the 413.

Worst-case memory for request bodies is the number of concurrent
bodied requests multiplied by the cap.

## Body read deadline

`listen.read_timeout` (default 30s) also bounds the whole body read: a
body that has not fully arrived within that time is cut off and the
connection is closed without a response. A body of the default cap
needs a sustained 3.4 MiB/s or more to arrive in time.

## What to change

- **Uploads fail with 413**: raise `listen.max_request_body`. It accepts
  binary suffixes (`16MiB`); in Helm it is `config.listen.max_request_body`.
  Leaving it unset or setting it to 0 applies the 100 MiB default.
  There is no unlimited mode.
- **An upload stalls and the connection drops with no response**: the
  body took longer than `listen.read_timeout`. Raise it for the whole
  listener, keeping it below 5 minutes (the data-plane write safety
  net); validation rejects higher values.

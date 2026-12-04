# Request body limit (`listen.max_request_body`)

The request body cap and the body read deadline, and what to change when
uploads fail.

## What the cap does

`listen.max_request_body` caps the body of one request on the
data-plane listeners (default 4 MiB). A request body is read into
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

The default is fasthttp's own default and is low on purpose. A request
that declares a `Content-Length` within the cap has that much memory
allocated before any body byte arrives, and keeps it until the body is
read or the read deadline passes. The cap is therefore also what one
idle connection can pin: 1 000 connections that only declare a body
hold about 1 000 times the cap. Raise the cap only as far as the upload
endpoints need.

## Body read deadline

`listen.read_timeout` (default 30s) also bounds the whole body read: a
body that has not fully arrived within that time is cut off and the
connection is closed without a response. A body must arrive at a rate
of the cap divided by the deadline or faster: 0.14 MiB/s with both
defaults, and 3.4 MiB/s for a 100 MiB cap.

## What to change

- **Uploads fail with 413**: raise `listen.max_request_body`. It accepts
  binary suffixes (`16MiB`); in Helm it is `config.listen.max_request_body`.
  Leaving it unset or setting it to 0 applies the 4 MiB default.
  There is no unlimited mode.
- **An upload stalls and the connection drops with no response**: the
  body took longer than `listen.read_timeout`. Raise it for the whole
  listener, keeping it below 5 minutes (the data-plane write safety
  net); validation rejects higher values.

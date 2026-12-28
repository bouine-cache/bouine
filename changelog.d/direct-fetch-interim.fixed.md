The raw direct fetch now reads the final response past interim 1xx heads
(100/102/103…) instead of serving the interim as final: an interim served
as final stalls clients waiting for the real response and leaves the parked
connection one response out of frame, so the next fetch on that connection
served the previous request's response. A 101 upgrade handshake and interim
floods (more than 8) decline to the ordinary client, which owns those shapes.
A response body that stops short of its declared Content-Length is now a
fetch error (502 upstream error, the ordinary client's behavior) instead of
a short body framed as complete.

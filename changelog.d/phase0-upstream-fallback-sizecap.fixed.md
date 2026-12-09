Upstream-fallback fills (routes wired with an in-process upstream and
no FastClient) no longer crash on `max_object_size` routes: the
cacheability size gate read the pooled origin response, which is nil
on that path, and dereferenced it for any cacheable response. The
gate now enforces the cap against the buffered body instead, matching
how the buffered fill paths apply it.

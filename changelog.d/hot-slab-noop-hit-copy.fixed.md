With `storage.hot_mmap_slab` enabled, a cache hit allocates once instead
of six times and no longer rebuilds the response head. Eviction recycles
slab memory while a hit may still be reading it, so the hot store serves
every hit a copy of a slab-allocated body. That copy used to come in a new
object on each hit, and each of those objects computed the response head
for itself and dropped it. The store now hands the copy to the fast path
and to the full handler apart from the stored object, so the head is
composed once per object and second and then reused, as it is without the
slab. Bodies the slab cannot place (above its largest size class, or in a
full size class) stay on the Go heap and are now served as they are,
without a copy. On a platform without slab support (any non-Linux build,
such as a developer machine) the option has no effect and hits serve the
stored object as they do with the option off.

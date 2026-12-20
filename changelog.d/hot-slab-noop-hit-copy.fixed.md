Enabling `storage.hot_mmap_slab` on a platform without slab support (any
non-Linux build, such as a developer machine) no longer copies the response
body and the stored headers on every cache hit. The slab allocator allocates
nothing there and leaves bodies on the Go heap, so the hot store now leaves
it uninstalled and hits keep serving the stored object as it is, as they do
with the option off. Linux builds are unchanged.

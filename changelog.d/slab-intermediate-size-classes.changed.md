Slab allocator gains two intermediate size classes, 2 KiB and 128 KiB,
reducing slab memory overhead by 44.5% on the measured production
body-size distribution (CF-observed traffic: 70% of bodies are 1 KiB,
20% are 10 KiB, 9% are 100 KiB, 1% are 1 MiB). Previously a 1 KiB body
occupied a 4 KiB slot (4x waste) and a 100 KiB body occupied a 256 KiB
slot (2.56x waste); they now occupy 2 KiB and 128 KiB slots
respectively. The class lookup changed from O(1) bit manipulation to
binary search over 9 classes, with no measurable effect on Put or Get
latency. `bodyCopySizes` (the GetWithBody copy pools) was updated to
match. Existing slab behavior is unchanged for body sizes that do not
fall in the new classes.

# arena_btree

Contiguous byte-arena ordered key-value B+tree with LCP-accelerated leaf search, incremental memory accounting, arena compaction, and zero-copy bidirectional range iterators, implemented in pure safe Rust with `no_std` + `alloc` support and zero external dependencies.

- Stores all key and value bytes in a single contiguous `u32`-addressed `Vec<u8>` arena with 16-byte fixed leaf entries.
- Maintains a multi-level B+tree (fanout-64 internal nodes, 128-entry doubly-linked leaves) for `O(log N)` split and lookup complexity.
- Caches each leaf's longest common prefix length (`prefix_len`, capped at `u16::MAX`) using word-wide comparison to skip leading bytes during binary search.
- Supports tombstones (`None` values), in-place shorter-or-equal value overwrites, `O(1)` `memory_bytes()` and `dead_bytes()` queries, and `compact()` arena reclamation.

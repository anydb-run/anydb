[![crates.io](https://img.shields.io/crates/v/flat_ht.svg)](https://crates.io/crates/flat_ht) [![docs.rs](https://img.shields.io/docsrs/flat_ht)](https://docs.rs/flat_ht) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

[![English](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/en.svg)](https://atomgit.com/anydb/alg-struct/blob/main/flat_ht/i18n/en/README.md) [![简体中文](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/zh.svg)](https://atomgit.com/anydb/alg-struct/blob/main/flat_ht/i18n/zh/README.md)

# flat_ht

A vector-probing flat hash table library for database hash joins, hash aggregation, and deduplication operators, implemented in pure safe Rust and supporting `no_std`. Using [fearless_simd](https://crates.io/crates/fearless_simd) to match 16 control bytes in parallel at once, combined with 7-bit fingerprints and an 87.5% maximum load factor to improve cache-hit density.

- [Features](#features)
- [Usage Demo](#usage-demo)
- [API Description](#api-description)

## Features

- 16-slot vector control group: `match_byte` filters control bytes in parallel, eliminating the vast majority of invalid probes with a single cache-line read
- `FlatMultiMap`: built-in embedded row linked list, tracks load per distinct hash slot, duplicate-key skew does not trigger pointless expansion, and returns an explicit error when exceeding the 32-bit index limit
- `FlatGroupTable`: assigns contiguous dense group IDs for hash aggregation and deduplication; key data remains in external columnar or memory-pool buffers without copying
- Zero `unsafe` implementation, supporting `no_std` plus `alloc`

## Usage Demo

```rust
use flat_ht::{FlatGroupTable, FlatMultiMap};

fn main() {
  // Multi-value mapping for the build side of hash joins, supporting duplicate keys and null rows.
  let mut join_map = FlatMultiMap::new(4);
  join_map
    .push_many(&[Some(101), None, Some(202), Some(101)])
    .expect("push_many");
  let hits: Vec<u32> = join_map.probe(101).collect();
  assert_eq!(hits, vec![3, 0]);

  // Contiguous group-number table for hash aggregation and deduplication.
  let key_li = ["alpha", "beta", "alpha", "gamma"];
  let mut distinct = Vec::new();
  let mut group_tab = FlatGroupTable::new(4);
  for &k in &key_li {
    let h = k.bytes().fold(0u64, |acc, b| acc.wrapping_mul(131).wrapping_add(b as u64));
    let (gid, inserted) = group_tab
      .find_or_insert(h, |id| distinct[id as usize] == k)
      .expect("find_or_insert");
    if inserted {
      distinct.push(k);
    }
    println!("key={k} gid={gid} inserted={inserted}");
  }
  assert_eq!(distinct, vec!["alpha", "beta", "gamma"]);
}
```

## API Description

- `FlatMultiMap` and `ChainIter`: multi-value row linked-list hash table and chained iterator, providing `push_many`, `lookup`, `probe`, `probe_batch`, `clear`, and `release`
- `FlatGroupTable`: dense group-ID hash table, providing `find`, `find_or_insert`, and `clear`
- `match_byte`: 16-byte control-group vector matching function
- `Error`: index-limit-exceeded error enum


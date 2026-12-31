[![crates.io](https://img.shields.io/crates/v/loser_tree.svg)](https://crates.io/crates/loser_tree) [![docs.rs](https://img.shields.io/docsrs/loser_tree)](https://docs.rs/loser_tree) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

[![English](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/en.svg)](https://atomgit.com/anydb/alg-struct/blob/main/loser_tree/i18n/en/README.md) [![简体中文](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/zh.svg)](https://atomgit.com/anydb/alg-struct/blob/main/loser_tree/i18n/zh/README.md)

# loser_tree

A flat-array loser tree library for merge compression in storage engines and external sorting in databases, implemented in pure safe Rust with `no_std` support and zero external dependencies.

In contrast to a conventional binary heap requiring up to two log comparisons per dequeue, the loser tree compresses per-step comparisons to `ceil(log2(k))` and stably breaks ties by ascending stream index, naturally aligning with LSM level priority and SQL stable merge.

- [Features](#features)
- [Usage](#usage)
- [API](#api)

## Features

- Flat contiguous array layout: maintains a single power-of-two sized loser index array with excellent cache locality
- Stable tie-breaking semantics: in equal-key scenarios the input stream with the smaller index always emits first
- Zero extra-copy replacement: `replace_winner` completes dequeue and backfill in a single replay pass
- Zero `unsafe` and zero dependencies, supports `no_std` with `alloc`

## Usage

```rust
use loser_tree::LoserTree;

fn main() {
  let mut run_li = [
    vec![1u64, 4, 7, 10].into_iter(),
    vec![2u64, 4, 8, 12].into_iter(),
    vec![0u64, 3, 7, 9].into_iter(),
  ];
  let head_li = run_li.iter_mut().map(|r| r.next()).collect();
  let mut tree = LoserTree::with_ord(head_li);

  let mut merged = Vec::new();
  while let Some((stream_idx, _)) = tree.peek_winner() {
    let next = run_li[stream_idx].next();
    let (idx, val) = tree.replace_winner(next).expect("winner");
    merged.push((val, idx));
  }
  println!("merged={merged:?}");
}
```

## API

- `LoserTree::with_ord`: constructs a min-loser tree based on `Ord`
- `LoserTree::new`: constructs a loser tree with a custom comparison function
- `peek_winner`, `replace_winner`, `pop_winner`: inspect, replace, and pop the current winner
- `stream_len`, `is_empty`: query the number of input streams and exhaustion status


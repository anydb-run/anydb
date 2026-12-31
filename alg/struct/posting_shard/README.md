# posting_shard

Adaptive dual-mode posting-list shard codec combining `EliasFano` and `RoaringBitmap` with zero-expansion intersection and a bucketed 64-bit document identifier set (`ShardedDocSet`).

- [Features](#features)
- [Wire Format](#wire-format)
- [Usage](#usage)
- [API](#api)

## Features

- Adaptive compression per shard: for non-empty shards with `RoaringBitmap::serialized_size() > 32` and cardinality up to `max_ef_card.min(MAX_EF_EVAL_CARD)`, `encode_shard` compares the exact serialized byte size of `EliasFano` against `RoaringBitmap::serialized_size()` and selects `EliasFano` only when strictly smaller.
- Zero-expansion sparse intersection: `intersect_shard` intersects a candidate `RoaringBitmap` directly against a borrowed `EliasFanoRef` without decompressing into a second bitmap, switching between `next_geq` select-index skipping (`SEEK_RATIO = 8`), linear two-pointer merge, and direct membership probing.
- Strict decoding validation: validates version byte, codec tag, trailing bytes, strict ascending uniqueness (`val <= prev_val` rejected as `ShardErr::Corrupt`), and inclusive `max_offset` bounds (preventing silent `u64` to `u32` truncation).
- `ShardedDocSet<const CHUNK_BITS: u32 = 16>`: groups 64-bit document identifiers into `2^CHUNK_BITS` shards backed by `BTreeMap<u64, RoaringBitmap>`, supporting `CHUNK_BITS` in `1..=32`, sealed shard invariants (`update_chunk`, `update_chunks`), small-set-driven set algebra (`and_assign`, `or_assign`, `difference_assign`), and budget-bounded `universe`.
- Pure safe Rust (`#![forbid(unsafe_code)]`) with zero `anydb_*` dependencies.

## Wire Format

Every encoded shard starts with a 2-byte header followed by the codec payload:

- Byte 0: `SHARD_VERSION` (`1`)
- Byte 1: codec tag (`CODEC_ROARING = 0` or `CODEC_ELIAS_FANO = 3`)
- Byte `2..`: serialized `RoaringBitmap` bytes or `EliasFano` wire bytes

## Usage

```rust
use posting_shard::{
  CODEC_ELIAS_FANO, CODEC_ROARING, DEFAULT_MAX_EF_CARD, SHARD_VERSION, ShardErr, ShardedDocSet,
  decode_shard, encode_shard, intersect_shard,
};
use roaring::RoaringBitmap;

fn main() -> Result<(), ShardErr> {
  // Sparse shard: Elias-Fano wins on serialized size.
  let mut sparse = RoaringBitmap::new();
  for i in 0..128_u32 {
    sparse.insert(i * 400 + 7);
  }
  let sparse_raw = encode_shard(&sparse, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(sparse_raw[0], SHARD_VERSION);
  assert_eq!(sparse_raw[1], CODEC_ELIAS_FANO);

  // Dense shard (> 2048 entries): RoaringBitmap is always selected.
  let mut dense = RoaringBitmap::new();
  dense.insert_range(0..4_096);
  let dense_raw = encode_shard(&dense, DEFAULT_MAX_EF_CARD)?;
  assert_eq!(dense_raw[1], CODEC_ROARING);

  // Zero-expansion intersection against a sparse Elias-Fano shard.
  let max_offset = ShardedDocSet::<16>::MAX_OFFSET;
  let mut candidate = decode_shard(&dense_raw, max_offset)?;
  intersect_shard(&mut candidate, &sparse_raw, max_offset)?;
  println!("intersection card={}", candidate.len());

  // Bucketed 64-bit document id set algebra.
  let mut docs = ShardedDocSet::<16>::new();
  docs.insert(7);
  docs.insert(65_536 + 407);
  let mut other = ShardedDocSet::<16>::new();
  other.insert(65_536 + 407);
  other.insert(131_072);
  docs.and_assign(&other);
  println!("sharded intersection={:?}", docs.iter().collect::<Vec<_>>());
  Ok(())
}
```

## API

- `SHARD_VERSION`, `CODEC_ROARING`, `CODEC_ELIAS_FANO`, `DEFAULT_MAX_EF_CARD`, `MAX_EF_EVAL_CARD`, `DEFAULT_MAX_UNIVERSE_CHUNKS`: wire-format and safety limit constants
- `ShardErr`: error enum (`Corrupt`, `UnsupportedCodec`, `OffsetOutOfRange`, `ShardLimitExceeded`)
- `encode_shard`, `decode_shard`, `intersect_shard`: adaptive shard encoding, validated decoding, and zero-expansion intersection
- `ShardedDocSet`: sharded 64-bit document id container with `new`, `insert`, `remove`, `contains`, `len`, `chunk_cnt`, `is_empty`, `iter`, `and_assign`, `or_assign`, `difference_assign`, `universe`, `universe_with_limit`, `update_chunk`, `update_chunks`, `union_chunk`, `take_chunk`, `chunks`, `retain_chunks`

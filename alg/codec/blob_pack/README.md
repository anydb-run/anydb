[![crates.io](https://img.shields.io/crates/v/blob_pack.svg)](https://crates.io/crates/blob_pack) [![docs.rs](https://img.shields.io/docsrs/blob_pack)](https://docs.rs/blob_pack) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

[![English](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/en.svg)](https://atomgit.com/anydb/alg-codec/blob/main/blob_pack/i18n/en/README.md) [![简体中文](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/zh.svg)](https://atomgit.com/anydb/alg-codec/blob/main/blob_pack/i18n/zh/README.md)

# blob_pack

An immutable pack volume library for massive small-file object storage and key-value logging, implemented in purely safe Rust with `no_std` support. It combines [ptr_mph](https://crates.io/crates/ptr_mph) and [eliasfano](https://crates.io/crates/eliasfano) to build a compact postscript index, ensuring single-range-read integrity and zero false positives through dual CRC32C checks.

Merges tens of thousands of small files into read-only pack volumes at aligned boundaries, eliminating the overhead of massive inode counts in the underlying file system, and provides a purely stateless space-amplification-aware pack selection planner for recycling.

- [Features](#features)
- [Usage Examples](#usage-examples)
- [Interface Overview](#interface-overview)

## Features

- Aligned append writes: `PackBuilder` supports power-of-two alignment from 64 bytes to 64 KiB, sequentially encapsulating the record number, length, and CRC32C checksum header for each entry.
- Compact postscript index: Reuses the minimal perfect hash from [ptr_mph](https://crates.io/crates/ptr_mph) and the monotonic offset encoding from [eliasfano](https://crates.io/crates/eliasfano), paired with a 48-byte `PackTrailer` carrying dual slicing-by-8 CRC32C checks.
- Zero false positives for single-range reads: `PackIndexRef::locate` and the vectorized batch interface `locate_batch` return candidate range-read intervals in constant time. `decode_needle_record` strictly validates the record number, length, and CRC32C, so nonexistent keys never yield false positives.
- Zero-copy full-volume view: `PackView` provides reading by record number and a sequential validation iterator.
- Deterministic recycling planning: `CompactionPicker` selects packs within the I/O budget in ascending order of survival rate, descending order of reclaimable bytes, and ascending order of pack number.
- Zero `unsafe` code, with `no_std` plus `alloc` support.

## Usage Examples

```rust
use blob_pack::{
  CompactionPicker, CompactionPolicy, PackBuilder, PackIndexRef, PackStat, PackTrailer, PackView,
  TRAILER_LEN, decode_needle_record,
};

fn main() {
  // Pack small objects with 64-byte alignment.
  let mut builder = PackBuilder::new(7, 6).expect("create pack builder");
  builder.push(1001, b"hello small object").expect("push 1001");
  builder.push(1002, b"second blob payload").expect("push 1002");
  let raw = builder.finish().expect("seal pack");

  // Query a full zero-copy in-memory pack view.
  let view = PackView::from_bytes(&raw).expect("open pack view");
  assert_eq!(view.get(1001).expect("read 1001"), Some(&b"hello small object"[..]));
  assert_eq!(view.get(9999).expect("absent id"), None);

  // Simulate a single remote range read based on the postscript block and index.
  let trailer_start = raw.len() - TRAILER_LEN;
  let trailer = PackTrailer::decode(&raw[trailer_start..]).expect("decode trailer");
  let idx_start = trailer.index_offset as usize;
  let idx_end = idx_start + trailer.index_len as usize;
  let index = PackIndexRef::from_parts(trailer, &raw[idx_start..idx_end]).expect("open index");
  let span = index.locate(1002).expect("locate span");
  let slice = &raw[span.offset as usize..(span.offset as usize + span.record_len as usize)];
  let body = decode_needle_record(slice, 1002, span.raw_len).expect("verify needle");
  assert_eq!(body, b"second blob payload");

  // Deterministically select pack volumes for recycling and compaction.
  let stat_li = [
    PackStat {
      pack_id: 1,
      total_bytes: 1000,
      live_bytes: 900,
    },
    PackStat {
      pack_id: 2,
      total_bytes: 1000,
      live_bytes: 200,
    },
    PackStat {
      pack_id: 3,
      total_bytes: 1000,
      live_bytes: 400,
    },
  ];
  let pick_li = CompactionPicker::pick(
    &stat_li,
    CompactionPolicy {
      min_live_ratio_bps: 5_000,
      min_reclaim_bytes: 500,
      max_batch_bytes: 2_000,
    },
  );
  assert_eq!(pick_li, vec![2, 3]);
  println!("pack_bytes={} entries={} pick_li={pick_li:?}", raw.len(), view.index().len());
}
```

## Interface Overview

- `PackBuilder`: Appends small objects and produces an immutable byte sequence containing the body, postscript index, and postscript block.
- `PackTrailer`: Fixed-size 48-byte postscript block for encoding and decoding, validating the magic number, version, reserved bits, alignment, and CRC32C.
- `PackIndexRef`: A zero-copy view that only borrows the postscript block and postscript index, providing `locate` and `span_at_phys`.
- `PackView` and `PackIter`: A zero-copy view of the complete pack volume and a sequential validation iterator.
- `decode_needle_record`: Validates the record number, length, and CRC32C returned by a single remote range read.
- `CompactionPicker`, `CompactionPolicy`, and `PackStat`: Stateless pack selection planner for recycling.
- `Error`: An enumeration for construction, parsing, and validation errors, implementing `Display` and `core::error::Error`.


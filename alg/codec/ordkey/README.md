[![crates.io](https://img.shields.io/crates/v/ordkey.svg)](https://crates.io/crates/ordkey) [![docs.rs](https://img.shields.io/docsrs/ordkey)](https://docs.rs/ordkey) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

[![English](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/en.svg)](https://atomgit.com/anydb/alg-codec/blob/main/ordkey/i18n/en/README.md) [![简体中文](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/zh.svg)](https://atomgit.com/anydb/alg-codec/blob/main/ordkey/i18n/zh/README.md)

# ordkey

An order-preserving bijective tuple key encoding library for storage engines, indexing layers, and object metadata, supporting `no_std` and pure safe Rust, accelerated by [fearless_simd](https://crates.io/crates/fearless_simd) for zero-byte scanning and bitwise inversion.

Satisfies injectivity, prefix-freeness, and strict order-preserving isomorphism; any tuple concatenation can be uniquely and reversibly decoded, with no heuristic delimiters or truncation guessing.

- [Features](#features)
- [Usage Demo](#usage-demo)
- [API Description](#api-description)

## Features

- Fixed-width numeric total-order mapping: covers unsigned integers, sign-bit-flipped signed integers, IEEE-754 total-order floats, and booleans, while supporting strict descending variants via bitwise inversion
- Variable-length byte zero-escaping encoding: ascending order escapes `0x00` as `0x00 0xFF` and terminates with `0x00 0x00`; regular zero-byte-free input adds only 2 bytes of overhead, and descending order is its exact bitwise complement
- Exact prefix upper bound: `prefix_end` and `bytes_prefix_bounds` compute the smallest exclusive upper bound; all-`0xFF` input explicitly returns `None`, avoiding silent wraparound
- Strict canonical decoding: `KeyCursor` and byte decoders reject truncation, invalid escapes, invalid booleans, and trailing garbage bytes
- Zero `unsafe` implementation, runnable in `no_std` plus `alloc` environments

## Usage Demo

```rust
use ordkey::{KeyCursor, KeyEncoder, bytes_prefix_bounds};

fn main() {
  // Encode a composite object version tuple: (domain tag, bucket ID, object key, descending timestamp).
  let domain: u8 = 0x11;
  let bucket_id: u64 = 42;
  let object_key = b"photos/2026/a\x00b.jpg";
  let hlc_ts: u64 = 1_765_000_000_000;

  let encoded = KeyEncoder::new()
    .u8(domain)
    .u64(bucket_id)
    .bytes(object_key)
    .u64_desc(hlc_ts)
    .finish();

  let mut cur = KeyCursor::new(&encoded);
  assert_eq!(cur.u8().expect("domain"), domain);
  assert_eq!(cur.u64().expect("bucket_id"), bucket_id);
  assert_eq!(cur.bytes().expect("object_key"), object_key);
  assert_eq!(cur.u64_desc().expect("hlc_ts"), hlc_ts);
  cur.finish().expect("no trailing bytes");

  // Compute the exact half-open prefix interval to support delimiter-collapsing skip scans.
  let head = KeyEncoder::new().u8(domain).u64(bucket_id).finish();
  let (lo, hi) = bytes_prefix_bounds(&head, b"photos/2026/").expect("finite bounds");
  assert!(lo <= encoded && encoded < hi);

  println!(
    "encoded_len={} bounds=[{}, {})",
    encoded.len(),
    lo.len(),
    hi.len()
  );
}
```

## API Description

- `KeyEncoder`: chained tuple encoder supporting ascending and descending variants of primitive types, terminated byte strings, and unterminated prefix writes
- `KeySink`: encoder output abstraction, with `Vec<u8>` as the default implementation
- `KeyCursor`: zero-copy sequential decoder; `finish` strictly verifies that no trailing bytes remain
- `encode_bytes`, `encode_bytes_prefix`, `encode_bytes_desc`, `encode_bytes_desc_prefix`, `decode_bytes`, `decode_bytes_desc`: standalone byte-field encoding/decoding functions
- `prefix_end`, `prefix_end_into`, `prefix_end_in_place`, `next_key`, `bytes_prefix_bounds`: exact half-open prefix upper bound, in-place increment, immediate successor, and range computation functions
- `encode_*_arr`, `encode_*_desc_arr`, `decode_*_arr`, `decode_*_desc_arr`: zero-allocation encode/decode functions for fixed-length stack arrays
- `first_byte`, `first_zero`, `last_non_byte`, `invert_copy`: vectorized byte scanning and bitwise complement helper functions
- `Error`: encoding and decoding error enum implementing `Display` and `core::error::Error`


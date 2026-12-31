[![crates.io](https://img.shields.io/crates/v/jsonb_doc.svg)](https://crates.io/crates/jsonb_doc) [![docs.rs](https://img.shields.io/docsrs/jsonb_doc)](https://docs.rs/jsonb_doc) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# jsonb_doc

Zero-copy indexed binary JSONB container library implemented in pure safe Rust (`#![forbid(unsafe_code)]`). Each document lives in a single contiguous byte buffer prefixed by `JSONB_BIN_MAGIC` (`0x01`), supporting `O(log K)` binary-search key lookup, `O(1)` array indexing, bounded-depth validation, `@>` containment, total structural ordering, canonical text rendering, and path mutation.

- [Features](#features)
- [Usage Demo](#usage-demo)
- [API Description](#api-description)

## Features

- Single contiguous buffer layout with `u32_le` container headers and 29-bit cumulative `JEntry` offsets
- Object keys stored in canonical `(length, bytes)` order for allocation-free `O(log K)` lookup, keeping the last value on duplicate keys
- Bounded nesting guard (`MAX_JSON_DEPTH = 64`) and explicit `COUNT_MASK` / `OFF_MASK` overflow errors across parsing, encoding, validation, builders, and rendering
- Exact arbitrary-precision decimal comparison (`cmp_decimal_text`) and canonical equality keys (`write_canonical_key`) without external decimal crates
- Indexed `O(N + M)` large-array `@>` containment using `hashbrown::HashTable` and `ihash::IHasher`
- Path mutation primitives (`jsonb_set`, `jsonb_insert`, `jsonb_strip_nulls`) and callback container builders (`build_array_with`, `build_object_with`)

## Usage Demo

```rust
use jsonb_doc::{
  JsonbDoc, JsonbError, JsonbKind, JsonbTag, build_object_with, jsonb_set,
};

fn main() -> Result<(), JsonbError> {
  let doc = JsonbDoc::from_json_str(
    r#"{"z": 2, "a": 1, "a": 10, "arr": [true, null, "hi", {"nested": 42}]}"#,
  )?;
  let view = doc.as_ref();
  assert_eq!(view.kind(), JsonbKind::Object);
  assert_eq!(
    view.navigate_path(&["arr", "3", "nested"]).and_then(|v| v.as_i64()),
    Some(42)
  );

  let needle = JsonbDoc::from_json_str(r#"{"a": 10.0, "arr": [{"nested": 42}]}"#)?;
  assert!(view.contains(needle.as_ref()));

  let patch = JsonbDoc::from_json_str(r#""ok""#)?;
  let updated = jsonb_set(view, &["status"], patch.as_ref(), true)?;
  assert_eq!(
    updated.as_ref().get_key("status").and_then(|v| v.as_str()),
    Some("ok")
  );

  let built = build_object_with(
    [("id", 7_i64), ("score", 99_i64)],
    |val, out, _depth| {
      out.extend_from_slice(&val.to_le_bytes());
      Ok::<_, JsonbError>(JsonbTag::Int64)
    },
  )?;
  println!("built={}", built.to_json_string());
  Ok(())
}
```

## API Description

- `JsonbDoc`: owning binary JSONB document (`from_json_bytes`, `from_json_str`, `from_raw_bytes`, `from_vec`, `from_value`, `as_ref`, `to_json_string`, `try_to_json_string`)
- `JsonbRef`, `JsonbContainer`, `JsonbValRef`: zero-copy readers providing `kind`, `get_key`, `get_index`, `object_pair`, `navigate`, `navigate_path`, `exists_key`, `contains`, `Ord`/`Eq`, `write_json`, and `write_canonical_key`
- `build_array_with`, `build_object_with`, `build_scalar_with`, `write_array_with`, `write_object_with`, `write_embedded_jsonb`, `encode_jentry`: callback container builders and entry packing enforcing `COUNT_MASK`, `OFF_MASK`, and `MAX_JSON_DEPTH`
- `jsonb_set`, `jsonb_insert`, `jsonb_strip_nulls`: structural document mutation helpers
- `cmp_decimal_text`, `write_canonical_decimal_text`, `write_escaped_json_str`, `render_raw_to_string`: decimal comparison, escaping, and checked rendering helpers
- `JsonbError`, `JsonbKind`, `JsonbTag`, `MAX_JSON_DEPTH`: error, classification, and depth constants

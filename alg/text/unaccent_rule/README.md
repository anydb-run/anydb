[![crates.io](https://img.shields.io/crates/v/unaccent_rule.svg)](https://crates.io/crates/unaccent_rule) [![docs.rs](https://img.shields.io/docsrs/unaccent_rule)](https://docs.rs/unaccent_rule) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# unaccent_rule

Zero-dependency static Unicode accent-stripping lookup table and `Cow` string normalizer derived from PostgreSQL 19 `unaccent.rules`.

- [Features](#features)
- [Usage](#usage)
- [API](#api)
- [Cargo Features](#cargo-features)

## Features

- Contains the complete 2,662-entry PostgreSQL 19 `unaccent.rules` mapping across four sorted static slices
- Deletes combining marks (U+0300..U+0362, U+20DD..U+20E4) and leaves Hangul, kana, Cyrillic (except `Ё`/`ё`), and Indic text untouched instead of decomposing via runtime NFD
- Allocation-free logarithmic lookup (`lookup`) and lazy-copying `strip_accent` that borrows unchanged ASCII or unmapped Unicode strings
- Pure safe Rust (`#![no_std]` + `#![forbid(unsafe_code)]`) with zero external dependencies

## Usage

```rust
use std::borrow::Cow;

use unaccent_rule::{lookup, strip_accent};

fn main() {
  // Direct single-character lookup.
  assert_eq!(lookup('É'), Some("E"));
  assert_eq!(lookup('ß'), Some("ss"));
  assert_eq!(lookup('a'), None);

  // ASCII input is borrowed without allocation.
  let ascii = strip_accent("hello world");
  assert!(matches!(ascii, Cow::Borrowed("hello world")));

  // Accented Latin characters are normalized while Hangul and kana stay intact.
  let text = strip_accent("Éléphant 1½ ℃ 한글 がっこう");
  assert_eq!(text, "Elephant 1 1/2 °C 한글 がっこう");
  println!("{text}");
}
```

## API

- `lookup(ch: char) -> Option<&'static str>`: binary-searches the four sorted static slices for `ch`, returning `None` for ASCII and unmapped characters
- `strip_accent(input: &str) -> Cow<'_, str>`: returns `Cow::Borrowed(input)` when `input` is ASCII or contains no mapped characters, allocating only on the first replacement (requires the `alloc` feature)

## Cargo Features

- `std` (default): enables `alloc`
- `alloc` (default): enables `strip_accent` using `alloc::borrow::Cow` and `alloc::string::String`
- Disable default features for pure `no_std` environments that only need `lookup`

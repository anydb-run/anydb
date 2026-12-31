[![crates.io](https://img.shields.io/crates/v/phonetic_code.svg)](https://crates.io/crates/phonetic_code) [![docs.rs](https://img.shields.io/docsrs/phonetic_code)](https://docs.rs/phonetic_code) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# phonetic_code

A `no_std`, zero-dependency library implementing classical phonetic encoding algorithms aligned with PostgreSQL `contrib/fuzzystrmatch`: Soundex, single Metaphone, Double Metaphone, and Daitch-Mokotoff Soundex.

- [Features](#features)
- [Usage Demo](#usage-demo)
- [API Reference](#api-reference)

## Features

- Zero external dependencies and zero `unsafe` code (`#![no_std]` with `alloc`)
- `soundex` returns four ASCII bytes, or four NUL bytes when the input contains no ASCII letters, matching PostgreSQL semantics
- `soundex_difference` counts matching positions (`0..=4`) between two Soundex codes
- `metaphone` enforces PostgreSQL's 255-byte limit on both input and output length via `PhoneticErr`
- `double_metaphone` normalizes UTF-8 `Ç`/`ç` and `Ñ`/`ñ` without colliding with non-Latin UTF-8 leading bytes, returning the primary four-byte code and an optional distinct alternate code
- `daitch_mokotoff` emits all six-digit codes in the exact PostgreSQL tree traversal order using first-byte indexed rule slices

## Usage Demo

```rust
use phonetic_code::{
  PhoneticErr, daitch_mokotoff, double_metaphone, metaphone, soundex, soundex_difference,
};

fn main() {
  assert_eq!(&soundex("Robert"), b"R163");
  assert_eq!(&soundex("Ashcraft"), b"A226");
  assert_eq!(soundex("123!"), [0, 0, 0, 0]);
  assert_eq!(soundex_difference("Anne", "Ann"), 4);
  assert_eq!(soundex_difference("Anne", "Andrew"), 2);

  assert_eq!(metaphone("GUMBO", 4), Ok(String::from("KM")));
  assert_eq!(metaphone("WHALE", 4), Ok(String::from("HL")));
  assert_eq!(metaphone("WHALE", 0), Err(PhoneticErr::ZeroOutputLen));

  assert_eq!(double_metaphone("gumbo"), (String::from("KMP"), None));
  assert_eq!(
    double_metaphone("Smith"),
    (String::from("SM0"), Some(String::from("XMT")))
  );
  assert_eq!(double_metaphone("Niño"), (String::from("NN"), None));
  assert_eq!(double_metaphone("привет"), (String::new(), None));

  assert_eq!(
    daitch_mokotoff("Halberstadt"),
    vec![*b"587943", *b"587433"]
  );
  assert!(daitch_mokotoff("!!!").is_empty());
}
```

## API Reference

- `soundex(input: &str) -> [u8; 4]`: computes the four-byte Soundex code (`[0; 4]` when no ASCII letters exist)
- `soundex_difference(left: &str, right: &str) -> u8`: counts matching positions (`0..=4`) between two Soundex codes
- `metaphone(input: &str, max_output_len: usize) -> Result<String, PhoneticErr>`: computes single Metaphone with 255-byte input and output limits
- `double_metaphone(input: &str) -> (String, Option<String>)`: computes the primary four-byte Double Metaphone code and optional distinct alternate code
- `daitch_mokotoff(input: &str) -> Vec<[u8; 6]>`: computes every six-digit Daitch-Mokotoff code in PostgreSQL order
- `PhoneticErr`: error enum covering `InputTooLong`, `OutputTooLong`, and `ZeroOutputLen`, implementing `Display` and `core::error::Error`

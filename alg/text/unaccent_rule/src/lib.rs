//! Static Unicode accent-stripping lookup table and string normalizer.
//!
//! Every mapping is derived from PostgreSQL 19 `unaccent.rules`, so Hangul,
//! kana, Cyrillic, and Indic text remain untouched instead of being
//! decomposed by runtime NFD.

#![no_std]
#![forbid(unsafe_code)]

#[cfg(feature = "alloc")]
extern crate alloc;

#[cfg(feature = "alloc")]
use alloc::{borrow::Cow, string::String};

mod table;

pub use table::lookup;

/// Replaces accented characters, borrowing `input` when nothing changes.
#[cfg(feature = "alloc")]
#[inline]
pub fn strip_accent(input: &str) -> Cow<'_, str> {
  if input.is_ascii() {
    return Cow::Borrowed(input);
  }
  let mut out: Option<String> = None;
  for (idx, ch) in input.char_indices() {
    match lookup(ch) {
      Some(replacement) => {
        let buffer = out.get_or_insert_with(|| {
          let mut buffer = String::with_capacity(input.len());
          buffer.push_str(&input[..idx]);
          buffer
        });
        buffer.push_str(replacement);
      }
      None => {
        if let Some(buffer) = out.as_mut() {
          buffer.push(ch);
        }
      }
    }
  }
  out.map_or(Cow::Borrowed(input), Cow::Owned)
}

//! Scratch types shared by the Double Metaphone encoder.

use alloc::{string::String, vec::Vec};
use core::str::from_utf8;

/// Output buffer length (the algorithm truncates both codes to four bytes).
pub(crate) const CODE_LEN: usize = 4;

/// Sentinel byte representing `Ç`/`ç` after UTF-8 normalization.
pub(crate) const CHAR_C_CEDILLA: u8 = 0xc7;
/// Sentinel byte representing `Ñ`/`ñ` after UTF-8 normalization.
pub(crate) const CHAR_N_TILDE: u8 = 0xd1;
/// Neutral byte for non-ASCII characters outside Latin-1 cedilla/tilde rules.
const NON_ASCII_NEUTRAL: u8 = 0x01;

/// Normalized uppercase input padded with five trailing spaces for look-ahead.
pub(crate) struct MetaString {
  byte_li: Vec<u8>,
  len: usize,
}

impl MetaString {
  /// Normalizes UTF-8 input into single-byte Latin-1/ASCII tokens so UTF-8
  /// leading bytes (`0xC7`, `0xD1`) cannot collide with `Ç` or `Ñ` rules.
  pub(crate) fn new(input: &str) -> Self {
    let mut byte_li = Vec::with_capacity(input.len() + 5);
    for ch in input.chars() {
      let mapped = if ch.is_ascii() {
        (ch as u8).to_ascii_uppercase()
      } else {
        match ch {
          'Ç' | 'ç' => CHAR_C_CEDILLA,
          'Ñ' | 'ñ' => CHAR_N_TILDE,
          _ => NON_ASCII_NEUTRAL,
        }
      };
      byte_li.push(mapped);
    }
    let len = byte_li.len();
    byte_li.extend_from_slice(b"     ");
    Self { byte_li, len }
  }

  pub(crate) fn len(&self) -> usize {
    self.len
  }

  pub(crate) fn get(&self, pos: i64) -> u8 {
    if pos < 0 || pos as usize >= self.len {
      return 0;
    }
    self.byte_li[pos as usize]
  }

  pub(crate) fn is_vowel(&self, pos: i64) -> bool {
    matches!(self.get(pos), b'A' | b'E' | b'I' | b'O' | b'U' | b'Y')
  }

  pub(crate) fn slavo_germanic(&self) -> bool {
    let raw = &self.byte_li[..self.len];
    raw.contains(&b'W')
      || raw.contains(&b'K')
      || raw.windows(2).any(|window| window == b"CZ")
      || raw.windows(4).any(|window| window == b"WITZ")
  }

  pub(crate) fn string_at(&self, start: i64, length: usize, list: &[&[u8]]) -> bool {
    if start < 0 || start as usize >= self.len {
      return false;
    }
    let begin = start as usize;
    let Some(end) = begin.checked_add(length) else {
      return false;
    };
    if end > self.byte_li.len() {
      return false;
    }
    list
      .iter()
      .any(|test| test.len() == length && &self.byte_li[begin..end] == *test)
  }
}

/// One code accumulator; bytes pushed past [`CODE_LEN`] are dropped.
pub(crate) struct CodeBuf {
  byte_li: [u8; CODE_LEN],
  len: usize,
}

impl CodeBuf {
  pub(crate) const fn new() -> Self {
    Self {
      byte_li: [0; CODE_LEN],
      len: 0,
    }
  }

  pub(crate) fn len(&self) -> usize {
    self.len
  }

  pub(crate) fn as_bytes(&self) -> &[u8] {
    &self.byte_li[..self.len]
  }

  pub(crate) fn push(&mut self, byte: u8) {
    if let Some(slot) = self.byte_li.get_mut(self.len) {
      *slot = byte;
      self.len += 1;
    }
  }

  /// Converts the emitted ASCII code bytes into a `String`.
  pub(crate) fn into_string(self) -> String {
    let mut out = String::with_capacity(self.len);
    if let Ok(text) = from_utf8(self.as_bytes()) {
      out.push_str(text);
    }
    out
  }
}

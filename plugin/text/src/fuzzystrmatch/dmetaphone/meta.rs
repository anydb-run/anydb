//! Scratch types shared by the Double Metaphone encoder.

use core::str::from_utf8;

/// Output buffer length (the algorithm truncates both codes to four bytes).
pub(super) const CODE_LEN: usize = 4;

/// Uppercased input padded with five trailing spaces for look-ahead.
pub(super) struct MetaString {
  byte_li: Vec<u8>,
  len: usize,
}

impl MetaString {
  pub(super) fn new(input: &[u8]) -> Self {
    let mut byte_li = Vec::with_capacity(input.len() + 6);
    byte_li.extend(input.iter().map(u8::to_ascii_uppercase));
    let len = byte_li.len();
    byte_li.extend_from_slice(b"     ");
    Self { byte_li, len }
  }

  pub(super) fn len(&self) -> usize {
    self.len
  }

  pub(super) fn get(&self, pos: i64) -> u8 {
    if pos < 0 || pos as usize >= self.len {
      return 0;
    }
    self.byte_li[pos as usize]
  }

  pub(super) fn is_vowel(&self, pos: i64) -> bool {
    matches!(self.get(pos), b'A' | b'E' | b'I' | b'O' | b'U' | b'Y')
  }

  pub(super) fn slavo_germanic(&self) -> bool {
    let raw = &self.byte_li[..self.len];
    raw.contains(&b'W')
      || raw.contains(&b'K')
      || raw.windows(2).any(|window| window == b"CZ")
      || raw.windows(4).any(|window| window == b"WITZ")
  }

  pub(super) fn string_at(&self, start: i64, length: usize, list: &[&[u8]]) -> bool {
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
pub(super) struct CodeBuf {
  byte_li: [u8; CODE_LEN],
  len: usize,
}

impl CodeBuf {
  pub(super) const fn new() -> Self {
    Self {
      byte_li: [0; CODE_LEN],
      len: 0,
    }
  }

  pub(super) fn len(&self) -> usize {
    self.len
  }

  pub(super) fn push(&mut self, byte: u8) {
    if let Some(slot) = self.byte_li.get_mut(self.len) {
      *slot = byte;
      self.len += 1;
    }
  }

  /// Emitted codes are ASCII, so UTF-8 validation always succeeds.
  pub(super) fn as_str(&self) -> &str {
    from_utf8(&self.byte_li[..self.len]).unwrap_or("")
  }
}

/// Primary and alternate codes of one input.
pub(super) struct CodePair {
  pub(super) primary: CodeBuf,
  pub(super) secondary: CodeBuf,
}

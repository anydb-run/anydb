use alloc::vec::Vec;
use core::{iter::FusedIterator, ops::Deref};

use crate::error::Error;

pub(crate) const ESCAPE_CODE: u8 = 0xFF;
pub(crate) const MAX_SYMBOL: usize = 255;
pub(crate) const MAX_SYMBOL_LEN: usize = 8;
pub(crate) const TABLE_MAGIC: [u8; 4] = *b"FSST";
pub(crate) const TABLE_VERSION: u8 = 1;
const HEADER_LEN: usize = TABLE_MAGIC.len() + 2;

/// Fixed-capacity symbol table holding up to 255 symbols of length `1..=8`.
#[derive(Debug, Clone)]
pub(crate) struct Table {
  /// Little-endian zero-padded 8-byte representation of each symbol.
  pub(crate) word_li: [u64; 256],
  /// Byte length (`1..=8`) of each valid symbol, or `0` for unused slots.
  pub(crate) len_li: [u8; 256],
  /// Number of valid symbols in `0..count` (`0..=255`).
  pub(crate) count: u8,
}

impl Table {
  pub(crate) const fn empty() -> Self {
    Self {
      word_li: [0; 256],
      len_li: [0; 256],
      count: 0,
    }
  }

  /// Builds a table from `(word, len)` pairs, ignoring empty or oversize entries.
  pub(crate) fn from_entry_li(entry_li: &[(u64, u8)]) -> Self {
    let mut table = Self::empty();
    let mut idx = 0usize;
    for &(word, raw_len) in entry_li {
      if idx >= MAX_SYMBOL {
        break;
      }
      let sym_len = raw_len as usize;
      if sym_len == 0 || sym_len > MAX_SYMBOL_LEN {
        continue;
      }
      let mask = len_mask(sym_len);
      table.word_li[idx] = word & mask;
      table.len_li[idx] = raw_len;
      idx += 1;
    }
    table.count = idx as u8;
    table
  }

  #[inline(always)]
  pub(crate) fn symbol_count(&self) -> usize {
    self.count as usize
  }

  #[inline]
  pub(crate) fn symbol(&self, code: u8) -> Option<Symbol> {
    let idx = code as usize;
    if idx >= self.count as usize {
      return None;
    }
    Some(Symbol {
      code,
      bytes: self.word_li[idx].to_le_bytes(),
      len: self.len_li[idx],
    })
  }

  #[inline]
  pub(crate) fn symbols(&self) -> SymbolIter<'_> {
    SymbolIter {
      table: self,
      idx: 0,
    }
  }

  /// Serializes the table to a deterministic compact byte sequence.
  ///
  /// Layout: magic `"FSST"` (4) | version (1) | count (1) | length list (count) | payload.
  pub(crate) fn to_bytes(&self) -> Vec<u8> {
    let count = self.count as usize;
    let payload_len: usize = self.len_li[..count].iter().map(|&n| n as usize).sum();
    let mut out = Vec::with_capacity(HEADER_LEN + count + payload_len);
    out.extend_from_slice(&TABLE_MAGIC);
    out.push(TABLE_VERSION);
    out.push(self.count);
    out.extend_from_slice(&self.len_li[..count]);
    for idx in 0..count {
      let sym_len = self.len_li[idx] as usize;
      let raw = self.word_li[idx].to_le_bytes();
      out.extend_from_slice(&raw[..sym_len]);
    }
    out
  }

  /// Parses and strictly validates a serialized symbol table.
  pub(crate) fn from_bytes(buf: &[u8]) -> Result<Self, Error> {
    if buf.len() < HEADER_LEN {
      return Err(Error::Truncated);
    }
    if buf[..4] != TABLE_MAGIC || buf[4] != TABLE_VERSION {
      return Err(Error::InvalidFormat);
    }
    let count = buf[5] as usize;
    let meta_end = HEADER_LEN + count;
    if buf.len() < meta_end {
      return Err(Error::Truncated);
    }

    let mut table = Self::empty();
    let mut payload_len = 0usize;
    for (idx, &raw_len) in buf[HEADER_LEN..meta_end].iter().enumerate() {
      let sym_len = raw_len as usize;
      if sym_len == 0 || sym_len > MAX_SYMBOL_LEN {
        return Err(Error::InvalidTable);
      }
      table.len_li[idx] = raw_len;
      payload_len += sym_len;
    }

    let total_len = meta_end
      .checked_add(payload_len)
      .ok_or(Error::InvalidTable)?;
    if buf.len() < total_len {
      return Err(Error::Truncated);
    }
    if buf.len() > total_len {
      return Err(Error::InvalidFormat);
    }

    let mut cursor = meta_end;
    for idx in 0..count {
      let sym_len = table.len_li[idx] as usize;
      let mut raw = [0u8; MAX_SYMBOL_LEN];
      raw[..sym_len].copy_from_slice(&buf[cursor..cursor + sym_len]);
      table.word_li[idx] = u64::from_le_bytes(raw);
      cursor += sym_len;
    }
    table.count = count as u8;
    Ok(table)
  }
}

/// Bit mask covering the low `len` bytes (`1..=8`) of a little-endian `u64`.
#[inline(always)]
pub(crate) const fn len_mask(len: usize) -> u64 {
  if len >= MAX_SYMBOL_LEN {
    u64::MAX
  } else {
    (1u64 << (len * 8)) - 1
  }
}

/// One static FSST dictionary symbol (`1..=8` bytes) with its assigned 1-byte code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Symbol {
  code: u8,
  bytes: [u8; MAX_SYMBOL_LEN],
  len: u8,
}

impl Symbol {
  /// Returns the 1-byte code (`0..255`) assigned to this symbol.
  #[inline(always)]
  pub const fn code(&self) -> u8 {
    self.code
  }

  /// Returns the expanded byte sequence (`1..=8` bytes) of this symbol.
  #[inline(always)]
  pub fn as_bytes(&self) -> &[u8] {
    &self.bytes[..self.len as usize]
  }
}

impl AsRef<[u8]> for Symbol {
  #[inline(always)]
  fn as_ref(&self) -> &[u8] {
    self.as_bytes()
  }
}

impl Deref for Symbol {
  type Target = [u8];

  #[inline(always)]
  fn deref(&self) -> &Self::Target {
    self.as_bytes()
  }
}

/// Ordered iterator yielding every trained [`Symbol`] (`0..symbol_count`).
#[derive(Debug, Clone)]
pub struct SymbolIter<'a> {
  table: &'a Table,
  idx: usize,
}

impl Iterator for SymbolIter<'_> {
  type Item = Symbol;

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    let code = u8::try_from(self.idx).ok()?;
    let sym = self.table.symbol(code)?;
    self.idx += 1;
    Some(sym)
  }

  #[inline]
  fn size_hint(&self) -> (usize, Option<usize>) {
    let rem = self.table.symbol_count().saturating_sub(self.idx);
    (rem, Some(rem))
  }
}

impl ExactSizeIterator for SymbolIter<'_> {}

impl FusedIterator for SymbolIter<'_> {}

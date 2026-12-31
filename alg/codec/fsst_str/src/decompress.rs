use alloc::vec::Vec;

use crate::{
  error::Error,
  simd::decompress_simd,
  table::{ESCAPE_CODE, Symbol, SymbolIter, Table},
};

/// Compact FSST decompressor supporting independent single-string decoding.
#[derive(Debug, Clone)]
pub struct Decompressor {
  pub(crate) table: Table,
}

impl Decompressor {
  #[inline(always)]
  pub(crate) const fn from_table(table: Table) -> Self {
    Self { table }
  }

  /// Returns the number of trained symbols stored in this table.
  #[inline(always)]
  pub fn symbol_count(&self) -> usize {
    self.table.symbol_count()
  }

  /// Looks up the dictionary symbol assigned to `code`, returning `None` for unused codes or `0xFF`.
  #[inline]
  pub fn symbol(&self, code: u8) -> Option<Symbol> {
    self.table.symbol(code)
  }

  /// Iterates over every dictionary symbol in code order (`0..symbol_count()`).
  #[inline]
  pub fn symbols(&self) -> SymbolIter<'_> {
    self.table.symbols()
  }

  /// Serializes the symbol table into a deterministic compact byte buffer.
  pub fn to_bytes(&self) -> Vec<u8> {
    self.table.to_bytes()
  }

  /// Loads and strictly validates a symbol table serialized by [`Decompressor::to_bytes`].
  pub fn from_bytes(buf: &[u8]) -> Result<Self, Error> {
    Table::from_bytes(buf).map(Self::from_table)
  }

  /// Decompresses a single encoded string into `out`, clearing `out` first.
  ///
  /// Uses portable `fearless_simd` scanning on 32-byte and 16-byte escape-free chunks.
  pub fn decompress(&self, encoded: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
    out.clear();
    out.reserve(encoded.len().saturating_mul(2));
    decompress_simd(&self.table, encoded, out)
  }

  /// Decompresses a single encoded string into a freshly allocated `Vec<u8>`.
  pub fn decompress_vec(&self, encoded: &[u8]) -> Result<Vec<u8>, Error> {
    let mut out = Vec::with_capacity(encoded.len().saturating_mul(2));
    decompress_simd(&self.table, encoded, &mut out)?;
    Ok(out)
  }

  /// Scalar reference decoder kept for SIMD parity verification and benchmarking.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn decompress_scalar(&self, encoded: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
    out.clear();
    out.reserve(encoded.len().saturating_mul(2));
    decode_scalar_tail(&self.table, encoded, 0, out)
  }
}

/// Decodes bytes starting at `start` until `idx >= limit` (crossing at most one escape pair).
#[inline(always)]
pub(crate) fn decode_escape_window(
  table: &Table,
  encoded: &[u8],
  start: usize,
  limit: usize,
  out: &mut Vec<u8>,
) -> Result<usize, Error> {
  let end = limit.min(encoded.len());
  let mut idx = start;
  let count = table.count as usize;
  while idx < end {
    let code = encoded[idx];
    if code == ESCAPE_CODE {
      idx += 1;
      let literal = *encoded.get(idx).ok_or(Error::Truncated)?;
      out.push(literal);
      idx += 1;
    } else {
      let sym_idx = code as usize;
      if sym_idx >= count {
        return Err(Error::InvalidSymbolCode);
      }
      let word = table.word_li[sym_idx].to_le_bytes();
      let sym_len = table.len_li[sym_idx] as usize;
      out.extend_from_slice(&word[..sym_len]);
      idx += 1;
    }
  }
  Ok(idx)
}

#[inline(always)]
pub(crate) fn decode_scalar_tail(
  table: &Table,
  encoded: &[u8],
  start: usize,
  out: &mut Vec<u8>,
) -> Result<(), Error> {
  let _ = decode_escape_window(table, encoded, start, encoded.len(), out)?;
  Ok(())
}

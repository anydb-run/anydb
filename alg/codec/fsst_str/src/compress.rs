use alloc::vec::Vec;

use crate::{
  decompress::Decompressor,
  table::{ESCAPE_CODE, MAX_SYMBOL_LEN, Symbol, SymbolIter, Table, len_mask},
  train,
};

const PAIR_HASH_LEN: usize = 1024;
const PAIR_HASH_MASK: usize = PAIR_HASH_LEN - 1;

#[derive(Debug, Clone, Copy)]
struct SymEntry {
  word: u64,
  mask: u64,
  len: u8,
  code: u8,
}

/// Trained FSST compressor sharing a static symbol table of up to 255 entries.
#[derive(Debug, Clone)]
pub struct Compressor {
  table: Table,
  /// Direct lookup for 1-byte symbols (`ESCAPE_CODE` when absent).
  single_li: [u8; 256],
  /// Maps a hashed 2-byte prefix to `(start, count)` inside `entry_li`.
  bucket_li: [(u8, u8); PAIR_HASH_LEN],
  /// Symbols of length `2..=8`, grouped by 2-byte prefix hash and sorted longest-first.
  entry_li: Vec<SymEntry>,
}

impl Compressor {
  /// Trains a static symbol table from `sample_li` using 5-round iterative FSST training.
  pub fn train<S: AsRef<[u8]>>(sample_li: &[S]) -> Self {
    let table = train::train_table(sample_li);
    Self::from_table(table)
  }

  pub(crate) fn from_table(table: Table) -> Self {
    let count = table.count as usize;
    let mut single_li = [ESCAPE_CODE; 256];
    let mut raw_entry_li: Vec<(usize, SymEntry)> = Vec::with_capacity(count);

    for idx in 0..count {
      let sym_len = table.len_li[idx] as usize;
      let word = table.word_li[idx];
      let code = idx as u8;
      if sym_len == 1 {
        let byte = word as u8;
        single_li[byte as usize] = code;
      } else if sym_len >= 2 {
        let b0 = word as u8;
        let b1 = (word >> 8) as u8;
        let bucket = hash_pair(b0, b1);
        raw_entry_li.push((
          bucket,
          SymEntry {
            word,
            mask: len_mask(sym_len),
            len: sym_len as u8,
            code,
          },
        ));
      }
    }

    // Group by bucket, then longest symbol first, then code ascending for determinism.
    raw_entry_li.sort_unstable_by(|a, b| {
      a.0
        .cmp(&b.0)
        .then_with(|| b.1.len.cmp(&a.1.len))
        .then_with(|| a.1.code.cmp(&b.1.code))
    });

    let mut bucket_li = [(0u8, 0u8); PAIR_HASH_LEN];
    let mut entry_li = Vec::with_capacity(raw_entry_li.len());
    let mut cursor = 0usize;
    while cursor < raw_entry_li.len() {
      let bucket = raw_entry_li[cursor].0;
      let start = entry_li.len();
      while cursor < raw_entry_li.len() && raw_entry_li[cursor].0 == bucket {
        entry_li.push(raw_entry_li[cursor].1);
        cursor += 1;
      }
      let span = entry_li.len() - start;
      bucket_li[bucket] = (start as u8, span as u8);
    }

    Self {
      table,
      single_li,
      bucket_li,
      entry_li,
    }
  }

  pub(crate) fn table(&self) -> &Table {
    &self.table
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

  /// Builds a standalone [`Decompressor`] holding a copy of this symbol table.
  pub fn decompressor(&self) -> Decompressor {
    Decompressor::from_table(self.table.clone())
  }

  /// Compresses `input` into `out`, clearing `out` first.
  pub fn compress(&self, input: &[u8], out: &mut Vec<u8>) {
    out.clear();
    out.reserve(input.len() + 16);
    self.encode_into(input, out);
  }

  /// Compresses `input` into a freshly allocated `Vec<u8>`.
  pub fn compress_vec(&self, input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len() + 16);
    self.encode_into(input, &mut out);
    out
  }

  #[inline]
  fn encode_into(&self, input: &[u8], out: &mut Vec<u8>) {
    let len = input.len();
    let mut pos = 0usize;

    while pos < len {
      let rem = len - pos;
      let b0 = input[pos];
      if rem >= 2 {
        let b1 = input[pos + 1];
        let (start, span) = self.bucket_li[hash_pair(b0, b1)];
        if span != 0 {
          let word = load_le_u64(&input[pos..]);
          let end = start as usize + span as usize;
          let mut matched = false;
          for entry in &self.entry_li[start as usize..end] {
            let entry_len = entry.len as usize;
            if entry_len <= rem && (word & entry.mask) == entry.word {
              out.push(entry.code);
              pos += entry_len;
              matched = true;
              break;
            }
          }
          if matched {
            continue;
          }
        }
      }

      let code = self.single_li[b0 as usize];
      if code != ESCAPE_CODE {
        out.push(code);
      } else {
        out.push(ESCAPE_CODE);
        out.push(b0);
      }
      pos += 1;
    }
  }

  /// Matches the longest symbol at `input` without writing output.
  /// Returns `(virtual_code, consumed_len)` where `0..255` are real symbols
  /// and `256..512` are literal byte pseudo-symbols.
  #[inline(always)]
  pub(crate) fn match_virtual(&self, input: &[u8]) -> (usize, usize) {
    let rem = input.len();
    let b0 = input[0];
    if rem >= 2 {
      let b1 = input[1];
      let (start, span) = self.bucket_li[hash_pair(b0, b1)];
      if span != 0 {
        let word = load_le_u64(input);
        let end = start as usize + span as usize;
        for entry in &self.entry_li[start as usize..end] {
          let entry_len = entry.len as usize;
          if entry_len <= rem && (word & entry.mask) == entry.word {
            return (entry.code as usize, entry_len);
          }
        }
      }
    }

    let code = self.single_li[b0 as usize];
    if code != ESCAPE_CODE {
      (code as usize, 1)
    } else {
      (256 + b0 as usize, 1)
    }
  }
}

#[inline(always)]
fn hash_pair(b0: u8, b1: u8) -> usize {
  let key = u16::from_le_bytes([b0, b1]) as u32;
  ((key.wrapping_mul(0x9E37_79B1)) >> 22) as usize & PAIR_HASH_MASK
}

#[inline(always)]
fn load_le_u64(src: &[u8]) -> u64 {
  if let Some(prefix) = src.get(..MAX_SYMBOL_LEN)
    && let Ok(arr) = <&[u8; MAX_SYMBOL_LEN]>::try_from(prefix)
  {
    return u64::from_le_bytes(*arr);
  }
  let mut buf = [0u8; MAX_SYMBOL_LEN];
  let n = src.len().min(MAX_SYMBOL_LEN);
  buf[..n].copy_from_slice(&src[..n]);
  u64::from_le_bytes(buf)
}

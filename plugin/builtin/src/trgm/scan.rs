//! Trigram extraction mirroring `contrib/pg_trgm/trgm_op.c`.
//!
//! Each word is lower-cased and padded with two leading and one trailing
//! space, then every three-character window becomes a three-byte trigram:
//! the raw bytes when the window encodes to exactly three bytes, otherwise
//! the low three bytes of the legacy CRC-32 of the window bytes. This keeps
//! `show_trgm` and non-ASCII similarity bit-compatible with PostgreSQL.

use core::cmp::Ordering;

use anydb_plugin_core::SqlArrayBuilder;
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{OwnedArray, SqlType};
use byte_hex::encode_hex_slice;
use crc32c_simd::crc32_ieee_raw;

use super::{TRGM_BOUND_LEFT, TRGM_BOUND_RIGHT, Trgm};

/// Compacts a three-character window into its three-byte trigram.
#[inline]
fn compact_trgm(window: &[u8]) -> Trgm {
  if window.len() == 3 {
    [window[0], window[1], window[2]]
  } else {
    let crc = crc32_ieee_raw(window).to_le_bytes();
    [crc[0], crc[1], crc[2]]
  }
}

/// Streams every trigram of `text` with its word-boundary flags.
pub(super) fn for_each_word_trgm(text: &str, mut visit: impl FnMut(Trgm, u8)) {
  let mut pad_li: Vec<char> = Vec::new();
  for word in text.split(|c: char| !c.is_alphanumeric()) {
    if word.is_empty() {
      continue;
    }
    pad_li.clear();
    pad_li.push(' ');
    pad_li.push(' ');
    pad_li.extend(word.chars().flat_map(char::to_lowercase));
    pad_li.push(' ');
    let trgm_cnt = pad_li.len() - 2;
    for idx in 0..trgm_cnt {
      let mut buf = [0_u8; 12];
      let mut len = 0;
      for ch in &pad_li[idx..idx + 3] {
        len += ch.encode_utf8(&mut buf[len..]).len();
      }
      let flag = if idx == 0 { TRGM_BOUND_LEFT } else { 0 }
        | if idx + 1 == trgm_cnt {
          TRGM_BOUND_RIGHT
        } else {
          0
        };
      visit(compact_trgm(&buf[..len]), flag);
    }
  }
}

/// Sorted, de-duplicated trigrams of `text` (PostgreSQL `generate_trgm`).
pub(super) fn unique_trgm_li(text: &str) -> Vec<Trgm> {
  let mut out = Vec::with_capacity(text.len().saturating_add(4));
  for_each_word_trgm(text, |trgm, _| out.push(trgm));
  out.sort_unstable();
  out.dedup();
  out
}

/// PostgreSQL `CALCSML` with `DIVUNION`: `count / (len1 + len2 - count)`.
pub(super) const fn calc_sml(count: i32, len1: i32, len2: i32) -> f32 {
  count as f32 / (len1 + len2 - count) as f32
}

/// Counts common elements of two sorted trigram arrays.
fn intersection_cnt(left: &[Trgm], right: &[Trgm]) -> usize {
  let (mut i, mut j, mut cnt) = (0, 0, 0);
  while i < left.len() && j < right.len() {
    match left[i].cmp(&right[j]) {
      Ordering::Less => i += 1,
      Ordering::Greater => j += 1,
      Ordering::Equal => {
        cnt += 1;
        i += 1;
        j += 1;
      }
    }
  }
  cnt
}

/// Computes PostgreSQL trigram similarity `|A ∩ B| / |A ∪ B|`.
pub(super) fn trigram_similarity(left: &str, right: &str) -> f32 {
  let left = unique_trgm_li(left);
  if left.is_empty() {
    return 0.0;
  }
  let right = unique_trgm_li(right);
  if right.is_empty() {
    return 0.0;
  }
  calc_sml(
    intersection_cnt(&left, &right) as i32,
    left.len() as i32,
    right.len() as i32,
  )
}

/// Packs sorted unique trigrams into the `text[]` shown by `show_trgm`.
pub(super) fn trgm_text_array(trgm_li: &[Trgm]) -> PluginResult<OwnedArray> {
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Text, trgm_li.len(), false, 0)?;
  let mut buf = [0_u8; 8];
  for &trgm in trgm_li {
    let len = if trgm.iter().all(|&byte| printable(byte)) {
      buf[..3].copy_from_slice(&trgm);
      3
    } else {
      // PostgreSQL prints hashed trigrams as `0x%06x` of the big-endian triple.
      buf[..2].copy_from_slice(b"0x");
      let _ = encode_hex_slice(&trgm, &mut buf[2..8]);
      8
    };
    builder.push_varlen_bytes(&buf[..len])?;
  }
  builder.finish()
}

#[inline]
const fn printable(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b' '
}

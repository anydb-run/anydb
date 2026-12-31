use alloc::vec::Vec;

use fearless_simd::{Level, Simd, SimdBase, SimdMask, dispatch, u8x16, u8x32};

use crate::{
  decompress::{decode_escape_window, decode_scalar_tail},
  error::Error,
  table::{ESCAPE_CODE, MAX_SYMBOL, MAX_SYMBOL_LEN, Table},
};

const CHUNK_WIDE: usize = 32;
const CHUNK_NARROW: usize = 16;
const SCRATCH_WIDE: usize = CHUNK_WIDE * MAX_SYMBOL_LEN;
const SCRATCH_NARROW: usize = CHUNK_NARROW * MAX_SYMBOL_LEN;

#[inline(always)]
pub(crate) fn simd_level() -> Level {
  #[cfg(feature = "std")]
  {
    Level::new()
  }
  #[cfg(not(feature = "std"))]
  {
    Level::baseline()
  }
}

#[inline(always)]
fn has_special_wide<S: Simd>(
  simd: S,
  chunk: &[u8; CHUNK_WIDE],
  esc: u8x32<S>,
  limit: u8x32<S>,
  full: bool,
) -> bool {
  let v = u8x32::load_array_ref(simd, chunk);
  // When all 255 codes are populated, only 0xFF can be special (escape).
  // Otherwise, check `code >= count` to catch both 0xFF and out-of-range codes.
  if full {
    v.simd_eq(esc).any_true()
  } else {
    v.simd_ge(limit).any_true()
  }
}

#[inline(always)]
fn has_special_narrow<S: Simd>(
  simd: S,
  chunk: &[u8; CHUNK_NARROW],
  esc: u8x16<S>,
  limit: u8x16<S>,
  full: bool,
) -> bool {
  let v = u8x16::load_array_ref(simd, chunk);
  if full {
    v.simd_eq(esc).any_true()
  } else {
    v.simd_ge(limit).any_true()
  }
}

#[inline(always)]
fn copy_symbol_word(table: &Table, code: u8, scratch: &mut [u8], pos: &mut usize) {
  let idx = code as usize;
  let word = table.word_li[idx];
  let sym_len = table.len_li[idx] as usize;
  if let Some(dst) = scratch.get_mut(*pos..*pos + MAX_SYMBOL_LEN) {
    dst.copy_from_slice(&word.to_le_bytes());
  }
  *pos += sym_len;
}

#[inline(always)]
fn decode_fast_wide(
  table: &Table,
  chunk: &[u8; CHUNK_WIDE],
  scratch: &mut [u8; SCRATCH_WIDE],
  out: &mut Vec<u8>,
) {
  let mut pos = 0usize;
  let (group_li, _) = chunk.as_chunks::<4>();
  for group in group_li {
    copy_symbol_word(table, group[0], scratch, &mut pos);
    copy_symbol_word(table, group[1], scratch, &mut pos);
    copy_symbol_word(table, group[2], scratch, &mut pos);
    copy_symbol_word(table, group[3], scratch, &mut pos);
  }
  out.extend_from_slice(&scratch[..pos]);
}

#[inline(always)]
fn decode_fast_narrow(
  table: &Table,
  chunk: &[u8; CHUNK_NARROW],
  scratch: &mut [u8; SCRATCH_NARROW],
  out: &mut Vec<u8>,
) {
  let mut pos = 0usize;
  let (group_li, _) = chunk.as_chunks::<4>();
  for group in group_li {
    copy_symbol_word(table, group[0], scratch, &mut pos);
    copy_symbol_word(table, group[1], scratch, &mut pos);
    copy_symbol_word(table, group[2], scratch, &mut pos);
    copy_symbol_word(table, group[3], scratch, &mut pos);
  }
  out.extend_from_slice(&scratch[..pos]);
}

#[inline(always)]
fn decompress_impl<S: Simd>(
  simd: S,
  table: &Table,
  encoded: &[u8],
  out: &mut Vec<u8>,
) -> Result<(), Error> {
  let esc_wide = u8x32::splat(simd, ESCAPE_CODE);
  let limit_wide = u8x32::splat(simd, table.count);
  let esc_narrow = u8x16::splat(simd, ESCAPE_CODE);
  let limit_narrow = u8x16::splat(simd, table.count);
  let full = table.count as usize == MAX_SYMBOL;

  let mut scratch_wide = [0u8; SCRATCH_WIDE];
  let mut scratch_narrow = [0u8; SCRATCH_NARROW];

  let len = encoded.len();
  let mut idx = 0usize;

  while idx + CHUNK_WIDE <= len {
    if let Ok(chunk) = <&[u8; CHUNK_WIDE]>::try_from(&encoded[idx..idx + CHUNK_WIDE])
      && !has_special_wide(simd, chunk, esc_wide, limit_wide, full)
    {
      decode_fast_wide(table, chunk, &mut scratch_wide, out);
      idx += CHUNK_WIDE;
      continue;
    }
    idx = decode_escape_window(table, encoded, idx, idx + CHUNK_WIDE, out)?;
  }

  if idx + CHUNK_NARROW <= len
    && let Ok(chunk) = <&[u8; CHUNK_NARROW]>::try_from(&encoded[idx..idx + CHUNK_NARROW])
    && !has_special_narrow(simd, chunk, esc_narrow, limit_narrow, full)
  {
    decode_fast_narrow(table, chunk, &mut scratch_narrow, out);
    idx += CHUNK_NARROW;
  }

  decode_scalar_tail(table, encoded, idx, out)
}

/// Decompresses `encoded` into `out` using SIMD escape scanning on 32/16-byte chunks.
#[inline]
pub(crate) fn decompress_simd(
  table: &Table,
  encoded: &[u8],
  out: &mut Vec<u8>,
) -> Result<(), Error> {
  if encoded.len() < CHUNK_NARROW {
    return decode_scalar_tail(table, encoded, 0, out);
  }
  let level = simd_level();
  dispatch!(level, simd => decompress_impl(simd, table, encoded, out))
}

//! Bitmap and variable-width buffer helpers shared by [`super::CoprColumnData`].

use core::mem::take;

use crate::error::{KvError, KvResult};

/// Checks one TiKV-convention bitmap bit (`bit == 0` means `NULL`).
#[inline]
pub(super) fn bitmap_is_null(bitmap: Option<&[u8]>, row: usize) -> bool {
  let Some(bm) = bitmap else {
    return false;
  };
  bm.get(row >> 3)
    .is_none_or(|byte| byte & (1_u8 << (row & 7)) == 0)
}

/// Slices one variable-width byte cell.
#[inline]
pub(super) fn slice_var_bytes<'a>(byte_li: &'a [u8], off_li: &[u32], row: usize) -> Option<&'a [u8]> {
  let start = usize::try_from(*off_li.get(row)?).ok()?;
  let end = usize::try_from(*off_li.get(row.checked_add(1)?)?).ok()?;
  byte_li.get(start..end)
}

/// Appends one variable-width buffer and its shifted `u32` offset table.
pub(super) fn append_var_buf<T: Copy>(
  left_buf: &mut Vec<T>,
  left_off: &mut Vec<u32>,
  right_buf: &[T],
  right_off: &[u32],
) -> KvResult<()> {
  let base = u32::try_from(left_buf.len())
    .map_err(|_| KvError::Coprocessor("chunk column offset exceeds u32::MAX"))?;
  let total = left_buf
    .len()
    .checked_add(right_buf.len())
    .ok_or(KvError::Coprocessor("chunk column buffer overflow"))?;
  u32::try_from(total).map_err(|_| KvError::Coprocessor("chunk column offset exceeds u32::MAX"))?;
  if left_off.is_empty() {
    left_off.push(0);
  }
  left_buf.extend_from_slice(right_buf);
  left_off.reserve(right_off.len().saturating_sub(1));
  for offset in right_off.iter().skip(1) {
    let shifted = offset
      .checked_add(base)
      .ok_or(KvError::Coprocessor("chunk column offset exceeds u32::MAX"))?;
    left_off.push(shifted);
  }
  Ok(())
}

/// Truncates a variable-width buffer to the first `len` rows.
pub(super) fn truncate_var_buf<T>(buf: &mut Vec<T>, off_li: &mut Vec<u32>, len: usize) {
  if len == 0 {
    buf.clear();
    off_li.clear();
    return;
  }
  let end = off_li
    .get(len)
    .copied()
    .and_then(|off| usize::try_from(off).ok())
    .unwrap_or(buf.len());
  off_li.truncate(len.saturating_add(1));
  buf.truncate(end);
}

/// Drops the first `len` rows from a variable-width buffer.
pub(super) fn drain_var_buf_prefix<T>(buf: &mut Vec<T>, off_li: &mut Vec<u32>, len: usize) {
  let start = off_li
    .get(len)
    .copied()
    .and_then(|off| usize::try_from(off).ok())
    .unwrap_or(buf.len());
  let base = off_li.get(len).copied().unwrap_or(0);
  buf.drain(..start.min(buf.len()));
  off_li.drain(..len.min(off_li.len()));
  for offset in off_li.iter_mut() {
    *offset = offset.saturating_sub(base);
  }
}

/// Reverses rows inside a variable-width buffer.
pub(super) fn reverse_var_buf<T: Copy>(
  buf: &mut Vec<T>,
  off_li: &mut Vec<u32>,
  row_cnt: usize,
) -> KvResult<()> {
  let old_buf = take(buf);
  let old_off = take(off_li);
  buf.reserve(old_buf.len());
  off_li.reserve(old_off.len());
  off_li.push(0);
  for row in (0..row_cnt).rev() {
    let start = old_off
      .get(row)
      .copied()
      .and_then(|off| usize::try_from(off).ok())
      .unwrap_or(0);
    let end = old_off
      .get(row.saturating_add(1))
      .copied()
      .and_then(|off| usize::try_from(off).ok())
      .unwrap_or(start);
    if let Some(slice) = old_buf.get(start..end) {
      buf.extend_from_slice(slice);
    }
    let next = u32::try_from(buf.len())
      .map_err(|_| KvError::Coprocessor("chunk column offset exceeds u32::MAX"))?;
    off_li.push(next);
  }
  Ok(())
}

/// Appends two TiKV-convention bitmaps (`bit == 1` means non-null).
pub(super) fn append_bitmap(
  left_bm: &mut Option<Vec<u8>>,
  left_len: usize,
  right_bm: Option<&[u8]>,
  right_len: usize,
) {
  if left_bm.is_none() && right_bm.is_none() {
    return;
  }
  let total_len = left_len.saturating_add(right_len);
  let out = left_bm.get_or_insert_with(|| vec![0xFF_u8; left_len.div_ceil(8)]);
  let new_bytes = total_len.div_ceil(8);
  out.resize(new_bytes, 0);
  // Mask out unused tail bits in `left` before filling `right` bits.
  let tail = left_len & 7;
  if tail != 0
    && let Some(slot) = out.get_mut(left_len >> 3)
  {
    *slot &= (1_u8 << tail) - 1;
  }
  for i in 0..right_len {
    let is_valid = right_bm.is_none_or(|bm| !bitmap_is_null(Some(bm), i));
    if is_valid {
      let pos = left_len.saturating_add(i);
      if let Some(slot) = out.get_mut(pos >> 3) {
        *slot |= 1_u8 << (pos & 7);
      }
    }
  }
}

/// Truncates a TiKV-convention bitmap to `len` bits.
pub(super) fn truncate_bitmap(bm: &mut Option<Vec<u8>>, len: usize) {
  if len == 0 {
    *bm = None;
    return;
  }
  let Some(vec) = bm.as_mut() else {
    return;
  };
  vec.truncate(len.div_ceil(8));
}

/// Drops the first `drop_len` bits of a bitmap, keeping `keep_len` bits.
pub(super) fn drain_bitmap_prefix(bm: &mut Option<Vec<u8>>, drop_len: usize, keep_len: usize) {
  let Some(old) = bm.take() else {
    return;
  };
  if keep_len == 0 {
    return;
  }
  let mut out = vec![0_u8; keep_len.div_ceil(8)];
  let mut has_null = false;
  for i in 0..keep_len {
    let src = drop_len.saturating_add(i);
    if bitmap_is_null(Some(&old), src) {
      has_null = true;
    } else if let Some(slot) = out.get_mut(i >> 3) {
      *slot |= 1_u8 << (i & 7);
    }
  }
  if has_null {
    *bm = Some(out);
  }
}

/// Reverses the first `row_cnt` bits of a TiKV-convention bitmap.
pub(super) fn reverse_bitmap(bm: &mut Option<Vec<u8>>, row_cnt: usize) {
  let Some(old) = bm.as_mut() else {
    return;
  };
  let mut out = vec![0_u8; row_cnt.div_ceil(8)];
  for i in 0..row_cnt {
    let src = row_cnt - 1 - i;
    if !bitmap_is_null(Some(old), src)
      && let Some(slot) = out.get_mut(i >> 3)
    {
      *slot |= 1_u8 << (i & 7);
    }
  }
  *old = out;
}

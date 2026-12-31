//! Myers 1999 bit-parallel unit-cost `(1, 1, 1)` edit distance.
//!
//! Uses a single-word `u64` fast path for shorter inputs up to 64 symbols,
//! stack-allocated multi-word blocks for up to 256 symbols, and an `alloc`
//! heap fallback for longer inputs.

#[cfg(feature = "alloc")]
use alloc::vec;
#[cfg(feature = "alloc")]
use alloc::vec::Vec;

use crate::error::Error;

/// Maximum shorter pattern length supported on the stack without allocation.
pub(crate) const STACK_MAX_LEN: usize = 256;

/// Multiplier for Fibonacci hashing Unicode scalar values into open-address tables.
const CHAR_HASH_MUL: u32 = 0x9E37_79B9;

#[inline(always)]
const fn char_hash_idx(ch: char, shift: u32) -> usize {
  ((ch as u32).wrapping_mul(CHAR_HASH_MUL) >> shift) as usize
}

/// Advances one 64-bit Myers block vertically for a single text symbol.
///
/// Returns `(ph, mh, ph_out, mh_out)` where `ph_out` and `mh_out` are the carry
/// bits leaving bit 63 toward the next higher block in the same column.
#[inline(always)]
fn advance_block(
  eq: u64,
  pv: &mut u64,
  mv: &mut u64,
  ph_in: u64,
  mh_in: u64,
) -> (u64, u64, u64, u64) {
  let xv = eq | *mv;
  // In Myers 1999 multi-word arithmetic, the carry out of `(eq & pv) + pv`
  // equals `mh[63]` from the previous block, so ORing `mh_in` into bit 0 of
  // `eq_h` propagates the exact horizontal-minus / addition carry.
  let eq_h = eq | mh_in;
  let xh = (((eq_h & *pv).wrapping_add(*pv)) ^ *pv) | eq_h;

  let ph = *mv | !(xh | *pv);
  let mh = *pv & xh;

  let ph_out = ph >> 63;
  let mh_out = mh >> 63;

  let ph_s = (ph << 1) | ph_in;
  let mh_s = (mh << 1) | mh_in;

  *pv = mh_s | !(xv | ph_s);
  *mv = ph_s & xv;

  (ph, mh, ph_out, mh_out)
}

/// Single-word Myers step (`1 <= m <= 64`).
#[inline(always)]
fn step_u64(eq: u64, pv: &mut u64, mv: &mut u64, last_bit: u64, score: &mut usize) {
  let xv = eq | *mv;
  let xh = (((eq & *pv).wrapping_add(*pv)) ^ *pv) | eq;

  let mut ph = *mv | !(xh | *pv);
  let mut mh = *pv & xh;

  if (ph & last_bit) != 0 {
    *score += 1;
  } else if (mh & last_bit) != 0 {
    *score -= 1;
  }

  ph = (ph << 1) | 1;
  mh <<= 1;

  *pv = mh | !(xv | ph);
  *mv = ph & xv;
}

/// Computes unit-cost byte edit distance for stripped `pattern` (`1..=64`) and `text`.
#[inline]
fn myers_bytes_w1(pattern: &[u8], text: &[u8]) -> usize {
  let mut peq = [0u64; 256];
  for (idx, &byte) in pattern.iter().enumerate() {
    peq[byte as usize] |= 1u64 << idx;
  }

  let mut pv = !0u64;
  let mut mv = 0u64;
  let mut score = pattern.len();
  let last_bit = 1u64 << (pattern.len() - 1);

  for &byte in text {
    step_u64(peq[byte as usize], &mut pv, &mut mv, last_bit, &mut score);
  }
  score
}

/// Computes unit-cost byte edit distance for `WORDS` 64-bit blocks on the stack.
#[inline]
fn myers_bytes_stack<const WORDS: usize>(pattern: &[u8], text: &[u8]) -> usize {
  let mut peq = [[0u64; WORDS]; 256];
  for (idx, &byte) in pattern.iter().enumerate() {
    peq[byte as usize][idx >> 6] |= 1u64 << (idx & 63);
  }

  let mut pv = [!0u64; WORDS];
  let mut mv = [0u64; WORDS];
  let mut score = pattern.len();
  let last_bit = 1u64 << ((pattern.len() - 1) & 63);

  for &byte in text {
    let mask_li = &peq[byte as usize];
    let mut ph_in = 1u64;
    let mut mh_in = 0u64;
    let mut last_ph = 0u64;
    let mut last_mh = 0u64;
    for w in 0..WORDS {
      let (ph, mh, po, mo) = advance_block(mask_li[w], &mut pv[w], &mut mv[w], ph_in, mh_in);
      ph_in = po;
      mh_in = mo;
      last_ph = ph;
      last_mh = mh;
    }
    if (last_ph & last_bit) != 0 {
      score += 1;
    } else if (last_mh & last_bit) != 0 {
      score -= 1;
    }
  }
  score
}

/// Heap-backed multi-word Myers for byte patterns longer than 256 bytes.
#[cfg(feature = "alloc")]
fn myers_bytes_heap(pattern: &[u8], text: &[u8]) -> usize {
  let words = pattern.len().div_ceil(64);
  let mut peq = vec![0u64; 256 * words];
  for (idx, &byte) in pattern.iter().enumerate() {
    peq[byte as usize * words + (idx >> 6)] |= 1u64 << (idx & 63);
  }

  let mut pv = vec![!0u64; words];
  let mut mv = vec![0u64; words];
  let mut score = pattern.len();
  let last_bit = 1u64 << ((pattern.len() - 1) & 63);

  for &byte in text {
    let base = byte as usize * words;
    let mut ph_in = 1u64;
    let mut mh_in = 0u64;
    let mut last_ph = 0u64;
    let mut last_mh = 0u64;
    for w in 0..words {
      let (ph, mh, po, mo) = advance_block(peq[base + w], &mut pv[w], &mut mv[w], ph_in, mh_in);
      ph_in = po;
      mh_in = mo;
      last_ph = ph;
      last_mh = mh;
    }
    if (last_ph & last_bit) != 0 {
      score += 1;
    } else if (last_mh & last_bit) != 0 {
      score -= 1;
    }
  }
  score
}

/// Computes unit-cost byte edit distance after prefix/suffix stripping (infallible with `alloc`).
#[cfg(feature = "alloc")]
pub(crate) fn myers_bytes_alloc(left: &[u8], right: &[u8]) -> usize {
  let (pattern, text) = if left.len() <= right.len() {
    (left, right)
  } else {
    (right, left)
  };
  let m = pattern.len();
  if m == 0 {
    return text.len();
  }
  if m <= 64 {
    return myers_bytes_w1(pattern, text);
  }
  if m <= 128 {
    return myers_bytes_stack::<2>(pattern, text);
  }
  if m <= 192 {
    return myers_bytes_stack::<3>(pattern, text);
  }
  if m <= STACK_MAX_LEN {
    return myers_bytes_stack::<4>(pattern, text);
  }
  myers_bytes_heap(pattern, text)
}

/// Computes unit-cost byte edit distance after prefix/suffix stripping.
pub(crate) fn try_myers_bytes(left: &[u8], right: &[u8]) -> Result<usize, Error> {
  #[cfg(feature = "alloc")]
  {
    Ok(myers_bytes_alloc(left, right))
  }
  #[cfg(not(feature = "alloc"))]
  {
    let (pattern, text) = if left.len() <= right.len() {
      (left, right)
    } else {
      (right, left)
    };
    let m = pattern.len();
    if m == 0 {
      return Ok(text.len());
    }
    if m <= 64 {
      return Ok(myers_bytes_w1(pattern, text));
    }
    if m <= 128 {
      return Ok(myers_bytes_stack::<2>(pattern, text));
    }
    if m <= 192 {
      return Ok(myers_bytes_stack::<3>(pattern, text));
    }
    if m <= STACK_MAX_LEN {
      return Ok(myers_bytes_stack::<4>(pattern, text));
    }
    Err(Error::InputTooLong)
  }
}

/// Single-word Myers for Unicode `char` slices (`1 <= m <= 64`) on the stack.
///
/// Uses a 128-slot open-address table where `val == 0` marks an empty slot,
/// avoiding any sentinel conflict with `'\0'`.
fn myers_chars_w1(pattern: &[char], text: &[char]) -> usize {
  const CAP: usize = 128;
  const MASK: usize = CAP - 1;
  const SHIFT: u32 = 32 - CAP.trailing_zeros();

  let mut key_li = ['\0'; CAP];
  let mut val_li = [0u64; CAP];

  for (idx, &ch) in pattern.iter().enumerate() {
    let bit = 1u64 << idx;
    let mut slot = char_hash_idx(ch, SHIFT);
    loop {
      if val_li[slot] == 0 {
        key_li[slot] = ch;
        val_li[slot] = bit;
        break;
      }
      if key_li[slot] == ch {
        val_li[slot] |= bit;
        break;
      }
      slot = (slot + 1) & MASK;
    }
  }

  let mut pv = !0u64;
  let mut mv = 0u64;
  let mut score = pattern.len();
  let last_bit = 1u64 << (pattern.len() - 1);

  for &ch in text {
    let mut slot = char_hash_idx(ch, SHIFT);
    let eq = loop {
      let v = val_li[slot];
      if v == 0 {
        break 0;
      }
      if key_li[slot] == ch {
        break v;
      }
      slot = (slot + 1) & MASK;
    };
    step_u64(eq, &mut pv, &mut mv, last_bit, &mut score);
  }
  score
}

/// Multi-word stack Myers for Unicode `char` slices using a fixed open-address table.
///
/// Stores `ch as u32 + 1` in `key_plus_one` so `0` unambiguously represents empty.
fn myers_chars_stack<const WORDS: usize, const CAP: usize>(
  pattern: &[char],
  text: &[char],
) -> usize {
  let mask = CAP - 1;
  let shift = 32 - CAP.trailing_zeros();
  let mut key_plus_one = [0u32; CAP];
  let mut val_li = [[0u64; WORDS]; CAP];

  for (idx, &ch) in pattern.iter().enumerate() {
    let tag = ch as u32 + 1;
    let word = idx >> 6;
    let bit = 1u64 << (idx & 63);
    let mut slot = char_hash_idx(ch, shift);
    loop {
      let cur = key_plus_one[slot];
      if cur == 0 {
        key_plus_one[slot] = tag;
        val_li[slot][word] = bit;
        break;
      }
      if cur == tag {
        val_li[slot][word] |= bit;
        break;
      }
      slot = (slot + 1) & mask;
    }
  }

  let mut pv = [!0u64; WORDS];
  let mut mv = [0u64; WORDS];
  let mut score = pattern.len();
  let last_bit = 1u64 << ((pattern.len() - 1) & 63);
  let zero = [0u64; WORDS];

  for &ch in text {
    let tag = ch as u32 + 1;
    let mut slot = char_hash_idx(ch, shift);
    let mask_li = loop {
      let cur = key_plus_one[slot];
      if cur == 0 {
        break &zero;
      }
      if cur == tag {
        break &val_li[slot];
      }
      slot = (slot + 1) & mask;
    };

    let mut ph_in = 1u64;
    let mut mh_in = 0u64;
    let mut last_ph = 0u64;
    let mut last_mh = 0u64;
    for w in 0..WORDS {
      let (ph, mh, po, mo) = advance_block(mask_li[w], &mut pv[w], &mut mv[w], ph_in, mh_in);
      ph_in = po;
      mh_in = mo;
      last_ph = ph;
      last_mh = mh;
    }
    if (last_ph & last_bit) != 0 {
      score += 1;
    } else if (last_mh & last_bit) != 0 {
      score -= 1;
    }
  }
  score
}

/// Heap-backed multi-word Myers for Unicode `char` patterns longer than 256 scalar values.
#[cfg(feature = "alloc")]
fn myers_chars_heap(pattern: &[char], text: &[char]) -> usize {
  let words = pattern.len().div_ceil(64);
  let cap = (pattern.len() * 2).next_power_of_two();
  let mask = cap - 1;
  let shift = 32 - cap.trailing_zeros();

  let mut key_plus_one = vec![0u32; cap];
  let mut val_li = vec![0u64; cap * words];

  for (idx, &ch) in pattern.iter().enumerate() {
    let tag = ch as u32 + 1;
    let word = idx >> 6;
    let bit = 1u64 << (idx & 63);
    let mut slot = char_hash_idx(ch, shift);
    loop {
      let cur = key_plus_one[slot];
      if cur == 0 {
        key_plus_one[slot] = tag;
        val_li[slot * words + word] = bit;
        break;
      }
      if cur == tag {
        val_li[slot * words + word] |= bit;
        break;
      }
      slot = (slot + 1) & mask;
    }
  }

  let mut pv = vec![!0u64; words];
  let mut mv = vec![0u64; words];
  let mut score = pattern.len();
  let last_bit = 1u64 << ((pattern.len() - 1) & 63);

  for &ch in text {
    let tag = ch as u32 + 1;
    let mut slot = char_hash_idx(ch, shift);
    let base = loop {
      let cur = key_plus_one[slot];
      if cur == 0 {
        break None;
      }
      if cur == tag {
        break Some(slot * words);
      }
      slot = (slot + 1) & mask;
    };

    let mut ph_in = 1u64;
    let mut mh_in = 0u64;
    let mut last_ph = 0u64;
    let mut last_mh = 0u64;
    for w in 0..words {
      let eq = base.map_or(0, |b| val_li[b + w]);
      let (ph, mh, po, mo) = advance_block(eq, &mut pv[w], &mut mv[w], ph_in, mh_in);
      ph_in = po;
      mh_in = mo;
      last_ph = ph;
      last_mh = mh;
    }
    if (last_ph & last_bit) != 0 {
      score += 1;
    } else if (last_mh & last_bit) != 0 {
      score -= 1;
    }
  }
  score
}

/// Computes unit-cost `char` edit distance after prefix/suffix stripping.
pub(crate) fn try_myers_chars(left: &[char], right: &[char]) -> Result<usize, Error> {
  let (pattern, text) = if left.len() <= right.len() {
    (left, right)
  } else {
    (right, left)
  };
  let m = pattern.len();
  if m == 0 {
    return Ok(text.len());
  }
  if m <= 64 {
    return Ok(myers_chars_w1(pattern, text));
  }
  if m <= 128 {
    return Ok(myers_chars_stack::<2, 256>(pattern, text));
  }
  if m <= 192 {
    return Ok(myers_chars_stack::<3, 512>(pattern, text));
  }
  if m <= STACK_MAX_LEN {
    return Ok(myers_chars_stack::<4, 512>(pattern, text));
  }
  #[cfg(feature = "alloc")]
  {
    Ok(myers_chars_heap(pattern, text))
  }
  #[cfg(not(feature = "alloc"))]
  {
    Err(Error::InputTooLong)
  }
}

/// Copies a UTF-8 string into a stack `[char; 256]` buffer, returning its char length.
///
/// Returns `None` if the string contains more than `STACK_MAX_LEN` scalar values.
pub(crate) fn fill_char_stack(input: &str, out: &mut [char; STACK_MAX_LEN]) -> Option<usize> {
  let mut len = 0;
  for ch in input.chars() {
    if len == STACK_MAX_LEN {
      return None;
    }
    out[len] = ch;
    len += 1;
  }
  Some(len)
}

#[cfg(feature = "alloc")]
pub(crate) fn collect_chars(input: &str) -> Vec<char> {
  input.chars().collect()
}

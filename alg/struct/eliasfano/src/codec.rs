//! Wire format, bit-packing helpers, and strict zero-panic validation.

use alloc::vec::Vec;

use crate::error::Error;

pub(crate) const MAGIC: [u8; 4] = *b"ELFN";
pub(crate) const VERSION: u8 = 1;
pub(crate) const HEADER_LEN: usize = 32;
pub(crate) const SELECT_STRIDE: usize = 256;

/// Read-only view over either native `u64` words or unaligned little-endian bytes.
#[derive(Clone, Copy)]
pub(crate) enum Words<'a> {
  Native(&'a [u64]),
  LeBytes(&'a [[u8; 8]]),
}

impl Words<'_> {
  #[inline(always)]
  pub(crate) fn len(self) -> usize {
    match self {
      Self::Native(s) => s.len(),
      Self::LeBytes(s) => s.len(),
    }
  }

  #[inline(always)]
  pub(crate) fn get(self, idx: usize) -> u64 {
    match self {
      Self::Native(s) => s[idx],
      Self::LeBytes(s) => u64::from_le_bytes(s[idx]),
    }
  }
}

pub(crate) struct Parsed<'a> {
  pub(crate) len: usize,
  pub(crate) low_bit: u8,
  pub(crate) lower: &'a [[u8; 8]],
  pub(crate) upper: &'a [[u8; 8]],
  pub(crate) select_index: &'a [[u8; 8]],
}

#[inline(always)]
pub(crate) const fn low_mask(low_bit: u8) -> u64 {
  if low_bit >= 64 {
    u64::MAX
  } else {
    (1u64 << low_bit) - 1
  }
}

#[inline(always)]
pub(crate) const fn safe_shr(val: u64, shift: u8) -> u64 {
  if shift >= 64 { 0 } else { val >> shift }
}

#[inline(always)]
pub(crate) const fn combine(hi: u64, lo: u64, low_bit: u8) -> u64 {
  if low_bit >= 64 {
    lo
  } else if low_bit == 0 {
    hi
  } else {
    (hi << low_bit) | lo
  }
}

#[inline(always)]
pub(crate) const fn calc_low_bit(max_val: u64, len: usize) -> u8 {
  if len == 0 {
    return 0;
  }
  let ratio = max_val / (len as u64);
  if ratio == 0 {
    0
  } else {
    (63 - ratio.leading_zeros()) as u8
  }
}

#[inline(always)]
pub(crate) fn lower_word_count(len: u64, low_bit: u8) -> Result<usize, Error> {
  let bits = len
    .checked_mul(low_bit as u64)
    .ok_or(Error::InvalidLayout)?;
  let words = bits.div_ceil(64);
  usize::try_from(words).map_err(|_| Error::InvalidLayout)
}

#[inline(always)]
pub(crate) fn select_sample_count(len: usize) -> usize {
  if len == 0 {
    0
  } else {
    len.div_ceil(SELECT_STRIDE)
  }
}

/// Returns the bit index (0..64) of the `rank`-th set bit in `word`.
#[inline(always)]
pub(crate) fn select_in_word(word: u64, mut rank: usize) -> usize {
  let mut pos = 0usize;
  let mut w = word;
  let lo32 = (w as u32).count_ones() as usize;
  if rank >= lo32 {
    rank -= lo32;
    w >>= 32;
    pos += 32;
  }
  let lo16 = (w as u16).count_ones() as usize;
  if rank >= lo16 {
    rank -= lo16;
    w >>= 16;
    pos += 16;
  }
  let lo8 = (w as u8).count_ones() as usize;
  if rank >= lo8 {
    rank -= lo8;
    w >>= 8;
    pos += 8;
  }
  let lo4 = (w & 0x0f).count_ones() as usize;
  if rank >= lo4 {
    rank -= lo4;
    w >>= 4;
    pos += 4;
  }
  let lo2 = (w & 0x03).count_ones() as usize;
  if rank >= lo2 {
    rank -= lo2;
    w >>= 2;
    pos += 2;
  }
  let lo1 = (w & 0x01) as usize;
  if rank >= lo1 {
    pos += 1;
  }
  pos
}

#[inline(always)]
pub(crate) fn lower_get(lower: Words<'_>, idx: usize, low_bit: u8) -> u64 {
  if low_bit == 0 {
    return 0;
  }
  if low_bit == 64 {
    return lower.get(idx);
  }
  let bit_pos = idx * (low_bit as usize);
  let word_idx = bit_pos >> 6;
  let shift = bit_pos & 63;
  let mask = low_mask(low_bit);
  let lo = lower.get(word_idx) >> shift;
  if shift + (low_bit as usize) <= 64 {
    lo & mask
  } else {
    let hi = lower.get(word_idx + 1) << (64 - shift);
    (lo | hi) & mask
  }
}

#[inline(always)]
pub(crate) fn pack_lower(lower: &mut [u64], bit_pos: &mut usize, lo: u64, low_bit: usize) {
  if low_bit == 0 {
    return;
  }
  let w = *bit_pos >> 6;
  let s = *bit_pos & 63;
  lower[w] |= lo << s;
  if s + low_bit > 64 {
    lower[w + 1] |= lo >> (64 - s);
  }
  *bit_pos += low_bit;
}

pub(crate) fn encode_header(
  out: &mut Vec<u8>,
  len: usize,
  low_bit: u8,
  upper_words: usize,
  select_len: usize,
) {
  out.extend_from_slice(&MAGIC);
  out.push(VERSION);
  out.push(low_bit);
  out.extend_from_slice(&0u16.to_le_bytes());
  out.extend_from_slice(&(len as u64).to_le_bytes());
  out.extend_from_slice(&(upper_words as u64).to_le_bytes());
  out.extend_from_slice(&(select_len as u64).to_le_bytes());
}

#[inline(always)]
fn read_u64_le(bytes: &[u8], off: usize) -> u64 {
  let mut arr = [0u8; 8];
  arr.copy_from_slice(&bytes[off..off + 8]);
  u64::from_le_bytes(arr)
}

/// Parses and strictly validates an Elias-Fano wire buffer without allocating.
pub(crate) fn validate_and_parse(buf: &[u8]) -> Result<Parsed<'_>, Error> {
  if buf.len() < HEADER_LEN {
    return Err(Error::Truncated);
  }
  if buf[0..4] != MAGIC || buf[4] != VERSION || buf[6..8] != [0, 0] {
    return Err(Error::InvalidFormat);
  }
  let low_bit = buf[5];
  if low_bit > 64 {
    return Err(Error::InvalidLayout);
  }
  let len_u64 = read_u64_le(buf, 8);
  let upper_words_u64 = read_u64_le(buf, 16);
  let select_len_u64 = read_u64_le(buf, 24);

  if len_u64 == 0 {
    if low_bit != 0 || upper_words_u64 != 0 || select_len_u64 != 0 {
      return Err(Error::InvalidLayout);
    }
    if buf.len() != HEADER_LEN {
      return Err(Error::InvalidLayout);
    }
    return Ok(Parsed {
      len: 0,
      low_bit: 0,
      lower: &[],
      upper: &[],
      select_index: &[],
    });
  }

  let len = usize::try_from(len_u64).map_err(|_| Error::InvalidLayout)?;
  let lower_words = lower_word_count(len_u64, low_bit)?;
  let upper_words = usize::try_from(upper_words_u64).map_err(|_| Error::InvalidLayout)?;
  let select_len = usize::try_from(select_len_u64).map_err(|_| Error::InvalidLayout)?;

  if upper_words == 0 || select_len != select_sample_count(len) {
    return Err(Error::InvalidLayout);
  }

  let lower_bytes = lower_words.checked_mul(8).ok_or(Error::InvalidLayout)?;
  let upper_bytes = upper_words.checked_mul(8).ok_or(Error::InvalidLayout)?;
  let select_bytes = select_len.checked_mul(8).ok_or(Error::InvalidLayout)?;
  let payload_bytes = lower_bytes
    .checked_add(upper_bytes)
    .and_then(|v| v.checked_add(select_bytes))
    .ok_or(Error::InvalidLayout)?;
  let total_bytes = HEADER_LEN
    .checked_add(payload_bytes)
    .ok_or(Error::InvalidLayout)?;

  if buf.len() < total_bytes {
    return Err(Error::Truncated);
  }
  if buf.len() > total_bytes {
    return Err(Error::InvalidLayout);
  }

  let p0 = HEADER_LEN;
  let p1 = p0 + lower_bytes;
  let p2 = p1 + upper_bytes;
  let p3 = p2 + select_bytes;

  let (lower, _) = buf[p0..p1].as_chunks::<8>();
  let (upper, _) = buf[p1..p2].as_chunks::<8>();
  let (select_index, _) = buf[p2..p3].as_chunks::<8>();

  validate_invariants(
    len,
    low_bit,
    Words::LeBytes(lower),
    Words::LeBytes(upper),
    Words::LeBytes(select_index),
  )?;

  Ok(Parsed {
    len,
    low_bit,
    lower,
    upper,
    select_index,
  })
}

/// Verifies bit counts, canonical padding, select samples, overflow bounds, and monotonicity.
fn validate_invariants(
  len: usize,
  low_bit: u8,
  lower: Words<'_>,
  upper: Words<'_>,
  select_index: Words<'_>,
) -> Result<(), Error> {
  let upper_words = upper.len();
  if upper.get(upper_words - 1) == 0 {
    return Err(Error::InvalidLayout);
  }

  // Ensure unused high bits in the final lower word are zero.
  if low_bit > 0 && low_bit < 64 {
    let rem_bits = ((len as u64) * (low_bit as u64)) & 63;
    if rem_bits != 0 {
      let last = lower.get(lower.len() - 1);
      if (last >> rem_bits) != 0 {
        return Err(Error::InvalidLayout);
      }
    }
  }

  let max_high_allowed = if low_bit == 64 {
    0u64
  } else {
    u64::MAX >> low_bit
  };

  let mut seen = 0usize;
  let mut next_sample_idx = 0usize;
  let mut next_sample_rank = 0usize;
  let mut prev_val = 0u64;
  let mut has_prev = false;

  for w_idx in 0..upper_words {
    let mut w = upper.get(w_idx);
    let base = w_idx.checked_mul(64).ok_or(Error::InvalidLayout)?;
    while w != 0 {
      let tz = w.trailing_zeros() as usize;
      w &= w - 1;
      let pos = base.checked_add(tz).ok_or(Error::InvalidLayout)?;
      if seen >= len {
        return Err(Error::InvalidLayout);
      }
      if seen == next_sample_rank {
        if next_sample_idx >= select_index.len() || select_index.get(next_sample_idx) != pos as u64
        {
          return Err(Error::InvalidLayout);
        }
        next_sample_idx += 1;
        next_sample_rank = next_sample_idx.saturating_mul(SELECT_STRIDE);
      }
      let hi = (pos - seen) as u64;
      if hi > max_high_allowed {
        return Err(Error::InvalidLayout);
      }
      let lo = lower_get(lower, seen, low_bit);
      let val = combine(hi, lo, low_bit);
      if has_prev && val < prev_val {
        return Err(Error::InvalidLayout);
      }
      prev_val = val;
      has_prev = true;
      seen += 1;
    }
  }

  if seen != len || next_sample_idx != select_index.len() {
    return Err(Error::InvalidLayout);
  }
  Ok(())
}

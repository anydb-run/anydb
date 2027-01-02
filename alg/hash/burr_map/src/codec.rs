//! Strict versioned wire encoding and decoding.

use alloc::vec::Vec;

use crate::{
  error::Error,
  hash::mask_for_bits,
  layer::{Layer, MAX_LAYERS, bucket_count, bump_byte_len, data_byte_len},
};

pub(crate) const MAGIC: [u8; 4] = *b"BURR";
pub(crate) const VERSION: u8 = 1;
pub(crate) const HEADER_BYTES: usize = 16;
pub(crate) const LAYER_HEADER_BYTES: usize = 12;

/// Parsed zero-copy view of one Ribbon layer inside a wire buffer.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RawLayer<'a> {
  pub(crate) seed: u64,
  pub(crate) slot_n: u32,
  pub(crate) bump: &'a [u8],
  pub(crate) data: &'a [u8],
}

impl<'a> RawLayer<'a> {
  pub(crate) const fn empty() -> Self {
    Self {
      seed: 0,
      slot_n: 0,
      bump: &[],
      data: &[],
    }
  }
}

/// Validated zero-copy wire structure.
pub(crate) struct ParsedWire<'a> {
  pub(crate) len: u32,
  pub(crate) bits: u8,
  pub(crate) layer_n: u8,
  pub(crate) layer_li: [RawLayer<'a>; MAX_LAYERS],
  pub(crate) fallback_n: u32,
  pub(crate) fallback: &'a [u8],
}

/// Value width in bytes inside the fallback array (`1..=8`).
#[inline(always)]
pub(crate) const fn fallback_val_bytes(bits: u8) -> usize {
  (bits as usize).div_ceil(8)
}

/// Serialized size of one fallback entry in bytes.
#[inline(always)]
pub(crate) const fn fallback_entry_bytes(bits: u8) -> usize {
  8 + fallback_val_bytes(bits)
}

/// Computes the exact serialized wire length for the given layers, fallback count, and bit width.
pub(crate) fn encoded_len(layer_li: &[Layer], fallback_bytes: usize) -> usize {
  let mut total = HEADER_BYTES;
  for layer in layer_li {
    total += LAYER_HEADER_BYTES + layer.bump.len() + layer.data.len();
  }
  total + fallback_bytes
}

/// Packs sorted `(hash, val)` fallback pairs into canonical wire bytes.
pub(crate) fn encode_fallback(fallback_li: &[(u64, u64)], bits: u8) -> Vec<u8> {
  let val_bytes = fallback_val_bytes(bits);
  let mask = mask_for_bits(bits);
  let mut out = Vec::with_capacity(fallback_li.len() * (8 + val_bytes));
  for &(hash, val) in fallback_li {
    out.extend_from_slice(&hash.to_le_bytes());
    let vb = (val & mask).to_le_bytes();
    out.extend_from_slice(&vb[..val_bytes]);
  }
  out
}

/// Encodes map components into the canonical versioned wire format.
pub(crate) fn encode_wire(
  len: u32,
  bits: u8,
  layer_li: &[Layer],
  fallback_n: u32,
  fallback: &[u8],
) -> Vec<u8> {
  let mut out = Vec::with_capacity(encoded_len(layer_li, fallback.len()));
  out.extend_from_slice(&MAGIC);
  out.push(VERSION);
  out.push(bits);
  out.push(layer_li.len() as u8);
  out.push(0); // reserved flags byte
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(&fallback_n.to_le_bytes());

  for layer in layer_li {
    out.extend_from_slice(&layer.seed.to_le_bytes());
    out.extend_from_slice(&layer.slot_n.to_le_bytes());
    out.extend_from_slice(&layer.bump);
    out.extend_from_slice(&layer.data);
  }

  out.extend_from_slice(fallback);
  out
}

/// Validates and borrows every section of a wire buffer with zero heap allocation.
pub(crate) fn parse_wire(buf: &[u8]) -> Result<ParsedWire<'_>, Error> {
  if buf.len() < HEADER_BYTES {
    return Err(Error::Truncated);
  }
  if buf[0..4] != MAGIC {
    return Err(Error::InvalidFormat);
  }
  if buf[4] != VERSION {
    return Err(Error::InvalidFormat);
  }
  let bits = buf[5];
  if bits == 0 || bits > 64 {
    return Err(Error::InvalidBits);
  }
  let layer_n = buf[6];
  if usize::from(layer_n) > MAX_LAYERS {
    return Err(Error::InvalidLayout);
  }
  if buf[7] != 0 {
    return Err(Error::InvalidFormat);
  }
  let len = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
  let fallback_n = u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]);

  if len == 0 {
    if layer_n != 0 || fallback_n != 0 {
      return Err(Error::InvalidLayout);
    }
    if buf.len() != HEADER_BYTES {
      return Err(Error::InvalidFormat);
    }
    return Ok(ParsedWire {
      len: 0,
      bits,
      layer_n: 0,
      layer_li: [RawLayer::empty(); MAX_LAYERS],
      fallback_n: 0,
      fallback: &[],
    });
  }

  if (layer_n == 0 && fallback_n != len) || fallback_n > len {
    return Err(Error::InvalidLayout);
  }

  let mut cursor = HEADER_BYTES;
  let mut layer_li = [RawLayer::empty(); MAX_LAYERS];

  for slot in &mut layer_li[..usize::from(layer_n)] {
    let hdr_end = cursor
      .checked_add(LAYER_HEADER_BYTES)
      .ok_or(Error::Truncated)?;
    let hdr = buf.get(cursor..hdr_end).ok_or(Error::Truncated)?;
    let seed = u64::from_le_bytes([
      hdr[0], hdr[1], hdr[2], hdr[3], hdr[4], hdr[5], hdr[6], hdr[7],
    ]);
    let slot_n = u32::from_le_bytes([hdr[8], hdr[9], hdr[10], hdr[11]]);
    if slot_n == 0 {
      return Err(Error::InvalidLayout);
    }
    cursor = hdr_end;

    let bump_n = bump_byte_len(slot_n);
    let bump_end = cursor.checked_add(bump_n).ok_or(Error::Truncated)?;
    let bump = buf.get(cursor..bump_end).ok_or(Error::Truncated)?;
    // Canonical padding: an odd bucket count leaves the top nibble zero.
    if !bucket_count(slot_n).is_multiple_of(2)
      && let Some(&last) = bump.last()
      && last & 0xF0 != 0
    {
      return Err(Error::InvalidFormat);
    }
    cursor = bump_end;

    let data_n = data_byte_len(slot_n, bits).ok_or(Error::InvalidLayout)?;
    let data_end = cursor.checked_add(data_n).ok_or(Error::Truncated)?;
    let data = buf.get(cursor..data_end).ok_or(Error::Truncated)?;
    // Canonical padding: unused high bits in the final data byte must be zero.
    let total_bits = (slot_n as u64)
      .checked_mul(u64::from(bits))
      .ok_or(Error::InvalidLayout)?;
    let rem_bits = (total_bits & 7) as u8;
    if rem_bits != 0
      && let Some(&last) = data.last()
      && last & !((1u8 << rem_bits) - 1) != 0
    {
      return Err(Error::InvalidFormat);
    }
    cursor = data_end;

    *slot = RawLayer {
      seed,
      slot_n,
      bump,
      data,
    };
  }

  let entry_bytes = fallback_entry_bytes(bits);
  let fallback_bytes = (fallback_n as usize)
    .checked_mul(entry_bytes)
    .ok_or(Error::InvalidLayout)?;
  let fallback_end = cursor.checked_add(fallback_bytes).ok_or(Error::Truncated)?;
  let fallback = buf.get(cursor..fallback_end).ok_or(Error::Truncated)?;
  if fallback_end != buf.len() {
    return Err(Error::InvalidFormat);
  }

  // Validate fallback hashes are strictly ascending and values fit in `bits`.
  let val_bytes = fallback_val_bytes(bits);
  let mask = mask_for_bits(bits);
  let mut prev_hash = 0u64;
  for i in 0..fallback_n as usize {
    let off = i * entry_bytes;
    let entry = &fallback[off..off + entry_bytes];
    let hash = u64::from_le_bytes([
      entry[0], entry[1], entry[2], entry[3], entry[4], entry[5], entry[6], entry[7],
    ]);
    if i > 0 && hash <= prev_hash {
      return Err(Error::InvalidLayout);
    }
    prev_hash = hash;
    let val = decode_fallback_val(&entry[8..8 + val_bytes]);
    if val & !mask != 0 {
      return Err(Error::InvalidFormat);
    }
  }

  Ok(ParsedWire {
    len,
    bits,
    layer_n,
    layer_li,
    fallback_n,
    fallback,
  })
}

/// Decodes a little-endian fallback value from `1..=8` bytes.
#[inline(always)]
pub(crate) fn decode_fallback_val(bytes: &[u8]) -> u64 {
  let mut buf = [0u8; 8];
  let take = bytes.len().min(8);
  buf[..take].copy_from_slice(&bytes[..take]);
  u64::from_le_bytes(buf)
}

/// Binary-searches the packed zero-copy fallback slice for `hash`.
#[inline]
pub(crate) fn lookup_fallback_raw(
  fallback: &[u8],
  fallback_n: u32,
  bits: u8,
  hash: u64,
) -> Option<u64> {
  if fallback_n == 0 {
    return None;
  }
  let val_bytes = fallback_val_bytes(bits);
  let entry_bytes = 8 + val_bytes;
  let mut lo = 0usize;
  let mut hi = fallback_n as usize;
  while lo < hi {
    let mid = lo + ((hi - lo) >> 1);
    let off = mid * entry_bytes;
    let entry = &fallback[off..off + entry_bytes];
    let h = u64::from_le_bytes([
      entry[0], entry[1], entry[2], entry[3], entry[4], entry[5], entry[6], entry[7],
    ]);
    if h < hash {
      lo = mid + 1;
    } else if h > hash {
      hi = mid;
    } else {
      return Some(decode_fallback_val(&entry[8..8 + val_bytes]));
    }
  }
  None
}

//! Strict versioned wire format for serialized PtrHash tables.

use alloc::vec::Vec;

use eliasfano::EliasFanoRef;

use crate::error::Error;

pub(crate) const MAGIC: [u8; 4] = *b"PTMH";
pub(crate) const VERSION: u8 = 1;
pub(crate) const HEADER_LEN: usize = 48;

/// Maximum bucket count allowed so exact 60/30 integer slopes stay in `u64`.
const MAX_BUCKET_COUNT: u64 = u64::MAX / 2;

/// Validated zero-copy parse result over wire bytes.
pub(crate) struct Parsed<'a> {
  pub(crate) len: usize,
  pub(crate) bucket_count: usize,
  pub(crate) slot_count: usize,
  pub(crate) seed: u64,
  pub(crate) pilot_li: &'a [u8],
  pub(crate) remap: EliasFanoRef<'a>,
}

/// Appends the 48-byte little-endian header to `out`.
pub(crate) fn encode_header(
  out: &mut Vec<u8>,
  len: usize,
  bucket_count: usize,
  slot_count: usize,
  seed: u64,
  remap_len: usize,
) {
  out.extend_from_slice(&MAGIC);
  out.push(VERSION);
  out.push(0);
  out.extend_from_slice(&0u16.to_le_bytes());
  out.extend_from_slice(&(len as u64).to_le_bytes());
  out.extend_from_slice(&(bucket_count as u64).to_le_bytes());
  out.extend_from_slice(&(slot_count as u64).to_le_bytes());
  out.extend_from_slice(&seed.to_le_bytes());
  out.extend_from_slice(&(remap_len as u64).to_le_bytes());
}

#[inline]
fn read_u64_le(buf: &[u8], off: usize) -> Result<u64, Error> {
  let slice = buf.get(off..off + 8).ok_or(Error::Truncated)?;
  let bytes: [u8; 8] = slice.try_into().map_err(|_| Error::Truncated)?;
  Ok(u64::from_le_bytes(bytes))
}

/// Strictly validates header fields, byte boundaries, and embedded Elias-Fano remap data.
pub(crate) fn validate_and_parse(buf: &[u8]) -> Result<Parsed<'_>, Error> {
  if buf.len() < HEADER_LEN {
    return Err(Error::Truncated);
  }
  if buf[0..4] != MAGIC || buf[4] != VERSION || buf[5] != 0 || buf[6] != 0 || buf[7] != 0 {
    return Err(Error::InvalidFormat);
  }

  let len_u64 = read_u64_le(buf, 8)?;
  let bucket_u64 = read_u64_le(buf, 16)?;
  let slot_u64 = read_u64_le(buf, 24)?;
  let seed = read_u64_le(buf, 32)?;
  let remap_len_u64 = read_u64_le(buf, 40)?;

  if bucket_u64 > MAX_BUCKET_COUNT {
    return Err(Error::InvalidLayout);
  }

  let len = usize::try_from(len_u64).map_err(|_| Error::InvalidLayout)?;
  let bucket_count = usize::try_from(bucket_u64).map_err(|_| Error::InvalidLayout)?;
  let slot_count = usize::try_from(slot_u64).map_err(|_| Error::InvalidLayout)?;
  let remap_len = usize::try_from(remap_len_u64).map_err(|_| Error::InvalidLayout)?;

  let pilot_end = HEADER_LEN
    .checked_add(bucket_count)
    .ok_or(Error::InvalidLayout)?;
  let total_len = pilot_end
    .checked_add(remap_len)
    .ok_or(Error::InvalidLayout)?;

  if buf.len() < total_len {
    return Err(Error::Truncated);
  }
  if buf.len() != total_len {
    return Err(Error::InvalidLayout);
  }

  let pilot_li = &buf[HEADER_LEN..pilot_end];
  let remap_byte = &buf[pilot_end..total_len];
  let remap_view = EliasFanoRef::from_bytes(remap_byte).map_err(|err| match err {
    eliasfano::Error::Truncated => Error::Truncated,
    _ => Error::InvalidLayout,
  })?;

  match len {
    0 => {
      if bucket_count != 0 || slot_count != 0 || seed != 0 || !remap_view.is_empty() {
        return Err(Error::InvalidLayout);
      }
    }
    1 => {
      if bucket_count != 0 || slot_count != 1 || seed != 0 || !remap_view.is_empty() {
        return Err(Error::InvalidLayout);
      }
    }
    _ => {
      if bucket_count == 0 || slot_count < len {
        return Err(Error::InvalidLayout);
      }
      let overflow_cap = slot_count - len;
      if remap_view.len() > overflow_cap {
        return Err(Error::InvalidLayout);
      }
      if let Some(max_val) = remap_view.max_val()
        && max_val >= len_u64
      {
        return Err(Error::InvalidLayout);
      }
    }
  }

  Ok(Parsed {
    len,
    bucket_count,
    slot_count,
    seed,
    pilot_li,
    remap: remap_view,
  })
}

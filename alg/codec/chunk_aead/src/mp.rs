//! Packed multipart container header (`CHKMP001`) and CRC32C trailing index (`CHKIDX01`).

use crc32c_simd::Crc32cHasher;

use crate::error::Error;

/// Magic bytes identifying a packed multipart container header.
pub const MP_MAGIC: &[u8; 8] = b"CHKMP001";

/// Magic bytes identifying the trailing multipart directory footer.
pub const IDX_MAGIC: &[u8; 8] = b"CHKIDX01";

/// Minimum header length in bytes (`magic(8) || tag_len(2)`).
pub const MP_MIN_HDR_LEN: usize = 10;

/// Fixed disk byte width of each part record in `CHKIDX01` (`part_num(4) || stored_len(8) || plain_len(8)`).
pub const MP_ENTRY_LEN: usize = 20;

/// Fixed byte width of the trailing footer (`index_off(8) || part_cnt(4) || crc(4) || magic(8)`).
pub const MP_TRAILER_LEN: usize = 24;

/// Directory entry locating one encrypted part inside a tightly packed sequential container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartSpan {
  /// Caller-assigned strictly increasing 1-based part number (`>= 1`).
  pub part_num: u32,
  /// Byte offset of the part payload inside the packed container (derived sequentially on decode).
  pub data_off: u64,
  /// Byte length of the stored sealed part payload.
  pub stored_len: u64,
  /// Cumulative plaintext byte offset of this part in the assembled object (derived on decode).
  pub plain_off: u64,
  /// Plaintext byte length of this part.
  pub plain_len: u64,
}

/// Decoded 24-byte trailing directory pointer and integrity checksum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MpTrailer {
  /// Byte offset where the serialized [`PartSpan`] table begins.
  pub index_off: u64,
  /// Number of [`PartSpan`] entries in the index table.
  pub part_cnt: u32,
  /// Castagnoli CRC32C covering the container header, index table, `index_off`, and `part_cnt`.
  pub index_crc: u32,
}

#[inline]
fn take_be_u16(cur: &mut &[u8]) -> Result<u16, Error> {
  let (head, rest) = cur.split_at_checked(2).ok_or(Error::Truncated)?;
  let arr: [u8; 2] = head.try_into().map_err(|_| Error::Truncated)?;
  *cur = rest;
  Ok(u16::from_be_bytes(arr))
}

#[inline]
fn take_be_u32(cur: &mut &[u8]) -> Result<u32, Error> {
  let (head, rest) = cur.split_at_checked(4).ok_or(Error::Truncated)?;
  let arr: [u8; 4] = head.try_into().map_err(|_| Error::Truncated)?;
  *cur = rest;
  Ok(u32::from_be_bytes(arr))
}

#[inline]
fn take_be_u64(cur: &mut &[u8]) -> Result<u64, Error> {
  let (head, rest) = cur.split_at_checked(8).ok_or(Error::Truncated)?;
  let arr: [u8; 8] = head.try_into().map_err(|_| Error::Truncated)?;
  *cur = rest;
  Ok(u64::from_be_bytes(arr))
}

#[inline]
fn compute_index_crc(hdr_bytes: &[u8], index_bytes: &[u8], index_off: u64, part_cnt: u32) -> u32 {
  let mut hasher = Crc32cHasher::new();
  hasher.update(hdr_bytes);
  hasher.update(index_bytes);
  hasher.update(&index_off.to_be_bytes());
  hasher.update(&part_cnt.to_be_bytes());
  hasher.finalize()
}

/// Encodes the variable-length multipart container header (`magic || tag_len || tag`).
pub fn encode_mp_header(tag: &[u8]) -> Result<Vec<u8>, Error> {
  let tag_len = u16::try_from(tag.len()).map_err(|_| Error::TagTooLong)?;
  let mut hdr = Vec::with_capacity(MP_MIN_HDR_LEN + usize::from(tag_len));
  hdr.extend_from_slice(MP_MAGIC);
  hdr.extend_from_slice(&tag_len.to_be_bytes());
  hdr.extend_from_slice(tag);
  Ok(hdr)
}

/// Computes the full byte length of a multipart header from a `>= 10`-byte prefix.
pub fn mp_header_len(prefix: &[u8]) -> Result<usize, Error> {
  let Some(magic) = prefix.get(..8) else {
    return Err(Error::Truncated);
  };
  if magic != MP_MAGIC.as_slice() {
    return Err(Error::InvalidHeader);
  }
  let mut cur = &prefix[8..];
  let tag_len = usize::from(take_be_u16(&mut cur)?);
  MP_MIN_HDR_LEN
    .checked_add(tag_len)
    .ok_or(Error::ArithmeticOverflow)
}

/// Decodes a multipart header, borrowing `(tag, hdr_len)` from `raw`.
pub fn decode_mp_header(raw: &[u8]) -> Result<(&[u8], usize), Error> {
  let hdr_len = mp_header_len(raw)?;
  if raw.len() < hdr_len {
    return Err(Error::Truncated);
  }
  Ok((&raw[MP_MIN_HDR_LEN..hdr_len], hdr_len))
}

/// Serializes the compact 20B-per-part directory table followed by the 24-byte CRC32C trailer.
///
/// The checksum binds the full `CHKMP001` `hdr_bytes`, the serialized index records, `index_off`,
/// and `part_cnt`, while enforcing contiguous tightly packed offsets without unreferenced gaps.
pub fn encode_mp_index_trailer(
  hdr_bytes: &[u8],
  entries: &[PartSpan],
  index_off: u64,
) -> Result<Vec<u8>, Error> {
  let (_, hdr_len) = decode_mp_header(hdr_bytes)?;
  if hdr_bytes.len() != hdr_len {
    return Err(Error::InvalidHeader);
  }
  let part_cnt = u32::try_from(entries.len()).map_err(|_| Error::ArithmeticOverflow)?;

  let idx_bytes_len = entries
    .len()
    .checked_mul(MP_ENTRY_LEN)
    .ok_or(Error::ArithmeticOverflow)?;
  let total_len = idx_bytes_len
    .checked_add(MP_TRAILER_LEN)
    .ok_or(Error::ArithmeticOverflow)?;

  let mut out = Vec::with_capacity(total_len);
  let mut expected_data_off = hdr_len as u64;
  let mut expected_plain_off = 0u64;
  let mut prev_part_num = 0u32;

  for e in entries {
    let data_end = expected_data_off
      .checked_add(e.stored_len)
      .ok_or(Error::ArithmeticOverflow)?;
    if e.part_num <= prev_part_num
      || e.data_off != expected_data_off
      || e.plain_off != expected_plain_off
    {
      return Err(Error::CorruptIndex);
    }
    prev_part_num = e.part_num;
    expected_data_off = data_end;
    expected_plain_off = expected_plain_off
      .checked_add(e.plain_len)
      .ok_or(Error::ArithmeticOverflow)?;

    out.extend_from_slice(&e.part_num.to_be_bytes());
    out.extend_from_slice(&e.stored_len.to_be_bytes());
    out.extend_from_slice(&e.plain_len.to_be_bytes());
  }
  if expected_data_off != index_off {
    return Err(Error::CorruptIndex);
  }

  let index_crc = compute_index_crc(hdr_bytes, &out, index_off, part_cnt);
  out.extend_from_slice(&index_off.to_be_bytes());
  out.extend_from_slice(&part_cnt.to_be_bytes());
  out.extend_from_slice(&index_crc.to_be_bytes());
  out.extend_from_slice(IDX_MAGIC);
  Ok(out)
}

/// Validates and decodes the 24-byte trailing footer against container bounds and `max_parts`.
pub fn decode_mp_trailer(
  trailer: &[u8],
  total_blob_len: u64,
  min_index_off: u64,
  max_parts: u32,
) -> Result<MpTrailer, Error> {
  if trailer.len() != MP_TRAILER_LEN || trailer.get(16..24) != Some(IDX_MAGIC.as_slice()) {
    return Err(Error::InvalidTrailer);
  }
  let mut cur = &trailer[..16];
  let index_off = take_be_u64(&mut cur)?;
  let part_cnt = take_be_u32(&mut cur)?;
  let index_crc = take_be_u32(&mut cur)?;
  if part_cnt > max_parts {
    return Err(Error::TooManyParts {
      count: part_cnt,
      max_parts,
    });
  }
  let index_bytes_len = u64::from(part_cnt)
    .checked_mul(MP_ENTRY_LEN as u64)
    .ok_or(Error::ArithmeticOverflow)?;
  let expect_total = index_off
    .checked_add(index_bytes_len)
    .and_then(|v| v.checked_add(MP_TRAILER_LEN as u64))
    .ok_or(Error::ArithmeticOverflow)?;
  if index_off < min_index_off || expect_total != total_blob_len {
    return Err(Error::InvalidTrailer);
  }
  Ok(MpTrailer {
    index_off,
    part_cnt,
    index_crc,
  })
}

/// Verifies consistency between a `CHKMP001` header and a decoded [`MpTrailer`], returning `(tag, hdr_len)`.
pub fn verify_mp_header_trailer<'a>(
  hdr_bytes: &'a [u8],
  trailer: &MpTrailer,
) -> Result<(&'a [u8], usize), Error> {
  let (tag, hdr_len) = decode_mp_header(hdr_bytes)?;
  if hdr_bytes.len() != hdr_len || (hdr_len as u64) > trailer.index_off {
    return Err(Error::InvalidTrailer);
  }
  Ok((tag, hdr_len))
}

/// Verifies the header/trailer link and CRC32C, then decodes and reconstructs tightly packed [`PartSpan`] records.
pub fn decode_mp_index(
  hdr_bytes: &[u8],
  index_bytes: &[u8],
  trailer: &MpTrailer,
) -> Result<Vec<PartSpan>, Error> {
  let (_, hdr_len) = verify_mp_header_trailer(hdr_bytes, trailer)?;
  let expect_len = (trailer.part_cnt as usize)
    .checked_mul(MP_ENTRY_LEN)
    .ok_or(Error::ArithmeticOverflow)?;
  if index_bytes.len() != expect_len {
    return Err(Error::CorruptIndex);
  }
  let actual_crc = compute_index_crc(hdr_bytes, index_bytes, trailer.index_off, trailer.part_cnt);
  if actual_crc != trailer.index_crc {
    return Err(Error::CorruptIndex);
  }

  let mut entries = Vec::with_capacity(trailer.part_cnt as usize);
  let mut data_off = hdr_len as u64;
  let mut plain_off = 0u64;
  let mut prev_part_num = 0u32;
  let mut cur = index_bytes;

  for _ in 0..trailer.part_cnt as usize {
    let part_num = take_be_u32(&mut cur)?;
    let stored_len = take_be_u64(&mut cur)?;
    let plain_len = take_be_u64(&mut cur)?;
    let data_end = data_off
      .checked_add(stored_len)
      .ok_or(Error::ArithmeticOverflow)?;
    if part_num <= prev_part_num || data_end > trailer.index_off {
      return Err(Error::CorruptIndex);
    }
    let next_plain_off = plain_off
      .checked_add(plain_len)
      .ok_or(Error::ArithmeticOverflow)?;
    entries.push(PartSpan {
      part_num,
      data_off,
      stored_len,
      plain_off,
      plain_len,
    });
    prev_part_num = part_num;
    data_off = data_end;
    plain_off = next_plain_off;
  }

  if data_off != trailer.index_off {
    return Err(Error::CorruptIndex);
  }
  Ok(entries)
}

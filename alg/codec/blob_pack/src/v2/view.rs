//! Zero-copy borrowed index view, pack reader, and needle decoder for `BLPK v2`.

use alloc::vec;

use crc32c_simd::{crc32c, crc32c_append};
use eliasfano::EliasFanoRef;
use ptr_mph::PtrMphRef;
use zerocopy::FromBytes;

use super::format::{
  INDEX_V2_HDR_LEN, NEEDLE_HDR_V2_LEN, NeedleAlgFlags, NeedleHdrV2, NeedleSpanV2,
  PACK_FLAG_COMPRESSED_NEEDLES, PACK_FLAG_ENCRYPTED_NEEDLES, PACK_INCOMPAT_NEEDLE_ALG,
  PackTrailerV2, RawNeedleHdrV2, TRAILER_V2_LEN, padded_needle_len_v2,
};
use crate::{
  error::Error,
  format::{packed_table_bytes, read_le_u32, read_le_u64, read_packed_u32, slot_bits},
};

const SEEN_STACK_WORDS: usize = 256;

/// Validates CRC32C, reserved field, and identity of a single `BLPK v2` needle record.
pub fn decode_needle_record_v2(
  raw: &[u8],
  expected_blob_id: u64,
  expected_raw_len: u32,
  expected_stored_len: u32,
) -> Result<(NeedleHdrV2, &[u8]), Error> {
  let expected_total = NEEDLE_HDR_V2_LEN
    .checked_add(expected_stored_len as usize)
    .ok_or(Error::LimitExceeded)?;
  let record = raw.get(..expected_total).ok_or(Error::Truncated)?;
  let raw_hdr =
    RawNeedleHdrV2::ref_from_bytes(&record[..NEEDLE_HDR_V2_LEN]).map_err(|_| Error::Truncated)?;
  let payload = &record[NEEDLE_HDR_V2_LEN..expected_total];
  let actual_crc = crc32c_append(crc32c(&record[..20]), payload);
  if actual_crc != raw_hdr.crc32c.get() {
    return Err(Error::ChecksumMismatch);
  }
  if raw_hdr.reserved.get() != 0 {
    return Err(Error::InvalidFormat);
  }
  let hdr = NeedleHdrV2 {
    blob_id: raw_hdr.blob_id.get(),
    raw_len: raw_hdr.raw_len.get(),
    stored_len: raw_hdr.stored_len.get(),
    alg_flags: NeedleAlgFlags(raw_hdr.alg_flags.get()),
    crc32c: raw_hdr.crc32c.get(),
  };
  if hdr.blob_id != expected_blob_id
    || hdr.raw_len != expected_raw_len
    || hdr.stored_len != expected_stored_len
  {
    return Err(Error::BlobIdMismatch);
  }
  if !hdr.alg_flags.is_consistent() {
    return Err(Error::InvalidFormat);
  }
  Ok((hdr, payload))
}

/// Validates CRC32C, reserved field, identity, and index-matched `alg_flags` of a `BLPK v2` needle.
pub fn decode_needle_record_v2_checked(
  raw: &[u8],
  expected_blob_id: u64,
  expected_raw_len: u32,
  expected_stored_len: u32,
  expected_alg_flags: NeedleAlgFlags,
) -> Result<(NeedleHdrV2, &[u8]), Error> {
  let (hdr, payload) =
    decode_needle_record_v2(raw, expected_blob_id, expected_raw_len, expected_stored_len)?;
  if hdr.alg_flags != expected_alg_flags {
    return Err(Error::InvalidLayout);
  }
  Ok((hdr, payload))
}

fn validate_slot_bijection_v2(
  slot_to_phys: &[u8],
  entry_n: usize,
  phys_bits: u8,
  seen: &mut [u64],
) -> Result<(), Error> {
  for slot in 0..entry_n {
    let phys_idx = read_packed_u32(slot_to_phys, slot, phys_bits) as usize;
    if phys_idx >= entry_n {
      return Err(Error::InvalidLayout);
    }
    let word = &mut seen[phys_idx >> 6];
    let bit = 1_u64 << (phys_idx & 63);
    if (*word & bit) != 0 {
      return Err(Error::InvalidLayout);
    }
    *word |= bit;
  }
  Ok(())
}

/// Zero-copy borrowed index view for a `BLPK v2` pack volume.
#[derive(Clone, Copy)]
pub struct PackIndexRefV2<'a> {
  trailer: PackTrailerV2,
  mph: PtrMphRef<'a>,
  ef: EliasFanoRef<'a>,
  slot_to_phys: &'a [u8],
  raw_len_tab: &'a [u8],
  stored_len_tab: &'a [u8],
  alg_flags_tab: &'a [u8],
  phys_bits: u8,
  raw_len_bits: u8,
  stored_len_bits: u8,
  alg_bits: u8,
  min_raw_len: u32,
  min_stored_len: u32,
  base_alg_flags: u16,
}

impl<'a> PackIndexRefV2<'a> {
  /// Strictly validates the `v2` index CRC32C, MPHF, Elias-Fano, and bit-packed tables.
  pub fn from_parts(trailer: PackTrailerV2, index_byte: &'a [u8]) -> Result<Self, Error> {
    if crc32c(index_byte) != trailer.index_crc32c {
      return Err(Error::ChecksumMismatch);
    }
    if index_byte.len() < INDEX_V2_HDR_LEN {
      return Err(Error::Truncated);
    }
    let mph_len = read_le_u32(&index_byte[0..4])? as usize;
    let ef_len = read_le_u32(&index_byte[4..8])? as usize;
    let min_raw_len = read_le_u32(&index_byte[8..12])?;
    let min_stored_len = read_le_u32(&index_byte[12..16])?;
    let base_alg_flags = u16::from_le_bytes([index_byte[16], index_byte[17]]);
    let raw_len_bits = index_byte[18];
    let stored_len_bits = index_byte[19];
    let alg_bits = index_byte[20];
    if raw_len_bits > 32 || stored_len_bits > 32 || (alg_bits != 0 && alg_bits != 16) {
      return Err(Error::InvalidLayout);
    }
    if alg_bits == 0 && !NeedleAlgFlags(base_alg_flags).is_consistent() {
      return Err(Error::InvalidLayout);
    }
    if (trailer.incompat_flags & PACK_INCOMPAT_NEEDLE_ALG) == 0
      && (base_alg_flags != 0 || alg_bits != 0)
    {
      return Err(Error::InvalidLayout);
    }

    let entry_n = trailer.entry_n as usize;
    let phys_bits = slot_bits(entry_n);
    let slot_tab_len = packed_table_bytes(entry_n, phys_bits).ok_or(Error::LimitExceeded)?;
    let raw_tab_len = packed_table_bytes(entry_n, raw_len_bits).ok_or(Error::LimitExceeded)?;
    let stored_tab_len =
      packed_table_bytes(entry_n, stored_len_bits).ok_or(Error::LimitExceeded)?;
    let alg_tab_len = packed_table_bytes(entry_n, alg_bits).ok_or(Error::LimitExceeded)?;

    let mph_start = INDEX_V2_HDR_LEN;
    let mph_end = mph_start.checked_add(mph_len).ok_or(Error::InvalidLayout)?;
    let ef_end = mph_end.checked_add(ef_len).ok_or(Error::InvalidLayout)?;
    let slot_end = ef_end
      .checked_add(slot_tab_len)
      .ok_or(Error::InvalidLayout)?;
    let raw_end = slot_end
      .checked_add(raw_tab_len)
      .ok_or(Error::InvalidLayout)?;
    let stored_end = raw_end
      .checked_add(stored_tab_len)
      .ok_or(Error::InvalidLayout)?;
    let total_end = stored_end
      .checked_add(alg_tab_len)
      .ok_or(Error::InvalidLayout)?;
    if index_byte.len() != total_end {
      return Err(Error::InvalidLayout);
    }

    let mph =
      PtrMphRef::from_bytes(&index_byte[mph_start..mph_end]).map_err(|_| Error::InvalidLayout)?;
    let ef =
      EliasFanoRef::from_bytes(&index_byte[mph_end..ef_end]).map_err(|_| Error::InvalidLayout)?;
    if mph.len() != entry_n || ef.len() != entry_n {
      return Err(Error::InvalidLayout);
    }
    let slot_to_phys = &index_byte[ef_end..slot_end];
    let raw_len_tab = &index_byte[slot_end..raw_end];
    let stored_len_tab = &index_byte[raw_end..stored_end];
    let alg_flags_tab = &index_byte[stored_end..total_end];

    let seen_words = entry_n.div_ceil(64);
    if seen_words <= SEEN_STACK_WORDS {
      let mut seen = [0_u64; SEEN_STACK_WORDS];
      validate_slot_bijection_v2(slot_to_phys, entry_n, phys_bits, &mut seen[..seen_words])?;
    } else {
      let mut seen = vec![0_u64; seen_words];
      validate_slot_bijection_v2(slot_to_phys, entry_n, phys_bits, &mut seen)?;
    }

    let align = trailer.align();
    let mut prev_end = 0_u64;
    let mut any_comp = false;
    let mut any_enc = false;
    let mut any_nonzero_alg = false;
    for phys_idx in 0..entry_n {
      let unit = ef.get(phys_idx).ok_or(Error::InvalidLayout)?;
      let off = unit.checked_mul(align).ok_or(Error::InvalidLayout)?;
      let raw_delta = read_packed_u32(raw_len_tab, phys_idx, raw_len_bits);
      let _raw_len = min_raw_len
        .checked_add(raw_delta)
        .ok_or(Error::InvalidLayout)?;
      let stored_delta = read_packed_u32(stored_len_tab, phys_idx, stored_len_bits);
      let stored_len = min_stored_len
        .checked_add(stored_delta)
        .ok_or(Error::InvalidLayout)?;
      let entry_alg = if alg_bits == 0 {
        NeedleAlgFlags(base_alg_flags)
      } else {
        NeedleAlgFlags(read_packed_u32(alg_flags_tab, phys_idx, alg_bits) as u16)
      };
      if !entry_alg.is_consistent() {
        return Err(Error::InvalidLayout);
      }
      if entry_alg.comp_alg() != 0 {
        any_comp = true;
      }
      if entry_alg.enc_alg() != 0 {
        any_enc = true;
      }
      if entry_alg.0 != 0 {
        any_nonzero_alg = true;
      }
      let (padded, _) = padded_needle_len_v2(stored_len, trailer.align_shift)?;
      let rec_end = off.checked_add(padded).ok_or(Error::InvalidLayout)?;
      if off < prev_end || rec_end > trailer.index_offset {
        return Err(Error::InvalidLayout);
      }
      prev_end = rec_end;
    }
    if any_comp != ((trailer.flags & PACK_FLAG_COMPRESSED_NEEDLES) != 0)
      || any_enc != ((trailer.flags & PACK_FLAG_ENCRYPTED_NEEDLES) != 0)
      || (any_nonzero_alg && (trailer.incompat_flags & PACK_INCOMPAT_NEEDLE_ALG) == 0)
    {
      return Err(Error::InvalidLayout);
    }

    Ok(Self {
      trailer,
      mph,
      ef,
      slot_to_phys,
      raw_len_tab,
      stored_len_tab,
      alg_flags_tab,
      phys_bits,
      raw_len_bits,
      stored_len_bits,
      alg_bits,
      min_raw_len,
      min_stored_len,
      base_alg_flags,
    })
  }

  /// Returns the number of entries in this `v2` pack.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.trailer.entry_n as usize
  }

  /// Always `false` for valid packs.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.trailer.entry_n == 0
  }

  /// Locates `blob_id` in O(1), returning its physical needle span and algorithm flags.
  pub fn locate(&self, blob_id: u64) -> Option<NeedleSpanV2> {
    let slot = self.mph.index_hash(blob_id);
    let phys_idx = read_packed_u32(self.slot_to_phys, slot, self.phys_bits) as usize;
    self.span_at_phys(phys_idx)
  }

  /// Returns the span at physical append index `phys_idx`.
  pub fn span_at_phys(&self, phys_idx: usize) -> Option<NeedleSpanV2> {
    if phys_idx >= self.len() {
      return None;
    }
    let unit = self.ef.get(phys_idx)?;
    let offset = unit.checked_mul(self.trailer.align())?;
    let raw_len = self.min_raw_len.checked_add(read_packed_u32(
      self.raw_len_tab,
      phys_idx,
      self.raw_len_bits,
    ))?;
    let stored_len = self.min_stored_len.checked_add(read_packed_u32(
      self.stored_len_tab,
      phys_idx,
      self.stored_len_bits,
    ))?;
    let alg_bits = if self.alg_bits == 0 {
      self.base_alg_flags
    } else {
      read_packed_u32(self.alg_flags_tab, phys_idx, self.alg_bits) as u16
    };
    let record_len = u32::try_from(NEEDLE_HDR_V2_LEN)
      .ok()?
      .checked_add(stored_len)?;
    Some(NeedleSpanV2 {
      offset,
      raw_len,
      stored_len,
      alg_flags: NeedleAlgFlags(alg_bits),
      record_len,
    })
  }
}

/// Zero-copy borrowed reader over an entire `BLPK v2` pack volume.
#[derive(Clone, Copy)]
pub struct PackViewV2<'a> {
  body: &'a [u8],
  envelope: &'a [u8],
  trailer: PackTrailerV2,
  index: PackIndexRefV2<'a>,
}

impl<'a> PackViewV2<'a> {
  /// Validates the 64-byte trailer, index section, and optional envelope tail CRC32C.
  pub fn from_bytes(raw: &'a [u8]) -> Result<Self, Error> {
    if raw.len() < TRAILER_V2_LEN {
      return Err(Error::Truncated);
    }
    let trailer_off = raw.len() - TRAILER_V2_LEN;
    let trailer = PackTrailerV2::decode(&raw[trailer_off..])?;
    let env_len = trailer.envelope_len as usize;
    let env_off = trailer_off
      .checked_sub(env_len)
      .ok_or(Error::InvalidLayout)?;
    let idx_off = usize::try_from(trailer.index_offset).map_err(|_| Error::InvalidLayout)?;
    if idx_off >= env_off {
      return Err(Error::InvalidLayout);
    }
    let envelope = &raw[env_off..trailer_off];
    if env_len > 0 && crc32c(envelope) != trailer.envelope_crc32c {
      return Err(Error::ChecksumMismatch);
    }
    let index = PackIndexRefV2::from_parts(trailer, &raw[idx_off..env_off])?;
    Ok(Self {
      body: &raw[..idx_off],
      envelope,
      trailer,
      index,
    })
  }

  /// Returns the validated `BLPK v2` trailer.
  #[inline]
  #[must_use]
  pub const fn trailer(&self) -> PackTrailerV2 {
    self.trailer
  }

  /// Returns the validated `BLPK v2` index view.
  #[inline]
  #[must_use]
  pub const fn index(&self) -> PackIndexRefV2<'a> {
    self.index
  }

  /// Returns the verified pack-level envelope tail bytes when present.
  #[inline]
  #[must_use]
  pub const fn envelope(&self) -> Option<&'a [u8]> {
    if self.envelope.is_empty() {
      None
    } else {
      Some(self.envelope)
    }
  }

  /// Looks up `blob_id`, verifies full-needle CRC32C, and returns `(NeedleHdrV2, stored_payload)`.
  pub fn get(&self, blob_id: u64) -> Result<Option<(NeedleHdrV2, &'a [u8])>, Error> {
    let Some(span) = self.index.locate(blob_id) else {
      return Ok(None);
    };
    let start = usize::try_from(span.offset).map_err(|_| Error::InvalidLayout)?;
    let end = start
      .checked_add(span.record_len as usize)
      .ok_or(Error::InvalidLayout)?;
    let slice = self.body.get(start..end).ok_or(Error::Truncated)?;
    match decode_needle_record_v2_checked(
      slice,
      blob_id,
      span.raw_len,
      span.stored_len,
      span.alg_flags,
    ) {
      Ok(res) => Ok(Some(res)),
      Err(Error::BlobIdMismatch) => Ok(None),
      Err(err) => Err(err),
    }
  }

  /// Reads `(blob_id, raw_len, stored_len)` from a 24-byte needle header prefix.
  pub fn peek_needle_id(hdr_bytes: &[u8]) -> Result<(u64, u32, u32), Error> {
    if hdr_bytes.len() < NEEDLE_HDR_V2_LEN {
      return Err(Error::Truncated);
    }
    Ok((
      read_le_u64(&hdr_bytes[0..8])?,
      read_le_u32(&hdr_bytes[8..12])?,
      read_le_u32(&hdr_bytes[12..16])?,
    ))
  }
}

//! Payload-free streaming footer encoder and needle header helpers.

use alloc::{vec, vec::Vec};

use crc32c_simd::{Crc32cHasher, crc32c};
use eliasfano::EliasFano;
use ptr_mph::{Error as PtrMphError, PtrMph};

use crate::{
  error::Error,
  format::{
    INDEX_HDR_LEN, MAX_ALIGN_SHIFT, MIN_ALIGN_SHIFT, NEEDLE_HDR_LEN, PackTrailer, TRAILER_LEN,
    VERSION, align_up, append_packed_u32, bits_for_max, packed_table_bytes, slot_bits,
  },
  view::PackIndexRef,
};

/// Encodes a needle header and CRC32C for `blob_id` and `payload`, returning `(header, raw_len)`.
pub fn encode_needle_header(
  blob_id: u64,
  payload: &[u8],
) -> Result<([u8; NEEDLE_HDR_LEN], u32), Error> {
  let raw_len = u32::try_from(payload.len()).map_err(|_| Error::LimitExceeded)?;
  let mut hasher = Crc32cHasher::new();
  hasher.update(&blob_id.to_le_bytes());
  hasher.update(&raw_len.to_le_bytes());
  hasher.update(payload);
  let checksum = hasher.finalize();

  let mut hdr = [0_u8; NEEDLE_HDR_LEN];
  hdr[..8].copy_from_slice(&blob_id.to_le_bytes());
  hdr[8..12].copy_from_slice(&raw_len.to_le_bytes());
  hdr[12..16].copy_from_slice(&checksum.to_le_bytes());
  Ok((hdr, raw_len))
}

/// Computes the padded needle record length and trailing zero-padding bytes.
pub fn padded_needle_len(raw_len: u32, align_shift: u8) -> Result<(u64, usize), Error> {
  if !(MIN_ALIGN_SHIFT..=MAX_ALIGN_SHIFT).contains(&align_shift) {
    return Err(Error::InvalidAlignment);
  }
  let align = 1u64 << align_shift;
  let unpadded = (NEEDLE_HDR_LEN as u64)
    .checked_add(u64::from(raw_len))
    .ok_or(Error::LimitExceeded)?;
  let padded = align_up(unpadded, align).ok_or(Error::LimitExceeded)?;
  Ok((padded, (padded - unpadded) as usize))
}

/// Allocated offset, payload length, and alignment padding for one recorded needle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NeedlePlacement {
  /// Byte offset of the needle header from the start of the pack volume.
  pub offset: u64,
  /// Unpadded payload length in bytes.
  pub raw_len: u32,
  /// Number of zero padding bytes appended after header plus payload.
  pub pad_len: usize,
}

/// Trailing index plus 34-byte trailer produced by [`PackIndexBuilder`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackFooter {
  /// Serialized index section followed by the encoded pack trailer.
  pub footer: Vec<u8>,
  /// Aligned body byte length preceding the index section.
  pub body_bytes: u64,
  /// Total logical payload bytes across all recorded needles.
  pub live_bytes: u64,
}

/// Incremental payload-free `blob_pack` footer builder.
///
/// Callers write each aligned needle record directly to their output sink and
/// record only its payload length here, then append [`Self::finish`] output.
#[derive(Debug, Clone)]
pub struct PackIndexBuilder {
  pack_id: u64,
  align_shift: u8,
  body_bytes: u64,
  live_bytes: u64,
  id_li: Vec<u64>,
  unit_li: Vec<u64>,
  raw_len_li: Vec<u32>,
}

impl PackIndexBuilder {
  /// Creates an empty footer builder for `pack_id` with the given alignment shift.
  pub fn new(pack_id: u64, align_shift: u8) -> Result<Self, Error> {
    Self::with_capacity(pack_id, align_shift, 0)
  }

  /// Creates an empty footer builder with space reserved for `cap` needles.
  pub fn with_capacity(pack_id: u64, align_shift: u8, cap: usize) -> Result<Self, Error> {
    if !(MIN_ALIGN_SHIFT..=MAX_ALIGN_SHIFT).contains(&align_shift) {
      return Err(Error::InvalidAlignment);
    }
    Ok(Self {
      pack_id,
      align_shift,
      body_bytes: 0,
      live_bytes: 0,
      id_li: Vec::with_capacity(cap),
      unit_li: Vec::with_capacity(cap),
      raw_len_li: Vec::with_capacity(cap),
    })
  }

  /// Returns the current aligned body size in bytes before index and trailer.
  #[inline]
  pub const fn body_bytes(&self) -> u64 {
    self.body_bytes
  }

  /// Returns the accumulated logical payload bytes across recorded needles.
  #[inline]
  pub const fn live_bytes(&self) -> u64 {
    self.live_bytes
  }

  /// Returns the number of recorded needles.
  #[inline]
  pub fn len(&self) -> usize {
    self.id_li.len()
  }

  /// Returns `true` when no needles have been recorded.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.id_li.is_empty()
  }

  /// Records one needle payload length and returns its aligned placement.
  pub fn push_len(&mut self, blob_id: u64, payload_len: usize) -> Result<NeedlePlacement, Error> {
    let raw_len = u32::try_from(payload_len).map_err(|_| Error::LimitExceeded)?;
    let _ = self
      .id_li
      .len()
      .checked_add(1)
      .and_then(|n| u32::try_from(n).ok())
      .ok_or(Error::LimitExceeded)?;
    let (padded, pad_len) = padded_needle_len(raw_len, self.align_shift)?;
    let offset = self.body_bytes;
    let unit = offset >> self.align_shift;
    self.body_bytes = self
      .body_bytes
      .checked_add(padded)
      .ok_or(Error::LimitExceeded)?;
    self.live_bytes = self.live_bytes.saturating_add(u64::from(raw_len));
    self.id_li.push(blob_id);
    self.unit_li.push(unit);
    self.raw_len_li.push(raw_len);
    Ok(NeedlePlacement {
      offset,
      raw_len,
      pad_len,
    })
  }

  /// Encodes the trailing index and 34-byte trailer without retaining payload bytes.
  pub fn finish(self) -> Result<PackFooter, Error> {
    let footer = encode_footer(
      self.pack_id,
      self.align_shift,
      self.body_bytes,
      &self.id_li,
      &self.unit_li,
      &self.raw_len_li,
    )?;
    Ok(PackFooter {
      footer,
      body_bytes: self.body_bytes,
      live_bytes: self.live_bytes,
    })
  }
}

/// Encodes the index section and trailer for already recorded needle metadata.
pub(crate) fn encode_footer(
  pack_id: u64,
  align_shift: u8,
  body_bytes: u64,
  id_li: &[u64],
  unit_li: &[u64],
  raw_len_li: &[u32],
) -> Result<Vec<u8>, Error> {
  if id_li.len() != unit_li.len() || id_li.len() != raw_len_li.len() {
    return Err(Error::InvalidLayout);
  }
  let entry_n = id_li.len();
  let Some(&first_len) = raw_len_li.first() else {
    return Err(Error::EmptyPack);
  };
  let entry_n_u32 = u32::try_from(entry_n).map_err(|_| Error::LimitExceeded)?;

  let mph = PtrMph::from_hashes(id_li).map_err(|err| match err {
    PtrMphError::DuplicateKey => Error::DuplicateBlobId,
    _ => Error::InvalidLayout,
  })?;
  let mph_byte = mph.to_bytes();
  let mph_len_u32 = u32::try_from(mph_byte.len()).map_err(|_| Error::LimitExceeded)?;

  let ef = EliasFano::from_sorted(unit_li).map_err(|_| Error::InvalidLayout)?;
  let ef_byte = ef.to_bytes();
  let ef_len_u32 = u32::try_from(ef_byte.len()).map_err(|_| Error::LimitExceeded)?;

  let mut slot_to_phys = vec![0_u32; entry_n];
  for (phys_idx, &blob_id) in id_li.iter().enumerate() {
    let slot = mph.index_hash(blob_id);
    if slot >= entry_n {
      return Err(Error::InvalidLayout);
    }
    slot_to_phys[slot] = phys_idx as u32;
  }

  let (min_raw_len, max_raw_len) = raw_len_li
    .iter()
    .copied()
    .fold((first_len, first_len), |(lo, hi), len| {
      (lo.min(len), hi.max(len))
    });
  let len_bits = bits_for_max(max_raw_len - min_raw_len);
  let phys_bits = slot_bits(entry_n);

  let slot_tab_len = packed_table_bytes(entry_n, phys_bits).ok_or(Error::LimitExceeded)?;
  let raw_tab_len = packed_table_bytes(entry_n, len_bits).ok_or(Error::LimitExceeded)?;
  let index_cap = INDEX_HDR_LEN
    .checked_add(mph_byte.len())
    .and_then(|n| n.checked_add(ef_byte.len()))
    .and_then(|n| n.checked_add(slot_tab_len))
    .and_then(|n| n.checked_add(raw_tab_len))
    .ok_or(Error::LimitExceeded)?;
  let total_cap = index_cap
    .checked_add(TRAILER_LEN)
    .ok_or(Error::LimitExceeded)?;

  let mut footer = Vec::with_capacity(total_cap);
  footer.extend_from_slice(&mph_len_u32.to_le_bytes());
  footer.extend_from_slice(&ef_len_u32.to_le_bytes());
  footer.extend_from_slice(&min_raw_len.to_le_bytes());
  footer.push(len_bits);
  footer.extend_from_slice(&mph_byte);
  footer.extend_from_slice(&ef_byte);
  append_packed_u32(&mut footer, slot_to_phys.into_iter(), phys_bits);
  append_packed_u32(
    &mut footer,
    raw_len_li.iter().map(|&len| len - min_raw_len),
    len_bits,
  );

  let index_crc32c = crc32c(&footer);
  let trailer = PackTrailer {
    version: VERSION,
    align_shift,
    flags: 0,
    pack_id,
    entry_n: entry_n_u32,
    index_offset: body_bytes,
    index_crc32c,
  };
  let _ = PackIndexRef::from_parts(trailer, &footer).map_err(|_| Error::InvalidLayout)?;
  footer.extend_from_slice(&trailer.encode());
  Ok(footer)
}

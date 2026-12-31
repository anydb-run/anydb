//! Immutable pack volume builder using `ptr_mph`, `eliasfano`, and bit-packed tables.

use alloc::vec::Vec;

use crc32c_simd::Crc32cHasher;

use crate::{
  error::Error,
  format::{MAX_ALIGN_SHIFT, MIN_ALIGN_SHIFT, NEEDLE_HDR_LEN, align_up},
  stream::encode_footer,
};

/// Builder producing an aligned, checksummed, immutable small-file pack volume.
#[derive(Debug, Clone)]
pub struct PackBuilder {
  pack_id: u64,
  align_shift: u8,
  body: Vec<u8>,
  id_li: Vec<u64>,
  unit_li: Vec<u64>,
  raw_len_li: Vec<u32>,
}

impl PackBuilder {
  /// Starts a new immutable pack volume aligned to `1 << align_shift` bytes.
  pub fn new(pack_id: u64, align_shift: u8) -> Result<Self, Error> {
    if !(MIN_ALIGN_SHIFT..=MAX_ALIGN_SHIFT).contains(&align_shift) {
      return Err(Error::InvalidAlignment);
    }
    Ok(Self {
      pack_id,
      align_shift,
      body: Vec::new(),
      id_li: Vec::new(),
      unit_li: Vec::new(),
      raw_len_li: Vec::new(),
    })
  }

  /// Appends one `(blob_id, payload)` needle into the aligned body buffer.
  pub fn push(&mut self, blob_id: u64, payload: &[u8]) -> Result<(), Error> {
    let raw_len = u32::try_from(payload.len()).map_err(|_| Error::LimitExceeded)?;
    let _ = self
      .id_li
      .len()
      .checked_add(1)
      .and_then(|n| u32::try_from(n).ok())
      .ok_or(Error::LimitExceeded)?;

    let align = 1u64 << self.align_shift;
    let offset = self.body.len() as u64;
    let unit = offset >> self.align_shift;
    let unpadded = (NEEDLE_HDR_LEN as u64)
      .checked_add(raw_len as u64)
      .ok_or(Error::LimitExceeded)?;
    let padded = align_up(unpadded, align).ok_or(Error::LimitExceeded)?;
    let pad_len = (padded - unpadded) as usize;
    let mut hasher = Crc32cHasher::new();
    hasher.update(&blob_id.to_le_bytes());
    hasher.update(&raw_len.to_le_bytes());
    hasher.update(payload);
    let checksum = hasher.finalize();

    self.body.reserve(padded as usize);
    self.body.extend_from_slice(&blob_id.to_le_bytes());
    self.body.extend_from_slice(&raw_len.to_le_bytes());
    self.body.extend_from_slice(&checksum.to_le_bytes());
    self.body.extend_from_slice(payload);
    self.body.resize(self.body.len() + pad_len, 0);

    self.id_li.push(blob_id);
    self.unit_li.push(unit);
    self.raw_len_li.push(raw_len);
    Ok(())
  }

  /// Returns the number of needles appended so far.
  #[inline]
  pub fn len(&self) -> usize {
    self.id_li.len()
  }

  /// Returns `true` if no needles have been appended.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.id_li.is_empty()
  }

  /// Returns the current aligned body size in bytes before index and trailer.
  #[inline]
  pub fn body_bytes(&self) -> usize {
    self.body.len()
  }

  /// Finalizes the pack into immutable bytes containing aligned body, index, and trailer.
  pub fn finish(mut self) -> Result<Vec<u8>, Error> {
    let footer = encode_footer(
      self.pack_id,
      self.align_shift,
      self.body.len() as u64,
      &self.id_li,
      &self.unit_li,
      &self.raw_len_li,
    )?;
    self.body.extend_from_slice(&footer);
    Ok(self.body)
  }
}

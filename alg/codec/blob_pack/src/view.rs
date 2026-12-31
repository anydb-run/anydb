//! Zero-copy pack index view, full-pack reader, and single-IO needle verifier.

use alloc::vec;

use crc32c_simd::{crc32c, crc32c_append};
use eliasfano::EliasFanoRef;
use ptr_mph::PtrMphRef;

use crate::{
  error::Error,
  format::{
    INDEX_HDR_LEN, NEEDLE_HDR_LEN, NeedleSpan, PackTrailer, TRAILER_LEN, packed_table_bytes,
    read_le_u32, read_le_u64, read_packed_u32, slot_bits,
  },
};

const SEEN_STACK_WORDS: usize = 256;

/// Validates a raw needle record fetched via a single remote range read.
///
/// Verifies CRC32C before checking `blob_id` and `raw_len` so corrupted headers
/// never masquerade as MPH false positives (`BlobIdMismatch` / `NotFound`).
pub fn decode_needle_record(
  raw: &[u8],
  expected_blob_id: u64,
  expected_raw_len: u32,
) -> Result<&[u8], Error> {
  let expected_total = NEEDLE_HDR_LEN
    .checked_add(expected_raw_len as usize)
    .ok_or(Error::LimitExceeded)?;
  let record = raw.get(..expected_total).ok_or(Error::Truncated)?;
  let stored_crc = read_le_u32(&record[12..16])?;
  let payload = &record[NEEDLE_HDR_LEN..expected_total];
  if crc32c_append(crc32c(&record[..12]), payload) != stored_crc {
    return Err(Error::ChecksumMismatch);
  }
  let stored_id = read_le_u64(&record[..8])?;
  let stored_len = read_le_u32(&record[8..12])?;
  if stored_id != expected_blob_id || stored_len != expected_raw_len {
    return Err(Error::BlobIdMismatch);
  }
  Ok(payload)
}

#[inline]
fn slice_needle_record(body: &[u8], span: NeedleSpan) -> Result<&[u8], Error> {
  let start = usize::try_from(span.offset).map_err(|_| Error::InvalidLayout)?;
  let end = start
    .checked_add(span.record_len as usize)
    .ok_or(Error::InvalidLayout)?;
  body.get(start..end).ok_or(Error::Truncated)
}

fn validate_slot_bijection(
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
    let bit = 1u64 << (phys_idx & 63);
    if (*word & bit) != 0 {
      return Err(Error::InvalidLayout);
    }
    *word |= bit;
  }
  Ok(())
}

/// Zero-copy borrowed view over a pack's validated index section and trailer.
///
/// Intended for remote object-store workflows where only the footer index is
/// fetched/cached and each needle body is read via a single exact range read.
#[derive(Clone, Copy)]
pub struct PackIndexRef<'a> {
  trailer: PackTrailer,
  mph: PtrMphRef<'a>,
  ef: EliasFanoRef<'a>,
  slot_to_phys: &'a [u8],
  raw_len_tab: &'a [u8],
  phys_bits: u8,
  len_bits: u8,
  min_raw_len: u32,
}

impl<'a> PackIndexRef<'a> {
  /// Strictly validates the index CRC32C, `ptr_mph`, `eliasfano`, and bit-packed tables.
  pub fn from_parts(trailer: PackTrailer, index_byte: &'a [u8]) -> Result<Self, Error> {
    if crc32c(index_byte) != trailer.index_crc32c {
      return Err(Error::ChecksumMismatch);
    }
    if index_byte.len() < INDEX_HDR_LEN {
      return Err(Error::Truncated);
    }
    let mph_len = read_le_u32(&index_byte[0..4])? as usize;
    let ef_len = read_le_u32(&index_byte[4..8])? as usize;
    let min_raw_len = read_le_u32(&index_byte[8..12])?;
    let len_bits = index_byte[12];
    if len_bits > 32 {
      return Err(Error::InvalidLayout);
    }

    let entry_n = trailer.entry_n as usize;
    let phys_bits = slot_bits(entry_n);
    let slot_tab_len = packed_table_bytes(entry_n, phys_bits).ok_or(Error::LimitExceeded)?;
    let raw_tab_len = packed_table_bytes(entry_n, len_bits).ok_or(Error::LimitExceeded)?;

    let mph_start = INDEX_HDR_LEN;
    let mph_end = mph_start.checked_add(mph_len).ok_or(Error::InvalidLayout)?;
    let ef_end = mph_end.checked_add(ef_len).ok_or(Error::InvalidLayout)?;
    let map_end = ef_end
      .checked_add(slot_tab_len)
      .ok_or(Error::InvalidLayout)?;
    let total_end = map_end
      .checked_add(raw_tab_len)
      .ok_or(Error::InvalidLayout)?;
    if total_end != index_byte.len() {
      return Err(Error::InvalidLayout);
    }

    let mph =
      PtrMphRef::from_bytes(&index_byte[mph_start..mph_end]).map_err(|_| Error::InvalidLayout)?;
    if mph.len() != entry_n {
      return Err(Error::InvalidLayout);
    }
    let ef =
      EliasFanoRef::from_bytes(&index_byte[mph_end..ef_end]).map_err(|_| Error::InvalidLayout)?;
    if ef.len() != entry_n {
      return Err(Error::InvalidLayout);
    }

    let slot_to_phys = &index_byte[ef_end..map_end];
    let raw_len_tab = &index_byte[map_end..total_end];

    // Validate slot->phys bijection (`0..entry_n`) without heap allocation for typical packs.
    let word_n = entry_n.div_ceil(64);
    if word_n <= SEEN_STACK_WORDS {
      let mut seen = [0u64; SEEN_STACK_WORDS];
      validate_slot_bijection(slot_to_phys, entry_n, phys_bits, &mut seen[..word_n])?;
    } else {
      let mut seen = vec![0u64; word_n];
      validate_slot_bijection(slot_to_phys, entry_n, phys_bits, &mut seen)?;
    }

    let mut prev_end = 0u64;
    for phys_idx in 0..entry_n {
      let unit = ef.get(phys_idx).ok_or(Error::InvalidLayout)?;
      let byte_off = unit
        .checked_shl(trailer.align_shift as u32)
        .ok_or(Error::InvalidLayout)?;
      if byte_off < prev_end {
        return Err(Error::InvalidLayout);
      }
      let delta = read_packed_u32(raw_len_tab, phys_idx, len_bits);
      let raw_len = min_raw_len.checked_add(delta).ok_or(Error::InvalidLayout)?;
      let record_len = (NEEDLE_HDR_LEN as u32)
        .checked_add(raw_len)
        .ok_or(Error::InvalidLayout)?;
      let record_end = byte_off
        .checked_add(record_len as u64)
        .ok_or(Error::InvalidLayout)?;
      if record_end > trailer.index_offset {
        return Err(Error::InvalidLayout);
      }
      prev_end = record_end;
    }

    Ok(Self {
      trailer,
      mph,
      ef,
      slot_to_phys,
      raw_len_tab,
      phys_bits,
      len_bits,
      min_raw_len,
    })
  }

  /// Returns the validated trailer metadata.
  #[inline]
  pub fn trailer(&self) -> PackTrailer {
    self.trailer
  }

  /// Returns the number of entries indexed by this pack.
  #[inline]
  pub fn len(&self) -> usize {
    self.trailer.entry_n as usize
  }

  /// Returns `true` when the index contains no entries.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.trailer.entry_n == 0
  }

  /// Resolves the candidate byte span for `blob_id` in O(1) without allocating.
  ///
  /// Callers must verify the fetched needle header using [`decode_needle_record`],
  /// because minimal perfect hashing returns a candidate slot even for absent IDs.
  #[inline]
  pub fn locate(&self, blob_id: u64) -> Option<NeedleSpan> {
    let slot = self.mph.index_hash(blob_id);
    let phys_idx = read_packed_u32(self.slot_to_phys, slot, self.phys_bits) as usize;
    self.span_at_phys(phys_idx)
  }

  /// Resolves candidate byte spans for the common prefix of `id_li` and `out`
  /// using SIMD batching across both `ptr_mph` and `eliasfano` with zero heap allocation.
  pub fn locate_batch(&self, id_li: &[u64], out: &mut [Option<NeedleSpan>]) {
    const BATCH: usize = 64;
    let total = id_li.len().min(out.len());
    if self.is_empty() {
      out[..total].fill(None);
      return;
    }

    let mut slot_buf = [0usize; BATCH];
    let mut phys_buf = [0usize; BATCH];
    let mut unit_buf = [None; BATCH];
    let mut offset = 0usize;
    let shift = self.trailer.align_shift as u32;
    while offset < total {
      let n = (total - offset).min(BATCH);
      self
        .mph
        .index_batch(&id_li[offset..offset + n], &mut slot_buf[..n]);
      for k in 0..n {
        phys_buf[k] = read_packed_u32(self.slot_to_phys, slot_buf[k], self.phys_bits) as usize;
      }
      self.ef.get_batch(&phys_buf[..n], &mut unit_buf[..n]);
      for k in 0..n {
        out[offset + k] = unit_buf[k].and_then(|unit| {
          let raw_len = self.raw_len_at(phys_buf[k])?;
          let record_len = (NEEDLE_HDR_LEN as u32).checked_add(raw_len)?;
          Some(NeedleSpan {
            offset: unit << shift,
            raw_len,
            record_len,
          })
        });
      }
      offset += n;
    }
  }

  /// Returns the byte span of the needle at physical write index `phys_idx`.
  #[inline]
  pub fn span_at_phys(&self, phys_idx: usize) -> Option<NeedleSpan> {
    let unit = self.ef.get(phys_idx)?;
    let raw_len = self.raw_len_at(phys_idx)?;
    let record_len = (NEEDLE_HDR_LEN as u32).checked_add(raw_len)?;
    Some(NeedleSpan {
      offset: unit << self.trailer.align_shift,
      raw_len,
      record_len,
    })
  }

  #[inline]
  fn raw_len_at(&self, phys_idx: usize) -> Option<u32> {
    let delta = read_packed_u32(self.raw_len_tab, phys_idx, self.len_bits);
    self.min_raw_len.checked_add(delta)
  }
}

/// Zero-copy borrowed view over an entire immutable pack volume in memory.
#[derive(Clone, Copy)]
pub struct PackView<'a> {
  body: &'a [u8],
  index: PackIndexRef<'a>,
}

impl<'a> PackView<'a> {
  /// Strictly validates the trailer and index section and borrows the full pack.
  pub fn from_bytes(raw: &'a [u8]) -> Result<Self, Error> {
    if raw.len() < TRAILER_LEN {
      return Err(Error::Truncated);
    }
    let trailer_start = raw.len() - TRAILER_LEN;
    let trailer = PackTrailer::decode(&raw[trailer_start..])?;
    let idx_start = usize::try_from(trailer.index_offset).map_err(|_| Error::InvalidLayout)?;
    if idx_start >= trailer_start {
      return Err(Error::InvalidLayout);
    }
    let index = PackIndexRef::from_parts(trailer, &raw[idx_start..trailer_start])?;
    Ok(Self {
      body: &raw[..idx_start],
      index,
    })
  }

  /// Borrows the underlying index view.
  #[inline]
  pub fn index(&self) -> PackIndexRef<'a> {
    self.index
  }

  /// Returns the validated trailer metadata.
  #[inline]
  pub fn trailer(&self) -> PackTrailer {
    self.index.trailer()
  }

  /// Reads and verifies the payload for `blob_id`, returning `Ok(None)` when absent.
  pub fn get(&self, blob_id: u64) -> Result<Option<&'a [u8]>, Error> {
    let Some(span) = self.index.locate(blob_id) else {
      return Ok(None);
    };
    let record = slice_needle_record(self.body, span)?;
    match decode_needle_record(record, blob_id, span.raw_len) {
      Ok(payload) => Ok(Some(payload)),
      Err(Error::BlobIdMismatch) => Ok(None),
      Err(err) => Err(err),
    }
  }

  /// Iterates over every needle in physical write order, verifying header and CRC32C.
  #[inline]
  pub fn iter(&self) -> PackIter<'a> {
    PackIter {
      view: *self,
      next_idx: 0,
    }
  }
}

/// Verified sequential iterator over all needles in a [`PackView`].
pub struct PackIter<'a> {
  view: PackView<'a>,
  next_idx: usize,
}

impl<'a> Iterator for PackIter<'a> {
  type Item = Result<(u64, &'a [u8]), Error>;

  fn next(&mut self) -> Option<Self::Item> {
    if self.next_idx >= self.view.index.len() {
      return None;
    }
    let idx = self.next_idx;
    self.next_idx += 1;
    let Some(span) = self.view.index.span_at_phys(idx) else {
      return Some(Err(Error::InvalidLayout));
    };
    let record = match slice_needle_record(self.view.body, span) {
      Ok(slice) => slice,
      Err(err) => return Some(Err(err)),
    };
    let blob_id = match read_le_u64(&record[..8]) {
      Ok(id) => id,
      Err(err) => return Some(Err(err)),
    };
    Some(decode_needle_record(record, blob_id, span.raw_len).map(|payload| (blob_id, payload)))
  }
}

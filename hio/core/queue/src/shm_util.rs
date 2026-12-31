//! Alignment, layout and mapping helpers shared by the shared-memory ring and slab.

use core::ptr::NonNull;

use hio_trait::ShmRegion;

use crate::{align_up, error::ShmError};

/// Required shared region base alignment (one Apple Silicon cache line).
pub(crate) const CACHE_LINE_ALIGN: usize = 128;

/// Required region alignment for a payload slot of alignment `slot_align`.
#[inline]
pub(crate) const fn region_align(slot_align: usize) -> usize {
  if slot_align > CACHE_LINE_ALIGN {
    slot_align
  } else {
    CACHE_LINE_ALIGN
  }
}

/// Aligns `start` for `slot_cnt` payload slots of `slot_size` bytes.
///
/// Returns `(slot_off, total_byte_len)` where `total_byte_len` covers the
/// aligned offset plus the whole slot array.
pub(crate) fn payload_layout(
  start: usize,
  slot_align: usize,
  slot_cnt: usize,
  slot_size: usize,
) -> Result<(usize, usize), ShmError> {
  let slot_off = align_up(start, slot_align).ok_or(ShmError::InvalidCap)?;
  let byte_len = slot_cnt
    .checked_mul(slot_size)
    .ok_or(ShmError::InvalidCap)?;
  let total = slot_off.checked_add(byte_len).ok_or(ShmError::InvalidCap)?;
  Ok((slot_off, total))
}

/// Validates base pointer alignment (`req_align`) and region byte length against `required`.
#[inline]
pub(crate) fn check_region_bound(
  base: NonNull<u8>,
  byte_len: usize,
  req_align: usize,
  required: usize,
) -> Result<(), ShmError> {
  if !base.addr().get().is_multiple_of(req_align) {
    return Err(ShmError::Unaligned);
  }
  if byte_len < required {
    return Err(ShmError::BufferTooSmall);
  }
  Ok(())
}

/// Resolves the base pointer of a mapped [`ShmRegion`], rejecting an empty one.
#[inline]
pub(crate) fn region_base<R: ShmRegion>(region: &R) -> Result<NonNull<u8>, ShmError> {
  NonNull::new(region.as_mut_ptr()).ok_or(ShmError::BufferTooSmall)
}

//! Byte- and sector-boundary torn-tail detection primitives for append-only logs.
//!
//! The helpers classify a partially durable final log frame from raw bytes only;
//! callers supply their own domain header-prefix validation callback.

/// Sector alignment assumed by torn-tail detection (4 KiB).
pub const WAL_TEAR_SECTOR_BYTE: u64 = 4096;

/// Returns `true` when a final frame header is torn across the next sector boundary
/// and every byte after that boundary is zero.
pub fn is_eof_header_sector_tear(
  abs_frame_off: u64,
  remaining: &[u8],
  is_at_eof: bool,
  header_len: usize,
  validate_prefix: impl FnOnce(&[u8]) -> bool,
) -> bool {
  if !is_at_eof {
    return false;
  }
  let align = WAL_TEAR_SECTOR_BYTE;
  let start_sec = abs_frame_off / align;
  let next_sec_abs = (start_sec + 1).saturating_mul(align);
  let split = (next_sec_abs - abs_frame_off) as usize;
  split < header_len
    && remaining.len() > split
    && validate_prefix(&remaining[..split])
    && remaining[split..].iter().all(|&b| b == 0)
}

/// Returns `true` when an EOF frame spans a sector boundary whose trailing region is
/// all zero while the bytes after the frame are also zero.
pub fn is_eof_sector_tear(
  abs_frame_off: u64,
  frame_bytes: &[u8],
  tail_after_frame: &[u8],
  is_at_eof: bool,
  header_len: usize,
) -> bool {
  if !is_at_eof || !tail_after_frame.iter().all(|&b| b == 0) {
    return false;
  }
  let align = WAL_TEAR_SECTOR_BYTE;
  let end_off = abs_frame_off.saturating_add(frame_bytes.len() as u64);
  let min_tear_off = abs_frame_off.saturating_add(header_len as u64);
  let mut sec_off = ((abs_frame_off / align) + 1).saturating_mul(align);
  while sec_off < end_off {
    if sec_off >= min_tear_off {
      let split = (sec_off - abs_frame_off) as usize;
      if frame_bytes[split..].iter().all(|&b| b == 0) {
        return true;
      }
    }
    sec_off = sec_off.saturating_add(align);
  }
  false
}

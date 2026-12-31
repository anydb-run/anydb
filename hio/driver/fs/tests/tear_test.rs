//! Integration tests for byte- and sector-boundary torn-tail detection primitives.

use hio_fs::{is_eof_header_sector_tear, is_eof_sector_tear};

fn header() -> Vec<u8> {
  let mut hdr = vec![0x55_u8; 64];
  hdr[..4].copy_from_slice(b"TEST");
  hdr
}

#[test]
fn header_sector_tear_detects_zero_and_rejects_stale_tails() {
  let hdr = header();
  let mut bytes = vec![0_u8; 4096];
  bytes[..8].copy_from_slice(&hdr[..8]);
  // Frame starts at 4072 so its header straddles the 4096 boundary.
  assert!(is_eof_header_sector_tear(
    4072,
    &bytes[..120],
    true,
    64,
    |prefix| prefix[..8] == hdr[..8]
  ));
  let mut stale = bytes.clone();
  stale[24..120].fill(0xAB);
  assert!(!is_eof_header_sector_tear(
    4072,
    &stale[..120],
    true,
    64,
    |prefix| prefix[..8] == hdr[..8]
  ));
}

#[test]
fn sector_tear_requires_all_zero_tail() {
  let mut frame = vec![0x11_u8; 8192];
  frame[..64].copy_from_slice(&header());
  let zero_tail = vec![0_u8; 32];
  let stale_tail = vec![0x22_u8; 32];
  let mut zero_after = frame.clone();
  zero_after[4096..].fill(0);
  assert!(!is_eof_sector_tear(0, &frame, &zero_tail, true, 64));
  assert!(!is_eof_sector_tear(0, &zero_after, &stale_tail, true, 64));
  assert!(!is_eof_sector_tear(0, &zero_after, &zero_tail, false, 64));
  assert!(is_eof_sector_tear(0, &zero_after, &zero_tail, true, 64));
}

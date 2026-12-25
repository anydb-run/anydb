//! Versioned idle-session overlay codec round trips and truncation handling.

use anydb_net::{Error, OverlayReader, OverlayWriter};
use hio_conn::Error as ConnError;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

#[test]
fn overlay_round_trip_preserves_every_field() {
  let overlay = OverlayWriter::with_capacity(64)
    .u8(7)
    .u16(0x1234)
    .u32(0xDEAD_BEEF)
    .u64(0x0102_0304_0506_0708)
    .str("acme")
    .expect("string fits the u32 prefix")
    .slice(&[9, 8, 7])
    .expect("slice fits the u32 prefix")
    .finish();

  let mut reader = OverlayReader::new(&overlay.payload);
  assert_eq!(reader.u8().expect("u8"), 7);
  assert_eq!(reader.u16().expect("u16"), 0x1234);
  assert_eq!(reader.u32().expect("u32"), 0xDEAD_BEEF);
  assert_eq!(reader.u64().expect("u64"), 0x0102_0304_0506_0708);
  assert_eq!(reader.str().expect("str"), "acme");
  assert_eq!(reader.slice().expect("slice"), &[9, 8, 7]);
  assert!(reader.is_empty());
}

#[test]
fn truncated_and_malformed_payload_rejected() {
  let overlay = OverlayWriter::new().u32(0xFFFF_FFFF).finish();
  let mut reader = OverlayReader::new(&overlay.payload);
  let err = reader.slice().expect_err("truncated slice");
  assert!(matches!(
    Error::from(err),
    Error::State("overlay payload is truncated")
  ));

  let bad = OverlayWriter::new()
    .slice(&[0xFF, 0xFE])
    .expect("slice fits")
    .finish();
  let mut reader = OverlayReader::new(&bad.payload);
  let err = reader.str().expect_err("invalid UTF-8");
  assert!(matches!(
    Error::from(err),
    Error::State("overlay string is not UTF-8")
  ));

  let empty = OverlayWriter::new().finish();
  assert!(empty.payload.is_empty());
  let mut reader = OverlayReader::new(&empty.payload);
  assert!(reader.is_empty());
  let err = reader.u8().expect_err("empty reader must reject u8");
  assert!(matches!(
    Error::from(err),
    Error::State("overlay payload is truncated")
  ));
}

#[test]
fn over_limit_slice_reports_instead_of_dropping_the_field() {
  // A field wider than the shared `u32` length prefix must fail loudly: the
  // previous encoder skipped it, which made every later field decode shifted.
  let len = u32::MAX as usize + 1;
  let huge = vec![0_u8; len];
  let err = OverlayWriter::new()
    .slice(&huge)
    .err()
    .expect("length overflows the u32 prefix");
  assert!(matches!(
    err,
    ConnError::State("overlay field exceeds its u32 length")
  ));
}

#[test]
fn overlay_round_trip_without_crossing_field() {
  for idx in 0..4_096_u32 {
    let name = format!("org-{idx}");
    let overlay = OverlayWriter::new()
      .u32(idx)
      .str(&name)
      .expect("name fits")
      .slice(&idx.to_be_bytes())
      .expect("slice fits")
      .finish();
    let mut reader = OverlayReader::new(&overlay.payload);
    assert_eq!(reader.u32().expect("id"), idx);
    assert_eq!(reader.str().expect("name"), name);
    assert_eq!(reader.slice().expect("bytes"), &idx.to_be_bytes());
    assert!(reader.is_empty());
  }
}

//! Versioned idle-session overlay codec round trips and truncation handling.

use anydb_net::{Error, OverlayReader, OverlayWriter};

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
    .slice(&[9, 8, 7])
    .finish(42);
  assert_eq!(overlay.epoch, 42);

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
  let overlay = OverlayWriter::new().u32(0xFFFF_FFFF).finish(1);
  let mut reader = OverlayReader::new(&overlay.payload);
  let err = reader.slice().expect_err("truncated slice");
  assert!(matches!(err, Error::State("overlay payload is truncated")));

  let bad = OverlayWriter::new().slice(&[0xFF, 0xFE]).finish(1);
  let mut reader = OverlayReader::new(&bad.payload);
  let err = reader.str().expect_err("invalid UTF-8");
  assert!(matches!(err, Error::State("overlay string is not UTF-8")));

  let empty = OverlayWriter::new().finish(0);
  assert!(empty.payload.is_empty());
  let mut reader = OverlayReader::new(&empty.payload);
  assert!(reader.is_empty());
  assert!(reader.u8().is_err());
}

#[test]
fn overlay_round_trip_without_crossing_field() {
  for idx in 0..4_096_u32 {
    let name = format!("tenant-{idx}");
    let overlay = OverlayWriter::new()
      .u32(idx)
      .str(&name)
      .slice(&idx.to_be_bytes())
      .finish(u64::from(idx));
    let mut reader = OverlayReader::new(&overlay.payload);
    assert_eq!(reader.u32().expect("id"), idx);
    assert_eq!(reader.str().expect("name"), name);
    assert_eq!(reader.slice().expect("bytes"), &idx.to_be_bytes());
    assert!(reader.is_empty());
  }
}

//! Extended wire primitives: narrow integers, option helpers, bounds and version.

use anydb_base::{EnvelopeReader, EnvelopeWriter, Error, TimeoutCeiling, WireReader, WireWriter};

#[test]
fn narrow_integers_booleans_and_floats_round_trip() {
  let mut writer = WireWriter::default();
  writer.bool(true);
  writer.bool(false);
  writer.i8(-7);
  writer.i16(-300);
  writer.f64(-1.25);
  writer.opt_bool(Some(true)).expect("write");
  writer.opt_bool(None).expect("write");
  writer.opt_u8(Some(9)).expect("write");
  writer.opt_u16(None).expect("write");
  writer.opt_u32(Some(70_000)).expect("write");
  writer.opt_u64(None).expect("write");
  writer.opt_i32(Some(-1)).expect("write");
  writer.opt_i64(None).expect("write");
  writer.opt_f32(Some(0.5)).expect("write");
  writer.opt_f64(None).expect("write");
  writer.opt_text(Some("hi")).expect("write");
  writer.opt_text(None).expect("write");

  let mut reader = WireReader::new(&writer.buf);
  assert!(reader.bool().expect("bool"));
  assert!(!reader.bool().expect("bool"));
  assert_eq!(reader.i8().expect("i8"), -7);
  assert_eq!(reader.i16().expect("i16"), -300);
  assert_eq!(reader.f64().expect("f64"), -1.25);
  assert_eq!(reader.opt_bool().expect("opt"), Some(true));
  assert_eq!(reader.opt_bool().expect("opt"), None);
  assert_eq!(reader.opt_u8().expect("opt"), Some(9));
  assert_eq!(reader.opt_u16().expect("opt"), None);
  assert_eq!(reader.opt_u32().expect("opt"), Some(70_000));
  assert_eq!(reader.opt_u64().expect("opt"), None);
  assert_eq!(reader.opt_i32().expect("opt"), Some(-1));
  assert_eq!(reader.opt_i64().expect("opt"), None);
  assert_eq!(reader.opt_f32().expect("opt"), Some(0.5));
  assert_eq!(reader.opt_f64().expect("opt"), None);
  assert_eq!(reader.opt_str().expect("opt"), Some("hi"));
  assert_eq!(reader.opt_str().expect("opt"), None);
  assert!(reader.is_empty());
}

#[test]
fn malformed_presence_and_boolean_tags_are_rejected() {
  let mut reader = WireReader::new(&[2]);
  assert!(matches!(
    reader.bool(),
    Err(Error::Codec("wire boolean tag"))
  ));
  let mut reader = WireReader::new(&[2]);
  assert!(matches!(
    reader.opt_u8(),
    Err(Error::Codec("wire optional tag"))
  ));
  let mut reader = WireReader::new(&[1]);
  assert!(matches!(
    reader.opt_str(),
    Err(Error::Codec("wire truncated"))
  ));
}

#[test]
fn bounded_length_rejects_an_oversized_prefix() {
  let mut writer = WireWriter::default();
  writer.u32(64);
  writer.buf.extend_from_slice(&[0_u8; 64]);
  let mut reader = WireReader::new(&writer.buf);
  assert!(matches!(
    reader.bounded_len(8),
    Err(Error::Codec("wire length bound"))
  ));

  let mut reader = WireReader::new(&writer.buf);
  assert_eq!(reader.bounded_len(64).expect("bound"), 64);
  assert_eq!(reader.take(64).expect("payload").len(), 64);

  let mut reader = WireReader::new(&writer.buf);
  assert!(matches!(
    reader.raw_bounded(8),
    Err(Error::Codec("wire length bound"))
  ));
  let mut reader = WireReader::new(&writer.buf);
  assert_eq!(reader.raw_bounded(64).expect("payload").len(), 64);
}

#[test]
fn envelope_expect_ver_rejects_other_versions() {
  let mut writer = EnvelopeWriter::new(3, 0);
  writer.core().expect("core").u32(7);
  let bytes = writer.finish().expect("finish");
  let reader = EnvelopeReader::parse(&bytes).expect("parse");
  reader.expect_ver(3).expect("matching envelope version");
  assert!(matches!(
    reader.expect_ver(4),
    Err(Error::Codec("wire version"))
  ));
}

#[test]
fn timeout_ceiling_round_trips_through_wire() {
  let ceiling = TimeoutCeiling {
    statement_ms: 1,
    transaction_ms: 2,
    idle_in_txn_ms: 3,
    lock_ms: 4,
    idle_session_ms: 5,
    lock_ttl_cap_ms: 6,
  };
  let mut writer = WireWriter::default();
  ceiling.encode(&mut writer);
  let mut reader = WireReader::new(&writer.buf);
  assert_eq!(
    TimeoutCeiling::decode(&mut reader).expect("decode"),
    ceiling
  );
  assert!(reader.is_empty());
}

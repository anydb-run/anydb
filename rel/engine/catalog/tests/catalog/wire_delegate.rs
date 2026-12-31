//! The catalog wire layer delegates to the shared base codec.

use anydb_base::{EnvelopeReader, EnvelopeWriter, TimeoutCeiling, tlv_critical};
use anydb_catalog::wire;

#[test]
fn timeout_ceiling_round_trips_through_the_shared_writer() {
  let ceiling = TimeoutCeiling {
    statement_ms: 1,
    transaction_ms: 2,
    idle_in_txn_ms: 3,
    lock_ms: 4,
    idle_session_ms: 5,
    lock_ttl_cap_ms: 6,
  };
  let mut writer = wire::Writer::with_capacity(48);
  wire::encode_timeout_ceiling(&mut writer, ceiling);
  let mut reader = wire::Reader::new(&writer.buf);
  assert_eq!(
    wire::decode_timeout_ceiling(&mut reader).expect("decode"),
    ceiling
  );
  assert!(reader.is_empty());
}

#[test]
fn text_and_optional_bytes_keep_the_catalog_spelling() {
  let mut writer = wire::Writer::new(b"hdr");
  writer.text("orders").expect("text");
  writer.opt_raw(Some(b"id > 0")).expect("present");
  writer.opt_raw(None).expect("absent");

  let mut reader = wire::Reader::new(&writer.buf);
  assert_eq!(&reader.take(3).expect("header"), b"hdr");
  assert_eq!(reader.text().expect("text").as_str(), "orders");
  assert_eq!(reader.opt_raw().expect("present"), Some(b"id > 0".to_vec()));
  assert_eq!(reader.opt_raw().expect("absent"), None);
  assert!(reader.is_empty());
}

#[test]
fn envelope_types_are_the_shared_implementation() {
  let mut writer = EnvelopeWriter::new(7, 0);
  writer.core().expect("core").u32(0x1234_5678);
  writer.tlv(tlv_critical(9), b"crit").expect("tlv");
  let raw = writer.finish().expect("finish");

  let mut reader = EnvelopeReader::parse(&raw).expect("parse");
  reader.expect_ver(7).expect("version");
  assert_eq!(reader.core().u32().expect("core"), 0x1234_5678);
  let tlv = reader.next_tlv(&[9]).expect("tlv").expect("known");
  assert_eq!(tlv.id(), 9);
  assert!(tlv.is_critical());
  assert_eq!(tlv.payload(), b"crit");
  assert!(reader.next_tlv(&[9]).expect("end").is_none());
}

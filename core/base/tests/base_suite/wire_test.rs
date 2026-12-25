//! Length-prefixed wire writer and bounds-checked reader.

use anydb_base::{Error, WireReader, WireWriter};

#[test]
fn writer_reader_round_trip() {
  let mut writer = WireWriter::new(b"hdr");
  writer.u8(7);
  writer.u16(300);
  writer.u32(70_000);
  writer.i64(-9);
  writer.u128(u128::MAX);
  writer.f32(1.5);
  writer.raw(b"raw").unwrap();
  writer.text("text").unwrap();
  writer.opt_raw(None).unwrap();
  writer.opt_raw(Some(b"opt")).unwrap();

  let mut reader = WireReader::new(&writer.buf);
  assert_eq!(reader.take(3).unwrap(), b"hdr");
  assert_eq!(reader.u8().unwrap(), 7);
  assert_eq!(reader.u16().unwrap(), 300);
  assert_eq!(reader.u32().unwrap(), 70_000);
  assert_eq!(reader.i64().unwrap(), -9);
  assert_eq!(reader.u128().unwrap(), u128::MAX);
  assert_eq!(reader.f32().unwrap(), 1.5);
  assert_eq!(reader.raw().unwrap(), b"raw");
  assert_eq!(reader.str_ref().unwrap(), "text");
  assert_eq!(reader.opt_raw().unwrap(), None);
  assert_eq!(reader.opt_raw().unwrap(), Some(b"opt".as_slice()));
  assert!(reader.is_empty());
}

#[test]
fn truncation_and_bad_tags_are_rejected() {
  let mut writer = WireWriter::with_capacity(8);
  writer.raw(b"abc").unwrap();
  let truncated = &writer.buf[..4];
  let mut reader = WireReader::new(truncated);
  assert!(matches!(reader.raw(), Err(Error::Codec("wire truncated"))));

  let mut reader = WireReader::new(&[2]);
  assert!(matches!(
    reader.opt_raw(),
    Err(Error::Codec("wire optional tag"))
  ));
}

#[test]
fn display_uses_a_length_prefix() {
  let mut writer = WireWriter::default();
  writer.display(-42).unwrap();
  let mut reader = WireReader::new(&writer.buf);
  assert_eq!(reader.str_ref().unwrap(), "-42");
  assert!(reader.is_empty());
}

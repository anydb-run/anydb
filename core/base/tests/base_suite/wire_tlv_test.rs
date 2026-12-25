use anydb_base::{
  ENVELOPE_HEADER_LEN, EnvelopeReader, EnvelopeWriter, Error, TLV_CRITICAL, TLV_HEADER_LEN,
  TLV_TAG_MASK, tlv_critical, tlv_id, tlv_is_critical,
};

const EXT_HINT: u16 = 7;
const EXT_MANDATORY: u16 = 9;

fn build(ver: u8, flags: u8, org: u64, epoch: u32) -> Vec<u8> {
  let mut env = EnvelopeWriter::new(ver, flags);
  env.core().unwrap().u64(org);
  env.core().unwrap().u32(epoch);
  env.finish().unwrap()
}

#[test]
fn envelope_round_trips_version_flags_and_core() {
  let raw = build(3, 0xA5, 0x0102_0304_0506_0708, 0x1122_3344);
  assert_eq!(raw.len(), ENVELOPE_HEADER_LEN + 12);
  assert_eq!(raw[..2], [3, 0xA5]);
  assert_eq!(u16::from_be_bytes([raw[2], raw[3]]), 12);

  let mut reader = EnvelopeReader::parse(&raw).unwrap();
  assert_eq!(reader.version(), 3);
  assert_eq!(reader.flags(), 0xA5);
  assert_eq!(reader.core_len(), 12);
  assert_eq!(reader.core().u64().unwrap(), 0x0102_0304_0506_0708);
  assert_eq!(reader.core().u32().unwrap(), 0x1122_3344);
  assert_eq!(reader.core_remaining(), 0);
  assert!(reader.next_tlv(&[]).unwrap().is_none());
}

#[test]
fn unknown_core_tail_is_skipped_before_the_trailer() {
  // A newer writer appends 8 unknown core bytes and one TLV item.
  let mut newer = EnvelopeWriter::new(2, 0);
  {
    let core = newer.core().unwrap();
    core.u64(77);
    core.u32(5);
    core.u64(0xDEAD_BEEF_DEAD_BEEF);
  }
  newer
    .tlv(tlv_critical(EXT_MANDATORY), b"must stay")
    .unwrap();
  let raw = newer.finish().unwrap();

  // An older reader knows only the first 12 core bytes and both tags.
  let mut reader = EnvelopeReader::parse(&raw).unwrap();
  assert_eq!(reader.core().u64().unwrap(), 77);
  assert_eq!(reader.core().u32().unwrap(), 5);
  assert_eq!(reader.core_remaining(), 8);
  let tlv = reader.next_tlv(&[EXT_MANDATORY]).unwrap().unwrap();
  assert_eq!(tlv.id(), EXT_MANDATORY);
  assert!(tlv.is_critical());
  assert_eq!(tlv.payload(), b"must stay");
  assert!(reader.next_tlv(&[EXT_MANDATORY]).unwrap().is_none());
}

#[test]
fn unknown_non_critical_tag_is_skipped() {
  let mut env = EnvelopeWriter::new(1, 0);
  env.core().unwrap().u64(1);
  env.tlv(EXT_HINT, b"ignored hint").unwrap();
  env.tlv(tlv_critical(EXT_MANDATORY), b"kept").unwrap();
  let raw = env.finish().unwrap();

  let mut reader = EnvelopeReader::parse(&raw).unwrap();
  assert_eq!(reader.core().u64().unwrap(), 1);
  let tlv = reader.next_tlv(&[EXT_MANDATORY]).unwrap().unwrap();
  assert_eq!(tlv.id(), EXT_MANDATORY);
  assert_eq!(tlv.payload(), b"kept");
}

#[test]
fn unknown_critical_tag_is_rejected() {
  let mut env = EnvelopeWriter::new(1, 0);
  env.core().unwrap().u64(1);
  env.tlv(tlv_critical(EXT_MANDATORY), b"future").unwrap();
  let raw = env.finish().unwrap();

  let mut reader = EnvelopeReader::parse(&raw).unwrap();
  let err = reader.next_tlv(&[]).unwrap_err();
  assert!(matches!(err, Error::Codec("wire unknown critical tlv tag")));
}

#[test]
fn tlv_payload_reader_and_tlv_with() {
  let mut env = EnvelopeWriter::new(1, 0);
  env
    .tlv_with(EXT_HINT, |payload| {
      payload.u16(0x1234);
      payload.raw(b"abc")
    })
    .unwrap();
  let raw = env.finish().unwrap();

  let mut reader = EnvelopeReader::parse(&raw).unwrap();
  assert_eq!(reader.core_len(), 0);
  let tlv = reader.next_tlv(&[EXT_HINT]).unwrap().unwrap();
  let mut payload = tlv.reader();
  assert_eq!(payload.u16().unwrap(), 0x1234);
  assert_eq!(payload.raw().unwrap(), b"abc");
  assert!(payload.is_empty());
}

#[test]
fn tag_helpers_decode_critical_bit() {
  let tag = tlv_critical(EXT_MANDATORY);
  assert_eq!(tag & TLV_CRITICAL, TLV_CRITICAL);
  assert_eq!(tlv_id(tag), EXT_MANDATORY);
  assert!(tlv_is_critical(tag));
  assert_eq!(tlv_id(TLV_TAG_MASK), TLV_TAG_MASK);
}

#[test]
fn truncated_envelope_and_tlv_are_rejected() {
  let raw = build(1, 0, 9, 9);
  assert!(matches!(
    EnvelopeReader::parse(&raw[..3]),
    Err(Error::Codec("wire truncated"))
  ));
  assert!(matches!(
    EnvelopeReader::parse(&raw[..raw.len() - 1]),
    Err(Error::Codec("wire truncated"))
  ));

  let mut env = EnvelopeWriter::new(1, 0);
  env.tlv(EXT_HINT, b"xyz").unwrap();
  let full = env.finish().unwrap();
  let cut = full.len() - 1;
  assert!(matches!(
    EnvelopeReader::parse(&full[..cut]).unwrap().next_tlv(&[]),
    Err(Error::Codec("wire tlv truncated"))
  ));
}

#[test]
fn core_cannot_be_written_after_a_trailer_item() {
  let mut env = EnvelopeWriter::new(1, 0);
  env.core().unwrap().u8(1);
  env.tlv(EXT_HINT, b"").unwrap();
  assert!(matches!(
    env.core(),
    Err(Error::Codec("wire envelope core is sealed"))
  ));
}

#[test]
fn empty_envelope_encodes_exactly_the_header() {
  let raw = EnvelopeWriter::new(0, 0).finish().unwrap();
  assert_eq!(raw, [0, 0, 0, 0]);
  assert_eq!(ENVELOPE_HEADER_LEN, raw.len());
  assert_eq!(TLV_HEADER_LEN, 6);
  let mut reader = EnvelopeReader::parse(&raw).unwrap();
  assert_eq!(reader.core_len(), 0);
  assert!(reader.next_tlv(&[]).unwrap().is_none());
}

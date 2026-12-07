use anydb_base::EngineKind;
use anydb_mariadb_proto::{
  BINLOG_MAGIC, DEFAULT_PORT, ENGINE, Error, HEADER_LEN, MAX_PAYLOAD_LEN, PROTOCOL_VERSION,
  PacketHeader, validate_payload_len,
};

#[test]
fn header_round_trips_through_the_wire_bytes() {
  let header = PacketHeader {
    payload_len: 0x00_01_02,
    sequence_id: 7,
  };
  let raw = header.encode();
  assert_eq!(raw, [0x02, 0x01, 0x00, 0x07]);
  assert_eq!(
    PacketHeader::decode(&raw).expect("a full header decodes"),
    header
  );
  assert_eq!(header.frame_len(), HEADER_LEN + 0x00_01_02);
}

#[test]
fn truncated_header_is_rejected() {
  assert!(matches!(
    PacketHeader::decode(&[0x01, 0x02, 0x03]),
    Err(Error::ShortHeader)
  ));
}

#[test]
fn payload_above_the_physical_limit_is_rejected() {
  assert!(validate_payload_len(MAX_PAYLOAD_LEN).is_ok());
  assert!(matches!(
    validate_payload_len(MAX_PAYLOAD_LEN + 1),
    Err(Error::PayloadTooLarge(len)) if len == MAX_PAYLOAD_LEN + 1
  ));
}

#[test]
fn protocol_constants_match_the_mariadb_engine() {
  assert_eq!(ENGINE, EngineKind::MariaDb);
  assert_eq!(DEFAULT_PORT, 3306);
  assert_eq!(PROTOCOL_VERSION, 10);
  assert_eq!(BINLOG_MAGIC, [0xfe, 0x62, 0x69, 0x6e]);
}

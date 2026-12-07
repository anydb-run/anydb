use anydb_base::EngineKind;
use anydb_oracle_proto::{
  DEFAULT_PORT, ENGINE, Error, TNS_DATA, TNS_HEADER_LEN, TNS_NULL, TnsHeader, split_packet,
};

#[test]
fn packet_header_round_trips_through_the_wire_layout() {
  let header = TnsHeader::new(TNS_DATA, 5);
  let mut buf = [0_u8; TNS_HEADER_LEN + 5];
  header.encode(&mut buf).expect("buffer fits a header");
  buf[TNS_HEADER_LEN..].copy_from_slice(b"hello");
  let (decoded, body) = split_packet(&buf).expect("complete packet");
  assert_eq!(decoded, header);
  assert!(decoded.is_data());
  assert_eq!(body, b"hello");
}

#[test]
fn null_packet_is_not_data() {
  assert!(!TnsHeader::new(TNS_NULL, 0).is_data());
}

#[test]
fn truncated_header_and_body_are_rejected() {
  assert!(matches!(
    TnsHeader::parse(&[0_u8; TNS_HEADER_LEN - 1]),
    Err(Error::ShortHeader(7))
  ));
  let mut buf = [0_u8; TNS_HEADER_LEN];
  TnsHeader::new(TNS_DATA, 9)
    .encode(&mut buf)
    .expect("buffer fits a header");
  assert!(matches!(
    split_packet(&buf),
    Err(Error::TruncatedPacket { need: 17, got: 8 })
  ));
}

#[test]
fn engine_and_port_follow_the_oracle_engine() {
  assert_eq!(ENGINE, EngineKind::Oracle);
  assert_eq!(DEFAULT_PORT, EngineKind::Oracle.default_port());
  assert_eq!(DEFAULT_PORT, 1521);
}

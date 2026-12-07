use anydb_base::EngineKind;
use anydb_oracle_proto::{
  DEFAULT_PORT, ENGINE, Error, TNS_DATA, TNS_HEADER_LEN, TNS_NULL, TnsHeader, split_packet,
};

#[test]
fn packet_header_round_trips_through_the_wire_layout() {
  let total = u16::try_from(TNS_HEADER_LEN + 5).expect("packet length fits u16");
  let header = TnsHeader::new(TNS_DATA, total);
  let mut buf = [0_u8; TNS_HEADER_LEN + 5];
  header.encode(&mut buf).expect("buffer fits a header");
  buf[TNS_HEADER_LEN..].copy_from_slice(b"hello");
  assert_eq!(&buf[..2], &total.to_be_bytes());
  let (decoded, body) = split_packet(&buf).expect("complete packet");
  assert_eq!(decoded, header);
  assert_eq!(decoded.payload_len(), 5);
  assert!(decoded.is_data());
  assert_eq!(body, b"hello");
}

#[test]
fn empty_packet_is_header_only() {
  let total = u16::try_from(TNS_HEADER_LEN).expect("header length fits u16");
  let header = TnsHeader::new(TNS_NULL, total);
  let mut buf = [0_u8; TNS_HEADER_LEN];
  header.encode(&mut buf).expect("buffer fits a header");
  assert_eq!(&buf[..2], &total.to_be_bytes());
  let (decoded, body) = split_packet(&buf).expect("complete packet");
  assert_eq!(decoded, header);
  assert_eq!(decoded.payload_len(), 0);
  assert!(body.is_empty());
}

#[test]
fn null_packet_is_not_data() {
  let total = u16::try_from(TNS_HEADER_LEN).expect("header length fits u16");
  assert!(!TnsHeader::new(TNS_NULL, total).is_data());
}

#[test]
fn packet_shorter_than_the_header_is_rejected() {
  let mut raw = [0_u8; TNS_HEADER_LEN];
  raw[..2].copy_from_slice(&7_u16.to_be_bytes());
  assert!(matches!(TnsHeader::parse(&raw), Err(Error::BadLength(7))));
  let mut buf = [0_u8; TNS_HEADER_LEN];
  assert!(matches!(
    TnsHeader::new(TNS_DATA, 7).encode(&mut buf),
    Err(Error::BadLength(7))
  ));
}

#[test]
fn truncated_header_and_body_are_rejected() {
  assert!(matches!(
    TnsHeader::parse(&[0_u8; TNS_HEADER_LEN - 1]),
    Err(Error::ShortHeader(7))
  ));
  let mut buf = [0_u8; TNS_HEADER_LEN];
  TnsHeader::new(TNS_DATA, 17)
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

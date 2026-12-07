use anydb_base::EngineKind;
use anydb_oracle_proto::{
  DEFAULT_PORT, ENGINE, Error, MAX_TNS_PACKET, TNS_DATA, TNS_HEADER_LEN, TNS_NULL, TnsHeader,
  TnsKind, TnsPacket, encode_packet, fragment_into, split_packet, split_packet_bounded,
  split_packet_checked, write_packet,
};

#[test]
fn packet_header_round_trip_through_the_wire_layout() {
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

#[test]
fn every_packet_kind_round_trip() {
  let kind_li = [
    TnsKind::Connect,
    TnsKind::Accept,
    TnsKind::Ack,
    TnsKind::Refuse,
    TnsKind::Redirect,
    TnsKind::Data,
    TnsKind::Null,
    TnsKind::Abort,
    TnsKind::Resend,
    TnsKind::Marker,
  ];
  for kind in kind_li {
    let wire = encode_packet(kind, b"payload").expect("packet fits");
    let packet = TnsPacket::decode(&wire).expect("decode");
    assert_eq!(packet.header.packet_kind(), Some(kind));
    assert_eq!(packet.body, b"payload");
    let mut again = Vec::new();
    packet.encode_into(&mut again).expect("re-encode");
    assert_eq!(again, wire);
    assert_eq!(TnsKind::from_u8(kind.as_u8()), Some(kind));
  }
}

#[test]
fn unknown_packet_kind_is_rejected() {
  let mut wire = [0_u8; TNS_HEADER_LEN];
  TnsHeader::new(0x7f, TNS_HEADER_LEN as u16)
    .encode(&mut wire)
    .expect("buffer fits");
  assert!(matches!(
    split_packet_checked(&wire),
    Err(Error::BadPacketType(0x7f))
  ));
  assert!(matches!(
    TnsPacket::decode(&wire),
    Err(Error::BadPacketType(0x7f))
  ));
}

#[test]
fn oversized_packet_is_rejected_before_allocation() {
  let payload = vec![0_u8; MAX_TNS_PACKET];
  assert!(matches!(
    encode_packet(TnsKind::Data, &payload),
    Err(Error::PacketTooLarge { .. })
  ));
  let wire = encode_packet(TnsKind::Data, b"0123456789").expect("packet fits");
  assert!(matches!(
    split_packet_bounded(&wire, 12),
    Err(Error::PacketTooLarge { len: 18, max: 12 })
  ));
}

#[test]
fn fragmentation_splits_payload_at_the_sdu() {
  let payload = vec![0x5a_u8; 20_000];
  let mut out = Vec::new();
  let cnt = fragment_into(TnsKind::Data, &payload, 8192, &mut out).expect("fragment");
  assert_eq!(cnt, 3);
  let mut rest = out.as_slice();
  let mut joined = Vec::new();
  while !rest.is_empty() {
    let (header, body) = split_packet(rest).expect("complete fragment");
    assert_eq!(header.kind, TNS_DATA);
    assert!(usize::from(header.total_len) <= 8192);
    joined.extend_from_slice(body);
    rest = &rest[usize::from(header.total_len)..];
  }
  assert_eq!(joined, payload);
  assert!(fragment_into(TnsKind::Data, &[], 8192, &mut Vec::new()).expect("empty") == 0);
}

#[test]
fn invalid_sdu_is_rejected() {
  assert!(matches!(
    fragment_into(TnsKind::Data, b"x", TNS_HEADER_LEN, &mut Vec::new()),
    Err(Error::BadSdu(8))
  ));
  assert!(matches!(
    fragment_into(TnsKind::Data, b"x", MAX_TNS_PACKET + 1, &mut Vec::new()),
    Err(Error::BadSdu(_))
  ));
  let over_wire_sdu = usize::from(u16::MAX) + 1;
  assert!(matches!(
    fragment_into(TnsKind::Data, b"x", over_wire_sdu, &mut Vec::new()),
    Err(Error::BadSdu(_))
  ));
  let mut out = Vec::new();
  let cnt = fragment_into(TnsKind::Data, b"x", usize::from(u16::MAX), &mut out).expect("max sdu");
  assert_eq!(cnt, 1);
  assert_eq!(out.len(), TNS_HEADER_LEN + 1);
}

#[test]
fn bounded_split_checks_the_header_before_truncation() {
  let mut buf = [0_u8; TNS_HEADER_LEN];
  TnsHeader::new(TNS_DATA, 100)
    .encode(&mut buf)
    .expect("buffer fits a header");
  assert!(matches!(
    split_packet_bounded(&buf, 64),
    Err(Error::PacketTooLarge { len: 100, max: 64 })
  ));
  assert!(matches!(
    split_packet_bounded(&buf, 200),
    Err(Error::TruncatedPacket { need: 100, got: 8 })
  ));
  buf[..2].copy_from_slice(&7_u16.to_be_bytes());
  assert!(matches!(
    split_packet_bounded(&buf, 200),
    Err(Error::BadLength(7))
  ));
}

#[test]
fn packet_builder_rejects_inconsistent_header() {
  let packet = TnsPacket {
    header: TnsHeader::new(TNS_DATA, 12),
    body: b"longer than declared",
  };
  assert!(matches!(
    packet.encode_into(&mut Vec::new()),
    Err(Error::BadLength(12))
  ));
  let packet = TnsPacket {
    header: TnsHeader::new(0x7f, 9),
    body: b"x",
  };
  assert!(matches!(
    packet.encode_into(&mut Vec::new()),
    Err(Error::BadPacketType(0x7f))
  ));
  let mut out = Vec::new();
  write_packet(TnsKind::Marker, b"", &mut out).expect("write");
  assert_eq!(out.len(), TNS_HEADER_LEN);
}

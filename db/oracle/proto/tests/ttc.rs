use anydb_oracle_proto::{
  DataTypeDef, DataTypeNegotiation, Dty, Error, MAX_TNS_PACKET, NSPTL_LONG_MARKER,
  PROTOCOL_NEGOTIATION_LEN, ProtocolNegotiation, TNS_DATA, TNS_VERSION_315, TnsKind, TtcFrame,
  TtcMsgKind, TtcWriter, split_packet, write_packet,
};

#[test]
fn ttc_frame_round_trip_short_and_long() {
  let short = TtcFrame {
    kind: TtcMsgKind::Function,
    body: b"call-body",
  };
  let mut wire = Vec::new();
  short.encode_into(&mut wire).expect("encode");
  assert_eq!(wire.len(), short.frame_len());
  let (decoded, consumed) = TtcFrame::decode(&wire).expect("decode");
  assert_eq!(decoded, short);
  assert_eq!(consumed, wire.len());

  let body = vec![0x41_u8; 70_000];
  let long = TtcFrame {
    kind: TtcMsgKind::RowData,
    body: &body,
  };
  let mut wire = Vec::new();
  long.encode_into(&mut wire).expect("encode long");
  assert_eq!(&wire[..2], &NSPTL_LONG_MARKER.to_be_bytes());
  assert_eq!(wire.len(), long.frame_len());
  let (decoded, consumed) = TtcFrame::decode(&wire).expect("decode long");
  assert_eq!(decoded, long);
  assert_eq!(consumed, wire.len());
}

#[test]
fn ttc_writer_upgrades_and_accepts_explicit_long_prefix() {
  let mut wire = Vec::new();
  {
    let mut writer = TtcWriter::begin(TtcMsgKind::RowData, &mut wire);
    writer.put_u8(7);
    writer.put_bytes(&vec![0x22_u8; 70_000]);
    writer.finish().expect("finish");
  }
  assert_eq!(&wire[..2], &NSPTL_LONG_MARKER.to_be_bytes());
  let (decoded, consumed) = TtcFrame::decode(&wire).expect("decode");
  assert_eq!(decoded.kind, TtcMsgKind::RowData);
  assert_eq!(decoded.body[0], 7);
  assert_eq!(decoded.body.len(), 70_001);
  assert_eq!(consumed, wire.len());

  let mut wire = Vec::new();
  {
    let mut writer = TtcWriter::begin_long(TtcMsgKind::Status, &mut wire);
    writer.put_u16(0x1234);
    writer.finish().expect("finish long");
  }
  let (decoded, _) = TtcFrame::decode(&wire).expect("decode explicit long");
  assert_eq!(decoded.kind, TtcMsgKind::Status);
  assert_eq!(decoded.body, 0x1234_u16.to_be_bytes());
}

#[test]
fn malformed_ttc_frame_is_rejected() {
  assert!(matches!(
    TtcFrame::decode(&[]),
    Err(Error::NeedBytes { need: 2, got: 0 })
  ));
  assert!(matches!(
    TtcFrame::decode(&[0, 0, 1]),
    Err(Error::BadTtcLength)
  ));
  assert!(matches!(
    TtcFrame::decode(&[0, 2, 0x7f, 0]),
    Err(Error::BadTtcKind(0x7f))
  ));
  assert!(matches!(
    TtcFrame::decode(&[0, 5, 3, 0]),
    Err(Error::NeedBytes { need: 7, got: 4 })
  ));
  assert!(matches!(
    TtcFrame::decode(&[0xff, 0xff]),
    Err(Error::NeedBytes { need: 6, got: 2 })
  ));
  assert!(matches!(
    TtcFrame::decode(&[0xff, 0xff, 0, 0, 0, 0, 3]),
    Err(Error::BadTtcLength)
  ));
  let oversized = vec![0_u8; MAX_TNS_PACKET];
  let frame = TtcFrame {
    kind: TtcMsgKind::Lob,
    body: &oversized,
  };
  assert!(matches!(
    frame.encode_into(&mut Vec::new()),
    Err(Error::TtcFrameTooLarge(_))
  ));
}

#[test]
fn protocol_negotiation_round_trip() {
  let mut wire = [0_u8; PROTOCOL_NEGOTIATION_LEN];
  let default = ProtocolNegotiation::default();
  default.encode_into(&mut wire).expect("encode");
  assert_eq!(ProtocolNegotiation::decode(&wire).expect("decode"), default);
  assert!(default.has_long_ttc_len());

  let old = ProtocolNegotiation {
    version: TNS_VERSION_315 - 1,
    ..default
  };
  assert!(!old.has_long_ttc_len());
  let mut wire = [0_u8; PROTOCOL_NEGOTIATION_LEN + 1];
  old.encode_into(&mut wire).expect("encode");
  assert!(matches!(
    ProtocolNegotiation::decode(&wire),
    Err(Error::BadTtcLength)
  ));
  assert!(matches!(
    ProtocolNegotiation::decode(&[0_u8; PROTOCOL_NEGOTIATION_LEN - 1]),
    Err(Error::NeedBytes { .. })
  ));
}

#[test]
fn data_type_negotiation_round_trip() {
  let mut wire = Vec::new();
  let default = DataTypeNegotiation::default();
  default.encode_into(&mut wire).expect("encode");
  let decoded = DataTypeNegotiation::decode(&wire).expect("decode");
  assert_eq!(decoded, default);
  assert!(decoded.contains(Dty::Blob));
  assert!(decoded.contains(Dty::Timestamp));
  assert!(!decoded.contains(Dty::Long));

  let custom = DataTypeNegotiation {
    data_type_li: vec![
      DataTypeDef::new(Dty::Varchar, 10, 0),
      DataTypeDef::new(Dty::Number, 38, 2),
    ],
  };
  let mut wire = Vec::new();
  custom.encode_into(&mut wire).expect("encode custom");
  assert_eq!(
    DataTypeNegotiation::decode(&wire).expect("decode custom"),
    custom
  );

  let mut unknown = Vec::new();
  unknown.extend_from_slice(&1_u16.to_be_bytes());
  unknown.extend_from_slice(&[0x7f, 0, 0]);
  assert!(matches!(
    DataTypeNegotiation::decode(&unknown),
    Err(Error::BadDty(0x7f))
  ));

  let mut short = Vec::new();
  short.extend_from_slice(&2_u16.to_be_bytes());
  short.extend_from_slice(&[1, 0, 0]);
  assert!(matches!(
    DataTypeNegotiation::decode(&short),
    Err(Error::NeedBytes { .. })
  ));

  let mut trailing = Vec::new();
  trailing.extend_from_slice(&0_u16.to_be_bytes());
  trailing.push(0);
  assert!(matches!(
    DataTypeNegotiation::decode(&trailing),
    Err(Error::BadTtcLength)
  ));
}

#[test]
fn dty_discriminant_round_trip() {
  let dty_li = [
    Dty::Varchar,
    Dty::Number,
    Dty::BinaryInteger,
    Dty::Float,
    Dty::Str,
    Dty::Long,
    Dty::Vcs,
    Dty::DateTime,
    Dty::Raw,
    Dty::Clob,
    Dty::Blob,
    Dty::Timestamp,
    Dty::TimestampTz,
  ];
  for dty in dty_li {
    assert_eq!(Dty::from_u8(dty.as_u8()), Some(dty));
  }
  assert_eq!(Dty::from_u8(0), None);
}

#[test]
fn tns_data_carries_a_ttc_frame() {
  let frame = TtcFrame {
    kind: TtcMsgKind::Protocol,
    body: b"negotiated",
  };
  let mut frame_wire = Vec::new();
  frame.encode_into(&mut frame_wire).expect("encode frame");
  let mut packet = Vec::new();
  write_packet(TnsKind::Data, &frame_wire, &mut packet).expect("wrap");
  let (header, body) = split_packet(&packet).expect("split");
  assert_eq!(header.kind, TNS_DATA);
  let (decoded, consumed) = TtcFrame::decode(body).expect("decode frame");
  assert_eq!(decoded, frame);
  assert_eq!(consumed, body.len());
}

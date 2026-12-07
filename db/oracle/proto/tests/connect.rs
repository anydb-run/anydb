use anydb_oracle_proto::{
  AcceptPacket, CONNECT_HEADER_LEN, ConnectData, ConnectDescriptor, ConnectHeader, ConnectPacket,
  Error, MAX_TNS_CONNECT_DATA, TNS_HEADER_LEN, TNS_VERSION_DESIRED, TnsKind, decode_redirect,
  decode_refuse, encode_redirect, encode_refuse, parse_user_at_tenant, split_packet,
  split_packet_kind, split_service_name,
};

const DESCRIPTOR: &[u8] = b"(DESCRIPTION=(ADDRESS_LIST=(ADDRESS=(PROTOCOL=TCP)(HOST=db.local)(PORT=1521)))(CONNECT_DATA=(SERVICE_NAME=acme/pdb1)(SERVER=DEDICATED)))";

#[test]
fn descriptor_parses_address_and_service_name() {
  let descriptor = ConnectDescriptor::parse(DESCRIPTOR).expect("parse");
  assert_eq!(descriptor.name, None);
  assert_eq!(descriptor.address_li.len(), 1);
  let address = descriptor.address_li[0];
  assert_eq!(address.protocol, Some("TCP"));
  assert_eq!(address.host, Some("db.local"));
  assert_eq!(address.port, Some(1521));
  assert!(!address.is_tls());
  let data = descriptor.connect_data.expect("connect data");
  assert_eq!(data.service_name, Some("acme/pdb1"));
  assert_eq!(data.server, Some("DEDICATED"));
  assert_eq!(descriptor.tenant(), Some("acme"));
  assert_eq!(descriptor.pdb(), Some("pdb1"));
  assert_eq!(descriptor.sid(), None);
}

#[test]
fn sid_and_tcps_are_accepted() {
  let raw = b"(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=secure.local)(PORT=2484))(CONNECT_DATA=(SID=ORCL)))";
  let descriptor = ConnectDescriptor::parse(raw).expect("parse");
  assert!(descriptor.address_li[0].is_tls());
  assert_eq!(descriptor.address_li[0].port, Some(2484));
  assert_eq!(descriptor.sid(), Some("ORCL"));
  assert_eq!(descriptor.tenant(), None);
  assert_eq!(descriptor.pdb(), None);
  assert_eq!(
    descriptor.connect_data,
    Some(ConnectData {
      service_name: None,
      sid: Some("ORCL"),
      server: None,
      tenant: None,
      pdb: None,
    })
  );
}

#[test]
fn address_list_is_flattened() {
  let raw = b"(DESCRIPTION_LIST=(DESCRIPTION=(ADDRESS_LIST=(ADDRESS=(PROTOCOL=TCP)(HOST=a)(PORT=1))(ADDRESS=(PROTOCOL=TCP)(HOST=b)(PORT=2)))(CONNECT_DATA=(SERVICE_NAME=t/p))))";
  let descriptor = ConnectDescriptor::parse(raw).expect("parse");
  assert_eq!(descriptor.address_li.len(), 2);
  assert_eq!(descriptor.address_li[1].host, Some("b"));
  assert_eq!(descriptor.tenant(), Some("t"));
  assert_eq!(descriptor.pdb(), Some("p"));
}

#[test]
fn user_at_tenant_is_split_without_allocation() {
  let login = parse_user_at_tenant("scott@acme").expect("login");
  assert_eq!(login.user, "scott");
  assert_eq!(login.tenant, Some("acme"));
  let login = parse_user_at_tenant(" scott ").expect("login");
  assert_eq!(login.user, "scott");
  assert_eq!(login.tenant, None);
  assert!(matches!(
    parse_user_at_tenant(""),
    Err(Error::BadLogin("empty login name"))
  ));
  assert!(matches!(
    parse_user_at_tenant("@acme"),
    Err(Error::BadLogin("empty user"))
  ));
  assert!(matches!(
    parse_user_at_tenant("scott@"),
    Err(Error::BadLogin("empty tenant"))
  ));
}

#[test]
fn split_service_name_handles_plain_and_tenant_form() {
  assert_eq!(split_service_name("acme/pdb1"), ("acme", Some("pdb1")));
  assert_eq!(split_service_name("acme"), ("acme", None));
  assert_eq!(split_service_name("acme/"), ("acme/", None));
  assert_eq!(split_service_name("/pdb"), ("/pdb", None));
}

#[test]
fn connect_packet_round_trip_with_fixed_header() {
  let packet = ConnectPacket::new(DESCRIPTOR).expect("connect packet");
  let mut wire = Vec::new();
  packet.encode_into(&mut wire).expect("encode");
  let (header, _) = split_packet(&wire).expect("split");
  assert_eq!(header.kind, TnsKind::Connect.as_u8());
  assert_eq!(
    usize::from(header.total_len),
    TNS_HEADER_LEN + CONNECT_HEADER_LEN + DESCRIPTOR.len()
  );
  let decoded = ConnectPacket::decode(&wire).expect("decode");
  assert_eq!(decoded, packet);
  assert_eq!(decoded.header.version, TNS_VERSION_DESIRED);
  assert!(decoded.header.has_long_ttc_len());
  assert_eq!(decoded.connect_data, DESCRIPTOR);
}

#[test]
fn accept_redirect_and_refuse_round_trip() {
  let accept = AcceptPacket::new(b"server-data").expect("accept");
  let mut wire = Vec::new();
  accept.encode_into(&mut wire).expect("encode accept");
  let decoded = AcceptPacket::decode(&wire).expect("decode accept");
  assert_eq!(decoded, accept);
  assert_eq!(decoded.connect_data, b"server-data");

  let mut wire = Vec::new();
  encode_redirect(DESCRIPTOR, &mut wire).expect("encode redirect");
  assert_eq!(decode_redirect(&wire).expect("decode redirect"), DESCRIPTOR);
  assert!(matches!(decode_refuse(&wire), Err(Error::BadPacketType(5))));

  let mut wire = Vec::new();
  encode_refuse(b"listener busy", &mut wire).expect("encode refuse");
  assert_eq!(
    decode_refuse(&wire).expect("decode refuse"),
    b"listener busy"
  );
  assert!(matches!(
    split_packet_kind(&wire, TnsKind::Data),
    Err(Error::BadPacketType(4))
  ));
}

#[test]
fn malformed_descriptor_is_rejected() {
  let case_li: &[&[u8]] = &[
    b"(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)",
    b"(FOO=BAR)",
    b"(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=))",
    b"(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=h)(PORT=not-a-port)))",
    b"(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP))) trailing",
  ];
  for raw in case_li {
    assert!(
      matches!(ConnectDescriptor::parse(raw), Err(Error::BadDescriptor(_))),
      "expected rejection for {raw:?}"
    );
  }
  assert!(matches!(
    ConnectDescriptor::parse(&[0xff, 0xfe, 0xfd]),
    Err(Error::BadUtf8)
  ));
}

#[test]
fn quoted_values_keep_slashes_spaces_and_parens() {
  let raw = b"(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=\"db(1).local\")(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=\"acme/pdb1\")))";
  let descriptor = ConnectDescriptor::parse(raw).expect("parse");
  assert_eq!(descriptor.address_li[0].host, Some("db(1).local"));
  let data = descriptor.connect_data.expect("connect data");
  assert_eq!(data.service_name, Some("acme/pdb1"));
  assert_eq!(descriptor.tenant(), Some("acme"));
  assert_eq!(descriptor.pdb(), Some("pdb1"));

  let raw = b"(DESCRIPTION=(CONNECT_DATA=(SERVICE_NAME='acme/pdb 1')))";
  let descriptor = ConnectDescriptor::parse(raw).expect("parse single quotes");
  let data = descriptor.connect_data.expect("connect data");
  assert_eq!(data.service_name, Some("acme/pdb 1"));
  assert_eq!(descriptor.tenant(), Some("acme"));
  assert_eq!(descriptor.pdb(), Some("pdb 1"));
}

#[test]
fn doubled_and_escaped_quotes_do_not_end_the_value() {
  let raw = b"(DESCRIPTION=(CONNECT_DATA=(SERVICE_NAME=\"acme\"\"pdb\")))";
  let descriptor = ConnectDescriptor::parse(raw).expect("parse doubled quote");
  let data = descriptor.connect_data.expect("connect data");
  assert_eq!(data.service_name, Some("acme\"\"pdb"));

  let raw = b"(DESCRIPTION=(CONNECT_DATA=(SERVICE_NAME='acme\\'pdb')))";
  let descriptor = ConnectDescriptor::parse(raw).expect("parse escaped quote");
  let data = descriptor.connect_data.expect("connect data");
  assert_eq!(data.service_name, Some("acme\\'pdb"));
}

#[test]
fn unterminated_quoted_values_are_rejected() {
  let case_li: &[&[u8]] = &[
    b"(DESCRIPTION=(CONNECT_DATA=(SERVICE_NAME=\"acme/pdb1)))",
    b"(DESCRIPTION=(CONNECT_DATA=(SERVICE_NAME='acme/pdb1)))",
    b"(DESCRIPTION=(CONNECT_DATA=(SERVICE_NAME=\"acme\\\")))",
  ];
  for raw in case_li {
    assert!(
      matches!(ConnectDescriptor::parse(raw), Err(Error::BadDescriptor(_))),
      "expected rejection for {raw:?}"
    );
  }
}

#[test]
fn oversized_descriptor_is_rejected_before_parsing() {
  let oversized = vec![b'x'; MAX_TNS_CONNECT_DATA + 1];
  assert!(matches!(
    ConnectDescriptor::parse(&oversized),
    Err(Error::ConnectDataTooLarge(len)) if len == oversized.len()
  ));
}

#[test]
fn deeply_nested_descriptor_is_rejected_without_overflow() {
  let depth = 10_000;
  let mut raw = Vec::with_capacity(32 + depth * 4);
  raw.extend_from_slice(b"(DESCRIPTION=");
  for _ in 0..depth {
    raw.extend_from_slice(b"(A=");
  }
  raw.push(b'x');
  raw.resize(raw.len() + depth, b')');
  raw.push(b')');
  assert!(matches!(
    ConnectDescriptor::parse(&raw),
    Err(Error::BadDescriptor("descriptor nesting too deep"))
  ));

  let nested_open = vec![b'('; 20_000];
  assert!(ConnectDescriptor::parse(&nested_open).is_err());
}

#[test]
fn connect_data_ceiling_and_offset_are_enforced() {
  let oversized = vec![b'x'; MAX_TNS_CONNECT_DATA + 1];
  assert!(matches!(
    ConnectPacket::new(&oversized),
    Err(Error::ConnectDataTooLarge(_))
  ));

  let header = ConnectHeader {
    connect_data_offset: 10,
    ..ConnectHeader::default()
  };
  let mut fixed = [0_u8; CONNECT_HEADER_LEN];
  header.encode_into(&mut fixed).expect("encode header");
  assert!(matches!(
    ConnectHeader::decode(&fixed),
    Err(Error::BadConnectOffset(10))
  ));

  let mut short = [0_u8; CONNECT_HEADER_LEN - 1];
  assert!(matches!(
    ConnectHeader::decode(&short),
    Err(Error::NeedBytes { .. })
  ));
  assert!(matches!(
    ConnectHeader::default().encode_into(&mut short),
    Err(Error::NeedBytes { .. })
  ));
}

#[test]
fn connect_data_range_beyond_the_packet_is_malformed() {
  let packet = ConnectPacket::new(b"x").expect("connect packet");
  let mut wire = Vec::new();
  packet.encode_into(&mut wire).expect("encode");
  let length_at = TNS_HEADER_LEN + 32;
  wire[length_at..length_at + 2].copy_from_slice(&100_u16.to_be_bytes());
  assert!(matches!(
    ConnectPacket::decode(&wire),
    Err(Error::MalformedPacket(_))
  ));
  assert!(matches!(
    AcceptPacket::decode(&wire),
    Err(Error::BadPacketType(_))
  ));
}

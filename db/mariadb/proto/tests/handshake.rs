use anydb_mariadb_proto::{
  CLIENT_CONNECT_ATTRS, CLIENT_CONNECT_WITH_DB, CLIENT_DEPRECATE_EOF, CLIENT_PLUGIN_AUTH,
  CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA, CLIENT_PROTOCOL_41, CLIENT_PS_MULTI_RESULTS,
  CLIENT_SECURE_CONNECTION, CLIENT_SESSION_TRACK, CLIENT_SSL, DEFAULT_MAX_PACKET_SIZE, Error,
  HandshakeResponse41, HandshakeV10, MAX_SCRAMBLE_LEN, SERVER_CAPABILITY, SERVER_VERSION,
  SSL_REQUEST_LEN, SslRequest,
};

fn scramble_20() -> [u8; 20] {
  let mut out = [0_u8; 20];
  for (index, byte) in out.iter_mut().enumerate() {
    *byte = (index as u8).wrapping_mul(7).wrapping_add(1);
  }
  out
}

#[test]
fn handshake_v10_round_trips_the_native_scramble() {
  let scramble = scramble_20();
  let capability = SERVER_CAPABILITY
    | CLIENT_SECURE_CONNECTION
    | CLIENT_PLUGIN_AUTH
    | CLIENT_DEPRECATE_EOF
    | CLIENT_SESSION_TRACK;
  let handshake = HandshakeV10::new(
    SERVER_VERSION,
    0x1234_5678,
    &scramble,
    "mysql_native_password",
    capability,
  );
  assert_eq!(handshake.server_version, "13.2.1-MariaDB-AnyDB");
  assert_eq!(handshake.scramble_len(), 20);
  assert_eq!(handshake.status, 2);
  assert_eq!(handshake.extended_capability, 0);

  let mut wire = Vec::new();
  handshake.encode(&mut wire).expect("handshake encodes");
  let decoded = HandshakeV10::decode(&wire).expect("handshake decodes");
  assert_eq!(decoded, handshake);
  assert!(decoded.scramble_eq(&scramble));
  assert!(decoded.has_capability(CLIENT_PLUGIN_AUTH));

  let mut copy = [0_u8; MAX_SCRAMBLE_LEN];
  let len = decoded.scramble_copy(&mut copy);
  assert_eq!(len, 20);
  assert_eq!(&copy[..len], &scramble);
}

#[test]
fn handshake_v10_round_trips_the_ed25519_scramble() {
  let mut scramble = [0_u8; 32];
  for (index, byte) in scramble.iter_mut().enumerate() {
    *byte = (index as u8).wrapping_mul(13).wrapping_add(3);
  }
  let handshake = HandshakeV10::new(
    SERVER_VERSION,
    42,
    &scramble,
    "client_ed25519",
    SERVER_CAPABILITY,
  );
  let mut wire = Vec::new();
  handshake.encode(&mut wire).expect("handshake encodes");
  let decoded = HandshakeV10::decode(&wire).expect("handshake decodes");
  assert_eq!(decoded.scramble_len(), 32);
  assert!(decoded.scramble_eq(&scramble));
  assert_eq!(decoded.auth_plugin_name, "client_ed25519");
}

#[test]
fn handshake_v10_round_trips_without_plugin_auth() {
  let scramble = scramble_20();
  let capability = SERVER_CAPABILITY & !CLIENT_PLUGIN_AUTH;
  let handshake = HandshakeV10::new(
    SERVER_VERSION,
    7,
    &scramble,
    "mysql_native_password",
    capability,
  );
  let mut wire = Vec::new();
  handshake.encode(&mut wire).expect("handshake encodes");
  let decoded = HandshakeV10::decode(&wire).expect("handshake decodes");
  assert_eq!(decoded.auth_plugin_name, "");
  assert_eq!(decoded.capability, capability);
  assert_eq!(decoded.scramble_len(), 20);
  assert!(decoded.scramble_eq(&scramble));
  assert_eq!(wire.last(), Some(&0));
}

#[test]
fn handshake_v10_rejects_a_wrong_protocol_version() {
  let scramble = scramble_20();
  let handshake = HandshakeV10::new(SERVER_VERSION, 1, &scramble, "mysql_native_password", 0);
  let mut wire = Vec::new();
  handshake.encode(&mut wire).expect("handshake encodes");
  wire[0] = 9;
  assert!(matches!(
    HandshakeV10::decode(&wire),
    Err(Error::UnsupportedProtocol(9))
  ));
  assert!(matches!(
    HandshakeV10::decode(&[]),
    Err(Error::Eof { need: 1, got: 0 })
  ));
}

#[test]
fn handshake_response_round_trips_every_optional_field() {
  let auth = scramble_20();
  let capability = CLIENT_PROTOCOL_41
    | CLIENT_SECURE_CONNECTION
    | CLIENT_PLUGIN_AUTH
    | CLIENT_CONNECT_WITH_DB
    | CLIENT_CONNECT_ATTRS
    | CLIENT_PS_MULTI_RESULTS;
  let mut response =
    HandshakeResponse41::new(capability, DEFAULT_MAX_PACKET_SIZE, 0x2d, "any_user", &auth);
  response.database = Some("app");
  response.auth_plugin_name = Some("mysql_native_password");
  response.connect_attr = Some(&b"_client_name\0anydb"[..]);
  assert!(response.has_capability(CLIENT_CONNECT_ATTRS));

  let mut wire = Vec::new();
  response.encode(&mut wire).expect("response encodes");
  let decoded = HandshakeResponse41::decode(&wire).expect("response decodes");
  assert_eq!(decoded, response);
  assert_eq!(decoded.database, Some("app"));
  assert_eq!(decoded.auth_plugin_name, Some("mysql_native_password"));
  assert_eq!(decoded.connect_attr, Some(&b"_client_name\0anydb"[..]));
}

#[test]
fn handshake_response_round_trips_a_lenenc_auth_response() {
  let auth = [0x11_u8; 32];
  let capability = CLIENT_PROTOCOL_41
    | CLIENT_PLUGIN_AUTH
    | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
    | CLIENT_SESSION_TRACK;
  let mut response = HandshakeResponse41::new(capability, 1024, 0x2d, "tenant_user", &auth);
  response.auth_plugin_name = Some("caching_sha2_password");
  let mut wire = Vec::new();
  response.encode(&mut wire).expect("response encodes");
  let decoded = HandshakeResponse41::decode(&wire).expect("response decodes");
  assert_eq!(decoded.auth_response, &auth[..]);
  assert_eq!(decoded.auth_plugin_name, Some("caching_sha2_password"));
}

#[test]
fn handshake_response_requires_the_41_protocol() {
  let mut wire = Vec::new();
  wire.extend_from_slice(&CLIENT_SECURE_CONNECTION.to_le_bytes());
  wire.extend_from_slice(&1024_u32.to_le_bytes());
  wire.push(0x2d);
  wire.extend_from_slice(&[0_u8; 23]);
  wire.extend_from_slice(b"user\0");
  wire.push(0);
  assert!(matches!(
    HandshakeResponse41::decode(&wire),
    Err(Error::MissingCapability("CLIENT_PROTOCOL_41"))
  ));
}

#[test]
fn ssl_request_round_trips_in_32_bytes() {
  let request = SslRequest::new(DEFAULT_MAX_PACKET_SIZE, 0x2d);
  assert_eq!(request.capability & CLIENT_SSL, CLIENT_SSL);
  let mut wire = Vec::new();
  request.encode(&mut wire).expect("ssl request encodes");
  assert_eq!(wire.len(), SSL_REQUEST_LEN);
  assert_eq!(
    SslRequest::decode(&wire).expect("ssl request decodes"),
    request
  );
  wire[1] &= !0x08;
  assert!(matches!(
    SslRequest::decode(&wire),
    Err(Error::MissingCapability("CLIENT_SSL"))
  ));
}

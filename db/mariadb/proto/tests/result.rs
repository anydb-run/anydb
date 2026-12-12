use anydb_mariadb_err::Error as MariaDbError;
use anydb_mariadb_proto::{
  DEPRECATE_EOF_MIN_LEN, EOF_HEADER, ER_UNKNOWN_ERROR, ERR_HEADER, EofPacket, ErrPacket, Error,
  OK_HEADER, OkPacket, SERVER_STATUS_AUTOCOMMIT, SERVER_STATUS_MORE_RESULTS_EXISTS,
  SQLSTATE_GENERAL_ERROR, is_eof_packet,
};

#[test]
fn ok_packet_round_trips_length_encoded_count() {
  let packet = OkPacket {
    header: OK_HEADER,
    affected_row: 70_000,
    last_insert_id: 0x0100_0000,
    status: SERVER_STATUS_AUTOCOMMIT,
    warning_count: 3,
    info: b"rows matched",
  };
  let mut wire = Vec::new();
  packet.encode(&mut wire);
  assert_eq!(wire[0], OK_HEADER);
  assert_eq!(OkPacket::decode(&wire).expect("OK decodes"), packet);
  assert!(!is_eof_packet(&wire));
  assert_eq!(
    OkPacket::decode(&wire).expect("OK decodes").affected_row,
    70_000
  );
}

#[test]
fn deprecated_eof_ok_packet_round_trips() {
  let packet = OkPacket::eof(SERVER_STATUS_MORE_RESULTS_EXISTS);
  assert_eq!(packet.header, EOF_HEADER);
  assert!(packet.info.is_empty());
  let mut wire = Vec::new();
  packet.encode(&mut wire);
  assert_eq!(wire.len(), 7);
  assert_eq!(OkPacket::decode(&wire).expect("EOF OK decodes"), packet);
}

#[test]
fn deprecate_eof_terminator_reaches_the_minimum_length() {
  let packet = OkPacket::deprecate_eof(SERVER_STATUS_AUTOCOMMIT);
  assert_eq!(packet.header, EOF_HEADER);
  let mut wire = Vec::new();
  packet.encode(&mut wire);
  assert!(wire.len() >= DEPRECATE_EOF_MIN_LEN);
  assert!(!is_eof_packet(&wire));
  assert_eq!(OkPacket::decode(&wire).expect("terminator decodes"), packet);
}

#[test]
fn eof_packet_round_trips_and_detects_the_legacy_frame() {
  let packet = EofPacket::new(1, SERVER_STATUS_AUTOCOMMIT);
  let mut wire = Vec::new();
  packet.encode(&mut wire);
  assert_eq!(wire.len(), 5);
  assert!(is_eof_packet(&wire));
  assert_eq!(EofPacket::decode(&wire).expect("EOF decodes"), packet);
  wire[0] = OK_HEADER;
  assert!(matches!(
    EofPacket::decode(&wire),
    Err(Error::BadValue("EOF packet header"))
  ));
}

#[test]
fn err_packet_round_trips_sqlstate_and_message() {
  let packet = ErrPacket::new(1146, b"42S02", b"Table 'app.item' doesn't exist");
  let mut wire = Vec::new();
  packet.encode(&mut wire).expect("ERR encodes");
  assert_eq!(wire[0], ERR_HEADER);
  assert_eq!(wire[3], b'#');
  assert_eq!(ErrPacket::decode(&wire).expect("ERR decodes"), packet);

  let bare = ErrPacket::new(1105, &[], b"plain");
  let mut wire = Vec::new();
  bare.encode(&mut wire).expect("ERR encodes");
  assert_eq!(ErrPacket::decode(&wire).expect("ERR decodes"), bare);
}

#[test]
fn err_packet_maps_a_native_diagnostic() {
  let diagnostic = MariaDbError::Native {
    code: "42S02",
    vendor_errno: 1146,
    message: "Table '%s' doesn't exist",
  };
  let packet = ErrPacket::from_error(&diagnostic);
  assert_eq!(packet.code, 1146);
  assert_eq!(packet.sqlstate, b"42S02");
  let mut wire = Vec::new();
  packet.encode(&mut wire).expect("ERR encodes");
  assert_eq!(ErrPacket::decode(&wire).expect("ERR decodes"), packet);
}

#[test]
fn err_packet_defaults_to_the_general_sqlstate() {
  let mut wire = vec![ERR_HEADER];
  wire.extend_from_slice(&ER_UNKNOWN_ERROR.to_le_bytes());
  wire.extend_from_slice(b"#HY000");
  wire.extend_from_slice(b"fallback");
  let packet = ErrPacket::decode(&wire).expect("ERR decodes");
  assert_eq!(packet.code, ER_UNKNOWN_ERROR);
  assert_eq!(packet.sqlstate, SQLSTATE_GENERAL_ERROR);
  assert_eq!(packet.message, b"fallback");

  let bad = ErrPacket::new(1, b"HY00", b"short");
  assert!(matches!(
    bad.encode(&mut Vec::new()),
    Err(Error::BadValue("ERR packet SQLSTATE length"))
  ));
}

#[test]
fn result_decoder_rejects_foreign_header() {
  assert!(matches!(
    OkPacket::decode(&[ERR_HEADER, 0, 0]),
    Err(Error::BadValue("OK packet header"))
  ));
  assert!(matches!(
    ErrPacket::decode(&[OK_HEADER, 0, 0]),
    Err(Error::BadValue("ERR packet header"))
  ));
}

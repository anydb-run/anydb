use anydb_oracle_err::{OracleDiag, lookup_ora};
use anydb_oracle_proto::{
  ControlRequest, Dty, Error, LOB_PIECE_FIRST, LOB_PIECE_LAST, LobChunk, LobRead2, LobWrite2,
  OALL8_EXECUTE, OALL8_FETCH, OALL8_PARSE, OALL8_RETURNING, Oall8Bind, Oall8Request, OerError, Row,
  RowSet, TransactionRequest, TtcFrame, TtcFunction, TtcMsgKind, TtcRequest, TtcWriter,
};

#[test]
fn oall8_round_trip_with_returning_out_bind() {
  let mut request = Oall8Request::new(7, b"BEGIN :2 := f(:1); END;");
  request.flag = OALL8_PARSE | OALL8_EXECUTE | OALL8_FETCH | OALL8_RETURNING;
  request.fetch_count = 100;
  request.bind_li = vec![
    Oall8Bind::new(b":1", Dty::Varchar).with_value(b"scott"),
    Oall8Bind::new(b":2", Dty::Number).as_out(),
  ];
  let mut wire = Vec::new();
  request.encode_into(&mut wire).expect("encode");
  let (decoded, consumed) = Oall8Request::decode(&wire).expect("decode");
  assert_eq!(consumed, wire.len());
  assert_eq!(decoded, request);
  assert!(decoded.has_returning());
  assert_eq!(decoded.bind_li[1].value, None);
  assert!(decoded.bind_li[1].out);
}

#[test]
fn commit_and_rollback_round_trip() {
  for request in [TransactionRequest::commit(), TransactionRequest::rollback()] {
    let mut wire = Vec::new();
    request.encode_into(&mut wire).expect("encode");
    let (decoded, consumed) = TransactionRequest::decode(&wire).expect("decode");
    assert_eq!(decoded, request);
    assert_eq!(consumed, wire.len());
  }
  assert!(matches!(
    TransactionRequest::new(TtcFunction::Oping, 0),
    Err(Error::BadFunction(19))
  ));
  let mut ping = Vec::new();
  ControlRequest::Ping.encode_into(&mut ping).expect("ping");
  assert!(matches!(
    TransactionRequest::decode(&ping),
    Err(Error::BadFunction(19))
  ));
  let mut empty = Vec::new();
  TtcRequest {
    function: TtcFunction::Ocommit,
    body: &[],
  }
  .encode_into(&mut empty)
  .expect("empty commit");
  assert!(matches!(
    TransactionRequest::decode(&empty),
    Err(Error::BadTtcLength)
  ));
}

#[test]
fn cursor_and_session_control_round_trip() {
  for request in [
    ControlRequest::Open { cursor_id: 42 },
    ControlRequest::Close { cursor_id: 42 },
    ControlRequest::Ping,
    ControlRequest::Logoff,
  ] {
    let mut wire = Vec::new();
    request.encode_into(&mut wire).expect("encode");
    let (decoded, consumed) = ControlRequest::decode(&wire).expect("decode");
    assert_eq!(decoded, request);
    assert_eq!(consumed, wire.len());
  }
  let mut commit = Vec::new();
  TransactionRequest::commit()
    .encode_into(&mut commit)
    .expect("commit");
  assert!(matches!(
    ControlRequest::decode(&commit),
    Err(Error::BadFunction(14))
  ));

  let mut bad_open = Vec::new();
  TtcRequest {
    function: TtcFunction::Oopen,
    body: &[0, 1, 2],
  }
  .encode_into(&mut bad_open)
  .expect("bad open");
  assert!(matches!(
    ControlRequest::decode(&bad_open),
    Err(Error::BadTtcLength)
  ));

  let mut bad_ping = Vec::new();
  TtcRequest {
    function: TtcFunction::Oping,
    body: &[0],
  }
  .encode_into(&mut bad_ping)
  .expect("bad ping");
  assert!(matches!(
    ControlRequest::decode(&bad_ping),
    Err(Error::BadTtcLength)
  ));
}

#[test]
fn row_set_round_trip_with_null() {
  let row_set = RowSet::new(vec![
    Row::new(vec![Some(b"1"), None, Some(b"alpha")]),
    Row::new(Vec::new()),
  ]);
  let mut wire = Vec::new();
  row_set.encode_into(&mut wire).expect("encode");
  let (decoded, consumed) = RowSet::decode(&wire).expect("decode");
  assert_eq!(decoded, row_set);
  assert_eq!(consumed, wire.len());
  assert!(matches!(
    RowSet::decode(&Vec::new()),
    Err(Error::NeedBytes { .. })
  ));

  let mut wrong = Vec::new();
  TtcFrame {
    kind: TtcMsgKind::Function,
    body: b"x",
  }
  .encode_into(&mut wrong)
  .expect("frame");
  assert!(matches!(RowSet::decode(&wrong), Err(Error::BadTtcKind(3))));

  let mut truncated = Vec::new();
  TtcFrame {
    kind: TtcMsgKind::RowData,
    body: &[0, 1],
  }
  .encode_into(&mut truncated)
  .expect("frame");
  assert!(matches!(
    RowSet::decode(&truncated),
    Err(Error::NeedBytes { .. })
  ));

  let mut trailing = Vec::new();
  TtcFrame {
    kind: TtcMsgKind::RowData,
    body: &[0, 0, 9],
  }
  .encode_into(&mut trailing)
  .expect("frame");
  assert!(matches!(
    RowSet::decode(&trailing),
    Err(Error::BadTtcLength)
  ));
}

#[test]
fn lob_chunk_transfer_round_trip() {
  let read = LobRead2 {
    locator: b"lob-locator",
    offset: 4096,
    amount: 8192,
    chunk_size: 8192,
  };
  let mut wire = Vec::new();
  read.encode_into(&mut wire).expect("encode read");
  let (decoded, consumed) = LobRead2::decode(&wire).expect("decode read");
  assert_eq!(decoded, read);
  assert_eq!(consumed, wire.len());

  let write = LobWrite2 {
    locator: b"lob-locator",
    offset: 0,
    data: b"first-piece",
    chunk_size: 8192,
    piece: LOB_PIECE_FIRST,
  };
  let mut wire = Vec::new();
  write.encode_into(&mut wire).expect("encode write");
  let (decoded, _) = LobWrite2::decode(&wire).expect("decode write");
  assert_eq!(decoded, write);

  let chunk = LobChunk {
    offset: 8192,
    data: b"last-piece",
    piece: LOB_PIECE_LAST,
  };
  let mut wire = Vec::new();
  chunk.encode_into(&mut wire).expect("encode chunk");
  let (decoded, consumed) = LobChunk::decode(&wire).expect("decode chunk");
  assert_eq!(decoded, chunk);
  assert_eq!(consumed, wire.len());

  assert!(matches!(
    LobRead2::decode(&commit_wire()),
    Err(Error::BadFunction(14))
  ));
  let mut read_wire = Vec::new();
  read.encode_into(&mut read_wire).expect("encode read");
  assert!(matches!(
    LobChunk::decode(&read_wire),
    Err(Error::BadTtcKind(3))
  ));
}

fn commit_wire() -> Vec<u8> {
  let mut wire = Vec::new();
  TransactionRequest::commit()
    .encode_into(&mut wire)
    .expect("commit");
  wire
}

#[test]
fn ora_error_packet_round_trip() {
  let spec = lookup_ora(942).expect("ORA-00942 catalogue row");
  let diag = OracleDiag::from_spec(spec);
  let error = OerError::from_diag(&diag);
  assert_eq!(error.code(), "ORA-00942");
  assert_eq!(error.vendor_errno, 942);
  assert_eq!(error.sqlstate, "42000");
  let mut wire = Vec::new();
  error.encode_into(&mut wire).expect("encode");
  let (decoded, consumed) = OerError::decode(&wire).expect("decode");
  assert_eq!(decoded, error);
  assert_eq!(consumed, wire.len());
  assert_eq!(decoded.message, "table or view does not exist");

  assert!(matches!(
    OerError::decode(&commit_wire()),
    Err(Error::BadTtcKind(3))
  ));
  assert!(matches!(
    OerError::decode(&[]),
    Err(Error::NeedBytes { .. })
  ));

  let bad_state = OerError {
    vendor_errno: 1,
    sqlstate: "BAD",
    message: "x",
  };
  assert!(matches!(
    bad_state.encode_into(&mut Vec::new()),
    Err(Error::BadSqlstate(_))
  ));

  let mut bad_utf8 = Vec::new();
  {
    let mut writer = TtcWriter::begin(TtcMsgKind::Error, &mut bad_utf8);
    writer.put_u32(942);
    writer.put_bytes(b"42000");
    writer.put_sized(&[0xff]).expect("sized");
    writer.finish().expect("finish");
  }
  assert!(matches!(OerError::decode(&bad_utf8), Err(Error::BadUtf8)));

  let mut truncated = Vec::new();
  TtcFrame {
    kind: TtcMsgKind::Error,
    body: &[0, 0],
  }
  .encode_into(&mut truncated)
  .expect("frame");
  assert!(matches!(
    OerError::decode(&truncated),
    Err(Error::NeedBytes { .. })
  ));

  let mut trailing = Vec::new();
  {
    let mut writer = TtcWriter::begin(TtcMsgKind::Error, &mut trailing);
    writer.put_u32(942);
    writer.put_bytes(b"42000");
    writer.put_sized(b"msg").expect("sized");
    writer.put_u8(0);
    writer.finish().expect("finish");
  }
  assert!(matches!(
    OerError::decode(&trailing),
    Err(Error::BadTtcLength)
  ));
}

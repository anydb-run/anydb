//! Integration tests for `anydb_pg_proto` startup/backend secret extensions and `DynamicOidMap`.

use anydb_pg_proto::{
  BeMessage, DynamicOidMap, FeStartupPacket, PgLsn, PgOutputError, PgOutputMsg, PgOutputVersion,
  ProtoError, ReplMsg, Result,
};
use anydb_spi_type::SqlType;

#[test]
fn dynamic_oid_map_resolves_extension_type() {
  let mut map = DynamicOidMap::new();
  assert!(map.is_empty());
  assert_eq!(
    map.learn(16_400, "vector").map(|sql_type| sql_type.name()),
    Some("vector")
  );
  assert_eq!(
    map.learn(16_401, "i8").map(|sql_type| sql_type.name()),
    Some("i8")
  );
  assert_eq!(
    map.learn(16_402, "u128").map(|sql_type| sql_type.name()),
    Some("u128")
  );
  assert_eq!(map.learn(16_403, "int4"), None);
  assert_eq!(map.len(), 3);
  assert_eq!(map.oid_of("vector"), Some(16_400));
  assert!(map.resolve(16_400).is_some());
  assert!(map.resolve(16_403).is_none());
}

#[test]
fn dynamic_oid_replacement_preserves_only_the_current_element() {
  let mut map = DynamicOidMap::new();
  let oid = 16_404;
  assert_eq!(map.learn(oid, "_vector"), Some(SqlType::AnyArray));
  assert_eq!(map.resolve_array_elem(oid), Some(SqlType::Vector));
  assert_eq!(
    map.insert_array(oid, "_i8", SqlType::Int1),
    Some(SqlType::Vector)
  );
  assert_eq!(
    map.insert(oid, "vector", SqlType::Vector),
    Some(SqlType::AnyArray)
  );
  assert_eq!(map.resolve_array_elem(oid), None);
  assert_eq!(map.resolve(oid), Some(SqlType::Vector));
  assert_eq!(map.insert_array(oid, "_i8", SqlType::Int1), None);
  assert_eq!(map.resolve(oid), Some(SqlType::AnyArray));
  assert_eq!(map.resolve_array_elem(oid), Some(SqlType::Int1));
  assert_eq!(map.len(), 1);
}

#[test]
fn cancel_request_v32_variable_secret() -> Result<()> {
  let secret = [0x5Au8; 64];
  let packet = FeStartupPacket::CancelRequest {
    process_id: 99,
    secret: &secret,
  };
  let mut buf = Vec::new();
  packet.encode(&mut buf)?;
  assert_eq!(buf.len(), 12 + secret.len());

  let mut input = buf.as_slice();
  let parsed = FeStartupPacket::parse(&mut input)?.ok_or(ProtoError::BadValue("cancel packet"))?;
  match parsed {
    FeStartupPacket::CancelRequest {
      process_id,
      secret: parsed_secret,
    } => {
      assert_eq!(process_id, 99);
      assert_eq!(parsed_secret, secret.as_slice());
    }
    _ => return Err(ProtoError::BadValue("cancel packet")),
  }

  // A three-byte secret is below the protocol minimum.
  let short = FeStartupPacket::CancelRequest {
    process_id: 1,
    secret: &[1, 2, 3],
  };
  let mut buf = Vec::new();
  assert!(matches!(
    short.encode(&mut buf),
    Err(ProtoError::BadValue("cancel secret"))
  ));
  Ok(())
}

#[test]
fn backend_key_data_variable_secret() -> Result<()> {
  let v3 = BeMessage::backend_key_data_v3(7, -9);
  let mut buf = Vec::new();
  v3.encode(&mut buf)?;
  assert_eq!(buf.len(), 13);
  assert_eq!(BeMessage::parse_frame(&buf)?, v3);

  let secret = vec![0xA5u8; 256];
  let long = BeMessage::BackendKeyData {
    process_id: 7,
    secret: secret.clone().into(),
  };
  let mut buf = Vec::new();
  long.encode(&mut buf)?;
  assert_eq!(buf.len(), 1 + 4 + 4 + 256);
  match BeMessage::parse_frame(&buf)? {
    BeMessage::BackendKeyData {
      process_id,
      secret: parsed,
    } => {
      assert_eq!(process_id, 7);
      assert_eq!(parsed.as_ref(), secret.as_slice());
    }
    _ => return Err(ProtoError::BadValue("backend key data")),
  }
  Ok(())
}

#[test]
fn pg_output_reexport_and_copy_data_bridge() -> Result<()> {
  let begin = PgOutputMsg::Begin {
    final_lsn: PgLsn::new(0x01_0000_0100).as_u64(),
    commit_time: 42,
    xid: 7,
  };
  let mut inner = Vec::new();
  begin.encode(PgOutputVersion::V1, &mut inner)?;

  let repl = ReplMsg::XLogData {
    wal_start: PgLsn::new(0x01_0000_0000).as_u64(),
    wal_end: PgLsn::new(0x01_0000_0100).as_u64(),
    send_time: 43,
    data: &inner,
  };
  let mut repl_wire = Vec::new();
  repl.encode(&mut repl_wire)?;

  let mut frame = Vec::new();
  BeMessage::CopyData(&repl_wire).encode(&mut frame)?;
  let parsed = BeMessage::parse_frame(&frame)?;
  let BeMessage::CopyData(payload) = parsed else {
    return Err(ProtoError::BadValue("copy data frame"));
  };
  assert_eq!(payload, repl_wire.as_slice());

  let parsed_repl = ReplMsg::parse(payload)?;
  assert_eq!(parsed_repl, repl);
  let data = match parsed_repl {
    ReplMsg::XLogData { data, .. } => data,
    _ => return Err(ProtoError::BadValue("xlog data frame")),
  };
  assert_eq!(PgOutputMsg::parse(PgOutputVersion::V1, data)?, begin);

  // PgOutputError bridges into ProtoError through the re-export.
  let parse_err: ProtoError = PgOutputMsg::parse(PgOutputVersion::V1, b"Z")
    .expect_err("unknown tag")
    .into();
  assert!(matches!(parse_err, ProtoError::UnknownTag(b'Z')));
  let bad_len = ProtoError::from(PgOutputError::BadNumber("logical message length", -1));
  assert!(matches!(
    bad_len,
    ProtoError::BadNumber("logical message length", -1)
  ));
  Ok(())
}

use anydb_mariadb_proto::{
  BinlogDecoder, BinlogDump, BinlogEvent, COM_BINLOG_DUMP, COM_REGISTER_SLAVE, COM_UNIMPLEMENTED,
  ChecksumAlg, ColumnMeta, Command, DELETE_ROWS_EVENT_V2, EVENT_HEADER_LEN, Error, EventBody,
  EventHeader, FormatDescriptionEvent, GTID_EVENT, GtidEvent, GtidItem, GtidListEvent,
  MYSQL_TYPE_LONG, MYSQL_TYPE_VAR_STRING, QueryEvent, RegisterSlave, RotateEvent, RowChange,
  RowImage, RowValue, RowsEvent, RowsKind, TableMapEvent, UPDATE_ROWS_EVENT_V2,
  WRITE_ROWS_EVENT_V2,
};

fn header() -> EventHeader {
  EventHeader {
    timestamp: 1_700_000_000,
    type_code: 0,
    server_id: 7,
    event_size: 0,
    log_pos: 4096,
    flags: 1,
  }
}

fn var_string(bytes: &[u8]) -> RowValue {
  let mut raw = Vec::with_capacity(bytes.len() + 1);
  raw.push(bytes.len() as u8);
  raw.extend_from_slice(bytes);
  RowValue::Bytes(raw)
}

fn table_map() -> TableMapEvent {
  TableMapEvent {
    table_id: 42,
    flags: 0,
    db_name: "shop".to_owned(),
    table_name: "orders".to_owned(),
    column_type_li: vec![MYSQL_TYPE_LONG, MYSQL_TYPE_VAR_STRING],
    metadata: vec![0x40, 0x00],
    meta_li: vec![
      ColumnMeta::default(),
      ColumnMeta {
        max_len: 64,
        bit_bytes: 0,
      },
    ],
    null_bitmap: vec![0],
    optional_metadata: Vec::new(),
  }
}

fn rows(kind: RowsKind) -> RowsEvent {
  let after = RowImage {
    value_li: vec![
      RowValue::Bytes(11_i32.to_le_bytes().to_vec()),
      var_string(b"abc"),
    ],
  };
  let change = if kind == RowsKind::Update {
    RowChange {
      before: Some(RowImage {
        value_li: vec![
          RowValue::Bytes(10_i32.to_le_bytes().to_vec()),
          var_string(b"old"),
        ],
      }),
      after,
    }
  } else {
    RowChange {
      before: None,
      after,
    }
  };
  RowsEvent {
    kind,
    table_id: 42,
    flags: 0,
    column_count: 2,
    present_li: vec![0b11],
    present2_li: (kind == RowsKind::Update).then_some(vec![0b11]),
    change_li: vec![change],
  }
}

#[test]
fn event_header_is_nineteen_bytes_little_endian() {
  let event = BinlogEvent::new(header(), EventBody::Xid(9));
  let wire = event.encode(ChecksumAlg::Off).expect("encode");
  assert_eq!(wire.len(), EVENT_HEADER_LEN + 8);
  let decoded = EventHeader::decode(&wire).expect("header");
  assert_eq!(decoded.timestamp, 1_700_000_000);
  assert_eq!(decoded.server_id, 7);
  assert_eq!(decoded.log_pos, 4096);
  assert_eq!(decoded.flags, 1);
  assert_eq!(decoded.event_size as usize, wire.len());
}

#[test]
fn crc32_trailer_is_checked() {
  let event = BinlogEvent::new(header(), EventBody::Xid(9));
  let wire = event.encode(ChecksumAlg::Crc32).expect("encode");
  let mut decoder = BinlogDecoder::new(ChecksumAlg::Crc32);
  let decoded = decoder.decode(&wire).expect("decode");
  assert!(matches!(decoded.body, EventBody::Xid(9)));

  let mut bad = wire;
  let last = bad.len() - 1;
  bad[last] ^= 0xff;
  let mut decoder = BinlogDecoder::new(ChecksumAlg::Crc32);
  assert!(matches!(
    decoder.decode(&bad),
    Err(Error::ChecksumMismatch { .. })
  ));
}

#[test]
fn format_description_round_trips_and_selects_checksum() {
  let fde = FormatDescriptionEvent {
    binlog_version: 4,
    server_version: "13.2.1-MariaDB".to_owned(),
    create_timestamp: 1_700_000_000,
    header_len: 19,
    event_header_len_li: vec![20; 8],
    checksum_alg: ChecksumAlg::Crc32,
  };
  let event = BinlogEvent::new(header(), EventBody::FormatDescription(fde.clone()));
  let wire = event.encode(ChecksumAlg::Crc32).expect("encode");
  let mut decoder = BinlogDecoder::new(ChecksumAlg::Off);
  let decoded = decoder.decode(&wire).expect("decode");
  assert_eq!(decoded.body, EventBody::FormatDescription(fde));
  assert_eq!(decoder.checksum(), ChecksumAlg::Crc32);
}

#[test]
fn rotate_gtid_list_gtid_and_query_round_trip() {
  let event_li = [
    EventBody::Rotate(RotateEvent {
      position: 4,
      new_log_name: "mariadb-bin.000002".to_owned(),
    }),
    EventBody::GtidList(GtidListEvent {
      flags: 0,
      item_li: vec![GtidItem {
        domain_id: 0,
        server_id: 7,
        seq_no: 12,
      }],
    }),
    EventBody::Gtid(GtidEvent {
      seq_no: 13,
      domain_id: 0,
      flags: 1,
      reserved: [0; 6],
    }),
    EventBody::Query(QueryEvent {
      thread_id: 3,
      exec_time: 0,
      db_name: "shop".to_owned(),
      error_code: 0,
      status_var_li: vec![1, 2, 3],
      sql: "INSERT INTO orders VALUES (1)".to_owned(),
    }),
    EventBody::Xid(99),
  ];
  for body in event_li {
    let wire = BinlogEvent::new(header(), body.clone())
      .encode(ChecksumAlg::Crc32)
      .expect("encode");
    let mut decoder = BinlogDecoder::new(ChecksumAlg::Crc32);
    assert_eq!(decoder.decode(&wire).expect("decode").body, body);
  }
}

#[test]
fn table_map_and_all_row_events_round_trip() {
  let map = table_map();
  let map_wire = BinlogEvent::new(header(), EventBody::TableMap(map.clone()))
    .encode(ChecksumAlg::Crc32)
    .expect("encode map");
  let mut decoder = BinlogDecoder::new(ChecksumAlg::Crc32);
  assert_eq!(
    decoder.decode(&map_wire).expect("decode map").body,
    EventBody::TableMap(map.clone())
  );
  for kind in [RowsKind::Write, RowsKind::Update, RowsKind::Delete] {
    let event = RowsEvent { ..rows(kind) };
    let wire = BinlogEvent::new(header(), EventBody::Rows(event.clone()))
      .encode(ChecksumAlg::Crc32)
      .expect("encode rows");
    assert_eq!(
      decoder.decode(&wire).expect("decode rows").body,
      EventBody::Rows(event)
    );
  }
  assert_eq!(RowsKind::Write.type_code(), WRITE_ROWS_EVENT_V2);
  assert_eq!(RowsKind::Update.type_code(), UPDATE_ROWS_EVENT_V2);
  assert_eq!(RowsKind::Delete.type_code(), DELETE_ROWS_EVENT_V2);
}

#[test]
fn binlog_dump_keeps_a_non_nul_terminated_file_name() {
  let dump = BinlogDump {
    pos: 4,
    flags: 1,
    server_id: 7,
    log_name: "mariadb-bin.000001",
  };
  let mut payload = Vec::new();
  Command::BinlogDump(dump)
    .encode(&mut payload)
    .expect("encode");
  assert_eq!(payload[0], COM_BINLOG_DUMP);
  assert_eq!(payload.len(), 1 + 10 + dump.log_name.len());
  assert_eq!(&payload[11..], dump.log_name.as_bytes());
  assert_eq!(
    Command::decode(&payload, 0).expect("decode"),
    Command::BinlogDump(dump)
  );

  let empty = BinlogDump {
    log_name: "",
    ..dump
  };
  payload.clear();
  Command::BinlogDump(empty)
    .encode(&mut payload)
    .expect("encode");
  assert_eq!(payload.len(), 11);
  assert_eq!(
    Command::decode(&payload, 0).expect("decode"),
    Command::BinlogDump(empty)
  );
}

#[test]
fn register_slave_round_trips_and_unimplemented_is_rejected() {
  let slave = RegisterSlave {
    server_id: 7,
    hostname: "replica",
    user: "repl",
    password: "secret",
    port: 3306,
    replication_rank: 0,
    master_id: 0,
  };
  let mut payload = Vec::new();
  Command::RegisterSlave(slave)
    .encode(&mut payload)
    .expect("encode");
  assert_eq!(payload[0], COM_REGISTER_SLAVE);
  assert_eq!(
    Command::decode(&payload, 0).expect("decode"),
    Command::RegisterSlave(slave)
  );

  assert!(matches!(
    Command::decode(&[COM_UNIMPLEMENTED], 0),
    Err(Error::CommandUnimplemented(COM_UNIMPLEMENTED))
  ));
}

#[test]
fn event_type_constants_match_the_wire() {
  assert_eq!(GTID_EVENT, 162);
}

#[test]
fn heartbeat_events_decode_both_position_layouts() {
  let body = EventBody::Heartbeat(anydb_mariadb_proto::HeartbeatEvent {
    log_pos: 1234,
    log_file: "mariadb-bin.000003".to_owned(),
  });
  let mut zero_pos = header();
  zero_pos.log_pos = 0;
  let wire = BinlogEvent::new(zero_pos, body.clone())
    .encode(ChecksumAlg::Crc32)
    .expect("encode");
  let mut decoder = BinlogDecoder::new(ChecksumAlg::Crc32);
  assert_eq!(decoder.decode(&wire).expect("decode").body, body);

  let header_with_pos = header();
  // A non-zero header position means the payload carries only the file name.
  let wire = BinlogEvent::new(
    header_with_pos,
    EventBody::Unknown(anydb_mariadb_proto::UnknownEvent {
      type_code: anydb_mariadb_proto::HEARTBEAT_LOG_EVENT,
      payload: b"mariadb-bin.000004".to_vec(),
    }),
  )
  .encode(ChecksumAlg::Crc32)
  .expect("encode");
  let mut decoder = BinlogDecoder::new(ChecksumAlg::Crc32);
  match decoder.decode(&wire).expect("decode").body {
    EventBody::Heartbeat(event) => {
      assert_eq!(event.log_pos, u64::from(header_with_pos.log_pos));
      assert_eq!(event.log_file, "mariadb-bin.000004");
    }
    other => panic!("unexpected body: {other:?}"),
  }
}

#[test]
fn heartbeat_v2_keeps_its_opaque_payload() {
  let body = EventBody::HeartbeatV2(anydb_mariadb_proto::HeartbeatV2Event {
    payload: vec![1, 2, 3, 4],
  });
  let wire = BinlogEvent::new(header(), body.clone())
    .encode(ChecksumAlg::Crc32)
    .expect("encode");
  let mut decoder = BinlogDecoder::new(ChecksumAlg::Crc32);
  assert_eq!(decoder.decode(&wire).expect("decode").body, body);
}

#[test]
fn unknown_events_are_skipped_by_size_and_still_checksummed() {
  let event = EventBody::Unknown(anydb_mariadb_proto::UnknownEvent {
    type_code: 200,
    payload: vec![9, 8, 7],
  });
  let wire = BinlogEvent::new(header(), event.clone())
    .encode(ChecksumAlg::Crc32)
    .expect("encode");
  let mut decoder = BinlogDecoder::new(ChecksumAlg::Crc32);
  assert_eq!(decoder.decode(&wire).expect("decode").body, event);

  let mut bad = wire;
  let last = bad.len() - 1;
  bad[last] ^= 0xff;
  let mut decoder = BinlogDecoder::new(ChecksumAlg::Crc32);
  assert!(matches!(
    decoder.decode(&bad),
    Err(Error::ChecksumMismatch { .. })
  ));
}

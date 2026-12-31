//! Round-trip and validation tests for `CopyBoth` frames and the `pgoutput` codec.

use std::str::FromStr;

use pg_output::{
  COLUMN_FLAG_PART_OF_KEY, Error, OldTuple, PgLsn, PgOutputColumn, PgOutputMsg, PgOutputVersion,
  ReplMsg, Result, TupleData, TupleValue,
};

/// Re-encodes a parsed replication frame and checks it against the original.
fn repl_round_trip(msg: &ReplMsg<'_>) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  msg.encode(&mut out)?;
  let parsed = ReplMsg::parse(&out)?;
  assert_eq!(&parsed, msg);
  let mut again = Vec::new();
  parsed.encode(&mut again)?;
  assert_eq!(out, again);
  Ok(out)
}

/// Re-encodes a parsed `pgoutput` message and checks it against the original.
fn pg_round_trip(version: PgOutputVersion, msg: &PgOutputMsg<'_>) -> Result<Vec<u8>> {
  pg_round_trip_mode(version, false, msg)
}

/// Re-encodes a parsed `pgoutput` message with an explicit streaming flag.
fn pg_round_trip_mode(
  version: PgOutputVersion,
  in_streaming: bool,
  msg: &PgOutputMsg<'_>,
) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  msg.encode(version, &mut out)?;
  let parsed = PgOutputMsg::parse_in_stream(version, in_streaming, &out)?;
  assert_eq!(&parsed, msg);
  let mut again = Vec::new();
  parsed.encode(version, &mut again)?;
  assert_eq!(out, again);
  Ok(out)
}

fn relation_msg() -> PgOutputMsg<'static> {
  PgOutputMsg::Relation {
    rel_id: 16_384,
    nspname: "public",
    relname: "items",
    replica_identity: b'd',
    col_li: vec![
      PgOutputColumn {
        flag: COLUMN_FLAG_PART_OF_KEY,
        name: "id",
        data_type: 23,
        type_modifier: -1,
      },
      PgOutputColumn {
        flag: 0,
        name: "payload",
        data_type: 25,
        type_modifier: -1,
      },
    ],
    stream_xid: None,
  }
}

fn tuple_msg() -> TupleData<'static> {
  TupleData {
    col_li: vec![
      TupleValue::Text(b"1"),
      TupleValue::Null,
      TupleValue::Toast,
      TupleValue::Binary(b"\x00\x01"),
    ],
  }
}

#[test]
fn copy_both_frame_round_trip() -> Result<()> {
  let data = [1u8, 2, 3, 4];
  let xlog = ReplMsg::XLogData {
    wal_start: 0x1_0000_0028,
    wal_end: 0x1_0000_0040,
    send_time: 800_000_000_000_000,
    data: &data,
  };
  let raw = repl_round_trip(&xlog)?;
  assert_eq!(raw[0], b'w');
  assert_eq!(raw.len(), 1 + 8 + 8 + 8 + data.len());

  let keepalive = ReplMsg::PrimaryKeepalive {
    wal_end: 42,
    send_time: 7,
    reply_requested: true,
  };
  let raw = repl_round_trip(&keepalive)?;
  assert_eq!(raw[0], b'k');
  assert_eq!(raw.len(), 18);

  let standby = ReplMsg::StandbyStatusUpdate {
    write_lsn: 1,
    flush_lsn: 2,
    apply_lsn: 3,
    reply_time: 4,
    reply_requested: false,
  };
  let raw = repl_round_trip(&standby)?;
  assert_eq!(raw[0], b'r');
  assert_eq!(raw.len(), 34);

  let feedback = ReplMsg::HotStandbyFeedback {
    send_time: 9,
    xmin: 10,
    xmin_epoch: 11,
    catalog_xmin: 12,
    catalog_xmin_epoch: 13,
  };
  let raw = repl_round_trip(&feedback)?;
  assert_eq!(raw[0], b'h');
  assert_eq!(raw.len(), 25);
  Ok(())
}

#[test]
fn pgoutput_v1_round_trip() -> Result<()> {
  let version = PgOutputVersion::V1;
  let begin = PgOutputMsg::Begin {
    final_lsn: 100,
    commit_time: 200,
    xid: 300,
  };
  pg_round_trip(version, &begin)?;

  let commit = PgOutputMsg::Commit {
    flag: 0,
    commit_lsn: 100,
    end_lsn: 120,
    commit_time: 200,
  };
  pg_round_trip(version, &commit)?;

  let origin = PgOutputMsg::Origin {
    origin_lsn: 9,
    name: "publisher",
  };
  pg_round_trip(version, &origin)?;

  let type_msg = PgOutputMsg::Type {
    remote_oid: 16_400,
    nspname: "public",
    typname: "vector",
    stream_xid: None,
  };
  pg_round_trip(version, &type_msg)?;

  let message = PgOutputMsg::Message {
    stream_xid: None,
    flag: 1,
    lsn: 42,
    prefix: "anydb",
    content: b"payload",
  };
  let raw = pg_round_trip(version, &message)?;
  assert_eq!(raw[0], b'M');

  let empty_message = PgOutputMsg::Message {
    stream_xid: None,
    flag: 0,
    lsn: 43,
    prefix: "anydb",
    content: b"",
  };
  pg_round_trip(version, &empty_message)?;

  let relation = relation_msg();
  let raw = pg_round_trip(version, &relation)?;
  assert_eq!(raw[0], b'R');

  let insert = PgOutputMsg::Insert {
    stream_xid: None,
    rel_id: 16_384,
    tuple: tuple_msg(),
  };
  let raw = pg_round_trip(version, &insert)?;
  assert_eq!(raw[0], b'I');

  let update = PgOutputMsg::Update {
    stream_xid: None,
    rel_id: 16_384,
    old: Some(OldTuple::Full(TupleData {
      col_li: vec![TupleValue::Text(b"old")],
    })),
    tuple: tuple_msg(),
  };
  pg_round_trip(version, &update)?;

  let update_key = PgOutputMsg::Update {
    stream_xid: None,
    rel_id: 16_384,
    old: Some(OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    })),
    tuple: tuple_msg(),
  };
  pg_round_trip(version, &update_key)?;

  let update_new_only = PgOutputMsg::Update {
    stream_xid: None,
    rel_id: 16_384,
    old: None,
    tuple: tuple_msg(),
  };
  pg_round_trip(version, &update_new_only)?;

  let delete = PgOutputMsg::Delete {
    stream_xid: None,
    rel_id: 16_384,
    old: OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    }),
  };
  pg_round_trip(version, &delete)?;

  let delete_full = PgOutputMsg::Delete {
    stream_xid: None,
    rel_id: 16_384,
    old: OldTuple::Full(tuple_msg()),
  };
  pg_round_trip(version, &delete_full)?;

  let truncate = PgOutputMsg::Truncate {
    stream_xid: None,
    opt: 0x03,
    rel_id_li: vec![16_384, 16_385],
  };
  pg_round_trip(version, &truncate)?;

  // Truncate relation lists can exceed the 1,024-field cap on tuples/columns.
  let large_truncate = PgOutputMsg::Truncate {
    stream_xid: None,
    opt: 0x03,
    rel_id_li: (10_000..12_000).collect(),
  };
  pg_round_trip(version, &large_truncate)?;
  Ok(())
}

#[test]
fn pgoutput_empty_namespace_normalizes_to_pg_catalog() -> Result<()> {
  let empty_ns_rel = PgOutputMsg::Relation {
    stream_xid: None,
    rel_id: 1259,
    nspname: "",
    relname: "pg_class",
    replica_identity: b'n',
    col_li: Vec::new(),
  };
  let mut wire = Vec::new();
  empty_ns_rel.encode(PgOutputVersion::V1, &mut wire)?;
  let PgOutputMsg::Relation { nspname, .. } = PgOutputMsg::parse(PgOutputVersion::V1, &wire)?
  else {
    return Err(Error::BadValue("relation"));
  };
  assert_eq!(nspname, "pg_catalog");

  let empty_ns_ty = PgOutputMsg::Type {
    stream_xid: None,
    remote_oid: 23,
    nspname: "",
    typname: "int4",
  };
  wire.clear();
  empty_ns_ty.encode(PgOutputVersion::V1, &mut wire)?;
  let PgOutputMsg::Type { nspname, .. } = PgOutputMsg::parse(PgOutputVersion::V1, &wire)? else {
    return Err(Error::BadValue("type"));
  };
  assert_eq!(nspname, "pg_catalog");
  Ok(())
}

#[test]
fn pgoutput_v2_to_v4_streaming_round_trip() -> Result<()> {
  let version = PgOutputVersion::V2;
  pg_round_trip(
    version,
    &PgOutputMsg::StreamStart {
      xid: 7,
      first_seg: 1,
    },
  )?;
  pg_round_trip(version, &PgOutputMsg::StreamStop)?;
  pg_round_trip(
    version,
    &PgOutputMsg::StreamCommit {
      xid: 7,
      flag: 0,
      commit_lsn: 10,
      end_lsn: 20,
      commit_time: 30,
    },
  )?;

  let relation = PgOutputMsg::Relation {
    stream_xid: Some(9),
    rel_id: 16_384,
    nspname: "public",
    relname: "items",
    replica_identity: b'd',
    col_li: Vec::new(),
  };
  let raw = pg_round_trip_mode(version, true, &relation)?;
  assert_eq!(&raw[1..5], &9_u32.to_be_bytes());
  assert_eq!(raw.len(), 1 + 4 + 4 + 7 + 6 + 1 + 2);

  let ty = PgOutputMsg::Type {
    stream_xid: Some(9),
    remote_oid: 16_400,
    nspname: "public",
    typname: "vector",
  };
  let ty_raw = pg_round_trip_mode(version, true, &ty)?;
  assert_eq!(&ty_raw[1..5], &9_u32.to_be_bytes());

  let streamed_message = PgOutputMsg::Message {
    stream_xid: Some(9),
    flag: 1,
    lsn: 44,
    prefix: "anydb",
    content: b"streamed",
  };
  let msg_raw = pg_round_trip_mode(version, true, &streamed_message)?;
  assert_eq!(&msg_raw[1..5], &9_u32.to_be_bytes());

  let insert = PgOutputMsg::Insert {
    stream_xid: Some(9),
    rel_id: 16_384,
    tuple: tuple_msg(),
  };
  let insert_raw = pg_round_trip_mode(version, true, &insert)?;
  assert_eq!(&insert_raw[1..5], &9_u32.to_be_bytes());
  assert_eq!(insert_raw[0], b'I');

  let update = PgOutputMsg::Update {
    stream_xid: Some(9),
    rel_id: 16_384,
    old: Some(OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    })),
    tuple: tuple_msg(),
  };
  let update_raw = pg_round_trip_mode(version, true, &update)?;
  assert_eq!(&update_raw[1..5], &9_u32.to_be_bytes());
  assert_eq!(update_raw[0], b'U');

  let delete = PgOutputMsg::Delete {
    stream_xid: Some(9),
    rel_id: 16_384,
    old: OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    }),
  };
  let delete_raw = pg_round_trip_mode(version, true, &delete)?;
  assert_eq!(&delete_raw[1..5], &9_u32.to_be_bytes());
  assert_eq!(delete_raw[0], b'D');

  let truncate = PgOutputMsg::Truncate {
    stream_xid: Some(9),
    opt: 1,
    rel_id_li: vec![16_384],
  };
  let truncate_raw = pg_round_trip_mode(version, true, &truncate)?;
  assert_eq!(&truncate_raw[1..5], &9_u32.to_be_bytes());
  assert_eq!(truncate_raw[0], b'T');

  let abort = PgOutputMsg::StreamAbort {
    xid: 7,
    subxid: 8,
    abort_lsn: None,
    abort_time: None,
  };
  let v2_raw = pg_round_trip(version, &abort)?;
  pg_round_trip(PgOutputVersion::V4, &abort)?;

  let abort_v4 = PgOutputMsg::StreamAbort {
    xid: 7,
    subxid: 8,
    abort_lsn: Some(0x1_0000_0000),
    abort_time: Some(-5),
  };
  let v4_raw = pg_round_trip(PgOutputVersion::V4, &abort_v4)?;
  assert_eq!(v4_raw.len() - v2_raw.len(), 16);
  assert_eq!(v4_raw.len(), 1 + 24);

  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, &v2_raw),
    Err(Error::BadValue("pgoutput protocol version"))
  ));

  let mut scratch = Vec::new();
  assert!(matches!(
    insert.encode(PgOutputVersion::V1, &mut scratch),
    Err(Error::BadValue("pgoutput protocol version"))
  ));
  assert!(scratch.is_empty());

  let malformed_abort = PgOutputMsg::StreamAbort {
    xid: 7,
    subxid: 8,
    abort_lsn: Some(1),
    abort_time: None,
  };
  scratch.extend_from_slice(b"keep");
  assert!(matches!(
    malformed_abort.encode(PgOutputVersion::V4, &mut scratch),
    Err(Error::BadValue("stream abort payload"))
  ));
  assert_eq!(scratch, b"keep");
  Ok(())
}

#[test]
fn pgoutput_v3_two_phase_round_trip() -> Result<()> {
  let version = PgOutputVersion::V3;
  pg_round_trip(
    version,
    &PgOutputMsg::BeginPrepare {
      final_lsn: 10,
      end_lsn: 15,
      prepare_time: 20,
      xid: 30,
      gid: "gid-0",
    },
  )?;
  pg_round_trip(
    version,
    &PgOutputMsg::Prepare {
      flag: 0,
      prepare_lsn: 1,
      end_lsn: 2,
      prepare_time: 3,
      xid: 4,
      gid: "gid-1",
    },
  )?;
  pg_round_trip(
    version,
    &PgOutputMsg::CommitPrepared {
      flag: 1,
      commit_lsn: 2,
      end_lsn: 3,
      commit_time: 4,
      xid: 5,
      gid: "gid-2",
    },
  )?;
  pg_round_trip(
    version,
    &PgOutputMsg::RollbackPrepared {
      flag: 1,
      prepare_end_lsn: 2,
      rollback_end_lsn: 3,
      prepare_time: 4,
      rollback_time: 5,
      xid: 6,
      gid: "gid-3",
    },
  )?;
  pg_round_trip(
    version,
    &PgOutputMsg::StreamPrepare {
      flag: 0,
      prepare_lsn: 8,
      end_lsn: 9,
      prepare_time: 10,
      xid: 7,
      gid: "gid-4",
    },
  )?;

  let prepare = PgOutputMsg::Prepare {
    flag: 0,
    prepare_lsn: 1,
    end_lsn: 2,
    prepare_time: 3,
    xid: 4,
    gid: "gid-1",
  };
  let mut raw = Vec::new();
  prepare.encode(version, &mut raw)?;
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V2, &raw),
    Err(Error::BadValue("pgoutput protocol version"))
  ));
  Ok(())
}

#[test]
fn version_and_column_key_helpers() {
  assert_eq!(PgOutputVersion::from_u8(0), None);
  assert_eq!(PgOutputVersion::from_u8(1), Some(PgOutputVersion::V1));
  assert_eq!(PgOutputVersion::from_u8(2), Some(PgOutputVersion::V2));
  assert_eq!(PgOutputVersion::from_u8(3), Some(PgOutputVersion::V3));
  assert_eq!(PgOutputVersion::from_u8(4), Some(PgOutputVersion::V4));
  assert_eq!(PgOutputVersion::from_u8(5), None);
  assert_eq!(PgOutputVersion::V4.as_u8(), 4);

  let key_col = PgOutputColumn {
    flag: COLUMN_FLAG_PART_OF_KEY,
    name: "id",
    data_type: 23,
    type_modifier: -1,
  };
  let val_col = PgOutputColumn {
    flag: 0,
    name: "val",
    data_type: 25,
    type_modifier: -1,
  };
  assert!(key_col.is_part_of_key());
  assert!(!val_col.is_part_of_key());
}

#[test]
fn pg_lsn_display_and_parse() -> Result<()> {
  let lsn = PgLsn::new(0x1A2B_3C4D_0000_0001);
  assert_eq!(lsn.as_u64(), 0x1A2B_3C4D_0000_0001);
  assert_eq!(lsn.to_string(), "1A2B3C4D/00000001");
  assert_eq!(PgLsn::from_str("1A2B3C4D/1")?, lsn);
  assert_eq!(PgLsn::from_str("0/0")?, PgLsn::new(0));
  assert_eq!(PgLsn::from_str("ffffffff/ffffffff")?, PgLsn::new(u64::MAX));
  assert!(matches!(
    PgLsn::from_str("1A2B3C4D"),
    Err(Error::BadValue("pg lsn"))
  ));
  assert!(matches!(
    PgLsn::from_str("/1"),
    Err(Error::BadValue("pg lsn"))
  ));
  assert!(matches!(
    PgLsn::from_str("1/"),
    Err(Error::BadValue("pg lsn"))
  ));
  assert!(matches!(
    PgLsn::from_str("+1/1"),
    Err(Error::BadValue("pg lsn"))
  ));
  assert!(matches!(
    PgLsn::from_str("100000000/1"),
    Err(Error::BadValue("pg lsn"))
  ));
  Ok(())
}

#[test]
fn pgoutput_tuple_slices_borrow_the_wire() -> Result<()> {
  let tuple = TupleData {
    col_li: vec![
      TupleValue::Text(b"hello"),
      TupleValue::Binary(b"\x00\x01\x02"),
    ],
  };
  let msg = PgOutputMsg::Insert {
    stream_xid: None,
    rel_id: 9,
    tuple,
  };
  let mut wire = Vec::new();
  msg.encode(PgOutputVersion::V1, &mut wire)?;
  let base = wire.as_ptr() as usize;
  let end = base + wire.len();
  let in_wire = |raw: &[u8]| {
    let start = raw.as_ptr() as usize;
    start >= base && start + raw.len() <= end
  };
  let PgOutputMsg::Insert { tuple, .. } = PgOutputMsg::parse(PgOutputVersion::V1, &wire)? else {
    return Err(Error::BadValue("insert message"));
  };
  match tuple.col_li.as_slice() {
    [TupleValue::Text(text), TupleValue::Binary(raw)] => {
      assert!(in_wire(text), "text value must borrow the frame");
      assert!(in_wire(raw), "binary value must borrow the frame");
      assert_eq!(*text, b"hello".as_slice());
      assert_eq!(*raw, b"\x00\x01\x02".as_slice());
    }
    _ => return Err(Error::BadValue("tuple value")),
  }
  Ok(())
}

#[test]
fn truncated_and_trailing_frames_report_errors() -> Result<()> {
  let repl_frames = [
    ReplMsg::XLogData {
      wal_start: 1,
      wal_end: 2,
      send_time: 3,
      data: b"abc",
    },
    ReplMsg::PrimaryKeepalive {
      wal_end: 1,
      send_time: 2,
      reply_requested: true,
    },
    ReplMsg::StandbyStatusUpdate {
      write_lsn: 1,
      flush_lsn: 2,
      apply_lsn: 3,
      reply_time: 4,
      reply_requested: false,
    },
    ReplMsg::HotStandbyFeedback {
      send_time: 1,
      xmin: 2,
      xmin_epoch: 3,
      catalog_xmin: 4,
      catalog_xmin_epoch: 5,
    },
  ];
  for frame in &repl_frames {
    let mut wire = Vec::new();
    frame.encode(&mut wire)?;
    let min_len = match frame {
      ReplMsg::XLogData { .. } => 25,
      _ => wire.len(),
    };
    for cut in 0..min_len {
      assert!(matches!(
        ReplMsg::parse(&wire[..cut]),
        Err(Error::Eof { .. })
      ));
    }
    if !matches!(frame, ReplMsg::XLogData { .. }) {
      let mut extended = wire.clone();
      extended.push(0);
      assert!(matches!(ReplMsg::parse(&extended), Err(Error::Trailing(1))));
    }
  }

  let msg = PgOutputMsg::Insert {
    stream_xid: Some(3),
    rel_id: 7,
    tuple: TupleData {
      col_li: vec![TupleValue::Text(b"abc"), TupleValue::Binary(b"\x00\x01")],
    },
  };
  let mut wire = Vec::new();
  msg.encode(PgOutputVersion::V2, &mut wire)?;
  for cut in 0..wire.len() {
    assert!(
      PgOutputMsg::parse_in_stream(PgOutputVersion::V2, true, &wire[..cut]).is_err(),
      "truncated at {cut} bytes must fail"
    );
  }
  wire.push(0x99);
  assert!(matches!(
    PgOutputMsg::parse_in_stream(PgOutputVersion::V2, true, &wire),
    Err(Error::Trailing(1))
  ));
  Ok(())
}

#[test]
fn malformed_tags_counts_and_strings_are_rejected() {
  assert!(matches!(ReplMsg::parse(b"Z"), Err(Error::UnknownTag(b'Z'))));
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, b"Z"),
    Err(Error::UnknownTag(b'Z'))
  ));

  let mut bad_keepalive = vec![b'k'];
  bad_keepalive.extend_from_slice(&0_u64.to_be_bytes());
  bad_keepalive.extend_from_slice(&0_i64.to_be_bytes());
  bad_keepalive.push(2);
  assert!(matches!(
    ReplMsg::parse(&bad_keepalive),
    Err(Error::BadValue("keepalive reply flag"))
  ));

  // Unterminated C string and invalid UTF-8 in Origin.
  let mut unterminated_origin = vec![b'O'];
  unterminated_origin.extend_from_slice(&1_u64.to_be_bytes());
  unterminated_origin.extend_from_slice(b"no_nul");
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, &unterminated_origin),
    Err(Error::MissingNul)
  ));

  let mut bad_utf8_origin = vec![b'O'];
  bad_utf8_origin.extend_from_slice(&1_u64.to_be_bytes());
  bad_utf8_origin.extend_from_slice(&[0xFF, 0]);
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, &bad_utf8_origin),
    Err(Error::Utf8(_))
  ));

  // Negative and over-limit relation column count.
  let mut neg_rel = vec![b'R'];
  neg_rel.extend_from_slice(&1_u32.to_be_bytes());
  neg_rel.extend_from_slice(b"public\0items\0d");
  neg_rel.extend_from_slice(&(-1_i16).to_be_bytes());
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, &neg_rel),
    Err(Error::BadNumber("relation column count", -1))
  ));

  let mut huge_rel = vec![b'R'];
  huge_rel.extend_from_slice(&1_u32.to_be_bytes());
  huge_rel.extend_from_slice(b"public\0items\0d");
  huge_rel.extend_from_slice(&2_000_i16.to_be_bytes());
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, &huge_rel),
    Err(Error::LengthLimit {
      what: "relation column count",
      len: 2_000
    })
  ));

  // Negative logical message length (-1 and < -1) is rejected.
  for bad_len in [-1_i32, -2_i32] {
    let mut bad_msg = vec![b'M', 0];
    bad_msg.extend_from_slice(&1_u64.to_be_bytes());
    bad_msg.extend_from_slice(b"p\0");
    bad_msg.extend_from_slice(&bad_len.to_be_bytes());
    assert!(matches!(
      PgOutputMsg::parse(PgOutputVersion::V1, &bad_msg),
      Err(Error::BadNumber("logical message length", len)) if len == i64::from(bad_len)
    ));
  }

  // Null length (-1) inside tuple text value is rejected.
  let mut bad_tuple = vec![b'I'];
  bad_tuple.extend_from_slice(&1_u32.to_be_bytes());
  bad_tuple.push(b'N');
  bad_tuple.extend_from_slice(&1_i16.to_be_bytes());
  bad_tuple.push(b't');
  bad_tuple.extend_from_slice(&(-1_i32).to_be_bytes());
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, &bad_tuple),
    Err(Error::BadValue("tuple text length"))
  ));

  // Embedded NUL during encode rolls back buffer.
  let bad_encode = PgOutputMsg::Origin {
    origin_lsn: 1,
    name: "a\0b",
  };
  let mut out = b"prefix".to_vec();
  assert!(matches!(
    bad_encode.encode(PgOutputVersion::V1, &mut out),
    Err(Error::EmbeddedNul("C string"))
  ));
  assert_eq!(out, b"prefix");
}

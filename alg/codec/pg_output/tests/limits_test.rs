//! Regression tests for `Truncate` scaling, `Message` symmetry, tuple
//! pre-allocation, and encode/decode field-count limit parity.

use pg_output::{
  COLUMN_FLAG_PART_OF_KEY, Error, OldTuple, PgOutputColumn, PgOutputMsg, PgOutputVersion, Result,
  TupleData, TupleValue,
};

const MAX_FIELD_COUNT: usize = 1_664;

#[test]
fn truncate_2000_rel_ids_round_trip_and_short_frame_safety() -> Result<()> {
  let rel_id_li: Vec<u32> = (10_000..12_000).collect();

  let msg_v1 = PgOutputMsg::Truncate {
    stream_xid: None,
    opt: 0x03,
    rel_id_li: rel_id_li.clone(),
  };
  let mut wire_v1 = Vec::new();
  msg_v1.encode(PgOutputVersion::V1, &mut wire_v1)?;
  let parsed_v1 = PgOutputMsg::parse(PgOutputVersion::V1, &wire_v1)?;
  assert_eq!(parsed_v1, msg_v1);
  let mut reencoded_v1 = Vec::new();
  parsed_v1.encode(PgOutputVersion::V1, &mut reencoded_v1)?;
  assert_eq!(wire_v1, reencoded_v1);

  let msg_v2 = PgOutputMsg::Truncate {
    stream_xid: Some(77),
    opt: 0x01,
    rel_id_li,
  };
  let mut wire_v2 = Vec::new();
  msg_v2.encode(PgOutputVersion::V2, &mut wire_v2)?;
  let parsed_v2 = PgOutputMsg::parse_in_stream(PgOutputVersion::V2, true, &wire_v2)?;
  assert_eq!(parsed_v2, msg_v2);

  // Forged `u32::MAX` relation count in a short frame must fail immediately
  // without pre-allocating for `u32::MAX` items.
  let mut short_frame = vec![b'T'];
  short_frame.extend_from_slice(&u32::MAX.to_be_bytes());
  short_frame.push(0);
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, &short_frame),
    Err(Error::Eof { need: 4, got: 0 })
  ));
  Ok(())
}

#[test]
fn message_content_round_trip_and_negative_lengths() -> Result<()> {
  let cases: [&[u8]; 3] = [b"", b"payload", b"\x00binary\xff"];
  for content in cases {
    let msg = PgOutputMsg::Message {
      stream_xid: None,
      flag: 1,
      lsn: 99,
      prefix: "cdc",
      content,
    };
    let mut wire = Vec::new();
    msg.encode(PgOutputVersion::V1, &mut wire)?;
    assert_eq!(PgOutputMsg::parse(PgOutputVersion::V1, &wire)?, msg);

    let streamed = PgOutputMsg::Message {
      stream_xid: Some(12),
      flag: 0,
      lsn: 100,
      prefix: "cdc",
      content,
    };
    wire.clear();
    streamed.encode(PgOutputVersion::V2, &mut wire)?;
    assert_eq!(
      PgOutputMsg::parse_in_stream(PgOutputVersion::V2, true, &wire)?,
      streamed
    );
  }

  for bad_len in [-1_i32, -2_i32, i32::MIN] {
    let mut bad_wire = vec![b'M', 0];
    bad_wire.extend_from_slice(&1_u64.to_be_bytes());
    bad_wire.extend_from_slice(b"p\0");
    bad_wire.extend_from_slice(&bad_len.to_be_bytes());
    assert!(matches!(
      PgOutputMsg::parse(PgOutputVersion::V1, &bad_wire),
      Err(Error::BadNumber("logical message length", len)) if len == i64::from(bad_len)
    ));
  }
  Ok(())
}

#[test]
fn tuple_1664_all_null_and_toast_decode_without_reallocation() -> Result<()> {
  for fill in [TupleValue::Null, TupleValue::Toast] {
    let msg = PgOutputMsg::Insert {
      stream_xid: None,
      rel_id: 42,
      tuple: TupleData {
        col_li: vec![fill; MAX_FIELD_COUNT],
      },
    };
    let mut wire = Vec::new();
    msg.encode(PgOutputVersion::V1, &mut wire)?;

    let PgOutputMsg::Insert { tuple, .. } = PgOutputMsg::parse(PgOutputVersion::V1, &wire)? else {
      return Err(Error::BadValue("insert message"));
    };
    assert_eq!(tuple.col_li.len(), MAX_FIELD_COUNT);
    assert_eq!(tuple.col_li.capacity(), MAX_FIELD_COUNT);
    assert!(tuple.col_li.iter().all(|val| *val == fill));
  }
  Ok(())
}

#[test]
fn relation_and_tuple_field_limit_consistent_between_encode_and_parse() -> Result<()> {
  let max_cols = vec![
    PgOutputColumn {
      flag: COLUMN_FLAG_PART_OF_KEY,
      name: "c",
      data_type: 23,
      type_modifier: -1,
    };
    MAX_FIELD_COUNT
  ];
  let valid_rel = PgOutputMsg::Relation {
    stream_xid: None,
    rel_id: 1,
    nspname: "public",
    relname: "wide",
    replica_identity: b'd',
    col_li: max_cols.clone(),
  };
  let mut wire = Vec::new();
  valid_rel.encode(PgOutputVersion::V1, &mut wire)?;
  assert_eq!(PgOutputMsg::parse(PgOutputVersion::V1, &wire)?, valid_rel);

  let mut over_cols = max_cols;
  over_cols.push(PgOutputColumn {
    flag: 0,
    name: "extra",
    data_type: 23,
    type_modifier: -1,
  });
  let over_rel = PgOutputMsg::Relation {
    stream_xid: None,
    rel_id: 1,
    nspname: "public",
    relname: "wide",
    replica_identity: b'd',
    col_li: over_cols,
  };
  let mut scratch = b"keep".to_vec();
  assert!(matches!(
    over_rel.encode(PgOutputVersion::V1, &mut scratch),
    Err(Error::LengthLimit {
      what: "relation column count",
      len: 1_665
    })
  ));
  assert_eq!(scratch, b"keep");

  let mut over_rel_wire = vec![b'R'];
  over_rel_wire.extend_from_slice(&1_u32.to_be_bytes());
  over_rel_wire.extend_from_slice(b"public\0wide\0d");
  over_rel_wire.extend_from_slice(&1_665_i16.to_be_bytes());
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, &over_rel_wire),
    Err(Error::LengthLimit {
      what: "relation column count",
      len: 1_665
    })
  ));

  let over_tuple = TupleData {
    col_li: vec![TupleValue::Null; MAX_FIELD_COUNT + 1],
  };
  let over_insert = PgOutputMsg::Insert {
    stream_xid: None,
    rel_id: 1,
    tuple: over_tuple.clone(),
  };
  assert!(matches!(
    over_insert.encode(PgOutputVersion::V1, &mut scratch),
    Err(Error::LengthLimit {
      what: "tuple column count",
      len: 1_665
    })
  ));
  assert_eq!(scratch, b"keep");

  // Even when `old` is valid, an oversized `new` tuple must roll back `scratch`.
  let over_update = PgOutputMsg::Update {
    stream_xid: None,
    rel_id: 1,
    old: Some(OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    })),
    tuple: over_tuple,
  };
  assert!(matches!(
    over_update.encode(PgOutputVersion::V1, &mut scratch),
    Err(Error::LengthLimit {
      what: "tuple column count",
      len: 1_665
    })
  ));
  assert_eq!(scratch, b"keep");

  let mut over_tuple_wire = vec![b'I'];
  over_tuple_wire.extend_from_slice(&1_u32.to_be_bytes());
  over_tuple_wire.push(b'N');
  over_tuple_wire.extend_from_slice(&1_665_i16.to_be_bytes());
  assert!(matches!(
    PgOutputMsg::parse(PgOutputVersion::V1, &over_tuple_wire),
    Err(Error::LengthLimit {
      what: "tuple column count",
      len: 1_665
    })
  ));
  Ok(())
}

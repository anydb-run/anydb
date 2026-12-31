use std::str::FromStr;

use pg_output::{
  COLUMN_FLAG_PART_OF_KEY, Error, OldTuple, PgLsn, PgOutputColumn, PgOutputMsg, PgOutputVersion,
  ReplMsg, Result, TupleData, TupleValue,
};

fn main() -> Result<()> {
  let lsn = PgLsn::from_str("16/B374D848")?;
  assert_eq!(lsn.to_string(), "16/B374D848");

  let relation = PgOutputMsg::Relation {
    stream_xid: None,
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
        name: "name",
        data_type: 25,
        type_modifier: -1,
      },
    ],
  };

  let mut payload = Vec::new();
  relation.encode(PgOutputVersion::V1, &mut payload)?;

  let frame = ReplMsg::XLogData {
    wal_start: lsn.as_u64(),
    wal_end: lsn.as_u64() + 64,
    send_time: 800_000_000_000_000,
    data: &payload,
  };
  let mut wire = Vec::new();
  frame.encode(&mut wire)?;

  let ReplMsg::XLogData { data, .. } = ReplMsg::parse(&wire)? else {
    return Err(Error::BadValue("expected XLogData"));
  };
  let decoded_rel = PgOutputMsg::parse(PgOutputVersion::V1, data)?;
  assert_eq!(decoded_rel, relation);

  let update = PgOutputMsg::Update {
    stream_xid: Some(77),
    rel_id: 16_384,
    old: Some(OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1")],
    })),
    tuple: TupleData {
      col_li: vec![TupleValue::Text(b"1"), TupleValue::Text(b"alice")],
    },
  };
  payload.clear();
  update.encode(PgOutputVersion::V4, &mut payload)?;
  let decoded_update = PgOutputMsg::parse_in_stream(PgOutputVersion::V4, true, &payload)?;
  assert_eq!(decoded_update, update);

  let status = ReplMsg::StandbyStatusUpdate {
    write_lsn: lsn.as_u64(),
    flush_lsn: lsn.as_u64(),
    apply_lsn: lsn.as_u64(),
    reply_time: 800_000_000_001_000,
    reply_requested: false,
  };
  wire.clear();
  status.encode(&mut wire)?;
  assert_eq!(ReplMsg::parse(&wire)?, status);

  Ok(())
}

//! Regression tests for `GV7_31` (binary array element OID validation) and
//! `GV7_32` (subscriber state-machine stream/commit/truncate/LSN validation).

use anydb_base::{OidMap, OwnedDatum, SqlArray};
use anydb_pg_proto::{DynamicOidMap, PgOutputMsg, PgOutputVersion, write_pg_array_binary_oid};
use anydb_pg_repl::{
  InboundColumn, InboundRelation, InboundRow, InboundSink, InboundState, Result, decode_inbound_row,
};
use anydb_spi_type::SqlType;
use hio::MockRuntime;

#[derive(Default)]
struct NoopSink;

impl InboundSink for NoopSink {
  async fn begin(&mut self, _txn_source: u64) -> Result<()> {
    Ok(())
  }

  async fn commit(&mut self, _lsn: u64) -> Result<()> {
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    Ok(())
  }

  async fn relation(&mut self, _rel: &InboundRelation) -> Result<()> {
    Ok(())
  }

  async fn insert(&mut self, _rel: &InboundRelation, _row: &InboundRow) -> Result<()> {
    Ok(())
  }

  async fn update(
    &mut self,
    _rel: &InboundRelation,
    _old: Option<&InboundRow>,
    _new: &InboundRow,
  ) -> Result<()> {
    Ok(())
  }

  async fn delete(&mut self, _rel: &InboundRelation, _key: &InboundRow) -> Result<()> {
    Ok(())
  }

  async fn truncate(&mut self, _rel_id_li: &[u32], _opt: u8) -> Result<()> {
    Ok(())
  }

  async fn read_row(
    &mut self,
    _rel: &InboundRelation,
    _key: &InboundRow,
  ) -> Result<Option<InboundRow>> {
    Ok(None)
  }

  async fn set_session_replication_role(&mut self, _replica: bool) -> Result<()> {
    Ok(())
  }
}

fn encode(msg: &PgOutputMsg<'_>) -> Vec<u8> {
  let mut raw = Vec::new();
  let _res = msg.encode(PgOutputVersion::V4, &mut raw);
  raw
}

#[test]
fn gv7_31_binary_array_decode_rejects_unknown_or_mismatched_elem_oid() -> Result<()> {
  let relation = InboundRelation {
    rel_id: 42,
    nspname: String::from("public"),
    relname: String::from("arr_t"),
    replica_identity: b'd',
    col_li: vec![InboundColumn {
      name: String::from("nums"),
      flag: 0,
      remote_oid: OidMap::oid(SqlType::Int4Array).get(),
      type_modifier: -1,
      sql_type: Some(SqlType::AnyArray),
      elem_type: Some(SqlType::Int4),
    }],
  };
  let oid_map = DynamicOidMap::new();

  let int_arr =
    SqlArray::from_owned_slice(SqlType::Int4, &[OwnedDatum::Int4(7)]).expect("valid int4 array");
  let mut bad_unknown = Vec::new();
  write_pg_array_binary_oid(int_arr.as_ref(), 999_999, &mut bad_unknown)
    .expect("encode unknown elem oid");
  let row_unknown = InboundRow {
    value_li: vec![Some(bad_unknown)],
    binary_li: vec![true],
  };
  assert!(
    decode_inbound_row(&relation, &row_unknown, &oid_map).is_err(),
    "unknown element OID must fail instead of falling back to col.elem_type"
  );

  let txt_arr = SqlArray::from_owned_slice(SqlType::Text, &[OwnedDatum::Text("bad".into())])
    .expect("valid text array");
  let mut bad_mismatch = Vec::new();
  write_pg_array_binary_oid(
    txt_arr.as_ref(),
    OidMap::oid(SqlType::Text).get(),
    &mut bad_mismatch,
  )
  .expect("encode text array");
  let row_mismatch = InboundRow {
    value_li: vec![Some(bad_mismatch)],
    binary_li: vec![true],
  };
  assert!(
    decode_inbound_row(&relation, &row_mismatch, &oid_map).is_err(),
    "mismatched element OID must be rejected"
  );

  let mut good_wire = Vec::new();
  write_pg_array_binary_oid(
    int_arr.as_ref(),
    OidMap::oid(SqlType::Int4).get(),
    &mut good_wire,
  )
  .expect("encode int4 array");
  let row_good = InboundRow {
    value_li: vec![Some(good_wire)],
    binary_li: vec![true],
  };
  let decoded = decode_inbound_row(&relation, &row_good, &oid_map)?;
  assert_eq!(decoded.len(), 1);
  Ok(())
}

#[test]
fn gv7_32_subscriber_rejects_bad_flags_interleaved_commit_and_lsn_regression() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(Box::pin(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = NoopSink;

    assert!(
      state
        .apply(
          &encode(&PgOutputMsg::StreamStart {
            xid: 1,
            first_seg: 2,
          }),
          &mut sink,
        )
        .await
        .is_err()
    );
    assert!(
      state
        .apply(
          &encode(&PgOutputMsg::Truncate {
            stream_xid: None,
            opt: 0x80,
            rel_id_li: vec![1],
          }),
          &mut sink,
        )
        .await
        .is_err()
    );
    assert!(
      state
        .apply(
          &encode(&PgOutputMsg::Commit {
            flag: 1,
            commit_lsn: 10,
            end_lsn: 11,
            commit_time: 0,
          }),
          &mut sink,
        )
        .await
        .is_err()
    );
    assert!(
      state
        .apply(
          &encode(&PgOutputMsg::Commit {
            flag: 0,
            commit_lsn: 20,
            end_lsn: 10,
            commit_time: 0,
          }),
          &mut sink,
        )
        .await
        .is_err()
    );

    state
      .apply(
        &encode(&PgOutputMsg::StreamStart {
          xid: 9,
          first_seg: 1,
        }),
        &mut sink,
      )
      .await
      .expect("open stream");
    assert!(
      state
        .apply(
          &encode(&PgOutputMsg::Commit {
            flag: 0,
            commit_lsn: 10,
            end_lsn: 12,
            commit_time: 0,
          }),
          &mut sink,
        )
        .await
        .is_err()
    );
    assert!(
      state
        .apply(
          &encode(&PgOutputMsg::StreamCommit {
            xid: 9,
            flag: 0,
            commit_lsn: 30,
            end_lsn: 20,
            commit_time: 0,
          }),
          &mut sink,
        )
        .await
        .is_err()
    );
  }));
}

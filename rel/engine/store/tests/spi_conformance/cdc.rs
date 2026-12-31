use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::CdcCursor;
use anydb_spi_rel::{
  CdcBuf, CdcMode, ColumnMeta, Handle, PutMode, RelCdc, RelResult, RelTxn, RowBytes, RowKeyAad,
  RowOp, ShardKey, StaticHandleLayout, TableKind, TableMeta, TableSchema, WritePolicy,
  encode_spi_row_with_aad, static_row_aad_key,
};
use anydb_spi_type::{
  ColId, ColSchema, KeyspaceId, OrgId, OwnedDatum, SchemaVer, SqlType, TableId, TenantId,
};
use anydb_store::{KvRelEngine, encode_spi_row};
use hio::MockRuntime;

use super::*;

fn encode_static_row(
  table: TableId,
  shard: &ShardKey,
  handle: &Handle,
  col_li: &[(ColId, OwnedDatum)],
) -> RelResult<Vec<u8>> {
  let kv_key = static_row_aad_key(table, shard.as_slice(), handle.as_slice())?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  encode_spi_row_with_aad(col_li, aad)
}

#[test]
fn cdc_buf_polling_and_cursor_pagination() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = make_engine();
    let shard = ShardKey::from_u64(11);
    let handle = Handle::from_i64(1);
    let row = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(11)),
      (ColId::new(2), OwnedDatum::Text("cdc@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("us".into())),
    ])?;

    let mut txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    txn
      .put(
        TABLE_ID,
        &shard,
        RowBytes::new(handle.as_slice(), &row),
        PutMode::Insert,
      )
      .await?;
    txn.commit().await?;

    let aborted_row = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(99)),
      (
        ColId::new(2),
        OwnedDatum::Text("aborted@example.com".into()),
      ),
      (ColId::new(3), OwnedDatum::Text("us".into())),
    ])?;
    let mut aborted = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    aborted
      .put(
        TABLE_ID,
        &shard,
        RowBytes::new(Handle::from_i64(99).as_slice(), &aborted_row),
        PutMode::Insert,
      )
      .await?;
    aborted.rollback().await?;

    let mut buf = CdcBuf::with_capacity(512, 8, 8);
    let cap_before = buf.capacity();
    let cnt = engine.poll_into(CdcCursor::ZERO, 16, &mut buf).await?;
    assert_eq!(cnt, 3);
    assert_eq!(buf.row_len(), 1);
    assert_eq!(buf.index_len(), 2);
    assert_eq!(buf.capacity(), cap_before);
    assert!(buf.row_iter().any(|ev| matches!(ev.op, RowOp::Put(_))));
    assert!(!buf.has_more());

    let mut bulk = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    for id in 10..22_i64 {
      let h = Handle::from_i64(id);
      let r = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (
          ColId::new(2),
          OwnedDatum::Text(format!("u{id}@ex.io").into()),
        ),
        (ColId::new(3), OwnedDatum::Text("us".into())),
      ])?;
      bulk
        .put(
          TABLE_ID,
          &shard,
          RowBytes::new(h.as_slice(), &r),
          PutMode::Insert,
        )
        .await?;
    }
    bulk.commit().await?;

    let mut cur = buf.next_cursor();
    let mut seen_rows = 0usize;
    loop {
      let n = engine.poll_into(cur, 5, &mut buf).await?;
      assert!(n <= 5);
      seen_rows += buf.row_len();
      cur = buf.next_cursor();
      if !buf.has_more() {
        break;
      }
    }
    assert_eq!(seen_rows, 12);
    Ok(())
  }))
}

#[test]
fn cdc_skips_none_and_collapses_gate_mode() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    const TENANT_GATE_SCHEMA: TableSchema = TableSchema {
      table_id: TableId::new(1),
      name: "tenant",
      kind: TableKind::Static,
      shard_by: &[ColId::new(1)],
      col_li: &[ColSchema::new(
        ColId::new(1),
        "tenant_id",
        SqlType::Uint8,
        true,
      )],
      handle: StaticHandleLayout::IntPk(ColId::new(1)),
      index_li: &[],
      cdc_mode: CdcMode::Gate,
      write_policy: WritePolicy::ControlPlaneOnly,
      hidden_col_li: &[],
    };
    const USAGE_NONE_SCHEMA: TableSchema = TableSchema {
      table_id: TableId::new(6),
      name: "usage_delta",
      kind: TableKind::Static,
      shard_by: &[ColId::new(1)],
      col_li: &[ColSchema::new(
        ColId::new(1),
        "tenant_id",
        SqlType::Uint8,
        true,
      )],
      handle: StaticHandleLayout::IntPk(ColId::new(1)),
      index_li: &[],
      cdc_mode: CdcMode::None,
      write_policy: WritePolicy::ReadOnly,
      hidden_col_li: &[],
    };

    let engine = KvRelEngine::new(MemKvStore::new());
    engine.register_static_table(&TENANT_GATE_SCHEMA);
    engine.register_static_table(&USAGE_NONE_SCHEMA);
    for s in [&TENANT_GATE_SCHEMA, &USAGE_NONE_SCHEMA] {
      engine.register_table(TableMeta {
        org_id: OrgId::new(0),
        db_id: DB_ID,
        schema_id: SCHEMA_ID,
        table_id: s.table_id,
        name: s.name.into(),
        kind: s.kind,
        version: SchemaVer::new(1),
        handle: s.handle.to_handle_layout(),
        shard_by: s.shard_by.to_vec(),
        column_li: s
          .col_li
          .iter()
          .map(|c| ColumnMeta::new(c.col_id, c.name, c.ty))
          .collect(),
        index_li: Vec::new(),
        partition: None,
        rls: false,
        force_rls: false,
      });
    }

    let shard = ShardKey::from_u64(10);
    let handle = Handle::from_i64(10);
    let r1_gate = encode_static_row(
      TableId::new(1),
      &shard,
      &handle,
      &[(ColId::new(1), OwnedDatum::Uint8(10))],
    )?;
    let r1_none = encode_static_row(
      TableId::new(6),
      &shard,
      &handle,
      &[(ColId::new(1), OwnedDatum::Uint8(10))],
    )?;
    let r2_gate = encode_static_row(
      TableId::new(1),
      &shard,
      &handle,
      &[
        (ColId::new(1), OwnedDatum::Uint8(10)),
        (ColId::new(2), OwnedDatum::Bool(true)),
      ],
    )?;

    let mut t1 = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TableId::new(1))
      .await?;
    t1.put(
      TableId::new(1),
      &shard,
      RowBytes::new(handle.as_slice(), &r1_gate),
      PutMode::Insert,
    )
    .await?;
    t1.put(
      TableId::new(6),
      &shard,
      RowBytes::new(handle.as_slice(), &r1_none),
      PutMode::Insert,
    )
    .await?;
    t1.commit().await?;

    let mut t2 = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TableId::new(1))
      .await?;
    t2.put(
      TableId::new(1),
      &shard,
      RowBytes::new(handle.as_slice(), &r2_gate),
      PutMode::Update,
    )
    .await?;
    t2.commit().await?;

    let mut buf = CdcBuf::new();
    let cnt = engine.poll_into(CdcCursor::ZERO, 16, &mut buf).await?;
    assert_eq!(cnt, 1);
    assert_eq!(buf.row_len(), 1);
    let ev = buf.row_iter().next().expect("collapsed gate event");
    assert_eq!(ev.table, TableId::new(1));
    assert_eq!(ev.op, RowOp::Put(r2_gate.as_slice()));
    Ok(())
  }))
}

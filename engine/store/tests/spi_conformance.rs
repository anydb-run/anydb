//! Conformance and behavioral tests for [`KvRelEngine`] over `MemKvStore`.

use std::error;

use anydb_mock_kv::MemKvStore;
use anydb_mock_rel::{
  MemRelEngine,
  conformance::{
    DatumOrderTarget, all_datum_ordered_groups, verify_rel_catalog, verify_rel_cdc,
    verify_rel_index_all_datum_range_order, verify_rel_table, verify_rel_txn_and_scan,
  },
  encode_key_col,
};
use anydb_spi_kv::{CdcCursor, KvStore, KvTxn};
use anydb_spi_rel::{
  CdcBuf, CdcMode, ColumnMeta, DatabaseMeta, Handle, HandleLayout, IndexMeta, PutMode, RelAutoId,
  RelCdc, RelErr, RelIndex, RelScan, RelTable, RelTxn, RowBatch, RowBytes, RowOp, RowRange,
  ShardKey, StaticHandleLayout, TableKind, TableMeta, TableSchema, WritePolicy,
};
use anydb_spi_type::{
  ColId, ColSchema, DatabaseId, Datum, IndexId, OrgId, OwnedDatum, SchemaId, SchemaVer, SqlType,
  TableId, TenantId,
};
use anydb_store::{
  DecodedKey, KvRelEngine, decode_kv_key, decode_spi_row, encode_spi_key_col, encode_spi_row,
  rel_colocated_domain_range, rel_table_range,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(10);
const SCHEMA_ID: SchemaId = SchemaId::new(100);
const TABLE_ID: TableId = TableId::new(5000);
const UNCOLOCATED_TABLE_ID: TableId = TableId::new(5001);
const UNIQUE_IDX_ID: IndexId = IndexId::new(1);
const NON_UNIQUE_IDX_ID: IndexId = IndexId::new(2);

fn db_meta() -> DatabaseMeta {
  DatabaseMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    name: "app".into(),
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    is_template: false,
    allow_conn: true,
  }
}

fn colocated_table_meta() -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TABLE_ID,
    name: "account".into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(1)),
    shard_by: vec![ColId::new(1)],
    colocation_group: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "email", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "region", SqlType::Text),
    ],
    index_li: vec![
      IndexMeta::new(UNIQUE_IDX_ID, "idx_email", vec![ColId::new(2)]).with_unique(true),
      IndexMeta::new(NON_UNIQUE_IDX_ID, "idx_region", vec![ColId::new(3)]),
    ],
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn plain_table_meta() -> TableMeta {
  let mut meta = colocated_table_meta();
  meta.table_id = UNCOLOCATED_TABLE_ID;
  meta.name = "global_cfg".into();
  meta.shard_by.clear();
  meta.index_li.clear();
  meta
}

fn make_engine() -> KvRelEngine<MemKvStore> {
  let engine = KvRelEngine::new(MemKvStore::new());
  engine.register_database(db_meta());
  engine.register_table(colocated_table_meta());
  engine.register_table(plain_table_meta());
  engine
}

#[test]
fn conformance_all_spi_rel_contracts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = make_engine();

    verify_rel_catalog(&engine, DB_ID, ORG_ID, TABLE_ID, "public", "account")
      .await
      .map_err(String::from)?;

    let table = engine.table_handle(TABLE_ID)?;
    let shard_a = ShardKey::from_u64(1);
    let shard_b = ShardKey::from_u64(2);
    let handle = Handle::from_i64(42);
    verify_rel_table(
      &table,
      &shard_a,
      &shard_b,
      &handle,
      UNIQUE_IDX_ID,
      &[Datum::Text("a@example.com")],
    )
    .map_err(String::from)?;

    let txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    let v1 = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("a@b.test".into())),
      (ColId::new(3), OwnedDatum::Text("us".into())),
    ])?;
    let v2 = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("b@b.test".into())),
      (ColId::new(3), OwnedDatum::Text("eu".into())),
    ])?;
    verify_rel_txn_and_scan(txn, TABLE_ID, &shard_a, &handle, &v1, &v2)
      .await
      .map_err(String::from)?;

    verify_rel_cdc(&engine, anydb_spi_kv::CdcCursor::ZERO, 16)
      .await
      .map_err(String::from)?;
    Ok(())
  })
}

#[test]
fn colocated_row_key_exact_prefix_layout() -> TestResult {
  let engine = make_engine();
  let colocated = engine.table_handle(TABLE_ID)?;
  let shard = ShardKey::from_u64(0x0102_0304_0506_0708);
  let handle = Handle::from_i64(9);
  let key = colocated.row_key(&shard, &handle)?;

  let mut expected = Vec::new();
  expected.push(b's');
  expected.push(shard.len() as u8);
  expected.extend_from_slice(shard.as_slice());
  expected.extend_from_slice(&TABLE_ID.get().to_be_bytes());
  expected.push(b'r');
  expected.extend_from_slice(handle.as_slice());
  assert_eq!(key.as_slice(), expected.as_slice());

  let plain = engine.table_handle(UNCOLOCATED_TABLE_ID)?;
  let plain_key = plain.row_key(&ShardKey::empty(), &handle)?;
  assert_eq!(plain_key.as_slice().first(), Some(&b't'));
  Ok(())
}

#[test]
fn secondary_index_maintenance_unique_and_non_unique() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = make_engine();
    let table = engine.table_handle(TABLE_ID)?;
    let shard = ShardKey::from_u64(7);
    let h1 = Handle::from_i64(1);
    let h2 = Handle::from_i64(2);

    let row1 = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Text("alice@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("us-east".into())),
    ])?;
    let row2_dup = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Text("alice@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("eu-west".into())),
    ])?;
    let row2_ok = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Text("bob@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("us-east".into())),
    ])?;
    let row1_upd = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Text("alice2@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("ap-south".into())),
    ])?;

    let mut txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    txn
      .put(
        TABLE_ID,
        &shard,
        RowBytes::new(h1.as_slice(), &row1),
        PutMode::Insert,
      )
      .await?;

    let err = txn
      .put(
        TABLE_ID,
        &shard,
        RowBytes::new(h2.as_slice(), &row2_dup),
        PutMode::Insert,
      )
      .await;
    assert_eq!(
      err,
      Err(RelErr::UniqueViolation {
        index: UNIQUE_IDX_ID
      })
    );

    txn
      .put(
        TABLE_ID,
        &shard,
        RowBytes::new(h2.as_slice(), &row2_ok),
        PutMode::Insert,
      )
      .await?;
    txn
      .put(
        TABLE_ID,
        &shard,
        RowBytes::new(h1.as_slice(), &row1_upd),
        PutMode::Update,
      )
      .await?;
    txn.commit().await?;

    let old_idx_key = table.index_key(&shard, UNIQUE_IDX_ID, &[Datum::Text("alice@example.com")])?;
    let new_idx_key = table.index_key(&shard, UNIQUE_IDX_ID, &[Datum::Text("alice2@example.com")])?;
    assert!(engine.kv().get(old_idx_key.as_slice(), None, None).await?.is_none());
    assert_eq!(
      engine.kv().get(new_idx_key.as_slice(), None, None).await?,
      Some(h1.as_slice().to_vec())
    );

    let mut del_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    del_txn.delete(TABLE_ID, &shard, &h1).await?;
    del_txn.commit().await?;
    assert!(engine.kv().get(new_idx_key.as_slice(), None, None).await?.is_none());

    // NULL values remain distinct in unique indexes by default.
    let h3 = Handle::from_i64(3);
    let h4 = Handle::from_i64(4);
    let null_row = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Null),
      (ColId::new(3), OwnedDatum::Text("us-west".into())),
    ])?;
    let mut null_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    null_txn
      .put(
        TABLE_ID,
        &shard,
        RowBytes::new(h3.as_slice(), &null_row),
        PutMode::Insert,
      )
      .await?;
    null_txn
      .put(
        TABLE_ID,
        &shard,
        RowBytes::new(h4.as_slice(), &null_row),
        PutMode::Insert,
      )
      .await?;
    null_txn.commit().await?;
    Ok(())
  })
}

#[test]
fn row_batch_reuse_and_reverse_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = make_engine();
    let shard = ShardKey::from_u64(3);
    let mut writer = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    for id in 1..=5_i64 {
      let handle = Handle::from_i64(id);
      let row = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text(format!("u{id}@ex.io").into())),
        (ColId::new(3), OwnedDatum::Text("r".into())),
      ])?;
      writer
        .put(
          TABLE_ID,
          &shard,
          RowBytes::new(handle.as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
    }
    writer.commit().await?;

    let reader = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    let mut scan = reader
      .scan(TABLE_ID, &RowRange::reverse(shard.clone(), Vec::new(), Vec::new(), 5))
      .await?;
    let mut batch = RowBatch::with_capacity(128, 4);
    let cap_before = batch.capacity();

    let n1 = scan.next_batch(&mut batch, 2).await?;
    assert_eq!(n1, 2);
    let h_first: Vec<i64> = batch
      .iter()
      .filter_map(|row| Handle::new(row.handle).as_i64())
      .collect();
    assert_eq!(h_first, vec![5, 4]);

    let n2 = scan.next_batch(&mut batch, 2).await?;
    assert_eq!(n2, 2);
    let h_second: Vec<i64> = batch
      .iter()
      .filter_map(|row| Handle::new(row.handle).as_i64())
      .collect();
    assert_eq!(h_second, vec![3, 2]);
    assert_eq!(batch.capacity(), cap_before);

    let n3 = scan.next_batch(&mut batch, 2).await?;
    assert_eq!(n3, 1);
    let n4 = scan.next_batch(&mut batch, 2).await?;
    assert_eq!(n4, 0);
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn cdc_buf_polling_and_cursor_pagination() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
      (ColId::new(2), OwnedDatum::Text("aborted@example.com".into())),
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

    // Single commit exceeding poll limit must resume seamlessly via CdcCursor.
    let mut bulk = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    for id in 10..22_i64 {
      let h = Handle::from_i64(id);
      let r = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text(format!("u{id}@ex.io").into())),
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
  })
}

#[test]
fn projection_type_mismatch_shard_limit_and_capabilities() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = make_engine();
    let table = TableId::new(5010);
    let mut meta = colocated_table_meta();
    meta.table_id = table;
    meta.name = "doc".into();
    engine.register_table(meta);
    engine.set_autoid_cap(table, ColId::new(1), 1, 10);

    let shard = ShardKey::from_u64(5);
    let h1 = Handle::from_i64(1);
    let mut txn = engine.begin(TenantId::ROOT, DB_ID, SCHEMA_ID, table).await?;

    // Rejects shard > 255 bytes.
    let big_shard = ShardKey::new(vec![1u8; 256]);
    let row = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(5)),
      (ColId::new(2), OwnedDatum::Text("a@b.c".into())),
      (ColId::new(3), OwnedDatum::Text("us".into())),
    ])?;
    assert!(matches!(
      txn
        .put(
          table,
          &big_shard,
          RowBytes::new(h1.as_slice(), &row),
          PutMode::Insert,
        )
        .await,
      Err(RelErr::TypeMismatch(_))
    ));

    // Rejects non-SROW payloads immediately instead of skipping index maintenance.
    assert!(matches!(
      txn
        .put(
          table,
          &shard,
          RowBytes::new(h1.as_slice(), b"raw-bad"),
          PutMode::Insert,
        )
        .await,
      Err(RelErr::TypeMismatch(_))
    ));

    txn
      .put(
        table,
        &shard,
        RowBytes::new(h1.as_slice(), &row),
        PutMode::Insert,
      )
      .await?;

    // Projection pruning returns only requested columns.
    let proj = txn
      .get(table, &shard, &h1, &[ColId::new(2)])
      .await?
      .expect("projected row");
    let decoded_proj = decode_spi_row(proj.val())?;
    assert_eq!(
      decoded_proj,
      vec![(ColId::new(2), OwnedDatum::Text("a@b.c".into()))]
    );

    // RelIndex and RelAutoId.
    let handles = RelIndex::lookup(
      &engine,
      &txn,
      table,
      UNIQUE_IDX_ID,
      &[Datum::Text("a@b.c")],
    )
    .await?;
    assert_eq!(handles, vec![h1.clone()]);

    let r1 = RelAutoId::fetch_range(&engine, &mut txn, table, ColId::new(1), 6).await?;
    assert_eq!((r1.start(), r1.end()), (1, 7));
    txn.commit().await?;
    Ok(())
  })
}

#[test]
fn mock_and_kv_rel_index_all_datum_ordkey_parity() -> TestResult {
  for (label, val_li) in all_datum_ordered_groups() {
    let mut prev: Option<Vec<u8>> = None;
    for val in val_li {
      let mut mock_bytes = Vec::new();
      let mut kv_bytes = Vec::new();
      encode_key_col(&[val.as_datum()], &mut mock_bytes);
      encode_spi_key_col(&[val.as_datum()], &mut kv_bytes);
      assert_eq!(mock_bytes, kv_bytes, "ordkey mismatch for Datum::{label}");
      if let Some(p) = prev {
        assert!(p < kv_bytes, "non-ascending ordkey bytes for Datum::{label}");
      }
      prev = Some(kv_bytes);
    }
  }

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let kv_engine = make_engine();
    let mock_engine = MemRelEngine::new();
    mock_engine.register_database(db_meta());
    mock_engine.register_table(colocated_table_meta());
    let shard = ShardKey::from_u64(88);

    let mut kv_txn = kv_engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    let kv_order = verify_rel_index_all_datum_range_order(
      &mut kv_txn,
      &kv_engine,
      &DatumOrderTarget {
        encode_key: encode_spi_key_col,
        table: TABLE_ID,
        index: NON_UNIQUE_IDX_ID,
        pk_col: ColId::new(1),
        val_col: ColId::new(3),
        shard: &shard,
      },
    )
    .await
    .map_err(String::from)?;
    kv_txn.rollback().await?;

    let mut mock_txn = mock_engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    let mock_order = verify_rel_index_all_datum_range_order(
      &mut mock_txn,
      &mock_engine,
      &DatumOrderTarget {
        encode_key: encode_key_col,
        table: TABLE_ID,
        index: NON_UNIQUE_IDX_ID,
        pk_col: ColId::new(1),
        val_col: ColId::new(3),
        shard: &shard,
      },
    )
    .await
    .map_err(String::from)?;
    mock_txn.rollback().await?;

    assert_eq!(mock_order, kv_order);
    Ok(())
  })
}

#[test]
fn cdc_skips_none_and_collapses_gate_mode() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    const TENANT_GATE_SCHEMA: TableSchema = TableSchema {
      table_id: TableId::new(1),
      name: "tenant",
      kind: TableKind::Static,
      shard_by: &[ColId::new(1)],
      col_li: &[ColSchema {
        col_id: ColId::new(1),
        name: "tenant_id",
        ty: SqlType::Uint8,
        not_null: true,
      }],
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
      col_li: &[ColSchema {
        col_id: ColId::new(1),
        name: "tenant_id",
        ty: SqlType::Uint8,
        not_null: true,
      }],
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
        colocation_group: None,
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
    let r1 = encode_spi_row(&[(ColId::new(1), OwnedDatum::Uint8(10))])?;
    let r2 = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Uint8(10)),
      (ColId::new(2), OwnedDatum::Bool(true)),
    ])?;

    let mut t1 = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TableId::new(1))
      .await?;
    t1.put(
      TableId::new(1),
      &shard,
      RowBytes::new(handle.as_slice(), &r1),
      PutMode::Insert,
    )
    .await?;
    t1.put(
      TableId::new(6),
      &shard,
      RowBytes::new(handle.as_slice(), &r1),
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
      RowBytes::new(handle.as_slice(), &r2),
      PutMode::Update,
    )
    .await?;
    t2.commit().await?;

    let mut buf = CdcBuf::new();
    let cnt = engine
      .poll_into(CdcCursor::ZERO, 16, &mut buf)
      .await?;
    // usage_delta (CdcMode::None) skipped; two tenant gate writes collapsed to latest (r2).
    assert_eq!(cnt, 1);
    assert_eq!(buf.row_len(), 1);
    let ev = buf.row_iter().next().expect("collapsed gate event");
    assert_eq!(ev.table, TableId::new(1));
    assert_eq!(ev.op, RowOp::Put(r2.as_slice()));
    Ok(())
  })
}

#[test]
fn mock_and_kv_rel_ordkey_boundary_and_composite_parity() -> TestResult {
  use anydb_spi_type::{
    CompactI128, CompactU128, InetAddr, OwnedArray, OwnedDecimal, OwnedJsonb, SqlInterval,
    UuidBytes,
  };

  // 1. Float4/Float8 totalOrder boundary: -qNaN < -sNaN < -Inf < -1.0 < -0.0 < +0.0 < 1.0 < +Inf < +sNaN < +qNaN
  let f4_seq = [
    f32::from_bits(0xFFFF_FFFF),
    f32::from_bits(0xFFC0_0001),
    f32::from_bits(0xFF80_0001),
    f32::NEG_INFINITY,
    -1.0_f32,
    -0.0_f32,
    0.0_f32,
    1.0_f32,
    f32::INFINITY,
    f32::from_bits(0x7F80_0001),
    f32::from_bits(0x7FC0_0001),
    f32::from_bits(0x7FFF_FFFF),
  ];
  let mut prev_f4: Option<Vec<u8>> = None;
  for val in f4_seq {
    let mut mock_b = Vec::new();
    let mut kv_b = Vec::new();
    encode_key_col(&[Datum::Float4(val)], &mut mock_b);
    encode_spi_key_col(&[Datum::Float4(val)], &mut kv_b);
    assert_eq!(mock_b, kv_b, "Float4 ordkey parity mismatch for bits {:#010x}", val.to_bits());
    if let Some(p) = prev_f4 {
      assert!(p < kv_b, "Float4 non-strict order at bits {:#010x}", val.to_bits());
    }
    prev_f4 = Some(kv_b);
  }

  let f8_seq = [
    f64::from_bits(0xFFFF_FFFF_FFFF_FFFF),
    f64::from_bits(0xFFF8_0000_0000_0001),
    f64::from_bits(0xFFF0_0000_0000_0001),
    f64::NEG_INFINITY,
    -1.0_f64,
    -0.0_f64,
    0.0_f64,
    1.0_f64,
    f64::INFINITY,
    f64::from_bits(0x7FF0_0000_0000_0001),
    f64::from_bits(0x7FF8_0000_0000_0001),
    f64::from_bits(0x7FFF_FFFF_FFFF_FFFF),
  ];
  let mut prev_f8: Option<Vec<u8>> = None;
  for val in f8_seq {
    let mut mock_b = Vec::new();
    let mut kv_b = Vec::new();
    encode_key_col(&[Datum::Float8(val)], &mut mock_b);
    encode_spi_key_col(&[Datum::Float8(val)], &mut kv_b);
    assert_eq!(mock_b, kv_b, "Float8 ordkey parity mismatch for bits {:#018x}", val.to_bits());
    if let Some(p) = prev_f8 {
      assert!(p < kv_b, "Float8 non-strict order at bits {:#018x}", val.to_bits());
    }
    prev_f8 = Some(kv_b);
  }

  // 2. Signed/unsigned integer, temporal, and variable-length byte extremes (including Null < empty).
  let boundary_groups: &[(&str, &[OwnedDatum])] = &[
    ("Int1Ext", &[OwnedDatum::Null, OwnedDatum::Int1(i8::MIN), OwnedDatum::Int1(i8::MIN + 1), OwnedDatum::Int1(-1), OwnedDatum::Int1(0), OwnedDatum::Int1(i8::MAX - 1), OwnedDatum::Int1(i8::MAX)]),
    ("Uint1Ext", &[OwnedDatum::Null, OwnedDatum::Uint1(0), OwnedDatum::Uint1(1), OwnedDatum::Uint1(u8::MAX - 1), OwnedDatum::Uint1(u8::MAX)]),
    ("Int2Ext", &[OwnedDatum::Null, OwnedDatum::Int2(i16::MIN), OwnedDatum::Int2(-1), OwnedDatum::Int2(0), OwnedDatum::Int2(i16::MAX)]),
    ("Uint2Ext", &[OwnedDatum::Null, OwnedDatum::Uint2(0), OwnedDatum::Uint2(u16::MAX)]),
    ("Int4Ext", &[OwnedDatum::Null, OwnedDatum::Int4(i32::MIN), OwnedDatum::Int4(-1), OwnedDatum::Int4(0), OwnedDatum::Int4(i32::MAX)]),
    ("Uint4Ext", &[OwnedDatum::Null, OwnedDatum::Uint4(0), OwnedDatum::Uint4(u32::MAX)]),
    ("Int8Ext", &[OwnedDatum::Null, OwnedDatum::Int8(i64::MIN), OwnedDatum::Int8(-1), OwnedDatum::Int8(0), OwnedDatum::Int8(i64::MAX)]),
    ("Uint8Ext", &[OwnedDatum::Null, OwnedDatum::Uint8(0), OwnedDatum::Uint8(u64::MAX)]),
    ("Int128Ext", &[OwnedDatum::Null, OwnedDatum::Int128(CompactI128::from_i128(i128::MIN)), OwnedDatum::Int128(CompactI128::from_i128(-1)), OwnedDatum::Int128(CompactI128::from_i128(0)), OwnedDatum::Int128(CompactI128::from_i128(i128::MAX))]),
    ("Uint128Ext", &[OwnedDatum::Null, OwnedDatum::Uint128(CompactU128::from_u128(0)), OwnedDatum::Uint128(CompactU128::from_u128(u128::MAX))]),
    ("TemporalExt", &[OwnedDatum::Null, OwnedDatum::Timestamp(i64::MIN), OwnedDatum::Timestamp(0), OwnedDatum::Timestamp(i64::MAX)]),
    ("DateExt", &[OwnedDatum::Null, OwnedDatum::Date(i32::MIN), OwnedDatum::Date(0), OwnedDatum::Date(i32::MAX)]),
    ("TimeExt", &[OwnedDatum::Null, OwnedDatum::Time(i64::MIN), OwnedDatum::Time(0), OwnedDatum::Time(i64::MAX)]),
    ("TimeTzExt", &[OwnedDatum::Null, OwnedDatum::TimeTz(i64::MIN, i32::MIN), OwnedDatum::TimeTz(i64::MIN, i32::MAX), OwnedDatum::TimeTz(i64::MAX, i32::MAX)]),
    ("IntervalExt", &[OwnedDatum::Null, OwnedDatum::Interval(SqlInterval { month: i32::MIN, day: i32::MIN, micro: i64::MIN }), OwnedDatum::Interval(SqlInterval { month: 0, day: 0, micro: 0 }), OwnedDatum::Interval(SqlInterval { month: i32::MAX, day: i32::MAX, micro: i64::MAX })]),
    ("VarBytesExt", &[OwnedDatum::Null, OwnedDatum::Bytea(Box::from(&b""[..])), OwnedDatum::Bytea(Box::from(&b"\x00"[..])), OwnedDatum::Bytea(Box::from(&b"\x00\x00"[..])), OwnedDatum::Bytea(Box::from(&b"\x00\xff"[..])), OwnedDatum::Bytea(Box::from(&b"\xff"[..]))]),
    ("TextNullExt", &[OwnedDatum::Null, OwnedDatum::Text("".into()), OwnedDatum::Text("\0".into()), OwnedDatum::Text("\0\0".into()), OwnedDatum::Text("a".into()), OwnedDatum::Text("a\0".into()), OwnedDatum::Text("a\0b".into()), OwnedDatum::Text("ab".into())]),
    ("JsonbNumericArrayExt", &[OwnedDatum::Null, OwnedDatum::Jsonb(OwnedJsonb::from(vec![])), OwnedDatum::Jsonb(OwnedJsonb::from(vec![0])), OwnedDatum::Jsonb(OwnedJsonb::from(vec![0, 0xff])), OwnedDatum::Numeric(OwnedDecimal::from(vec![])), OwnedDatum::Numeric(OwnedDecimal::from(vec![0, 1])), OwnedDatum::Array(OwnedArray::from(vec![])), OwnedDatum::Array(OwnedArray::from(vec![0, 1]))]),
    ("UuidInetVecExt", &[OwnedDatum::Null, OwnedDatum::Uuid(UuidBytes::new([0; 16])), OwnedDatum::Uuid(UuidBytes::new([0xff; 16])), OwnedDatum::Inet(InetAddr::V4 { addr: [0; 4], prefix: 0 }), OwnedDatum::Inet(InetAddr::V6 { addr: [0xff; 16], prefix: 128 }), OwnedDatum::Vector(Box::from([])), OwnedDatum::Vector(Box::from([-0.0_f32])), OwnedDatum::Vector(Box::from([0.0_f32])), OwnedDatum::Vector(Box::from([0.0_f32, f32::NAN]))]),
  ];
  for (label, vals) in boundary_groups {
    let mut prev: Option<Vec<u8>> = None;
    for val in *vals {
      let mut mock_b = Vec::new();
      let mut kv_b = Vec::new();
      encode_key_col(&[val.as_datum()], &mut mock_b);
      encode_spi_key_col(&[val.as_datum()], &mut kv_b);
      assert_eq!(mock_b, kv_b, "parity mismatch in {label}");
      if let Some(p) = prev {
        assert!(p < kv_b, "non-strict ascending order in {label}");
      }
      prev = Some(kv_b);
    }
  }

  // 3. Multi-column composite keys with prefix ambiguity, NUL bytes, Null vs empty, and -0.0 vs +0.0.
  let composite_seq: Vec<Vec<OwnedDatum>> = vec![
    vec![OwnedDatum::Null, OwnedDatum::Null],
    vec![OwnedDatum::Null, OwnedDatum::Text("".into())],
    vec![OwnedDatum::Float8(-0.0), OwnedDatum::Int8(i64::MAX)],
    vec![OwnedDatum::Float8(0.0), OwnedDatum::Int8(i64::MIN)],
    vec![OwnedDatum::Text("".into()), OwnedDatum::Null],
    vec![OwnedDatum::Text("".into()), OwnedDatum::Text("".into())],
    vec![OwnedDatum::Text("".into()), OwnedDatum::Text("a".into())],
    vec![OwnedDatum::Text("\0".into()), OwnedDatum::Null],
    vec![OwnedDatum::Text("\0".into()), OwnedDatum::Text("a".into())],
    vec![OwnedDatum::Text("a".into()), OwnedDatum::Null],
    vec![OwnedDatum::Text("a".into()), OwnedDatum::Text("".into())],
    vec![OwnedDatum::Text("a".into()), OwnedDatum::Text("b".into())],
    vec![OwnedDatum::Text("a\0".into()), OwnedDatum::Null],
    vec![OwnedDatum::Text("a\0b".into()), OwnedDatum::Null],
    vec![OwnedDatum::Text("ab".into()), OwnedDatum::Null],
    vec![OwnedDatum::Bytea(Box::from(&b""[..])), OwnedDatum::Bytea(Box::from(&b"\x00"[..]))],
    vec![OwnedDatum::Bytea(Box::from(&b"\x00"[..])), OwnedDatum::Bytea(Box::from(&b""[..]))],
    vec![OwnedDatum::Vector(Box::from([-0.0_f32])), OwnedDatum::Int4(10)],
    vec![OwnedDatum::Vector(Box::from([0.0_f32])), OwnedDatum::Int4(-10)],
    vec![OwnedDatum::Vector(Box::from([0.0_f32, f32::NAN])), OwnedDatum::Int4(i32::MIN)],
  ];
  let mut prev_comp: Option<Vec<u8>> = None;
  for cols in &composite_seq {
    let borrowed: Vec<Datum<'_>> = cols.iter().map(OwnedDatum::as_datum).collect();
    let mut mock_b = Vec::new();
    let mut kv_b = Vec::new();
    encode_key_col(&borrowed, &mut mock_b);
    encode_spi_key_col(&borrowed, &mut kv_b);
    assert_eq!(mock_b, kv_b, "composite ordkey parity mismatch for {cols:?}");
    if let Some(p) = prev_comp {
      assert!(p < kv_b, "composite ordkey non-ascending at {cols:?}");
    }
    prev_comp = Some(kv_b);
  }
  assert!(matches!(
    decode_kv_key(b""),
    Ok(None)
  ));
  Ok(())
}

#[test]
fn rv6_07_decode_kv_key_rejects_corrupt_index_and_range_propagates_error() -> TestResult {
  let kv = MemKvStore::new();
  let engine = KvRelEngine::new(kv.clone());
  engine.register_database(db_meta());
  engine.register_table(colocated_table_meta());

  let shard = ShardKey::from_u64(77);
  // Construct R03 non-unique index key bytes from independent protocol layout:
  // b's' || shard_len(8) || shard || u64_be(5000) || b'i' || u64_be(2) || b'n' || payload || u32_be(8)
  let mut bad_non_unique = Vec::new();
  bad_non_unique.extend_from_slice(&[b's', 8]);
  bad_non_unique.extend_from_slice(&77_u64.to_be_bytes());
  bad_non_unique.extend_from_slice(&5000_u64.to_be_bytes());
  bad_non_unique.push(b'i');
  bad_non_unique.extend_from_slice(&2_u64.to_be_bytes());
  bad_non_unique.push(b'n');
  bad_non_unique.extend_from_slice(b"corrupt_payload_without_sep");
  bad_non_unique.extend_from_slice(&8_u32.to_be_bytes());

  assert!(
    matches!(
      decode_kv_key(&bad_non_unique),
      Err(RelErr::Internal(msg)) if msg.contains("separator")
    ),
    "malformed non-unique index key must fail closed instead of emitting empty handle"
  );

  assert_eq!(rel_colocated_domain_range(), (b"s".to_vec(), b"t".to_vec()));
  assert_eq!(
    rel_table_range(false, &[], UNCOLOCATED_TABLE_ID)?,
    (
      b"t\0\0\0\0\0\0\x13\x89".to_vec(),
      b"t\0\0\0\0\0\0\x13\x8a".to_vec()
    )
  );

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut kv_txn = kv.begin(None).await?;
    kv_txn.put(bad_non_unique.clone(), vec![1, 2, 3])?;
    let fence = kv.shard_fence(&bad_non_unique)?;
    kv_txn.commit(&[fence], None).await?;

    let rel_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    let range_res = engine
      .range(
        &rel_txn,
        TABLE_ID,
        NON_UNIQUE_IDX_ID,
        &anydb_spi_rel::IndexRange {
          shard: shard.clone(),
          start: Vec::new(),
          end: Vec::new(),
          reverse: false,
          limit: 16,
        },
      )
      .await;
    assert!(
      matches!(range_res, Err(RelErr::Internal(msg)) if msg.contains("separator")),
      "RelIndex::range must propagate corrupt non-unique index key errors"
    );

    let mut raw_row = vec![b's', 8];
    raw_row.extend_from_slice(&77_u64.to_be_bytes());
    raw_row.extend_from_slice(&5000_u64.to_be_bytes());
    raw_row.push(b'r');
    raw_row.extend_from_slice(b"h1");
    assert_eq!(
      decode_kv_key(&raw_row)?,
      Some(DecodedKey::Row {
        table: TABLE_ID,
        shard: &77_u64.to_be_bytes(),
        handle: b"h1",
      })
    );
    rel_txn.rollback().await?;
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}

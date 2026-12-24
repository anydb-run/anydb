//! Conformance and behavioral tests for [`KvRelEngine`] over `MemKvStore`.

use std::error;

use anydb_mock_kv::MemKvStore;
use anydb_mock_rel::conformance::{
  verify_rel_catalog, verify_rel_cdc, verify_rel_table, verify_rel_txn_and_scan,
};
use anydb_spi_kv::{CdcCursor, KvStore};
use anydb_spi_rel::{
  CdcBuf, CdcMode, ColumnMeta, DEFAULT_DDL_BATCH_ROW, DatabaseMeta, DdlJobSpec, DdlJobState,
  Handle, HandleLayout, IndexKind, IndexMeta, IndexState, PartBound, PartitionDef,
  PartitionMeta, PartitionStrategy, Predicate, PutMode, RelAutoId, RelCdc, RelDdl, RelErr, RelFts,
  RelIndex, RelPartition, RelScan, RelTable, RelTxn, RelUniqueConstraint, RowBatch, RowBytes,
  RowOp, RowRange, SchemaFence, SchemaState, ShardKey, StaticHandleLayout, TableKind, TableMeta,
  TableSchema, TsQuerySpec, UniqueVerdict, WritePolicy,
};
use anydb_spi_type::{
  ColId, ColSchema, DatabaseId, Datum, IndexId, OrgId, OwnedDatum, PartitionId, RowRef, SchemaId,
  SchemaVer, SqlType, TableId, TenantId,
};
use anydb_store::{KvRelEngine, decode_spi_row, encode_spi_row};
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
    let fts_table = TableId::new(5010);
    let mut fts_meta = colocated_table_meta();
    fts_meta.table_id = fts_table;
    fts_meta.name = "doc".into();
    fts_meta.index_li.push(
      IndexMeta::new(IndexId::new(3), "idx_bio_fts", vec![ColId::new(4)])
        .with_kind(IndexKind::Gin { raw: Vec::new() }),
    );
    fts_meta.column_li.push(ColumnMeta::new(
      ColId::new(4),
      "bio",
      SqlType::Text,
    ));
    fts_meta.partition = Some(PartitionMeta {
      strategy: PartitionStrategy::Range,
      key_col_li: vec![ColId::new(1)],
      part_li: vec![
        PartitionDef {
          id: PartitionId::new(1),
          name: "p0".into(),
          bound: PartBound::Range {
            lower: vec![OwnedDatum::Int8(0)],
            upper: vec![OwnedDatum::Int8(100)],
          },
        },
        PartitionDef {
          id: PartitionId::new(2),
          name: "p_def".into(),
          bound: PartBound::Default,
        },
      ],
      schema_ver: SchemaVer::new(1),
    });
    engine.register_table(fts_meta.clone());
    engine.set_autoid_cap(fts_table, ColId::new(1), 1, 10);

    let shard = ShardKey::from_u64(5);
    let h1 = Handle::from_i64(1);
    let mut txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, fts_table)
      .await?;

    // Rejects shard > 255 bytes.
    let big_shard = ShardKey::new(vec![1u8; 256]);
    let row = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(5)),
      (ColId::new(2), OwnedDatum::Text("a@b.c".into())),
      (ColId::new(3), OwnedDatum::Text("us".into())),
      (ColId::new(4), OwnedDatum::Text("rust storage engine".into())),
    ])?;
    assert!(matches!(
      txn
        .put(
          fts_table,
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
          fts_table,
          &shard,
          RowBytes::new(h1.as_slice(), b"raw-bad"),
          PutMode::Insert,
        )
        .await,
      Err(RelErr::TypeMismatch(_))
    ));

    txn
      .put(
        fts_table,
        &shard,
        RowBytes::new(h1.as_slice(), &row),
        PutMode::Insert,
      )
      .await?;

    // Projection pruning returns only requested columns.
    let proj = txn
      .get(fts_table, &shard, &h1, &[ColId::new(2)])
      .await?
      .expect("projected row");
    let decoded_proj = decode_spi_row(proj.val())?;
    assert_eq!(
      decoded_proj,
      vec![(ColId::new(2), OwnedDatum::Text("a@b.c".into()))]
    );

    // RelIndex, RelUniqueConstraint, RelFts, RelAutoId, RelPartition.
    let handles = RelIndex::lookup(
      &engine,
      &txn,
      fts_table,
      UNIQUE_IDX_ID,
      &[Datum::Text("a@b.c")],
    )
    .await?;
    assert_eq!(handles, vec![h1.clone()]);
    assert_eq!(
      RelUniqueConstraint::check(
        &engine,
        &txn,
        fts_table,
        UNIQUE_IDX_ID,
        &[Datum::Text("a@b.c")],
        &h1,
      )
      .await?,
      UniqueVerdict::SameHandle
    );
    let hits = RelFts::search(
      &engine,
      &txn,
      fts_table,
      IndexId::new(3),
      &TsQuerySpec {
        term_li: vec!["rust".into(), "engine".into()],
        require_all: true,
      },
      10,
    )
    .await?;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].handle, h1);

    let r1 = RelAutoId::fetch_range(&engine, &mut txn, fts_table, ColId::new(1), 6).await?;
    assert_eq!((r1.start(), r1.end()), (1, 7));
    let pruned = engine.prune(
      &fts_meta,
      &Predicate::Eq {
        col: ColId::new(1),
        val: OwnedDatum::Int8(42),
      },
    );
    assert_eq!(pruned, vec![PartitionId::new(1), PartitionId::new(2)]);
    assert_eq!(
      engine.route(&fts_meta, &RowRef::new(&[ColId::new(1)], &[Datum::Int8(42)]))?,
      PartitionId::new(1)
    );
    txn.commit().await?;

    // RelDdl 5-state lifecycle.
    let mut new_idx = IndexMeta::new(IndexId::new(9), "idx_online", vec![ColId::new(3)]);
    new_idx.state = IndexState::Absent;
    let job_id = engine
      .submit(DdlJobSpec {
        job_id: None,
        table: fts_table,
        index: Some(new_idx),
        column: None,
        target_state: SchemaState::Public,
        total_row: 100,
      })
      .await?;
    let p1 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await?;
    assert_eq!(p1.schema_state, SchemaState::DeleteOnly);
    let _p2 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await?;
    let _p3 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await?;
    let _b1 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await?;
    let p4 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await?;
    assert_eq!(p4.schema_state, SchemaState::Public);
    assert_eq!(p4.state, DdlJobState::Done);
    engine.await_fence(p4.fence, None).await?;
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
    let _ = SchemaFence::new(TenantId::ROOT, DB_ID, SCHEMA_ID, TableId::new(1), SchemaVer::new(1));
    Ok(())
  })
}

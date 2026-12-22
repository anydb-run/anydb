//! Conformance and behavioral tests for [`KvRelEngine`] over `MemKvStore`.

use std::error;

use anydb_mock_kv::MemKvStore;
use anydb_mock_rel::conformance::{
  verify_rel_catalog, verify_rel_cdc, verify_rel_table, verify_rel_txn_and_scan,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  CdcBuf, ColumnMeta, DatabaseMeta, Handle, HandleLayout, IndexMeta, OutboxItem, RelCdc, RelErr,
  RelScan, RelTable, RelTxn, RowBatch, RowBytes, RowOp, RowRange, ShardKey, TableKind, TableMeta,
};
use anydb_spi_type::{
  ColId, CommitTs, DatabaseId, Datum, IndexId, OrgId, OwnedDatum, SchemaId, SchemaVer, SqlType,
  TableId, TenantId,
};
use anydb_store::{KvRelEngine, encode_spi_row};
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
    verify_rel_txn_and_scan(txn, TABLE_ID, &shard_a, &handle, b"row-v1", b"row-v2")
      .await
      .map_err(String::from)?;

    verify_rel_cdc(&engine, CommitTs::from_part(0, 0), 1_000, 16)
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
  let key = colocated.row_key(&shard, &handle);

  let mut expected = Vec::new();
  expected.push(b's');
  expected.push(shard.len() as u8);
  expected.extend_from_slice(shard.as_slice());
  expected.extend_from_slice(&TABLE_ID.get().to_be_bytes());
  expected.push(b'r');
  expected.extend_from_slice(handle.as_slice());
  assert_eq!(key.as_slice(), expected.as_slice());

  let plain = engine.table_handle(UNCOLOCATED_TABLE_ID)?;
  let plain_key = plain.row_key(&ShardKey::empty(), &handle);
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
    ]);
    let row2_dup = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Text("alice@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("eu-west".into())),
    ]);
    let row2_ok = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Text("bob@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("us-east".into())),
    ]);
    let row1_upd = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Text("alice2@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("ap-south".into())),
    ]);

    let mut txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    txn
      .insert(TABLE_ID, &shard, RowBytes::new(h1.as_slice(), &row1))
      .await?;

    let err = txn
      .insert(TABLE_ID, &shard, RowBytes::new(h2.as_slice(), &row2_dup))
      .await;
    assert_eq!(
      err,
      Err(RelErr::UniqueViolation {
        index: UNIQUE_IDX_ID
      })
    );

    txn
      .insert(TABLE_ID, &shard, RowBytes::new(h2.as_slice(), &row2_ok))
      .await?;
    txn
      .update(TABLE_ID, &shard, &h1, RowBytes::new(h1.as_slice(), &row1_upd))
      .await?;
    txn.commit().await?;

    let old_idx_key = table.index_key(&shard, UNIQUE_IDX_ID, &[Datum::Text("alice@example.com")]);
    let new_idx_key = table.index_key(&shard, UNIQUE_IDX_ID, &[Datum::Text("alice2@example.com")]);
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
    ]);
    let mut null_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    null_txn
      .insert(TABLE_ID, &shard, RowBytes::new(h3.as_slice(), &null_row))
      .await?;
    null_txn
      .insert(TABLE_ID, &shard, RowBytes::new(h4.as_slice(), &null_row))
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
      let payload = format!("payload-{id:02}");
      writer
        .insert(
          TABLE_ID,
          &shard,
          RowBytes::new(handle.as_slice(), payload.as_bytes()),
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
fn cdc_buf_polling_and_outbox_filtering() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = make_engine();
    let shard = ShardKey::from_u64(11);
    let handle = Handle::from_i64(1);
    let row = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(11)),
      (ColId::new(2), OwnedDatum::Text("cdc@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("us".into())),
    ]);

    let mut txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    txn
      .insert(TABLE_ID, &shard, RowBytes::new(handle.as_slice(), &row))
      .await?;
    txn.outbox_put(&OutboxItem {
      topic: "ready".into(),
      key: b"k1".to_vec(),
      payload: b"now".to_vec(),
      hop: 0,
      max_hop: 3,
      deliver_after_ms: 100,
    })?;
    txn.outbox_put(&OutboxItem {
      topic: "later".into(),
      key: b"k2".to_vec(),
      payload: b"future".to_vec(),
      hop: 0,
      max_hop: 3,
      deliver_after_ms: 500,
    })?;
    txn.commit().await?;

    let mut aborted = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    aborted.outbox_put(&OutboxItem {
      topic: "aborted".into(),
      key: b"k3".to_vec(),
      payload: b"gone".to_vec(),
      hop: 0,
      max_hop: 3,
      deliver_after_ms: 10,
    })?;
    aborted.rollback().await?;

    let mut buf = CdcBuf::with_capacity(512, 8, 8);
    let cap_before = buf.capacity();
    let cnt = engine.poll_into(CommitTs::from_part(0, 0), 16, &mut buf).await?;
    assert_eq!(cnt, 3);
    assert_eq!(buf.row_len(), 1);
    assert_eq!(buf.index_len(), 2);
    assert_eq!(buf.capacity(), cap_before);
    assert!(buf.row_iter().any(|ev| matches!(ev.op, RowOp::Put(_))));

    let outbox_li = engine.poll_outbox(200, 16).await?;
    assert_eq!(outbox_li.len(), 1);
    assert_eq!(outbox_li[0].item.topic, "ready");
    Ok(())
  })
}

use anydb_mock_rel::conformance::{
  verify_rel_catalog, verify_rel_cdc, verify_rel_table, verify_rel_txn_and_scan,
};
use anydb_spi_kv::{CdcCursor, KvStore};
use anydb_spi_rel::{
  CdcBuf, Handle, PutMode, RelAutoId, RelCatalog, RelCdc, RelErr, RelIndex, RelScan, RelTable,
  RelTxn, RowBatch, RowBytes, RowRange, ShardKey,
};
use anydb_spi_type::{ColId, Datum, OwnedDatum, TenantId};
use anydb_store::{decode_spi_row, encode_spi_row};
use hio::MockRuntime;

use super::*;

#[test]
fn conformance_all_spi_rel_contracts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = make_engine();

    verify_rel_catalog(&engine, DB_ID, ORG_ID, TABLE_ID, "public", "account")
      .await
      .map_err(String::from)?;
    let meta = engine.table_meta(DB_ID, TABLE_ID).await?;
    assert_eq!(meta.name, "account");
    assert_eq!(meta.index_li.len(), 2);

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
    assert_eq!(table.meta().table_id, TABLE_ID);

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

    verify_rel_cdc(&engine, CdcCursor::ZERO, 16)
      .await
      .map_err(String::from)?;
    let mut cdc_buf = CdcBuf::default();
    let cdc_cnt = engine.poll_into(CdcCursor::ZERO, 16, &mut cdc_buf).await?;
    assert_eq!(cdc_cnt, cdc_buf.len());
    Ok(())
  }))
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
  rt.block_on(Box::pin(async {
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

    let old_idx_key =
      table.index_key(&shard, UNIQUE_IDX_ID, &[Datum::Text("alice@example.com")])?;
    let new_idx_key =
      table.index_key(&shard, UNIQUE_IDX_ID, &[Datum::Text("alice2@example.com")])?;
    assert!(
      engine
        .kv()
        .get(old_idx_key.as_slice(), None, None)
        .await?
        .is_none()
    );
    assert_eq!(
      engine.kv().get(new_idx_key.as_slice(), None, None).await?,
      Some(h1.as_slice().to_vec())
    );

    let mut del_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    del_txn.delete(TABLE_ID, &shard, &h1).await?;
    del_txn.commit().await?;
    assert!(
      engine
        .kv()
        .get(new_idx_key.as_slice(), None, None)
        .await?
        .is_none()
    );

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
  }))
}

#[test]
fn row_batch_reuse_and_reverse_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = make_engine();
    let shard = ShardKey::from_u64(3);
    let mut writer = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    for id in 1..=5_i64 {
      let handle = Handle::from_i64(id);
      let row = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (
          ColId::new(2),
          OwnedDatum::Text(format!("u{id}@ex.io").into()),
        ),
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
      .scan(
        TABLE_ID,
        &RowRange::reverse(shard.clone(), Vec::new(), Vec::new(), 5),
      )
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
  }))
}

#[test]
fn projection_type_mismatch_shard_limit_and_capabilities() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = make_engine();
    let table = TableId::new(5010);
    let mut meta = colocated_table_meta();
    meta.table_id = table;
    meta.name = "doc".into();
    engine.register_table(meta);

    let shard = ShardKey::from_u64(5);
    let h1 = Handle::from_i64(1);
    let tenant_5 = TenantId::new(5).expect("tenant 5");
    let mut txn = engine.begin(tenant_5, DB_ID, SCHEMA_ID, table).await?;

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

    let proj = txn
      .get(table, &shard, &h1, &[ColId::new(2)])
      .await?
      .expect("projected row");
    let decoded_proj = decode_spi_row(proj.val())?;
    assert_eq!(
      decoded_proj,
      vec![(ColId::new(2), OwnedDatum::Text("a@b.c".into()))]
    );

    let handles =
      RelIndex::lookup(&txn, table, &shard, UNIQUE_IDX_ID, &[Datum::Text("a@b.c")]).await?;
    assert_eq!(handles, vec![h1.clone()]);

    let r1 = RelAutoId::fetch_range(&engine, table, ColId::new(1), 6).await?;
    assert_eq!((r1.start(), r1.end()), (1, 7));
    let r2 = RelAutoId::fetch_range(&engine, table, ColId::new(1), 4).await?;
    assert_eq!((r2.start(), r2.end()), (7, 11));
    txn.commit().await?;
    Ok(())
  }))
}

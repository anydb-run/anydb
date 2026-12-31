//! Table store access: batching, scoping, projections and index maintenance.
use std::{error, slice};

use anydb_base::{ColId, IndexId, OwnedDatum};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta};
use anydb_index::{Handle, Maintainer, Row};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::IndexState;
use anydb_spi_type::SqlType;
use anydb_store::{
  Error, SqlTxn, SqlTxnCfg, TableStore, decode_row_projected, encode_row_xmin, parse_prepared_row,
};
use anydb_tuple::{RowKeyAad, RowV2};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, table_meta};

fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
  ]
}

#[test]
fn batch_get_layers_overlay_and_catalog_defaults() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut meta = table_meta();
    let mut extra = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    extra.missing_val = Some(OwnedDatum::Int4(7));
    meta.column_li.push(extra);
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    for id in 1..=3_i64 {
      let raw = vec![
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text(format!("row-{id}").into())),
      ];
      store.insert(&mut writer, &Handle::Int(id), &raw)?;
    }
    writer.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    // Handle 2 is rewritten in the local overlay; handles 1 and 3 come from
    // the snapshot, and handle 4 does not exist.
    store.insert(
      &mut reader,
      &Handle::Int(2),
      &[
        (ColId::new(1), OwnedDatum::Int8(2)),
        (ColId::new(2), OwnedDatum::Text("overlay".into())),
      ],
    )?;
    let projection = [ColId::new(1), ColId::new(2), ColId::new(3)];
    let row_li = store
      .batch_get(
        &mut reader,
        &[
          Handle::Int(1),
          Handle::Int(2),
          Handle::Int(3),
          Handle::Int(4),
        ],
        &projection,
      )
      .await?;
    assert_eq!(row_li.len(), 4);
    let first = row_li[0].as_ref().ok_or("missing row 1")?;
    assert_eq!(first[1].1, OwnedDatum::Text("row-1".into()));
    assert_eq!(first[2].1, OwnedDatum::Int4(7));
    let second = row_li[1].as_ref().ok_or("missing row 2")?;
    assert_eq!(second[1].1, OwnedDatum::Text("overlay".into()));
    assert_eq!(second[2].1, OwnedDatum::Int4(7));
    let third = row_li[2].as_ref().ok_or("missing row 3")?;
    assert_eq!(third[1].1, OwnedDatum::Text("row-3".into()));
    assert!(row_li[3].is_none());
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn single_handle_batch_get_matches_point_get_and_overlay() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let projection = [ColId::new(1), ColId::new(2)];
    let handle = Handle::Int(1);
    let absent = Handle::Int(9);
    let single = slice::from_ref(&handle);
    let point = store.get(&mut reader, &handle, &projection).await?;
    let batch = store.batch_get(&mut reader, single, &projection).await?;
    assert_eq!(batch, vec![point.clone()]);
    let projected = store
      .batch_get_projected_row_li(&mut reader, single, &projection)
      .await?;
    let expected = point.as_ref().map(|value_li| {
      value_li
        .iter()
        .map(|(_, value)| value.clone())
        .collect::<Vec<_>>()
    });
    assert_eq!(projected, vec![expected]);

    let missing = store
      .batch_get(&mut reader, slice::from_ref(&absent), &projection)
      .await?;
    assert_eq!(missing, vec![None]);

    store
      .update(
        &mut reader,
        &handle,
        &[
          (ColId::new(1), OwnedDatum::Int8(1)),
          (ColId::new(2), OwnedDatum::Text("beta".into())),
        ],
      )
      .await?;
    let overlay = store.batch_get(&mut reader, single, &projection).await?;
    let row = overlay[0].as_ref().ok_or("missing overlaid row")?;
    assert_eq!(row[1].1, OwnedDatum::Text("beta".into()));
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn row_default_is_not_written_at_insert_time() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut meta = table_meta();
    let mut column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    column.missing_val = Some(OwnedDatum::Int4(42));
    meta.column_li.push(column);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let key = store.row_key(&Handle::Int(1));
    let aad = RowKeyAad::new(txn.keyspace_id(), &key);
    // Historical row written before column 3 existed.
    let historical = encode_row_xmin(&row_a(), 0, aad)?;
    txn.put(&key, &historical)?;
    txn.commit().await?;
    let scoped = cluster.scoped_by_name("anydb")?;
    let raw = scoped.get(&key, None, None).await?.ok_or("missing row")?;
    let parsed = RowV2::parse(&raw, aad)?;
    assert!(parsed.get(3)?.is_none());

    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let value_li = store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(3)])
      .await?
      .ok_or("missing row")?;
    assert_eq!(value_li[0].1, OwnedDatum::Int4(42));
    // The metadata default is the only source of the value.
    assert_eq!(
      meta
        .column(ColId::new(3))
        .and_then(|col| col.missing_val.clone()),
      Some(OwnedDatum::Int4(42))
    );
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn scan_reaches_limit_past_overlay_delete() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    for index in 1..=5_u8 {
      writer.put(&[b'r', b'0' + index], &[index])?;
    }
    writer.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    reader.delete(b"r1")?;
    reader.delete(b"r2")?;
    let pair_li = reader.scan(b"r", b"s", 3).await?;
    assert_eq!(pair_li.len(), 3);
    let key_li: Vec<Vec<u8>> = pair_li.into_iter().map(|(key, _)| key).collect();
    assert_eq!(
      key_li,
      vec![vec![b'r', b'3'], vec![b'r', b'4'], vec![b'r', b'5']]
    );
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn table_store_checksum_empty_proj_and_two_phase_prepared_decode() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = table_meta();
    let default_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let codec = cluster.codec("anydb")?;
    let key = default_store.row_key(&Handle::Int(1));
    let aad = RowKeyAad::new(codec.id(), &key);
    let raw = encode_row_xmin(&row_a(), 0, aad)?;

    // An empty projection still authenticates the stored row before returning.
    let mut corrupt_empty = vec![0xFF; 8];
    corrupt_empty[0] = raw[0];
    let ctx = anydb_store::RowDecodeCtx {
      meta: &meta,
      col_slot_by_id: &[],
      row_schema: None,
    };
    assert!(matches!(
      decode_row_projected(&corrupt_empty, &[], ctx, aad),
      Err(Error::Tuple(_))
    ));

    // Two-phase selective PreparedRow decode matches full decode.
    let proj = [ColId::new(1), ColId::new(2)];
    let prepared = parse_prepared_row(&raw, ctx, aad)?;
    let mut partial = vec![OwnedDatum::Null; 2];
    prepared.decode_slot_li(&proj, &[0], &mut partial)?;
    assert_eq!(partial[0], OwnedDatum::Int8(1));
    assert_eq!(partial[1], OwnedDatum::Null);
    prepared.decode_slot_li(&proj, &[1], &mut partial)?;
    assert_eq!(partial[1], OwnedDatum::Text("alpha".into()));

    // Payload corruption is rejected by direct decode and the table store alike.
    let mut corrupt = raw.clone();
    let last = corrupt.len() - 10;
    corrupt[last] ^= 0xFF;
    assert!(matches!(
      decode_row_projected(&corrupt, &proj, ctx, aad),
      Err(Error::Tuple(anydb_tuple::Error::ChecksumMismatch { .. }))
    ));
    assert!(matches!(
      default_store.decode_projected(&corrupt, &proj, aad),
      Err(Error::Tuple(anydb_tuple::Error::ChecksumMismatch { .. }))
    ));

    // Roundtrip scan_projected_row_li against MockKvCluster overlay + snapshot.
    let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    default_store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    let cnt_only = default_store
      .scan_projected_row_li(&mut txn, (None, None), 10, &[])
      .await?;
    assert_eq!(cnt_only.len(), 1);
    assert!(cnt_only[0].is_empty());
    let rows = default_store
      .scan_projected_row_li(&mut txn, (None, None), 10, &proj)
      .await?;
    assert_eq!(
      rows,
      vec![vec![OwnedDatum::Int8(1), OwnedDatum::Text("alpha".into())]]
    );
    txn.commit().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn failed_index_evaluation_leaves_no_partial_row_or_usage() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut meta = table_meta();
    meta.index_li.push(IndexMeta::new(
      IndexId::new(7),
      "ok",
      FIRST_USER_OID + 20,
      vec![ColId::new(2)],
    ));
    // The second index references a column the row does not carry, so its
    // evaluation fails after the first index already produced a mutation.
    meta.index_li.push(IndexMeta::new(
      IndexId::new(8),
      "bad",
      FIRST_USER_OID + 21,
      vec![ColId::new(99)],
    ));
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    assert!(matches!(
      store.insert(&mut txn, &Handle::Int(1), &row_a()),
      Err(Error::Index(anydb_index::Error::MissingColumn(col))) if col == ColId::new(99)
    ));
    assert!(txn.overlay().is_none_or(|overlay| overlay.is_empty()));
    assert!(txn.usage_pending().is_zero());
    txn.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn covering_index_delete_uses_the_key_only_projection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut meta = table_meta();
    let mut index = IndexMeta::new(
      IndexId::new(8),
      "covering",
      FIRST_USER_OID + 21,
      vec![ColId::new(1)],
    );
    // The `INCLUDE` column is absent from the deletion projection, so a delete
    // that rebuilt the full entry would fail with `MissingColumn`.
    index.include_col_li = vec![ColId::new(2)];
    meta.index_li.push(index);
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;

    let mut deleter = begin(&cluster, SqlTxnCfg::new()).await?;
    assert!(store.delete(&mut deleter, &Handle::Int(1)).await?);
    deleter.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let projection = [ColId::new(1), ColId::new(2)];
    assert!(
      store
        .get(&mut reader, &Handle::Int(1), &projection)
        .await?
        .is_none()
    );
    let index_meta = store.meta().index_li.first().ok_or("missing index")?;
    let entry_li = store
      .scan_index(&mut reader, index_meta, (None, None), 10, false)
      .await?;
    assert!(entry_li.is_empty(), "the covering entry was not removed");
    reader.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn backfill_honors_the_ddl_state_and_reuses_one_spec() -> TestResult {
  let mut meta = table_meta();
  meta.index_li.push(IndexMeta::new(
    IndexId::new(7),
    "idx",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  ));
  let store = TableStore::new(meta, ColId::new(1))?;
  let mut index = store.meta().index_li[0].clone();
  // The cached descriptor is still `Public`, which rejects backfill; the DDL
  // job's newer `WriteReorg` state must win.
  index.state = IndexState::WriteReorg;
  let prepared = store.prepare_backfill(&index)?;
  let row = Row::from_field_li(row_a());
  let write = Maintainer::new(&prepared)
    .backfill(&row, &Handle::Int(1))?
    .ok_or("backfill must emit an index write")?;
  assert!(!write.key.is_empty());
  assert!(write.value.is_some());
  assert_eq!(prepared.state, IndexState::WriteReorg);
  Ok(())
}

#[test]
#[cfg(feature = "expr-index")]
fn non_expression_index_payload_is_rejected() -> TestResult {
  let mut meta = table_meta();
  let mut expr = IndexMeta::new(
    IndexId::new(9),
    "idx_expr",
    FIRST_USER_OID + 30,
    vec![ColId::new(2)],
  );
  expr.expr_raw = Some(b"lower(name)".to_vec());
  meta.index_li.push(expr);
  let err = TableStore::new(meta, ColId::new(1))
    .err()
    .ok_or("a SQL-text expression payload must fail the store")?;
  assert_eq!(err.sqlstate(), anydb_base::SQLSTATE_DATA_EXCEPTION);

  let mut meta = table_meta();
  let mut pred = IndexMeta::new(
    IndexId::new(10),
    "idx_pred",
    FIRST_USER_OID + 31,
    vec![ColId::new(2)],
  );
  pred.pred_raw = Some(b"id > 0".to_vec());
  meta.index_li.push(pred);
  let err = TableStore::new(meta, ColId::new(1))
    .err()
    .ok_or("a SQL-text predicate payload must fail the store")?;
  assert_eq!(err.sqlstate(), anydb_base::SQLSTATE_DATA_EXCEPTION);
  Ok(())
}

#[cfg(not(feature = "expr-index"))]
#[test]
fn expression_index_payload_requires_expr_index_feature() -> TestResult {
  let mut meta = table_meta();
  let mut expr = IndexMeta::new(
    IndexId::new(9),
    "idx_expr",
    FIRST_USER_OID + 30,
    vec![ColId::new(2)],
  );
  expr.expr_raw = Some(vec![0x00]);
  meta.index_li.push(expr);
  let err = TableStore::new(meta, ColId::new(1))
    .err()
    .ok_or("an expression payload must fail without expr-index")?;
  assert_eq!(err.sqlstate(), anydb_base::SQLSTATE_FEATURE_NOT_SUPPORTED);

  let mut meta = table_meta();
  let mut pred = IndexMeta::new(
    IndexId::new(10),
    "idx_pred",
    FIRST_USER_OID + 31,
    vec![ColId::new(2)],
  );
  pred.pred_raw = Some(vec![0x00]);
  meta.index_li.push(pred);
  let err = TableStore::new(meta, ColId::new(1))
    .err()
    .ok_or("a predicate payload must fail without expr-index")?;
  assert_eq!(err.sqlstate(), anydb_base::SQLSTATE_FEATURE_NOT_SUPPORTED);
  Ok(())
}

#[test]
fn row_span_uses_the_prefix_range_upper_bound() -> TestResult {
  use anydb_base::PrefixRange;
  use anydb_store::row_prefix;

  let store = TableStore::new(table_meta(), ColId::new(1))?;
  let prefix = row_prefix(4096);
  let expected = PrefixRange::new(&prefix)
    .end()
    .expect("table prefix has a finite successor")
    .to_vec();
  assert_eq!(store.row_span(None, None).1, expected);
  let mut tail = prefix.clone();
  tail.extend_from_slice(&[0xff; 8]);
  assert_eq!(store.row_span(None, Some(&[0xff; 8])).1, tail);
  Ok(())
}

#[test]
fn index_id_overflow_is_reported_instead_of_truncated() -> TestResult {
  let mut meta = table_meta();
  let mut index = IndexMeta::new(
    IndexId::new(u64::MAX),
    "i",
    FIRST_USER_OID,
    vec![ColId::new(2)],
  );
  index.state = IndexState::Public;
  meta.index_li.push(index);
  // The index specification rejects the identifier before any row can be
  // written, so a silent `i64::MAX` substitution is impossible.
  assert!(matches!(
    TableStore::new(meta, ColId::new(1)),
    Err(Error::Index(_))
  ));
  Ok(())
}

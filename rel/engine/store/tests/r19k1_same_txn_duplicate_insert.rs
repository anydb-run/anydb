//! Same-transaction duplicate insert guards (`r19k1`).

use std::{collections::BTreeMap, error};

use anydb_base::{ColId, IndexId, OwnedDatum};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta, TableMeta};
use anydb_index::{Handle, Row};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::KvErr;
use anydb_spi_type::SqlType;
use anydb_store::{Error, LocalKeyState, SqlTxn, SqlTxnCfg, TableStore};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, table_meta};

fn unique_meta(nulls_not_distinct: bool, with_include: bool) -> TableMeta {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "code", SqlType::Text),
    ColumnMeta::new(ColId::new(3), "note", SqlType::Text),
  ];
  let mut index = IndexMeta::new(
    IndexId::new(7),
    "idx_code",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  );
  index.unique = true;
  index.nulls_not_distinct = nulls_not_distinct;
  if with_include {
    index.include_col_li = vec![ColId::new(3)];
  }
  meta.index_li.push(index);
  meta
}

fn row_val(id: i64, code: Option<&str>, note: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (
      ColId::new(2),
      code.map_or(OwnedDatum::Null, |text| OwnedDatum::Text(text.into())),
    ),
    (ColId::new(3), OwnedDatum::Text(note.into())),
  ]
}

fn assert_already_exist(err: Error, label: &str) -> TestResult {
  if !matches!(err, Error::Kv(KvErr::AlreadyExists)) || err.sqlstate() != "23505" {
    return Err(format!("{label}: expected AlreadyExists (23505), got {err:?}").into());
  }
  Ok(())
}

/// Scans every committed base row, recomputes every index entry from the rows,
/// and compares both directions against the physical index scans.
async fn verify_all_indexes(cluster: &MockKvCluster, store: &TableStore) -> TestResult {
  let mut reader = begin(cluster, SqlTxnCfg::new()).await?;
  let proj = store.full_projection();
  let row_li = store.scan(&mut reader, None, None, 100, &proj).await?;
  for index in &store.meta().index_li {
    let spec = store.prepare_backfill(index)?;
    let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for (row_key, field_li) in &row_li {
      let handle = store.decode_row_handle(row_key)?;
      let row = Row::from_field_li(field_li.clone());
      if let Some(entry) = spec.entry(&row, &handle)?
        && expected.insert(entry.key, entry.value).is_some()
      {
        return Err("recomputed duplicate index key from committed rows".into());
      }
    }
    let physical: BTreeMap<Vec<u8>, Vec<u8>> = store
      .scan_index(&mut reader, index, (None, None), 100, false)
      .await?
      .into_iter()
      .collect();
    if physical != expected {
      return Err(
        format!(
          "index mismatch on {}: physical={} expected={}",
          index.name,
          physical.len(),
          expected.len()
        )
        .into(),
      );
    }
  }
  reader.rollback().await?;
  Ok(())
}

#[test]
fn same_txn_duplicate_unique_and_pk_abort_without_side_effects() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(unique_meta(false, false), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;

    store.insert(&mut txn, &Handle::Int(1), &row_val(1, Some("a"), "first"))?;
    let overlay_before = txn.overlay().cloned().ok_or("missing overlay")?;
    let usage_before = txn.usage_pending();

    let dup_idx = store
      .insert(&mut txn, &Handle::Int(2), &row_val(2, Some("a"), "dup-idx"))
      .err()
      .ok_or("duplicate unique key in same txn must abort")?;
    assert_already_exist(dup_idx, "dup_idx")?;
    assert_eq!(txn.overlay(), Some(&overlay_before));
    assert_eq!(txn.usage_pending(), usage_before);

    let dup_pk = store
      .insert(&mut txn, &Handle::Int(1), &row_val(1, Some("b"), "dup-pk"))
      .err()
      .ok_or("duplicate primary key in same txn must abort")?;
    assert_already_exist(dup_pk, "dup_pk")?;
    assert_eq!(txn.overlay(), Some(&overlay_before));
    assert_eq!(txn.usage_pending(), usage_before);

    // Distinct row and unique key still succeeds cleanly.
    store.insert(&mut txn, &Handle::Int(2), &row_val(2, Some("b"), "second"))?;
    txn.commit().await?;

    verify_all_indexes(&cluster, &store).await?;
    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let row_li = store
      .scan(&mut reader, None, None, 10, &store.full_projection())
      .await?;
    assert_eq!(row_li.len(), 2);
    reader.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn savepoint_depths_delete_reinsert_and_rollback_keep_occupancy_exact() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(unique_meta(false, false), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;

    store.insert(&mut txn, &Handle::Int(1), &row_val(1, Some("a"), "d0"))?;
    txn.savepoint("s1")?;

    let err_idx = store
      .insert(&mut txn, &Handle::Int(2), &row_val(2, Some("a"), "d1-dup"))
      .err()
      .ok_or("inner savepoint must reject outer unique key")?;
    assert_already_exist(err_idx, "s1_dup_idx")?;

    let err_pk = store
      .insert(
        &mut txn,
        &Handle::Int(1),
        &row_val(1, Some("b"), "d1-dup-pk"),
      )
      .err()
      .ok_or("inner savepoint must reject outer pk")?;
    assert_already_exist(err_pk, "s1_dup_pk")?;

    // Deleting row 1 in depth 1 frees both row 1 and unique key "a".
    assert!(store.delete(&mut txn, &Handle::Int(1)).await?);
    assert_eq!(
      txn.local_key_state(&store.row_key(&Handle::Int(1))),
      LocalKeyState::Deleted
    );
    store.insert(
      &mut txn,
      &Handle::Int(2),
      &row_val(2, Some("a"), "d1-reused"),
    )?;

    let err_reused = store
      .insert(
        &mut txn,
        &Handle::Int(3),
        &row_val(3, Some("a"), "d1-third"),
      )
      .err()
      .ok_or("reused unique key must be occupied again")?;
    assert_already_exist(err_reused, "s1_reused_dup")?;

    // Rolling back s1 restores row 1 / "a" as occupied and clears row 2.
    txn.rollback_to_savepoint("s1").await?;
    assert_eq!(
      txn.local_key_state(&store.row_key(&Handle::Int(1))),
      LocalKeyState::Occupied
    );
    assert_eq!(
      txn.local_key_state(&store.row_key(&Handle::Int(2))),
      LocalKeyState::Unwritten
    );

    txn.savepoint("s2")?;
    store.insert(&mut txn, &Handle::Int(2), &row_val(2, Some("b"), "s2"))?;
    txn.rollback_to_savepoint("s2").await?;
    assert_eq!(
      txn.local_key_state(&store.row_key(&Handle::Int(2))),
      LocalKeyState::Unwritten
    );
    store.insert(&mut txn, &Handle::Int(2), &row_val(2, Some("b"), "final"))?;

    txn.commit().await?;
    verify_all_indexes(&cluster, &store).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn pipelined_flush_tracks_occupied_and_deleted_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(unique_meta(false, false), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new().optimistic()).await?;

    store.insert(&mut txn, &Handle::Int(1), &row_val(1, Some("a"), "v1"))?;
    txn.flush_chunk().await?;
    assert!(txn.is_flushed());

    let err_idx = store
      .insert(&mut txn, &Handle::Int(2), &row_val(2, Some("a"), "dup-idx"))
      .err()
      .ok_or("flushed unique key must stay occupied")?;
    assert_already_exist(err_idx, "flushed_dup_idx")?;

    let err_pk = store
      .insert(&mut txn, &Handle::Int(1), &row_val(1, Some("b"), "dup-pk"))
      .err()
      .ok_or("flushed pk must stay occupied")?;
    assert_already_exist(err_pk, "flushed_dup_pk")?;

    // Unflushed delete overrides flushed live key.
    assert!(store.delete(&mut txn, &Handle::Int(1)).await?);
    store.insert(&mut txn, &Handle::Int(2), &row_val(2, Some("a"), "reused"))?;
    txn.flush_chunk().await?;

    let err_after_reflush = store
      .insert(&mut txn, &Handle::Int(3), &row_val(3, Some("a"), "third"))
      .err()
      .ok_or("re-flushed unique key must stay occupied")?;
    assert_already_exist(err_after_reflush, "reflushed_dup_idx")?;

    // Flushed delete also allows re-inserting the original key.
    assert!(store.delete(&mut txn, &Handle::Int(2)).await?);
    txn.flush_chunk().await?;
    assert_eq!(
      txn.local_key_state(&store.row_key(&Handle::Int(2))),
      LocalKeyState::Deleted
    );
    store.insert(&mut txn, &Handle::Int(1), &row_val(1, Some("a"), "final"))?;
    let err_final_dup = store
      .insert(
        &mut txn,
        &Handle::Int(4),
        &row_val(4, Some("a"), "final-dup"),
      )
      .err()
      .ok_or("re-inserted key after flushed delete must be occupied")?;
    assert_already_exist(err_final_dup, "final_dup")?;

    txn.commit().await?;
    verify_all_indexes(&cluster, &store).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn nulls_distinct_allows_repeats_while_nulls_not_distinct_rejects() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster_distinct = MockKvCluster::new();
    let store_distinct = TableStore::new(unique_meta(false, false), ColId::new(1))?;
    let mut txn = begin(&cluster_distinct, SqlTxnCfg::new().optimistic()).await?;
    store_distinct.insert(&mut txn, &Handle::Int(1), &row_val(1, None, "n1"))?;
    store_distinct.insert(&mut txn, &Handle::Int(2), &row_val(2, None, "n2"))?;
    txn.flush_chunk().await?;
    store_distinct.insert(&mut txn, &Handle::Int(3), &row_val(3, None, "n3"))?;
    txn.commit().await?;
    verify_all_indexes(&cluster_distinct, &store_distinct).await?;

    let cluster_nnd = MockKvCluster::new();
    let store_nnd = TableStore::new(unique_meta(true, false), ColId::new(1))?;
    let mut txn_nnd = begin(&cluster_nnd, SqlTxnCfg::new().optimistic()).await?;
    store_nnd.insert(&mut txn_nnd, &Handle::Int(1), &row_val(1, None, "n1"))?;
    let err_null = store_nnd
      .insert(&mut txn_nnd, &Handle::Int(2), &row_val(2, None, "n2"))
      .err()
      .ok_or("NULLS NOT DISTINCT must reject duplicate NULL in same txn")?;
    assert_already_exist(err_null, "nnd_null")?;
    txn_nnd.flush_chunk().await?;
    let err_flushed = store_nnd
      .insert(&mut txn_nnd, &Handle::Int(2), &row_val(2, None, "n2"))
      .err()
      .ok_or("NULLS NOT DISTINCT must reject duplicate NULL after flush")?;
    assert_already_exist(err_flushed, "nnd_flushed_null")?;
    assert!(store_nnd.delete(&mut txn_nnd, &Handle::Int(1)).await?);
    store_nnd.insert(&mut txn_nnd, &Handle::Int(2), &row_val(2, None, "n2"))?;
    txn_nnd.commit().await?;
    verify_all_indexes(&cluster_nnd, &store_nnd).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn update_excludes_own_key_and_rejects_live_collision() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(unique_meta(false, true), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;

    store.insert(&mut txn, &Handle::Int(1), &row_val(1, Some("a"), "p1"))?;
    store.insert(&mut txn, &Handle::Int(2), &row_val(2, Some("b"), "p2"))?;

    // Updating row 1's INCLUDE column keeps its own unique key "a".
    assert!(
      store
        .update(&mut txn, &Handle::Int(1), &row_val(1, Some("a"), "p1-new"))
        .await?
    );

    let overlay_before = txn.overlay().cloned().ok_or("missing overlay")?;
    let usage_before = txn.usage_pending();
    // Updating row 2 to collide with row 1's live local key aborts cleanly.
    let err = store
      .update(&mut txn, &Handle::Int(2), &row_val(2, Some("a"), "p2-new"))
      .await
      .err()
      .ok_or("update must reject live unique key owned by another row")?;
    assert_already_exist(err, "update_dup_idx")?;
    assert_eq!(txn.overlay(), Some(&overlay_before));
    assert_eq!(txn.usage_pending(), usage_before);

    txn.commit().await?;
    verify_all_indexes(&cluster, &store).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn remote_preemption_and_plain_put_overwrite_keep_existing_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(unique_meta(false, false), ColId::new(1))?;

    let mut txn_a = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut txn_a, &Handle::Int(1), &row_val(1, Some("race"), "a"))?;

    let mut txn_b = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut txn_b, &Handle::Int(2), &row_val(2, Some("race"), "b"))?;
    txn_b.commit().await?;

    let err = txn_a
      .commit()
      .await
      .err()
      .ok_or("remote commit must still reject concurrent unique insert")?;
    if !matches!(
      err,
      Error::Kv(KvErr::AlreadyExists) | Error::Serialization(_)
    ) {
      return Err(format!("concurrent_unique: unexpected error {err:?}").into());
    }

    // Sequential remote duplicate still hits conditional `WriteCond::IfAbsent`.
    let mut txn_c = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut txn_c, &Handle::Int(3), &row_val(3, Some("race"), "c"))?;
    let err_remote = txn_c
      .commit()
      .await
      .err()
      .ok_or("remote commit must reject existing committed unique key")?;
    assert_already_exist(err_remote, "remote_unique")?;

    // Plain KV put overwrite remains allowed.
    let mut raw_txn: SqlTxn<_> = begin(&cluster, SqlTxnCfg::new()).await?;
    raw_txn.put(b"plain_k", b"v1")?;
    raw_txn.put(b"plain_k", b"v2")?;
    raw_txn.commit().await?;
    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(reader.get(b"plain_k").await?, Some(b"v2".to_vec()));
    reader.rollback().await?;

    verify_all_indexes(&cluster, &store).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

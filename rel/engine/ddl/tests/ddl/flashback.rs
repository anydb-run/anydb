//! Shared flashback tests.

use anydb_base::{ColId, IndexId, OwnedDatum, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, SafePointPlane};
use anydb_index::{Handle, IndexEntry, IndexSpec, ScalarValue};
use anydb_spi_type::SqlType;
use anydb_store::TableStore;
use hio::MockRuntime;

use super::common::{
  RecordingSafePoint, TestCluster, TestResult, abort_token, backend, begin, call, node_lock_owner,
  row_a, row_n, seed_node_lease, seed_parent, table_meta,
};

#[test]
fn shared_flashback_restores_the_stale_snapshot_without_freezing() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    seed_node_lease(&backend(&cluster)?, 1).await?;
    let meta = table_meta(1, 10, 4096);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;
    let target_ts = cluster.tso_one().await?;

    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "beta"))
      .await?;
    store.insert(&mut txn, &Handle::Int(2), &row_n(2, "new"))?;
    txn.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let outcome = executor
      .flashback_shared(
        &cluster,
        &meta,
        target_ts,
        node_lock_owner(1)?,
        call(&abort),
      )
      .await?;
    assert!(!outcome.isolated);
    assert_eq!(outcome.applied_n, 1);
    assert_eq!(outcome.deleted_n, 1);

    let mut txn = begin(&cluster).await?;
    let restored = store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("missing row")?;
    assert_eq!(restored[0].1, OwnedDatum::Text("alpha".into()));
    assert!(
      store
        .get(&mut txn, &Handle::Int(2), &[ColId::new(1)])
        .await?
        .is_none()
    );
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn shared_flashback_restores_secondary_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    seed_node_lease(&backend(&cluster)?, 1).await?;
    let mut meta = table_meta(1, 10, 5120);
    meta.index_li.push(IndexMeta::new(
      IndexId::new(7),
      "idx",
      FIRST_USER_OID + 20,
      vec![ColId::new(2)],
    ));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;
    let target_ts = cluster.tso_one().await?;

    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "beta"))
      .await?;
    txn.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    executor
      .flashback_shared(
        &cluster,
        &meta,
        target_ts,
        node_lock_owner(1)?,
        call(&abort),
      )
      .await?;

    let mut txn = begin(&cluster).await?;
    let index = &meta.index_li[0];
    let entry_li = store
      .scan_index(&mut txn, index, (None, None), 100, false)
      .await?;
    assert_eq!(entry_li.len(), 1);
    let spec = IndexSpec::from_meta(meta.org_id, meta.phys_table_id, index, None, None)?;
    let decoded = spec.decode(&IndexEntry {
      key: entry_li[0].0.clone(),
      value: entry_li[0].1.clone(),
    })?;
    assert_eq!(decoded.key_li, vec![ScalarValue::Raw(b"alpha".to_vec())]);
    txn.rollback().await?;

    let mut txn = begin(&cluster).await?;
    let row_li = store
      .scan(&mut txn, None, None, 100, &[ColId::new(2)])
      .await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0].1[0].1, OwnedDatum::Text("alpha".into()));
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn shared_flashback_uses_a_unique_barrier_and_removes_it() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    seed_node_lease(&backend(&cluster)?, 1).await?;
    let meta = table_meta(1, 11, 5376);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;
    let target_ts = cluster.tso_one().await?;
    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "beta"))
      .await?;
    txn.commit().await?;
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let safe_point = RecordingSafePoint::new(&cluster);
    executor
      .flashback_shared(
        &safe_point,
        &meta,
        target_ts,
        node_lock_owner(1)?,
        call(&abort),
      )
      .await?;
    executor
      .flashback_shared(
        &safe_point,
        &meta,
        target_ts,
        node_lock_owner(1)?,
        call(&abort),
      )
      .await?;
    let set_li = safe_point.set_li.borrow().clone();
    let del_li = safe_point.del_li.borrow().clone();
    assert_eq!(set_li.len(), 2);
    assert_eq!(del_li.as_slice(), set_li.as_slice());
    assert_ne!(set_li[0], set_li[1]);
    let keyspace_id = cluster.codec("anydb")?.id().get();
    for barrier_id in &set_li {
      assert!(barrier_id.starts_with(&format!("anydb_ks{keyspace_id}_sys_node_")));
    }
    let advanced = cluster.advance_txn_safe_point_sync(keyspace_id, target_ts.saturating_add(1))?;
    assert_eq!(advanced, target_ts.saturating_add(1));
    assert!(cluster.gc_bound(keyspace_id)?.txn_safe_point > target_ts);
    Ok(())
  }))
}

#[test]
fn shared_flashback_rejects_a_table_altered_after_the_target() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 12, 5632);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let target_ts = cluster.tso_one().await?;
    let mut column = ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4);
    column.missing_val = Some(OwnedDatum::Int4(7));
    let report = executor
      .add_column(&meta, column, false, ColId::new(1), call(&abort))
      .await?;
    seed_node_lease(&backend(&cluster)?, 1).await?;
    let err = executor
      .flashback_shared(
        &cluster,
        &report.meta,
        target_ts,
        node_lock_owner(1)?,
        call(&abort),
      )
      .await
      .err()
      .ok_or("a structure changed after the target must be rejected")?;
    assert_eq!(err.sqlstate(), "0A000");
    Ok(())
  }))
}

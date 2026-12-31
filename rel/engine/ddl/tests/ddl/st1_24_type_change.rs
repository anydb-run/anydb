//! A type change writes the scheduler key in the same transaction as the descriptor.

use anydb_base::{LeaseOwnerId, TableId, TimeoutBudget};
use anydb_catalog::{CatalogOp, TableMeta, obj_key};
use anydb_ddl::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlQueue, Error, table_lock_key,
};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond};
use anydb_spi_type::SqlType;
use anydb_store::{Error as StoreError, SqlTxn};
use hio::MockRuntime;

use super::common::{
  DB_ID, SCHEMA_ID, TestCluster, TestResult, TestStore, backend, begin, table_meta,
};

const ORG: u64 = 1;
const TABLE: u64 = 330;
type Executor = DdlExecutor<TestStore>;

fn descriptor() -> (TableMeta, TableMeta) {
  let mut current = table_meta(ORG, TABLE, 5200);
  current.column_li[1].pg_type = SqlType::Int4;
  let mut next = current.clone();
  next.column_li[1].pg_type = SqlType::Int8;
  (current, next)
}

fn queue(cluster: &TestCluster, owner: u8) -> TestResult<DdlQueue<TestStore>> {
  Ok(DdlQueue::new(
    backend(cluster)?,
    DEFAULT_DDL_SHARD_CNT,
    LeaseOwnerId::new([owner; 16]),
    DEFAULT_DDL_LEASE_MS,
  )?)
}

/// Seed a real descriptor, then stage its replacement beside the conditional delete.
async fn stage(cluster: &TestCluster, cond: WriteCond) -> TestResult<SqlTxn<TestStore>> {
  let (current, mut next) = descriptor();
  let obj = obj_key(ORG, DB_ID, SCHEMA_ID, TABLE);
  let mut seed = begin(cluster).await?;
  seed.put(&obj, &current.encode(1)?)?;
  seed.commit().await?;
  let mut txn = begin(cluster).await?;
  let stored = txn.get(&obj).await?.ok_or("missing descriptor")?;
  let key = table_lock_key(ORG, DB_ID, TABLE);
  let raw = txn.get(&key).await?;
  let fence = Executor::prepare_type_change(
    &TableMeta::decode(&stored)?,
    &next,
    raw.as_deref(),
    txn.start_ts(),
  )?;
  assert_eq!(fence.key, key);
  assert_eq!(fence.op, CatalogOp::Delete);
  assert_eq!(fence.cond, cond);
  txn.delete_with_cond(&fence.key, fence.cond)?;
  next.table_version += 1;
  txn.put_with_cond(&obj, &next.encode(1)?, WriteCond::IfPresent)?;
  Ok(txn)
}

async fn committed(cluster: &TestCluster) -> TestResult<TableMeta> {
  let obj = obj_key(ORG, DB_ID, SCHEMA_ID, TABLE);
  let raw = backend(cluster)?
    .get(&obj, None, None)
    .await?
    .ok_or("missing descriptor")?;
  Ok(TableMeta::decode(&raw)?)
}

#[test]
fn type_change_checks_identity_version_and_column_order() {
  let (current, next) = descriptor();
  let reject = |candidate: &TableMeta| {
    assert!(matches!(
      Executor::prepare_type_change(&current, candidate, None, 1),
      Err(Error::InvalidTable(_))
    ));
  };
  let mut moved = next.clone();
  moved.phys_table_id += 1;
  reject(&moved);
  let mut stale = next.clone();
  stale.table_version += 1;
  reject(&stale);
  let mut other = next.clone();
  other.table_id = TableId::new(TABLE + 1);
  reject(&other);
  let mut unordered = next.clone();
  unordered.column_li.swap(0, 1);
  reject(&unordered);
  let mut removed = next.clone();
  removed.column_li.truncate(1);
  reject(&removed);
  assert!(matches!(
    Executor::prepare_type_change(&current, &next, Some(&[0; 31]), 1),
    Err(Error::InvalidJob(_))
  ));
}

#[test]
fn type_change_rejects_live_lease_and_accepts_exact_expiry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let owner = queue(&cluster, 1)?;
    let budget = TimeoutBudget::empty();
    let lease = owner
      .try_table_lease(ORG, DB_ID, TABLE, budget)
      .await?
      .ok_or("lease missing")?;
    cluster.advance_physical_ms(DEFAULT_DDL_LEASE_MS - 1);
    let key = table_lock_key(ORG, DB_ID, TABLE);
    let mut txn = begin(&cluster).await?;
    let raw = txn.get(&key).await?.ok_or("scheduler row missing")?;
    let (current, mut next) = descriptor();
    cluster.advance_physical_ms(1);
    // Advancing wall time must not change the original transaction's decision.
    assert!(matches!(
      Executor::prepare_type_change(&current, &next, Some(&raw), txn.start_ts()),
      Err(Error::LeaseLost)
    ));
    txn.rollback().await?;
    let mut change = stage(&cluster, WriteCond::IfPresent).await?;
    change.commit().await?;
    next.table_version += 1;
    assert_eq!(committed(&cluster).await?, next);
    assert!(backend(&cluster)?.get(&key, None, None).await?.is_none());
    assert!(matches!(
      lease.validate(budget).await,
      Err(Error::LeaseLost)
    ));
    Ok(())
  }))
}

#[test]
fn type_change_empty_delete_conflicts_with_an_older_scheduler_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let mut change = stage(&cluster, WriteCond::IfAbsent).await?;
    let store = backend(&cluster)?;
    let key = table_lock_key(ORG, DB_ID, TABLE);
    let mut worker = store.begin(None).await?;
    assert!(worker.get(&key, None).await?.is_none());
    change.commit().await?;
    let (_, mut next) = descriptor();
    next.table_version += 1;
    assert_eq!(committed(&cluster).await?, next);
    // The key is still absent. Only a committed tombstone can reject the stale write.
    worker.put_cond(key.clone(), vec![0; 32], WriteCond::IfAbsent)?;
    let shard = store.shard_fence(&key)?;
    assert!(matches!(
      worker.commit(&[shard], None).await,
      Err(KvErr::Conflict)
    ));
    assert!(store.get(&key, None, None).await?.is_none());
    Ok(())
  }))
}

#[test]
fn type_change_cannot_remove_a_new_or_reclaimed_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let budget = TimeoutBudget::empty();
    for cond in [WriteCond::IfAbsent, WriteCond::IfPresent] {
      let cluster = TestCluster::new();
      if cond == WriteCond::IfPresent {
        let owner = queue(&cluster, 1)?;
        let _old = owner
          .try_table_lease(ORG, DB_ID, TABLE, budget)
          .await?
          .ok_or("lease missing")?;
        cluster.advance_physical_ms(DEFAULT_DDL_LEASE_MS);
      }
      let mut change = stage(&cluster, cond).await?;
      let rival = queue(&cluster, 2)?;
      let lease = rival
        .try_table_lease(ORG, DB_ID, TABLE, budget)
        .await?
        .ok_or("takeover failed")?;
      assert!(matches!(
        change.commit().await,
        Err(StoreError::Serialization(_))
      ));
      lease.validate(budget).await?;
      assert_eq!(committed(&cluster).await?, descriptor().0);
    }
    Ok(())
  }))
}

#[test]
fn type_change_detects_acquire_then_release() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let mut change = stage(&cluster, WriteCond::IfAbsent).await?;
    let rival = queue(&cluster, 2)?;
    let budget = TimeoutBudget::empty();
    let lease = rival
      .try_table_lease(ORG, DB_ID, TABLE, budget)
      .await?
      .ok_or("lease missing")?;
    rival.release_table(&lease, budget).await?;
    assert!(matches!(
      change.commit().await,
      Err(StoreError::Serialization(_))
    ));
    assert_eq!(committed(&cluster).await?, descriptor().0);
    Ok(())
  }))
}

#[test]
fn type_change_respects_scheduler_key_lock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    for mode in [LockMode::Shared, LockMode::Exclusive] {
      let cluster = TestCluster::new();
      let mut change = stage(&cluster, WriteCond::IfAbsent).await?;
      let key = table_lock_key(ORG, DB_ID, TABLE);
      let mut worker = backend(&cluster)?.begin(None).await?;
      worker
        .lock_keys(&[&key], mode, LockWaitPolicy::NoWait, None)
        .await?;
      assert!(matches!(
        change.commit().await,
        Err(StoreError::Serialization(_))
      ));
      worker.rollback().await?;
      assert_eq!(committed(&cluster).await?, descriptor().0);
    }
    Ok(())
  }))
}

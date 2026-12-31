//! Regression tests for zero-RPC weak table-lock checks (`ACCESS SHARE`,
//! `ROW SHARE`, `ROW EXCLUSIVE`) under a live node lease.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{LeaseOwnerId, TimeoutBudget, now_ms};
use anydb_catalog::{
  Catalog, TableLockAcquire, TableLockHolderId, TableLockScope, table_lock_guard_key,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::{MockRuntime, spawn_local, yield_now};
use hlc_clock::HlcTs;

use super::support::{TestCluster, TestStore, TestTxn};

type TestResult = Result<(), Box<dyn error::Error>>;

const ACCESS_SHARE: u8 = 0;
const ROW_SHARE: u8 = 1;
const ROW_EXCLUSIVE: u8 = 2;
const SHARE_UPDATE_EXCLUSIVE: u8 = 3;
const SHARE: u8 = 4;
const EXCLUSIVE: u8 = 6;
const ACCESS_EXCLUSIVE: u8 = 7;

fn holder(holder_id: u64, owner_byte: u8) -> TableLockHolderId {
  TableLockHolderId {
    holder_id,
    owner_id: LeaseOwnerId::new([owner_byte; 16]),
  }
}

fn scope(table_id: u64) -> TableLockScope {
  TableLockScope {
    org_id: 1,
    db_id: 2,
    table_id,
  }
}

#[test]
fn weak_modes_skip_rpc_when_warm_and_conflict_on_strong_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let cat = Catalog::new(cluster.store()?)?;
    let budget = TimeoutBudget::empty();
    let tbl = scope(77);
    let me = holder(1, 1);
    let other = holder(2, 2);

    cat.set_table_lock_snapshot_lease(now_ms().saturating_add(30_000), 0);

    // Cold table must not skip storage verification for any mode.
    for mode in [
      ACCESS_SHARE,
      ROW_SHARE,
      ROW_EXCLUSIVE,
      SHARE_UPDATE_EXCLUSIVE,
    ] {
      assert!(!cat.can_skip_durable_weak_table_lock(tbl, mode));
    }

    // Warm via empty CDC mask -> all three weak modes pass with zero RPCs.
    cat.apply_table_lock_cdc(tbl, Some(0));
    cluster.reset_counts();
    for mode in [ACCESS_SHARE, ROW_SHARE, ROW_EXCLUSIVE] {
      assert!(cat.can_skip_durable_weak_table_lock(tbl, mode));
      let outcome = cat.check_table_lock_conflict(tbl, me, mode, budget).await?;
      assert_eq!(outcome, TableLockAcquire::Acquired);
    }
    assert_eq!(cluster.begin_cnt(), 0);
    assert_eq!(cluster.get_cnt(), 0);
    assert_eq!(cluster.scan_call_cnt(), 0);
    assert_eq!(cluster.commit_cnt(), 0);

    // Strong modes never take the weak fast path even when scope is empty.
    for strong in [SHARE_UPDATE_EXCLUSIVE, SHARE, EXCLUSIVE, ACCESS_EXCLUSIVE] {
      assert!(!cat.can_skip_durable_weak_table_lock(tbl, strong));
    }

    // Compatible weak mask (`ROW EXCLUSIVE`) keeps all weak modes zero-RPC.
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << ROW_EXCLUSIVE));
    cluster.reset_counts();
    for mode in [ACCESS_SHARE, ROW_SHARE, ROW_EXCLUSIVE] {
      assert!(cat.can_skip_durable_weak_table_lock(tbl, mode));
      let outcome = cat.check_table_lock_conflict(tbl, me, mode, budget).await?;
      assert_eq!(outcome, TableLockAcquire::Acquired);
    }
    assert_eq!(cluster.begin_cnt(), 0);
    assert_eq!(cluster.get_cnt(), 0);
    assert_eq!(cluster.scan_call_cnt(), 0);

    // `SHARE` conflicts with `ROW EXCLUSIVE` while allowing `ACCESS SHARE` and `ROW SHARE`.
    let (acq, _) = cat
      .acquire_table_lock_grant(tbl, other, SHARE, budget)
      .await?;
    assert_eq!(acq, TableLockAcquire::Acquired);
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << SHARE));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ACCESS_SHARE));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ROW_SHARE));
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert!(cat.release_table_lock(tbl, other, SHARE, budget).await?);

    // `EXCLUSIVE` conflicts with `ROW SHARE` and `ROW EXCLUSIVE`, allows `ACCESS SHARE`.
    let (acq, _) = cat
      .acquire_table_lock_grant(tbl, other, EXCLUSIVE, budget)
      .await?;
    assert_eq!(acq, TableLockAcquire::Acquired);
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << EXCLUSIVE));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ACCESS_SHARE));
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_SHARE));
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_SHARE, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert!(
      cat
        .release_table_lock(tbl, other, EXCLUSIVE, budget)
        .await?
    );

    // `guard_mask: None` invalidates the scope and forces storage verification.
    cat.apply_table_lock_cdc(tbl, Some(0));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    cat.apply_table_lock_cdc(tbl, None);
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    cluster.reset_counts();
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(cluster.begin_cnt(), 1);
    assert_eq!(cluster.get_cnt(), 1);
    assert_eq!(cluster.scan_call_cnt(), 1);

    // Expired lease disables the fast path for every weak mode.
    let guard_key = table_lock_guard_key(tbl.org_id, tbl.db_id, tbl.table_id);
    assert!(cat.get_raw(&guard_key, budget).await?.is_none());
    cat.expire_table_lock_snapshot();
    for mode in [ACCESS_SHARE, ROW_SHARE, ROW_EXCLUSIVE] {
      assert!(!cat.can_skip_durable_weak_table_lock(tbl, mode));
    }
    cluster.reset_counts();
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(cluster.begin_cnt(), 1);
    assert_eq!(cluster.get_cnt(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn release_restores_empty_and_remaining_mask_without_cdc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let cat = Catalog::new(cluster.store()?)?;
    let budget = TimeoutBudget::empty();
    let tbl = scope(88);
    let me = holder(1, 1);
    let h_share = holder(2, 2);
    let h_row_ex = holder(3, 3);

    cat.set_table_lock_snapshot_lease(now_ms().saturating_add(30_000), 0);

    // Cold scope acquires and releases without any `apply_table_lock_cdc` calls.
    let (acq, _) = cat
      .acquire_table_lock_grant(tbl, h_row_ex, ROW_EXCLUSIVE, budget)
      .await?;
    assert_eq!(acq, TableLockAcquire::Acquired);
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));

    assert!(
      cat
        .release_table_lock(tbl, h_row_ex, ROW_EXCLUSIVE, budget)
        .await?
    );
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));

    cluster.reset_counts();
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(cluster.begin_cnt(), 0);
    assert_eq!(cluster.get_cnt(), 0);
    assert_eq!(cluster.scan_call_cnt(), 0);

    // Partial release restores exact remaining lock mask rather than marking empty.
    assert_eq!(
      cat
        .acquire_table_lock_grant(tbl, h_share, SHARE, budget)
        .await?
        .0,
      TableLockAcquire::Acquired
    );
    assert_eq!(
      cat
        .acquire_table_lock_grant(tbl, h_row_ex, ROW_SHARE, budget)
        .await?
        .0,
      TableLockAcquire::Acquired
    );
    assert!(
      cat
        .release_table_lock(tbl, h_row_ex, ROW_SHARE, budget)
        .await?
    );
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ACCESS_SHARE));
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));

    // Releasing the final holder transitions the cache back to empty.
    assert!(cat.release_table_lock(tbl, h_share, SHARE, budget).await?);
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[derive(Clone)]
struct CommitGateStore {
  inner: TestStore,
  hold_commit: Rc<Cell<bool>>,
  commit_entered: Rc<Cell<bool>>,
}

struct CommitGateTxn {
  inner: TestTxn,
  hold_commit: Rc<Cell<bool>>,
  commit_entered: Rc<Cell<bool>>,
}

impl KvTxn for CommitGateTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.hold_commit.get() {
      self.commit_entered.set(true);
      while self.hold_commit.get() {
        yield_now().await;
      }
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CommitGateStore {
  type Txn = CommitGateTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(CommitGateTxn {
      inner: self.inner.begin(deadline).await?,
      hold_commit: Rc::clone(&self.hold_commit),
      commit_entered: Rc::clone(&self.commit_entered),
    })
  }
}

#[test]
fn release_cache_stamp_isolates_unrelated_tables_and_rejects_concurrent_invalidation() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let hold_commit = Rc::new(Cell::new(false));
    let commit_entered = Rc::new(Cell::new(false));
    let cat = Rc::new(Catalog::new(CommitGateStore {
      inner: cluster.store()?,
      hold_commit: Rc::clone(&hold_commit),
      commit_entered: Rc::clone(&commit_entered),
    })?);
    let budget = TimeoutBudget::empty();
    let tbl_a = scope(101);
    let tbl_b = scope(102);
    let tbl_other_org = TableLockScope {
      org_id: 99,
      db_id: 2,
      table_id: 103,
    };
    let h1 = holder(1, 1);

    cat.set_table_lock_snapshot_lease(now_ms().saturating_add(30_000), 0);

    // 1. Concurrent cache mutation on `tbl_b` during `tbl_a` release commit must
    //    not block `tbl_a` from restoring its empty marker.
    assert_eq!(
      cat
        .acquire_table_lock_grant(tbl_a, h1, ROW_EXCLUSIVE, budget)
        .await?
        .0,
      TableLockAcquire::Acquired
    );
    hold_commit.set(true);
    commit_entered.set(false);
    let cat_rel = Rc::clone(&cat);
    let task = spawn_local(async move {
      cat_rel
        .release_table_lock(tbl_a, h1, ROW_EXCLUSIVE, budget)
        .await
    });
    while !commit_entered.get() {
      yield_now().await;
    }
    cat.apply_table_lock_cdc(tbl_b, Some(0));
    hold_commit.set(false);
    assert!(task.await??);
    assert!(cat.can_skip_durable_weak_table_lock(tbl_a, ROW_EXCLUSIVE));
    assert!(cat.can_skip_durable_weak_table_lock(tbl_b, ROW_EXCLUSIVE));

    // 2. Concurrent invalidation on `tbl_a` during `tbl_a` release commit must
    //    prevent stale post-commit restoration.
    assert_eq!(
      cat
        .acquire_table_lock_grant(tbl_a, h1, ROW_EXCLUSIVE, budget)
        .await?
        .0,
      TableLockAcquire::Acquired
    );
    hold_commit.set(true);
    commit_entered.set(false);
    let cat_rel = Rc::clone(&cat);
    let task = spawn_local(async move {
      cat_rel
        .release_table_lock(tbl_a, h1, ROW_EXCLUSIVE, budget)
        .await
    });
    while !commit_entered.get() {
      yield_now().await;
    }
    cat.apply_table_lock_cdc(tbl_a, None);
    hold_commit.set(false);
    assert!(task.await??);
    assert!(!cat.can_skip_durable_weak_table_lock(tbl_a, ROW_EXCLUSIVE));

    // 3. Concurrent org invalidation rejects restore for that org while leaving
    //    other orgs intact.
    cat.apply_table_lock_cdc(tbl_other_org, Some(0));
    assert_eq!(
      cat
        .acquire_table_lock_grant(tbl_a, h1, ROW_EXCLUSIVE, budget)
        .await?
        .0,
      TableLockAcquire::Acquired
    );
    hold_commit.set(true);
    commit_entered.set(false);
    let cat_rel = Rc::clone(&cat);
    let task = spawn_local(async move {
      cat_rel
        .release_table_lock(tbl_a, h1, ROW_EXCLUSIVE, budget)
        .await
    });
    while !commit_entered.get() {
      yield_now().await;
    }
    cat.invalidate_table_lock_org(tbl_a.org_id);
    hold_commit.set(false);
    assert!(task.await??);
    assert!(!cat.can_skip_durable_weak_table_lock(tbl_a, ROW_EXCLUSIVE));
    assert!(cat.can_skip_durable_weak_table_lock(tbl_other_org, ROW_EXCLUSIVE));

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rv6_03_table_lock_cache_eviction_and_expired_lease_isolation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let cat = Catalog::new(cluster.store()?)?;
    cat.set_table_lock_snapshot_lease(now_ms().saturating_add(30_000), 0);

    let healthy = TableLockScope {
      org_id: 7,
      db_id: 1,
      table_id: 11,
    };
    cat.apply_table_lock_cdc(healthy, Some(0));
    assert!(cat.can_skip_durable_weak_table_lock(healthy, ROW_EXCLUSIVE));

    // Churn past TABLE_LOCK_CACHE_MAX (4096) on another org; bounded LRU must
    // preserve a hot recently refreshed scope instead of clearing all 4096 entries.
    for id in 0_u64..4200 {
      if id % 1000 == 0 {
        cat.apply_table_lock_cdc(healthy, Some(0));
      }
      cat.apply_table_lock_cdc(
        TableLockScope {
          org_id: 888,
          db_id: 1,
          table_id: id + 100,
        },
        Some(0),
      );
    }
    assert!(
      cat.can_skip_durable_weak_table_lock(healthy, ROW_EXCLUSIVE),
      "healthy warm scope must not be wiped when noisy org churns past 4096 scopes"
    );

    // Expired TSO lease window must report non-live immediately.
    cat.set_table_lock_snapshot_lease(now_ms().saturating_sub(1), 0);
    assert!(!cat.can_skip_durable_weak_table_lock(healthy, ROW_EXCLUSIVE));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

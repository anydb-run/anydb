//! Durable `SYS_AUTOID` store against the deterministic KV mock.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, AutoIdSlot, AutoIdStore, BoundedAutoIdCache,
  FetchReq, KvAutoIdStore,
};
use anydb_base::{TimeoutBudget, TimeoutKind, now_ms};
use anydb_catalog::{AUTOID_KIND_COLUMN, autoid_key};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Default)]
struct FaultCtrl {
  commit_cnt: Cell<usize>,
  injected_commit_err: RefCell<Option<KvErr>>,
  always_conflict: Cell<bool>,
}

#[derive(Clone)]
struct FaultKvStore {
  inner: ScopedMemKvStore,
  ctrl: Rc<FaultCtrl>,
}

impl FaultKvStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      ctrl: Rc::new(FaultCtrl::default()),
    }
  }

  fn commit_cnt(&self) -> usize {
    self.ctrl.commit_cnt.get()
  }

  fn inject_commit_conflict(&self) {
    *self.ctrl.injected_commit_err.borrow_mut() = Some(KvErr::Conflict);
  }

  fn set_always_conflict(&self, enabled: bool) {
    self.ctrl.always_conflict.set(enabled);
  }
}

struct FaultKvTxn {
  inner: ScopedMemKvTxn,
  ctrl: Rc<FaultCtrl>,
}

impl KvTxn for FaultKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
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

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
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
    fence_li: &[anydb_spi_kv::ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.ctrl.commit_cnt.set(self.ctrl.commit_cnt.get() + 1);
    if self.ctrl.always_conflict.get() {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Conflict);
    }
    let injected = self.ctrl.injected_commit_err.borrow_mut().take();
    if let Some(err) = injected {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for FaultKvStore {
  type Txn = FaultKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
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
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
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
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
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
    Ok(FaultKvTxn {
      inner: self.inner.begin(deadline).await?,
      ctrl: Rc::clone(&self.ctrl),
    })
  }
}

/// Builds one column key with `table_id` zero so the sequence id survives.
fn auto_key(org_id: u64, db_id: u64, seq_id: u64) -> AutoIdKey {
  AutoIdKey::column(
    org_id,
    db_id,
    0,
    u32::try_from(seq_id).expect("sequence id must fit a column id"),
  )
}

#[test]
fn kv_store_reserves_rebases_and_purges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = KvAutoIdStore::new(cluster.scoped_by_name("anydb")?);
    let hot = auto_key(1, 1, 7);
    let budget = TimeoutBudget::empty();

    let (start, end, commit_ts) = store
      .fetch_add(FetchReq::new(hot, 8, 1, 1, i64::MAX), budget)
      .await?;
    assert_eq!((start, end), (1, 8));
    assert!(commit_ts > 0, "KV reservation must record commit_ts");

    let (start, end, commit_ts) = store
      .fetch_add(FetchReq::new(hot, 4, 1, 1, i64::MAX), budget)
      .await?;
    assert_eq!((start, end), (9, 12));
    assert!(commit_ts > 0, "KV reservation must record commit_ts");

    assert_eq!(store.rebase(hot, 100, i64::MAX, budget).await?, 100);
    let (start, end, commit_ts) = store
      .fetch_add(FetchReq::new(hot, 4, 1, 1, i64::MAX), budget)
      .await?;
    assert_eq!((start, end), (101, 104));
    assert!(commit_ts > 0, "KV reservation must record commit_ts");

    assert_eq!(store.rebase(hot, 50, i64::MAX, budget).await?, 104);
    assert!(matches!(
      store
        .fetch_add(FetchReq::new(hot, 4, 1, 1, 104), budget)
        .await,
      Err(AutoIdErr::Overflow { .. })
    ));
    assert!(matches!(
      store.rebase(hot, 105, 104, budget).await,
      Err(AutoIdErr::Overflow { .. })
    ));

    store.remove(hot, budget).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 2, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 2)
    );

    let first = auto_key(1, 2, 1);
    let second = auto_key(1, 2, 2);
    let other = auto_key(2, 2, 1);
    store
      .fetch_add(FetchReq::new(first, 4, 1, 1, i64::MAX), budget)
      .await?;
    store
      .fetch_add(FetchReq::new(second, 4, 1, 1, i64::MAX), budget)
      .await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(other, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );
    store.remove_org(1, budget).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(first, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(second, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(other, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (5, 8)
    );
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn reset_rewrites_and_remove_db_purges_one_database() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = KvAutoIdStore::new(cluster.scoped_by_name("anydb")?);
    let budget = TimeoutBudget::empty();
    let hot = auto_key(1, 7, 1);
    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 8, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 8)
    );
    assert_eq!(store.reset(hot, 0, i64::MAX, budget).await?, 0);
    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );

    let first = auto_key(1, 2, 1);
    let second = auto_key(1, 2, 2);
    let kept = auto_key(1, 3, 1);
    for key in [first, second, kept] {
      store
        .fetch_add(FetchReq::new(key, 4, 1, 1, i64::MAX), budget)
        .await?;
    }
    store.remove_db(1, 2, budget).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(first, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(second, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(kept, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (5, 8)
    );
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn jittered_cas_retry_recovers_from_injected_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let fault = FaultKvStore::new(cluster.scoped_by_name("anydb")?);
    let store = KvAutoIdStore::new(fault.clone());
    let key = auto_key(1, 1, 3);
    fault.inject_commit_conflict();
    let (start, end, commit_ts) = store
      .fetch_add(
        FetchReq::new(key, 4, 1, 1, i64::MAX),
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!((start, end), (1, 4));
    assert!(commit_ts > 0, "KV reservation must record commit_ts");
    assert_eq!(fault.commit_cnt(), 2);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn cas_retry_stops_after_the_bounded_round_count() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let fault = FaultKvStore::new(cluster.scoped_by_name("anydb")?);
    fault.set_always_conflict(true);
    let store = KvAutoIdStore::new(fault.clone());
    let key = auto_key(1, 1, 4);
    let result = store
      .fetch_add(
        FetchReq::new(key, 4, 1, 1, i64::MAX),
        TimeoutBudget::empty(),
      )
      .await;
    assert!(
      matches!(&result, Err(AutoIdErr::Conflict { attempt: 16 })),
      "unexpected {result:?}"
    );
    assert_eq!(fault.commit_cnt(), 16);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn expired_statement_budget_is_propagated_before_any_round_trip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let fault = FaultKvStore::new(cluster.scoped_by_name("anydb")?);
    let store = KvAutoIdStore::new(fault.clone());
    let key = auto_key(1, 1, 5);
    let budget = TimeoutBudget::new(Some(Instant::now()), None, None);
    assert!(matches!(
      store
        .fetch_add(FetchReq::new(key, 4, 1, 1, i64::MAX), budget)
        .await,
      Err(AutoIdErr::Timeout(TimeoutKind::Statement))
    ));
    assert_eq!(fault.commit_cnt(), 0);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn remove_table_drops_only_that_table_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = KvAutoIdStore::new(cluster.scoped_by_name("anydb")?);
    let budget = TimeoutBudget::empty();
    let col_a = AutoIdKey::column(1, 1, 7, 1);
    let col_b = AutoIdKey::column(1, 1, 7, 2);
    let sibling = AutoIdKey::column(1, 1, 8, 1);
    for key in [col_a, col_b, sibling] {
      store
        .fetch_add(FetchReq::new(key, 8, 1, 1, i64::MAX), budget)
        .await?;
    }
    store.remove_table(1, 1, 7, budget).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(col_a, 8, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 8)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(col_b, 8, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 8)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(sibling, 8, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (9, 16),
      "a sibling table keeps its watermark"
    );
    Ok(())
  }))
}

#[test]
fn delayed_older_commit_ts_watermark_does_not_evict_newer_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = KvAutoIdStore::new(cluster.scoped_by_name("anydb")?);
    let cache = BoundedAutoIdCache::new(store, AutoIdCfg::default())?;
    let key = auto_key(1, 9, 42);
    let now = now_ms();
    assert_eq!(
      cache
        .alloc_one_budget(key, AutoIdKind::Int8, now, TimeoutBudget::empty())
        .await?,
      1
    );
    let slot = cache.slot_of(key).expect("reserved window");
    assert!(slot.commit_ts > 0, "KV reservation must record commit_ts");
    assert!(!cache.invalidate_if_watermark_below_at(key, 0, slot.commit_ts - 1));
    assert!(!cache.invalidate_if_watermark_below_at(key, 0, slot.commit_ts));
    // A watermark at or above the window ceiling describes this very
    // reservation, so the resident window must survive even when the event
    // commits after the reservation.
    assert!(
      !cache.invalidate_if_watermark_below_at(key, slot.end, slot.commit_ts + 1),
      "a watermark at the window ceiling must keep the cached range"
    );
    assert!(
      !cache.invalidate_if_watermark_below_at(key, slot.end.saturating_add(1), slot.commit_ts + 1),
      "a watermark above the window ceiling must keep the cached range"
    );
    assert_eq!(
      cache
        .slot_of(key)
        .expect("a retained ceiling must not evict the resident window")
        .end,
      slot.end
    );
    assert_eq!(
      cache
        .alloc_one_budget(key, AutoIdKind::Int8, now, TimeoutBudget::empty())
        .await?,
      2,
      "a retained ceiling must not rebase the resident window"
    );
    assert!(cache.invalidate_if_watermark_below_at(key, 0, slot.commit_ts + 1));
    assert!(cache.slot_of(key).is_none());
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn remove_table_boundary_never_swallows_system_oid_or_adjacent_db() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let fault = FaultKvStore::new(cluster.scoped_by_name("anydb")?);
    let store = KvAutoIdStore::new(fault.clone());
    let cache = BoundedAutoIdCache::new(KvAutoIdStore::new(fault.clone()), AutoIdCfg::default())?;
    let budget = TimeoutBudget::empty();
    let table_id_li = [7_u64, (1_u64 << 31) - 1, (1_u64 << 32) + 7, u64::MAX];
    let col_li: Vec<AutoIdKey> = table_id_li
      .iter()
      .map(|&tid| AutoIdKey::column(1, 1, tid, u32::MAX))
      .collect();
    let sys_oid = AutoIdKey::system(AutoIdKind::Oid, 1, 1);
    let gin_doc = AutoIdKey::domain(AutoIdKind::GinDoc, 1, 1, 7, 1);
    let queue = AutoIdKey::domain(AutoIdKind::Queue, 1, 1, 7, 0);
    let named_seq = AutoIdKey::domain(AutoIdKind::NamedSeq, 1, 1, 7, 0);
    let next_db_col = AutoIdKey::column(1, 2, 1, 1);

    for &key in &col_li {
      assert_eq!(
        cache
          .alloc_one_budget(key, AutoIdKind::Int8, 0, TimeoutBudget::empty())
          .await?,
        1
      );
    }
    assert_eq!(
      cache
        .alloc_one_budget(sys_oid, AutoIdKind::Oid, 0, TimeoutBudget::empty())
        .await?,
      anydb_catalog::FIRST_USER_OID as i64
    );
    assert_eq!(
      cache
        .alloc_one_budget(gin_doc, AutoIdKind::GinDoc, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    assert_eq!(
      cache
        .alloc_one_budget(queue, AutoIdKind::Queue, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    assert_eq!(
      cache
        .alloc_one_budget(named_seq, AutoIdKind::NamedSeq, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    assert_eq!(
      cache
        .alloc_one_budget(next_db_col, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      1
    );

    for (pos, &tid) in table_id_li.iter().enumerate() {
      if tid == u64::MAX {
        fault.inject_commit_conflict();
      }
      cache.remove_table_budget(1, 1, tid, budget).await?;
      assert!(cache.slot_of(col_li[pos]).is_none());

      // Surviving tables and non-column domains must keep both durable watermarks and resident leases.
      for (other_pos, &other_key) in col_li.iter().enumerate() {
        if other_pos > pos {
          let surviving = cache.slot_of(other_key).unwrap_or_else(|| {
            panic!(
              "dropping table {tid} evicted surviving table {}",
              table_id_li[other_pos]
            )
          });
          assert_eq!(surviving.next, 2 + pos as i64);
          assert_eq!(
            cache
              .alloc_one_budget(other_key, AutoIdKind::Int8, 0, TimeoutBudget::empty())
              .await?,
            2 + pos as i64
          );
        }
      }
      assert_eq!(
        cache.slot_of(sys_oid).expect("sys_oid slot").next,
        anydb_catalog::FIRST_USER_OID as i64 + 1
      );
      assert_eq!(cache.slot_of(gin_doc).expect("gin_doc slot").next, 2);
      assert_eq!(cache.slot_of(queue).expect("queue slot").next, 2);
      assert_eq!(cache.slot_of(named_seq).expect("named_seq slot").next, 2);
      assert_eq!(
        cache.slot_of(next_db_col).expect("next_db_col slot").next,
        2
      );
    }

    // Re-allocating after clearing the cache proves the durable rows survived in KV.
    cache.clear();
    assert_eq!(
      store
        .fetch_add(
          FetchReq::new(
            sys_oid,
            4,
            1,
            anydb_catalog::FIRST_USER_OID as i64,
            i64::MAX
          ),
          budget,
        )
        .await
        .map(|(start, end, _)| (start, end))?,
      (
        anydb_catalog::FIRST_USER_OID as i64 + 8,
        anydb_catalog::FIRST_USER_OID as i64 + 11
      )
    );
    assert_eq!(
      cache
        .alloc_one_budget(gin_doc, AutoIdKind::GinDoc, 0, TimeoutBudget::empty())
        .await?,
      9
    );
    assert_eq!(
      cache
        .alloc_one_budget(queue, AutoIdKind::Queue, 0, TimeoutBudget::empty())
        .await?,
      9
    );
    assert_eq!(
      cache
        .alloc_one_budget(named_seq, AutoIdKind::NamedSeq, 0, TimeoutBudget::empty())
        .await?,
      9
    );
    assert_eq!(
      cache
        .alloc_one_budget(next_db_col, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      9
    );

    // All-0xFF org/db/table/col boundary also isolates from same-db system OID.
    let edge_col = AutoIdKey::column(u64::MAX, u64::MAX, u64::MAX, u32::MAX);
    let edge_oid = AutoIdKey::system(AutoIdKind::Oid, u64::MAX, u64::MAX);
    assert_eq!(
      cache
        .alloc_one_budget(edge_col, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    assert_eq!(
      cache
        .alloc_one_budget(edge_oid, AutoIdKind::Oid, 0, TimeoutBudget::empty())
        .await?,
      anydb_catalog::FIRST_USER_OID as i64
    );
    fault.inject_commit_conflict();
    cache
      .remove_table_budget(u64::MAX, u64::MAX, u64::MAX, budget)
      .await?;
    assert!(cache.slot_of(edge_col).is_none());
    assert_eq!(
      cache.slot_of(edge_oid).expect("edge_oid slot").next,
      anydb_catalog::FIRST_USER_OID as i64 + 1
    );
    cache.clear();
    assert_eq!(
      cache
        .alloc_one_budget(edge_col, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    assert_eq!(
      cache
        .alloc_one_budget(edge_oid, AutoIdKind::Oid, 0, TimeoutBudget::empty())
        .await?,
      anydb_catalog::FIRST_USER_OID as i64 + 8
    );
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn reset_writes_peer_marker_and_remove_deletes_it() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let backend = cluster.scoped_by_name("anydb")?;
    let store = KvAutoIdStore::new(backend.clone());
    let budget = TimeoutBudget::empty();
    let key = auto_key(1, 7, 3);
    let marker_key = autoid_key(
      1,
      7,
      AUTOID_KIND_COLUMN,
      0,
      3 | AutoIdSlot::RESET_MARKER_BIT,
    );
    assert!(backend.get(&marker_key, None, None).await?.is_none());
    assert_eq!(store.reset(key, 100, i64::MAX, budget).await?, 100);
    assert_eq!(
      backend.get(&marker_key, None, None).await?,
      Some(100_i64.to_be_bytes().to_vec())
    );
    store.remove(key, budget).await?;
    assert!(backend.get(&marker_key, None, None).await?.is_none());
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

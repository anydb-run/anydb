//! Regression tests for GV3_23: every early exit and error path of the five
//! advisory coordination methods must explicitly roll back its `KvTxn`.

use core::cell::Cell;
use std::{error, rc::Rc, slice::from_ref};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLock, AdvisoryLockId, Catalog, LeaseOwnerKind, advisory_lock_key,
  advisory_owner_raw,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: u64 = 1;
const DB_ID: u64 = 2;
const TTL_MS: u64 = 30_000;

/// Fault injected into the next transactional read.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum ReadFault {
  #[default]
  None,
  Get,
  Scan,
}

/// Transaction lifecycle counters shared by one mock store and its handles.
#[derive(Clone, Default)]
struct Counters {
  begin_cnt: Rc<Cell<u32>>,
  commit_cnt: Rc<Cell<u32>>,
  rollback_cnt: Rc<Cell<u32>>,
  dropped_cnt: Rc<Cell<u32>>,
  fault: Rc<Cell<ReadFault>>,
}

impl Counters {
  /// Asserts every begun transaction ended with commit or explicit rollback.
  fn assert_balanced(&self) {
    assert_eq!(
      self.dropped_cnt.get(),
      0,
      "KvTxn dropped without explicit commit or rollback"
    );
    assert_eq!(
      self.commit_cnt.get() + self.rollback_cnt.get(),
      self.begin_cnt.get(),
      "every begun KvTxn must finish via commit or explicit rollback"
    );
  }

  fn bump(cnt: &Rc<Cell<u32>>) {
    cnt.set(cnt.get().saturating_add(1));
  }
}

/// Asserts one early exit or error path rolled back exactly one transaction.
fn assert_rollback_after(before: u32, counters: &Counters) {
  assert_eq!(
    counters.rollback_cnt.get(),
    before.saturating_add(1),
    "early exit or error must roll back exactly once"
  );
  counters.assert_balanced();
}

/// Counting wrapper over one in-memory store.
#[derive(Clone)]
struct MockKvStore {
  inner: ScopedMemKvStore,
  counters: Counters,
}

impl MockKvStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      counters: Counters::default(),
    }
  }
}

/// Counting transaction handle with read fault injection.
struct MockKvTxn {
  inner: Option<ScopedMemKvTxn>,
  counters: Counters,
  finished: bool,
}

impl Drop for MockKvTxn {
  fn drop(&mut self) {
    if !self.finished {
      Counters::bump(&self.counters.dropped_cnt);
    }
  }
}

impl KvTxn for MockKvTxn {
  fn start_ts(&self) -> HlcTs {
    self
      .inner
      .as_ref()
      .map_or(HlcTs::new(0, 0), KvTxn::start_ts)
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if self.counters.fault.get() == ReadFault::Get {
      self.counters.fault.set(ReadFault::None);
      return Err(KvErr::Unavailable("injected get fault".into()));
    }
    match &self.inner {
      Some(txn) => txn.get(key, deadline).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    match &self.inner {
      Some(txn) => txn.batch_get(key_li, deadline).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    if self.counters.fault.get() == ReadFault::Scan {
      self.counters.fault.set(ReadFault::None);
      return Err(KvErr::Unavailable("injected scan fault".into()));
    }
    match &self.inner {
      Some(txn) => txn.scan(range, deadline).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    match &self.inner {
      Some(txn) => txn.scan_into(range, out, deadline).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    match &mut self.inner {
      Some(txn) => txn.put(key, val),
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    match &mut self.inner {
      Some(txn) => txn.put_cond(key, val, cond),
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    match &mut self.inner {
      Some(txn) => txn.delete(key),
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    match &mut self.inner {
      Some(txn) => txn.delete_cond(key, cond),
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    if let Some(txn) = &mut self.inner {
      txn.set_txn_source(txn_source);
    }
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    match &mut self.inner {
      Some(txn) => txn.lock_keys(key_li, mode, wait, deadline).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    match &mut self.inner {
      Some(txn) => txn.unlock_keys(key_li).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  async fn commit(
    mut self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.finished = true;
    Counters::bump(&self.counters.commit_cnt);
    let Some(txn) = self.inner.take() else {
      return Err(KvErr::Unavailable("txn already finished".into()));
    };
    txn.commit(fence_li, deadline).await
  }

  async fn rollback(mut self) -> KvResult<()> {
    self.finished = true;
    Counters::bump(&self.counters.rollback_cnt);
    let Some(txn) = self.inner.take() else {
      return Ok(());
    };
    txn.rollback().await
  }
}

impl KvStore for MockKvStore {
  type Txn = MockKvTxn;

  fn epoch(&self) -> Epoch {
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
    let inner = self.inner.begin(deadline).await?;
    Counters::bump(&self.counters.begin_cnt);
    Ok(MockKvTxn {
      inner: Some(inner),
      counters: self.counters.clone(),
      finished: false,
    })
  }
}

fn raw_owner(node: u64) -> Result<LeaseOwnerId, Box<dyn error::Error>> {
  let node_id = NodeId::new(node).ok_or("invalid node id")?;
  Ok(advisory_owner_raw(node_id, 0))
}

fn template(owner_id: LeaseOwnerId, id: AdvisoryLockId) -> AdvisoryLock {
  AdvisoryLock {
    owner_id,
    owner_kind: LeaseOwnerKind::Node,
    expire_ts_ms: 0,
    kind: id.kind,
    lock_id: id.value,
  }
}

#[test]
fn advisory_early_exits_explicitly_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = MockKvStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::new(store.clone())?;
    let budget = TimeoutBudget::empty();
    let owner_a = raw_owner(1)?;
    let owner_b = raw_owner(2)?;
    let held_id = AdvisoryLockId::new(AdvisoryKind::Big, 42);
    let empty_id = AdvisoryLockId::new(AdvisoryKind::Big, 77);

    assert!(
      catalog
        .acquire_advisory_holder(
          (ORG_ID, DB_ID),
          template(owner_a, held_id),
          false,
          TTL_MS,
          budget
        )
        .await?
        .is_some()
    );
    store.counters.assert_balanced();

    // Class 1: exclusive acquisition blocked by another live owner.
    let before = store.counters.rollback_cnt.get();
    assert!(
      catalog
        .acquire_advisory_holder(
          (ORG_ID, DB_ID),
          template(owner_b, held_id),
          false,
          TTL_MS,
          budget
        )
        .await?
        .is_none()
    );
    assert_rollback_after(before, &store.counters);

    // Class 2: renewal of an absent holder row.
    let before = store.counters.rollback_cnt.get();
    assert!(
      catalog
        .renew_advisory_holder(
          (ORG_ID, DB_ID),
          template(owner_b, empty_id),
          false,
          TTL_MS,
          budget
        )
        .await?
        .is_none()
    );
    assert_rollback_after(before, &store.counters);

    // Class 3: release of a holder row that does not exist.
    let before = store.counters.rollback_cnt.get();
    assert!(
      !catalog
        .release_advisory_holder((ORG_ID, DB_ID, empty_id), owner_a, false, budget)
        .await?
    );
    assert_rollback_after(before, &store.counters);

    // Class 4: owner-scoped delete finding no holder row.
    let before = store.counters.rollback_cnt.get();
    assert!(
      !catalog
        .delete_advisory_lock_if_owner(ORG_ID, DB_ID, empty_id, owner_a, budget)
        .await?
    );
    assert_rollback_after(before, &store.counters);

    // Class 5: whole-lock delete finding neither holder nor guard row.
    let before = store.counters.rollback_cnt.get();
    catalog
      .delete_advisory_lock(ORG_ID, DB_ID, empty_id, budget)
      .await?;
    assert_rollback_after(before, &store.counters);
    Ok(())
  }))
}

#[test]
fn advisory_error_paths_explicitly_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = MockKvStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::new(store.clone())?;
    let budget = TimeoutBudget::empty();
    let owner_a = raw_owner(3)?;
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 5);
    let fault_id = AdvisoryLockId::new(AdvisoryKind::Big, 6);
    let guard_key = advisory_lock_key(ORG_ID, DB_ID, id);

    // Class 6: corrupt guard row fails the acquire counter decode.
    catalog.put_raw(&guard_key, b"bad", budget).await?;
    let before = store.counters.rollback_cnt.get();
    assert!(
      catalog
        .acquire_advisory_holder(
          (ORG_ID, DB_ID),
          template(owner_a, id),
          false,
          TTL_MS,
          budget
        )
        .await
        .is_err()
    );
    assert_rollback_after(before, &store.counters);
    catalog.delete_raw_li(from_ref(&guard_key), budget).await?;
    store.counters.assert_balanced();

    // Establish one live holder row for the following error paths.
    assert!(
      catalog
        .acquire_advisory_holder(
          (ORG_ID, DB_ID),
          template(owner_a, id),
          false,
          TTL_MS,
          budget
        )
        .await?
        .is_some()
    );
    store.counters.assert_balanced();

    // Class 7: corrupt guard row fails the renewal counter decode.
    catalog.put_raw(&guard_key, b"bad", budget).await?;
    let before = store.counters.rollback_cnt.get();
    assert!(
      catalog
        .renew_advisory_holder(
          (ORG_ID, DB_ID),
          template(owner_a, id),
          false,
          TTL_MS,
          budget
        )
        .await
        .is_err()
    );
    assert_rollback_after(before, &store.counters);

    // Class 8: injected point read fault fails the renewal.
    store.counters.fault.set(ReadFault::Get);
    let before = store.counters.rollback_cnt.get();
    assert!(
      catalog
        .renew_advisory_holder(
          (ORG_ID, DB_ID),
          template(owner_a, id),
          false,
          TTL_MS,
          budget
        )
        .await
        .is_err()
    );
    assert_rollback_after(before, &store.counters);

    // Class 9: injected scan fault fails the holder release.
    store.counters.fault.set(ReadFault::Scan);
    let before = store.counters.rollback_cnt.get();
    assert!(
      catalog
        .release_advisory_holder((ORG_ID, DB_ID, id), owner_a, false, budget)
        .await
        .is_err()
    );
    assert_rollback_after(before, &store.counters);

    // Class 10: injected scan fault fails the acquire holder scan.
    store.counters.fault.set(ReadFault::Scan);
    let before = store.counters.rollback_cnt.get();
    assert!(
      catalog
        .acquire_advisory_holder(
          (ORG_ID, DB_ID),
          template(owner_a, fault_id),
          false,
          TTL_MS,
          budget
        )
        .await
        .is_err()
    );
    assert_rollback_after(before, &store.counters);

    // Class 11: injected scan fault fails the owner-scoped delete.
    store.counters.fault.set(ReadFault::Scan);
    let before = store.counters.rollback_cnt.get();
    assert!(
      catalog
        .delete_advisory_lock_if_owner(ORG_ID, DB_ID, id, owner_a, budget)
        .await
        .is_err()
    );
    assert_rollback_after(before, &store.counters);

    // Class 12: injected point read fault fails the whole-lock delete.
    store.counters.fault.set(ReadFault::Get);
    let before = store.counters.rollback_cnt.get();
    assert!(
      catalog
        .delete_advisory_lock(ORG_ID, DB_ID, id, budget)
        .await
        .is_err()
    );
    assert_rollback_after(before, &store.counters);
    Ok(())
  }))
}

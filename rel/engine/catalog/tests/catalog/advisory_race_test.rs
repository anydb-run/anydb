//! Same-core advisory-lock races across the durable CAS awaits.

use std::{cell::Cell, error, rc::Rc, time::Duration};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, AdvisoryLockManager, Catalog, Error, LockMode, LockReq,
  advisory_lock_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode as SpiLockMode,
  LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hio_exec::sleep;
use hio_sync::Notify;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

fn owner(byte: u8) -> LeaseOwnerId {
  LeaseOwnerId::new([byte; 16])
}

/// Mock store that suspends or fails selected probe reads.
struct GateClient {
  inner: ScopedMemKvStore,
  armed: Rc<Cell<bool>>,
  entered: Rc<Notify>,
  resume: Rc<Notify>,
  probe: Vec<u8>,
  fail_cnt: Rc<Cell<u32>>,
}

impl Clone for GateClient {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      armed: Rc::clone(&self.armed),
      entered: Rc::clone(&self.entered),
      resume: Rc::clone(&self.resume),
      probe: self.probe.clone(),
      fail_cnt: Rc::clone(&self.fail_cnt),
    }
  }
}

struct GateTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  client: GateClient,
}

impl GateClient {
  async fn maybe_gate(&self, keys: &[&[u8]]) -> KvResult<()> {
    let left = self.fail_cnt.get();
    if left > 0 {
      self.fail_cnt.set(left.saturating_sub(1));
      return Err(KvErr::Unavailable("injected read failure".into()));
    }
    let hit = self.armed.get() && keys.contains(&self.probe.as_slice());
    if hit {
      self.armed.set(false);
      self.entered.notify_one();
      self.resume.notified().await;
    }
    Ok(())
  }
}

impl KvTxn for GateTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.client.maybe_gate(&[key]).await?;
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.client.maybe_gate(key_li).await?;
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
    mode: SpiLockMode,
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
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for GateClient {
  type Txn = GateTxn;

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
    self.maybe_gate(&[key]).await?;
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.maybe_gate(&[key]).await?;
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.maybe_gate(key_li).await?;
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
    Ok(GateTxn {
      inner,
      client: self.clone(),
    })
  }
}

/// Builds one manager whose catalog reads pass through the probe gate.
fn manager(
  cluster: &MockKvCluster,
  armed: &Rc<Cell<bool>>,
  entered: &Rc<Notify>,
  resume: &Rc<Notify>,
  probe: Vec<u8>,
) -> Result<AdvisoryLockManager<GateClient>, Box<dyn error::Error>> {
  let client = GateClient {
    inner: cluster.scoped_by_name("anydb")?,
    armed: Rc::clone(armed),
    entered: Rc::clone(entered),
    resume: Rc::clone(resume),
    probe,
    fail_cnt: Rc::new(Cell::new(0)),
  };
  Ok(AdvisoryLockManager::new(
    Catalog::new(client)?,
    NodeId::new(4).ok_or("non-zero node")?,
    owner(4),
    60_000,
  ))
}

/// Builds one manager whose next `fail_cnt` reads fail.
fn fault_manager(
  cluster: &MockKvCluster,
  fail_cnt: &Rc<Cell<u32>>,
) -> Result<AdvisoryLockManager<GateClient>, Box<dyn error::Error>> {
  let client = GateClient {
    inner: cluster.scoped_by_name("anydb")?,
    armed: Rc::new(Cell::new(false)),
    entered: Rc::new(Notify::new()),
    resume: Rc::new(Notify::new()),
    probe: Vec::new(),
    fail_cnt: Rc::clone(fail_cnt),
  };
  Ok(AdvisoryLockManager::new(
    Catalog::new(client)?,
    NodeId::new(4).ok_or("non-zero node")?,
    owner(4),
    60_000,
  ))
}

#[test]
fn release_serializes_against_a_concurrent_exclusive_acquire() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let armed = Rc::new(Cell::new(false));
    let entered = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    let org_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 91);
    let manager = Rc::new(manager(
      &cluster,
      &armed,
      &entered,
      &resume,
      advisory_lock_key(org_id, db_id, id),
    )?);
    let budget = TimeoutBudget::empty();
    let shared_a = LockReq::shared(org_id, db_id, id, LockMode::Session, 1);
    let shared_b = LockReq::shared(org_id, db_id, id, LockMode::Session, 2);
    let exclusive = LockReq::new(org_id, db_id, id, LockMode::Session, 3);
    assert!(manager.try_acquire(shared_a, budget).await?);
    assert!(manager.try_acquire(shared_b, budget).await?);

    // Release one shared holder; its count is not empty, so the commit renews
    // the durable lease and suspends inside the CAS.
    armed.set(true);
    let release_mgr = Rc::clone(&manager);
    let release_task = hio::spawn_local(async move { release_mgr.release(shared_a, budget).await });
    entered.notified().await;

    let acquire_mgr = Rc::clone(&manager);
    let acquire_task =
      hio::spawn_local(async move { acquire_mgr.try_acquire(exclusive, budget).await });
    sleep(Duration::from_millis(1)).await;
    resume.notify_one();

    let released = release_task.await.expect("join")?;
    let acquired = acquire_task.await.expect("join")?;
    assert!(
      !armed.get(),
      "the release must suspend inside its durable CAS"
    );
    assert!(released);
    assert!(
      !acquired,
      "the exclusive acquisition must observe the remaining shared holder"
    );
    assert!(manager.session_holds(org_id, db_id, 2));
    assert!(!manager.session_holds(org_id, db_id, 3));
    assert_eq!(manager.held_cnt(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn release_keeps_a_concurrent_acquisition_lease() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let armed = Rc::new(Cell::new(false));
    let entered = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    let org_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Pair, 37);
    let manager = Rc::new(manager(
      &cluster,
      &armed,
      &entered,
      &resume,
      advisory_lock_key(org_id, db_id, id),
    )?);
    let budget = TimeoutBudget::empty();
    let first = LockReq::new(org_id, db_id, id, LockMode::Session, 1);
    let second = LockReq::new(org_id, db_id, id, LockMode::Session, 2);
    assert!(manager.try_acquire(first, budget).await?);

    // The last holder releases, so the commit deletes the durable lease and
    // suspends before erasing the local entry.
    armed.set(true);
    let release_mgr = Rc::clone(&manager);
    let release_task = hio::spawn_local(async move { release_mgr.release(first, budget).await });
    entered.notified().await;

    let acquire_mgr = Rc::clone(&manager);
    let acquire_task =
      hio::spawn_local(async move { acquire_mgr.try_acquire(second, budget).await });
    sleep(Duration::from_millis(1)).await;
    resume.notify_one();

    let released = release_task.await.expect("join")?;
    let acquired = acquire_task.await.expect("join")?;
    assert!(
      !armed.get(),
      "the release must suspend before deleting the row"
    );
    assert!(released);
    assert!(acquired);
    assert!(manager.session_holds(org_id, db_id, 2));
    assert_eq!(manager.held_cnt(), 1);
    let held = manager
      .catalog()
      .get_advisory_lock(org_id, db_id, id, budget)
      .await?
      .ok_or("the release must not delete the lease of a later acquisition")?;
    assert_eq!(
      (held.owner_id, held.kind, held.lock_id),
      (manager.owner_id(), id.kind, id.value)
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn flush_pending_does_not_delete_a_reacquired_durable_lease() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let armed = Rc::new(Cell::new(false));
    let entered = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    let org_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 105);
    let manager = Rc::new(manager(
      &cluster,
      &armed,
      &entered,
      &resume,
      advisory_lock_key(org_id, db_id, id),
    )?);
    let peer = AdvisoryLockManager::new(
      Catalog::new(cluster.scoped_by_name("anydb")?)?,
      NodeId::new(5).ok_or("non-zero peer node")?,
      owner(5),
      60_000,
    );
    let budget = TimeoutBudget::empty();
    let first = LockReq::new(org_id, db_id, id, LockMode::Session, 1);
    let second = LockReq::new(org_id, db_id, id, LockMode::Session, 2);
    assert!(manager.try_acquire(first, budget).await?);

    // Session 1 drops synchronously and stages its disconnect release.
    manager.stage_release_all(org_id, db_id, 1);
    assert_eq!(manager.held_cnt(), 0);

    // Pause flush_pending inside release_advisory_lock while a reconnecting
    // session tries to acquire the exact same lock on the same core.
    armed.set(true);
    let flush_mgr = Rc::clone(&manager);
    let flush_task = hio::spawn_local(async move { flush_mgr.flush_pending(budget).await });
    entered.notified().await;

    let acquire_mgr = Rc::clone(&manager);
    let acquire_task =
      hio::spawn_local(async move { acquire_mgr.try_acquire(second, budget).await });
    sleep(Duration::from_millis(1)).await;
    resume.notify_one();

    flush_task.await.expect("join")?;
    let acquired = acquire_task.await.expect("join")?;
    assert!(!armed.get(), "flush_pending must hit the gate");
    assert!(acquired);
    assert!(manager.session_holds(org_id, db_id, 2));
    let held = manager
      .catalog()
      .get_advisory_lock(org_id, db_id, id, budget)
      .await?
      .ok_or("flush_pending must not delete the newly acquired durable lease")?;
    assert_eq!(
      (held.owner_id, held.kind, held.lock_id),
      (manager.owner_id(), id.kind, id.value)
    );
    assert!(
      !peer
        .try_acquire(
          LockReq::new(org_id, db_id, id, LockMode::Session, 9),
          budget
        )
        .await?,
      "peer node must be rejected while session 2 holds the durable lease"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn staged_sibling_pending_stays_isolated_across_concurrent_flush() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let armed = Rc::new(Cell::new(false));
    let entered = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    let org_id = 1_u64;
    let db_id = 2_u64;
    let key_one = AdvisoryLockId::new(AdvisoryKind::Big, 201);
    let key_two = AdvisoryLockId::new(AdvisoryKind::Big, 202);
    let manager = Rc::new(manager(
      &cluster,
      &armed,
      &entered,
      &resume,
      advisory_lock_key(org_id, db_id, key_one),
    )?);
    let budget = TimeoutBudget::empty();
    let s1_k1 = LockReq::new(org_id, db_id, key_one, LockMode::Session, 1);
    let s2_k2 = LockReq::new(org_id, db_id, key_two, LockMode::Session, 2);
    let s3_k2 = LockReq::new(org_id, db_id, key_two, LockMode::Session, 3);
    assert!(manager.try_acquire(s1_k1, budget).await?);
    assert!(manager.try_acquire(s2_k2, budget).await?);

    // Stage key_one first and suspend inside its durable release; stage
    // key_two afterward so an upfront drain would have lost key_two or skipped
    // the per-key gate barrier.
    manager.stage_release_all(org_id, db_id, 1);
    armed.set(true);
    let flush_mgr = Rc::clone(&manager);
    let flush_task = hio::spawn_local(async move { flush_mgr.flush_pending(budget).await });
    entered.notified().await;

    manager.stage_release_all(org_id, db_id, 2);
    let acquire_mgr = Rc::clone(&manager);
    let acquire_task =
      hio::spawn_local(async move { acquire_mgr.try_acquire(s3_k2, budget).await });
    sleep(Duration::from_millis(1)).await;
    resume.notify_one();

    flush_task.await.expect("join")?;
    let acquired = acquire_task.await.expect("join")?;
    assert!(!armed.get());
    assert!(acquired);
    assert!(
      manager
        .catalog()
        .get_advisory_lock(org_id, db_id, key_one, budget)
        .await?
        .is_none(),
      "key_one disconnect release must complete"
    );
    let held = manager
      .catalog()
      .get_advisory_lock(org_id, db_id, key_two, budget)
      .await?
      .ok_or("key_two must hold its fresh durable lease")?;
    assert_eq!(
      (held.owner_id, held.kind, held.lock_id),
      (manager.owner_id(), key_two.kind, key_two.value)
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn failed_release_keeps_the_local_renewal_handle() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let fail_cnt = Rc::new(Cell::new(0_u32));
    let manager = fault_manager(&cluster, &fail_cnt)?;
    let budget = TimeoutBudget::empty();
    let org_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 71);
    let req = LockReq::new(org_id, db_id, id, LockMode::Session, 1);
    assert!(manager.try_acquire(req, budget).await?);

    fail_cnt.set(1);
    assert!(matches!(
      manager.release(req, budget).await,
      Err(Error::Kv(KvErr::Unavailable(_)))
    ));
    assert_eq!(
      manager.held_cnt(),
      1,
      "a failed remote release must keep the local lease so renewal continues"
    );
    assert!(manager.session_holds(org_id, db_id, 1));
    let held = manager
      .catalog()
      .get_advisory_lock(org_id, db_id, id, budget)
      .await?
      .ok_or("the durable lease survives a failed release")?;
    assert_eq!(
      (held.owner_id, held.kind, held.lock_id),
      (manager.owner_id(), id.kind, id.value)
    );

    assert!(manager.release(req, budget).await?);
    assert_eq!(manager.held_cnt(), 0);
    assert!(
      manager
        .catalog()
        .get_advisory_lock(org_id, db_id, id, budget)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn release_all_attempts_every_key_before_reporting_an_error() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let fail_cnt = Rc::new(Cell::new(0_u32));
    let manager = fault_manager(&cluster, &fail_cnt)?;
    let budget = TimeoutBudget::empty();
    let org_id = 1_u64;
    let db_id = 2_u64;
    let key_a = AdvisoryLockId::new(AdvisoryKind::Big, 81);
    let key_b = AdvisoryLockId::new(AdvisoryKind::Pair, 82);
    for id in [key_a, key_b] {
      assert!(
        manager
          .try_acquire(
            LockReq::new(org_id, db_id, id, LockMode::Session, 1),
            budget
          )
          .await?
      );
    }
    assert_eq!(manager.held_cnt(), 2);

    // The first remote release fails; the second must still be attempted.
    fail_cnt.set(1);
    assert!(matches!(
      manager.release_all(org_id, db_id, 1, budget).await,
      Err(Error::Kv(KvErr::Unavailable(_)))
    ));
    assert_eq!(
      manager.held_cnt(),
      1,
      "the failed key keeps its handle while the other key is released"
    );
    let mut kept = Vec::new();
    for id in [key_a, key_b] {
      if let Some(held) = manager
        .catalog()
        .get_advisory_lock(org_id, db_id, id, budget)
        .await?
      {
        assert_eq!(
          (held.owner_id, held.kind, held.lock_id),
          (manager.owner_id(), id.kind, id.value)
        );
        kept.push(id);
      }
    }
    assert_eq!(
      kept.len(),
      1,
      "exactly the failed key keeps its durable lease"
    );

    manager.release_all(org_id, db_id, 1, budget).await?;
    assert_eq!(manager.held_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{collections::VecDeque, error, rc::Rc, time::Instant};

use anydb_kv_rpc::KvRpcErr;
use anydb_mock_kv::spi::MemKvStore;
use anydb_net::Shutdown;
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use anydb_srv::{
  error::Error,
  server::{
    admin_uds::ensure_startup_bootstrap_wait_with,
    node_kv::{AcquireErr, AcquireLeaseOpts, acquire_lease_bounded},
  },
};
use anydb_tenant::TenantPlane;
use hio::{Runtime, time::sleep};
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone)]
struct FaultBootstrapKv {
  inner: MemKvStore,
  injected: Rc<RefCell<VecDeque<KvErr>>>,
  get_calls: Rc<Cell<u32>>,
}

impl FaultBootstrapKv {
  fn new(err_li: Vec<KvErr>) -> Self {
    Self {
      inner: MemKvStore::new(),
      injected: Rc::new(RefCell::new(VecDeque::from(err_li))),
      get_calls: Rc::new(Cell::new(0)),
    }
  }

  fn pop_err(&self) -> Option<KvErr> {
    self.get_calls.set(self.get_calls.get().saturating_add(1));
    self.injected.borrow_mut().pop_front()
  }
}

struct FaultBootstrapTxn {
  inner: <MemKvStore as KvStore>::Txn,
  injected: Rc<RefCell<VecDeque<KvErr>>>,
  get_calls: Rc<Cell<u32>>,
}

impl FaultBootstrapTxn {
  fn pop_err(&self) -> Option<KvErr> {
    self.get_calls.set(self.get_calls.get().saturating_add(1));
    self.injected.borrow_mut().pop_front()
  }
}

impl KvTxn for FaultBootstrapTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if let Some(err) = self.pop_err() {
      return Err(err);
    }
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
    if let Some(err) = self.pop_err() {
      return Err(err);
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if let Some(err) = self.pop_err() {
      return Err(err);
    }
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
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for FaultBootstrapKv {
  type Txn = FaultBootstrapTxn;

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
    if let Some(err) = self.pop_err() {
      return Err(err);
    }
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
    if let Some(err) = self.pop_err() {
      return Err(err);
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if let Some(err) = self.pop_err() {
      return Err(err);
    }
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
    Ok(FaultBootstrapTxn {
      inner: self.inner.begin(deadline).await?,
      injected: Rc::clone(&self.injected),
      get_calls: Rc::clone(&self.get_calls),
    })
  }
}

impl CdcSource for FaultBootstrapKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

#[test]
fn rv19_05_bootstrap_wait_retries_transient_errors_and_fails_fast_on_non_retryable() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv_transient = FaultBootstrapKv::new(vec![
      KvErr::Unavailable("mesh routing not ready".into()),
      KvErr::NotOwner {
        expected: NodeId::new(2),
        actual: NodeId::new(1),
      },
    ]);
    let calls = Rc::clone(&kv_transient.get_calls);
    let plane_transient = TenantPlane::new(kv_transient)?;
    let stop = Shutdown::new();
    let ready =
      ensure_startup_bootstrap_wait_with(&plane_transient, true, Duration::from_secs(2), &stop)
        .await?;
    assert!(!ready);
    assert_eq!(
      calls.get(),
      3,
      "expected 2 transient retries then convergence"
    );

    let kv_fatal = FaultBootstrapKv::new(vec![
      KvErr::Internal("corrupt bootstrap record".into()),
      KvErr::Unavailable("must not be reached".into()),
    ]);
    let fatal_calls = Rc::clone(&kv_fatal.get_calls);
    let plane_fatal = TenantPlane::new(kv_fatal)?;
    let started = Instant::now();
    let err = ensure_startup_bootstrap_wait_with(&plane_fatal, true, Duration::from_secs(5), &stop)
      .await
      .expect_err("non-retryable Internal error must abort immediately");
    assert_eq!(fatal_calls.get(), 1, "non-retryable error must not retry");
    assert!(
      started.elapsed() < Duration::from_millis(500),
      "non-retryable error wasted retry budget: {:?}",
      started.elapsed()
    );
    assert!(
      err.to_string().contains("corrupt bootstrap record"),
      "{err}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn rv19_05_acquire_err_structured_classification_without_string_parsing() {
  let shard = ShardId::new(9);
  for transient in [
    DriverErr::NotLeader {
      hint: Some(NodeId::new(2)),
    },
    DriverErr::NoQuorum,
    DriverErr::LeaseExpired,
    DriverErr::Partitioned(NodeId::new(2)),
    DriverErr::NotRoutable(NodeId::new(2)),
    DriverErr::Io("wal quorum read failed".into()),
  ] {
    let err = AcquireErr::from_driver(shard.0, &transient);
    assert!(err.is_retryable(), "expected retryable for {transient:?}");
    assert!(err.is_retryable_when_owner(false));
    assert!(matches!(
      err.into_kv_rpc_err(shard),
      KvRpcErr::Unavailable(_)
    ));
  }

  let fenced = AcquireErr::from_driver(shard.0, &DriverErr::Fenced);
  assert!(!fenced.is_retryable(), "fenced must not spin retries");
  assert!(
    !fenced.is_retryable_when_owner(true),
    "fenced must not retry even when topology still points locally"
  );
  assert_eq!(fenced.into_kv_rpc_err(shard), KvRpcErr::NotHeld(shard));

  let stale = AcquireErr::from_driver(
    shard.0,
    &DriverErr::StaleEpoch {
      expected: Epoch::new(4),
      actual: Epoch::new(3),
    },
  );
  assert!(
    !stale.is_retryable(),
    "stale epoch must require same-owner check"
  );
  assert!(!stale.is_retryable_when_owner(false));
  assert!(stale.is_retryable_when_owner(true));
  assert_eq!(stale.into_kv_rpc_err(shard), KvRpcErr::NotHeld(shard));

  let lease_active = AcquireErr::from_driver(shard.0, &DriverErr::LeaseActive);
  assert!(matches!(lease_active, AcquireErr::LeaseActive { .. }));
  assert!(!lease_active.is_retryable());
  assert!(!lease_active.is_retryable_when_owner(false));
  assert_eq!(
    lease_active.into_kv_rpc_err(shard),
    KvRpcErr::NotHeld(shard)
  );

  let adv_invalid = DriverErr::InvalidInput("not held no quorum stale epoch".into());
  let err_invalid = AcquireErr::from_driver(shard.0, &adv_invalid);
  assert!(!err_invalid.is_retryable());
  assert!(matches!(
    err_invalid.into_kv_rpc_err(shard),
    KvRpcErr::Internal(_)
  ));

  let adv_srv =
    AcquireErr::from_srv_err(shard.0, Error::Invalid(String::from("not held bad config")));
  assert!(!adv_srv.is_retryable());
  assert!(matches!(
    adv_srv.into_kv_rpc_err(shard),
    KvRpcErr::Internal(_)
  ));
}

struct FaultAcquireSpi {
  outcomes: VecDeque<(Duration, DriverResult<LeaseGrant>)>,
  calls: Rc<Cell<u32>>,
}

impl FaultAcquireSpi {
  fn new(outcomes: Vec<(Duration, DriverResult<LeaseGrant>)>) -> Self {
    Self {
      outcomes: VecDeque::from(outcomes),
      calls: Rc::new(Cell::new(0)),
    }
  }
}

impl LeaseSpi for FaultAcquireSpi {
  async fn acquire(&mut self, _shard: ShardId) -> DriverResult<LeaseGrant> {
    self.calls.set(self.calls.get().saturating_add(1));
    let (delay, res) = self
      .outcomes
      .pop_front()
      .unwrap_or((Duration::ZERO, Err(DriverErr::NoQuorum)));
    if !delay.is_zero() {
      sleep(delay).await;
    }
    res
  }

  async fn renew(&mut self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    Ok(grant)
  }

  async fn revoke(&mut self, _grant: LeaseGrant) -> DriverResult<()> {
    Ok(())
  }

  async fn verify(&self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    Ok(grant)
  }
}

#[test]
fn rv29_01_acquire_bounded_distinguishes_fenced_stale_epoch_owner_and_deadline() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let shard = ShardId::new(11);
    let self_node = NodeId::new(1);
    let other_node = NodeId::new(2);
    let stop = Shutdown::new();

    let mut fenced_spi = FaultAcquireSpi::new(vec![
      (Duration::ZERO, Err(DriverErr::Fenced)),
      (
        Duration::ZERO,
        Ok(LeaseGrant {
          shard,
          owner: self_node,
          epoch: Epoch::new(2),
          expire_ms: DeadlineMs(10_000),
        }),
      ),
    ]);
    let fenced_calls = Rc::clone(&fenced_spi.calls);
    let err = acquire_lease_bounded(
      &mut fenced_spi,
      AcquireLeaseOpts {
        shard,
        self_node,
        budget: Duration::from_secs(1),
        retry_quorum: true,
      },
      &stop,
      |_| async move { Ok(Some((self_node, 2))) },
    )
    .await
    .expect_err("DriverErr::Fenced must abort without retry");
    assert_eq!(fenced_calls.get(), 1);
    assert!(matches!(err, AcquireErr::Fenced { .. }));

    let grant_ok = LeaseGrant {
      shard,
      owner: self_node,
      epoch: Epoch::new(3),
      expire_ms: DeadlineMs(20_000),
    };
    let mut same_owner_spi = FaultAcquireSpi::new(vec![
      (
        Duration::ZERO,
        Err(DriverErr::StaleEpoch {
          expected: Epoch::new(3),
          actual: Epoch::new(2),
        }),
      ),
      (Duration::ZERO, Ok(grant_ok)),
    ]);
    let same_owner_calls = Rc::clone(&same_owner_spi.calls);
    let res = acquire_lease_bounded(
      &mut same_owner_spi,
      AcquireLeaseOpts {
        shard,
        self_node,
        budget: Duration::from_secs(1),
        retry_quorum: true,
      },
      &stop,
      |_| async move { Ok(Some((self_node, 3))) },
    )
    .await?;
    assert_eq!(same_owner_calls.get(), 2);
    assert_eq!(res.epoch, Epoch::new(3));

    let mut migrated_spi = FaultAcquireSpi::new(vec![
      (
        Duration::ZERO,
        Err(DriverErr::StaleEpoch {
          expected: Epoch::new(4),
          actual: Epoch::new(3),
        }),
      ),
      (Duration::ZERO, Ok(grant_ok)),
    ]);
    let migrated_calls = Rc::clone(&migrated_spi.calls);
    let err_migrated = acquire_lease_bounded(
      &mut migrated_spi,
      AcquireLeaseOpts {
        shard,
        self_node,
        budget: Duration::from_secs(1),
        retry_quorum: true,
      },
      &stop,
      |_| async move { Ok(Some((other_node, 4))) },
    )
    .await
    .expect_err("StaleEpoch with migrated topo owner must stop immediately");
    assert_eq!(migrated_calls.get(), 1);
    assert!(matches!(err_migrated, AcquireErr::StaleEpoch { .. }));

    let mut slow_spi =
      FaultAcquireSpi::new(vec![(Duration::from_millis(600), Err(DriverErr::NoQuorum))]);
    let started = Instant::now();
    let err_slow = acquire_lease_bounded(
      &mut slow_spi,
      AcquireLeaseOpts {
        shard,
        self_node,
        budget: Duration::from_millis(120),
        retry_quorum: true,
      },
      &stop,
      |_| async move { Ok(Some((self_node, 4))) },
    )
    .await
    .expect_err("slow NoQuorum must abort on deadline");
    assert!(
      started.elapsed() < Duration::from_millis(350),
      "deadline did not cut off slow NoQuorum attempt: {:?}",
      started.elapsed()
    );
    assert!(matches!(err_slow, AcquireErr::Unavailable { .. }));

    let mut lease_active_same_spi = FaultAcquireSpi::new(vec![
      (Duration::ZERO, Err(DriverErr::LeaseActive)),
      (Duration::ZERO, Ok(grant_ok)),
    ]);
    let lease_active_same_calls = Rc::clone(&lease_active_same_spi.calls);
    let active_res = acquire_lease_bounded(
      &mut lease_active_same_spi,
      AcquireLeaseOpts {
        shard,
        self_node,
        budget: Duration::from_secs(1),
        retry_quorum: true,
      },
      &stop,
      |_| async move { Ok(Some((self_node, 5))) },
    )
    .await?;
    assert_eq!(lease_active_same_calls.get(), 2);
    assert_eq!(active_res.epoch, Epoch::new(3));

    let mut lease_active_peer_spi = FaultAcquireSpi::new(vec![
      (Duration::ZERO, Err(DriverErr::LeaseActive)),
      (Duration::ZERO, Ok(grant_ok)),
    ]);
    let lease_active_peer_calls = Rc::clone(&lease_active_peer_spi.calls);
    let Err(err_lease_active) = acquire_lease_bounded(
      &mut lease_active_peer_spi,
      AcquireLeaseOpts {
        shard,
        self_node,
        budget: Duration::from_secs(1),
        retry_quorum: true,
      },
      &stop,
      |_| async move { Ok(Some((other_node, 5))) },
    )
    .await
    else {
      return Err("LeaseActive held by peer must stop immediately".into());
    };
    assert_eq!(lease_active_peer_calls.get(), 1);
    assert!(matches!(err_lease_active, AcquireErr::LeaseActive { .. }));

    Ok::<(), Box<dyn error::Error>>(())
  }))
}

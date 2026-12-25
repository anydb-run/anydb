//! Structured cold-start bootstrap retry and shard acquire error tests (`RV19_05`).

#![cfg(feature = "role-kv")]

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
    node_kv::{AcquireErr, AcquireLeaseOpts, acquire_lease_bounded, plan_cache_budget},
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
  rt.block_on(async {
    // 1. Transient errors converge within the deadline using exponential backoff.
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

    // 2. Non-retryable storage corruption fails immediately without burning retry budget.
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
  })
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

  // Adversarial message text ("not held" / "no quorum") inside non-retryable DriverErr::InvalidInput
  // or Internal must never be misclassified via substring matching.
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
  rt.block_on(async {
    let shard = ShardId::new(11);
    let self_node = NodeId::new(1);
    let other_node = NodeId::new(2);
    let stop = Shutdown::new();

    // 1. DriverErr::Fenced aborts immediately without retrying even when local node still owns topo.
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

    // 2. DriverErr::StaleEpoch converges when topo still assigns ownership to self_node.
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

    // 3. DriverErr::StaleEpoch aborts immediately once topo migrates shard to another owner.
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

    // 4. Slow NoQuorum call is bounded tightly by Deadline without stacking sleeps past budget.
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

    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[cfg(feature = "role-obj")]
#[test]
fn rv39_03_dual_core_remote_not_held_clears_only_local_cache_and_keeps_mesh_owner() {
  use std::{
    env, fs, process,
    time::{SystemTime, UNIX_EPOCH},
  };

  use anydb_cache_hybrid::{HybridCache, open_region_cache};
  use anydb_kv_rpc::{KvLocalStore, KvRpcErr};
  use anydb_kv_shard::{HotCfg, ShardMgr};
  use anydb_srv::server::{
    node_kv::{CoreKvCmd, KvNodeMesh},
    obj_adapter::{LocalDiskObj, NodeObjStore},
  };
  use hio::spawn_local;
  use hio_cache::{AlwaysAdmit, HybridCfg, RegionCfg};

  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-rv39-03-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");

  let rt = Runtime::new().expect("rt");
  rt.block_on(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(2, 4);
    let topo_h = mesh.topo().spawn_actor(&stop).expect("topo actor");
    let mesh_h = mesh.spawn_mesh_actor(&stop).expect("mesh actor");

    let disk = anydb_obj_disk::DiskObjStore::open(anydb_obj_disk::DiskCfg::new(dir.join("obj")))
      .await
      .expect("open disk obj");
    let obj_store = NodeObjStore::Local(LocalDiskObj::new(disk));
    let mut region_cfg = RegionCfg::new(dir.join("cache"), 4, 4 * 1024 * 1024);
    region_cfg.direct = false;
    region_cfg.fixed_buf_slots = 16;
    let region = open_region_cache(hio::current_driver(), region_cfg)
      .await
      .expect("open cache");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(4 * 1024 * 1024),
      region,
      obj_store.clone(),
      AlwaysAdmit,
    );
    let mgr = Rc::new(
      ShardMgr::new(NodeId::new(1), 5_000, obj_store, cache, HotCfg::default()).expect("mgr"),
    );

    let dispatch0 = mesh.dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr));
    let rx1 = mesh.core_kv_rx(1).expect("core 1 rx");
    mesh.register_shard_owner(1, 1).await;
    dispatch0.remote_core_cache.borrow_mut().insert(1, 1);

    let srv1 = spawn_local(async move {
      if let Ok(CoreKvCmd::Put { shard, reply, .. }) = rx1.recv().await {
        let _ = reply.try_send(Err(KvRpcErr::NotHeld(shard)));
      }
    });

    let err = dispatch0
      .put(ShardId::new(1), None, b"k".to_vec(), b"v".to_vec())
      .await
      .expect_err("forwarded NotHeld must surface");
    assert_eq!(err, KvRpcErr::NotHeld(ShardId::new(1)));
    assert!(
      dispatch0.remote_core_cache.borrow().get(&1).is_none(),
      "stale remote_core_cache on core 0 must be cleared"
    );
    assert_eq!(
      mesh.lookup_shard_owner(1).await,
      Some(1),
      "core 0 forwarded NotHeld must not wipe core 1 registration in KvMesh"
    );

    let _ = srv1.await;
    stop.trigger();
    let _ = topo_h.await;
    let _ = mesh_h.await;
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rv39_05_peer_rpc_rejects_heartbeat_and_structures_too_many_waiters() {
  use std::net::{IpAddr, Ipv4Addr, SocketAddr};

  use anydb_kv_rpc::{
    KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcHandler, KvScanItem, KvScanReq, KvTxnAbortReq,
    KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq,
    KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq,
    KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
  };
  use anydb_srv::server::node_topo::{
    M_TOPO_HEARTBEAT, M_TOPO_WAIT_UPDATE, NodePeerRpcHandler, NodeTopoCoord, SVC_TOPO,
  };
  use hio::{current_net_core, select, spawn_local};
  use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
  use hio_rpc::{CallOpts, RpcClient, RpcErr, RpcServer};

  #[derive(Clone, Default)]
  struct NoopLocalKv;

  impl KvLocalStore for NoopLocalKv {
    async fn get(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: &[u8],
    ) -> Result<Option<Vec<u8>>, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn put(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: Vec<u8>,
      _: Vec<u8>,
    ) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn delete(&self, s: ShardId, _: Option<Epoch>, _: Vec<u8>) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn scan(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: &KvScanReq,
    ) -> Result<Vec<KvScanItem>, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_prepare(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnPrepareReq,
    ) -> Result<KvTxnPrepareResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_commit(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnCommitReq,
    ) -> Result<KvTxnCommitResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_abort(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnAbortReq,
    ) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_status(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnStatusReq,
    ) -> Result<KvTxnStatusResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_unlock(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnUnlockReq,
    ) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_get(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnGetReq,
    ) -> Result<KvTxnGetResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_single_commit(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnPrepareReq,
      _: HlcTs,
    ) -> Result<KvTxnCommitResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_scan(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnScanReq,
    ) -> Result<KvTxnScanResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_lock(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnLockReq,
      _: Option<DeadlineMs>,
    ) -> Result<KvTxnLockResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_unlock_pess(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnUnlockPessReq,
    ) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_delete_range(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnDeleteRangeReq,
    ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn poll_cdc(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvPollCdcReq,
    ) -> Result<KvPollCdcResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
  }

  let rt = Runtime::new().expect("rt");
  rt.block_on(async {
    let stop = Shutdown::new();
    let coord = NodeTopoCoord::new(4);
    let actor_h = coord.spawn_actor(&stop).expect("spawn topo");
    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 31)),
    )
    .expect("bind srv");
    let srv_addr = srv_ep.local_addr().expect("srv addr");
    let handler = NodePeerRpcHandler::new(KvRpcHandler::new(NoopLocalKv), coord.clone(), None);
    let srv = RpcServer::new(srv_ep);
    let srv_stop = stop.clone();
    let srv_h = spawn_local(async move {
      let mut fut = core::pin::pin!(srv.serve(handler));
      let _ = select(srv_stop.wait(), &mut fut).await;
    });

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 32)),
    )
    .expect("bind cli");
    let rpc = Rc::new(RpcClient::new(
      cli_ep.connect(srv_addr).await.expect("connect"),
    ));

    let hb_err = rpc
      .unary_with_opts::<(u64, u64), (bool, String)>(
        SVC_TOPO,
        M_TOPO_HEARTBEAT,
        &(1_u64, 1_u64),
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .expect_err("data port M_TOPO_HEARTBEAT must not fake success");
    assert!(
      matches!(
        hb_err,
        RpcErr::Overloaded | RpcErr::Status { code: 503, .. }
      ),
      "expected 503 ERR_TOPO_UNAVAILABLE (Overloaded), got {hb_err:?}"
    );

    let mut waiters = Vec::with_capacity(256);
    for _ in 0..256 {
      let c = Rc::clone(&rpc);
      waiters.push(spawn_local(async move {
        let _ = c
          .unary_with_opts::<(u64, u64), (u8, u64, u32, Vec<Vec<u8>>, Vec<u8>, String)>(
            SVC_TOPO,
            M_TOPO_WAIT_UPDATE,
            &(999_u64, 2_000_u64),
            CallOpts::default().with_timeout(Duration::from_secs(3)),
          )
          .await;
      }));
    }
    for _ in 0..50 {
      if coord.pending_waiter_count().await.unwrap_or(0) >= 256 {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(coord.pending_waiter_count().await.expect("cnt"), 256);

    let over_err = rpc
      .unary_with_opts::<(u64, u64), (u8, u64, u32, Vec<Vec<u8>>, Vec<u8>, String)>(
        SVC_TOPO,
        M_TOPO_WAIT_UPDATE,
        &(999_u64, 2_000_u64),
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .expect_err("257th waiter must reject with ERR_TOPO_UNAVAILABLE");
    assert!(
      matches!(
        over_err,
        RpcErr::Overloaded | RpcErr::Status { code: 503, .. }
      ),
      "expected 503 ERR_TOPO_UNAVAILABLE (Overloaded) on overflow, got {over_err:?}"
    );

    stop.trigger();
    for h in waiters {
      let _ = h.await;
    }
    let _ = srv_h.await;
    let _ = actor_h.await;
  });
}

#[test]
fn sf07_plan_cache_budget_aligns_zone_bytes_for_odd_cores_and_mem() {
  const ALIGN: u64 = 64 * 1024;
  const MIN_ZONE: u64 = 4 * 1024 * 1024;
  const MAX_ZONE: u64 = 512 * 1024 * 1024;

  // Non-power-of-two cores + non-MiB /proc/meminfo KiB multiples (including near upper/lower clamp edges).
  let cases = [
    (3_usize, 1_000_003_u64 * 1024),
    (7_usize, 3_333_333_u64 * 1024),
    (13_usize, 16_000_001_u64 * 1024),
    (3_usize, 50_000_u64 * 1024),
    (1_usize, 8_u64 * 1024 * 1024 * 1024 + 4096),
  ];
  for (cores, avail_bytes) in cases {
    let plan = plan_cache_budget(cores, Some(avail_bytes)).expect("odd cache budget valid");
    assert_eq!(
      plan.zone_bytes % ALIGN,
      0,
      "zone_bytes={} must be 64 KiB aligned for cores={cores} avail={avail_bytes}",
      plan.zone_bytes
    );
    assert!(
      (MIN_ZONE..=MAX_ZONE).contains(&plan.zone_bytes),
      "zone_bytes={} outside [4 MiB, 512 MiB] for cores={cores} avail={avail_bytes}",
      plan.zone_bytes
    );
  }
}

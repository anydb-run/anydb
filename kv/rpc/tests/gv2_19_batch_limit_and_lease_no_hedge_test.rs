//! Regression tests for GV2_19: single-shard `BatchGet` / `BatchGetLeased`
//! key-count bound enforcement and hedging exemption for `M_TXN_*_LEASED` reads.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/net.rs"]
mod net;
#[path = "support/shard.rs"]
mod shard;

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{
  collections::BTreeMap,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  path::PathBuf,
  rc::Rc,
};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvCoverageMember, KvLocalStore, KvPollCdcReq, KvPollCdcResp,
  KvReaderLease, KvRpcClient, KvRpcErr, KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq,
  KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp, KvTxnBatchGetReq, KvTxnCommitReq,
  KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetLeasedReq, KvTxnGetReq,
  KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanLeasedReq,
  KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
  MAX_BATCH_GET_KEYS, ShardKvStore, TXN_GET_OK, TXN_SCAN_OK, validate_batch_get_len,
};
use anydb_kv_shard::{CoverageMember, CoverageRoster, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_type::{COLOCATION_KEY_TAG, DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{PathMeta, PlaneMask as RpcPlaneMask, RpcClient};
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use shard::make_shard_mgr;

const LOCAL_SHARD: ShardId = ShardId(0);
const REMOTE_SHARD: ShardId = ShardId(1);
const READER_TTL_MS: u64 = 400;
const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);

type Store = ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>;
type LeaseCli = ShardLeaseClient<MemObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

struct TestCluster {
  dir: PathBuf,
  now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  mgr1: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  mgr2: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  grant1: LeaseGrant,
  grant2: LeaseGrant,
  client: Rc<KvRpcClient<PlatDriver, Store>>,
  task2: Option<JoinHandle<()>>,
}

impl Drop for TestCluster {
  fn drop(&mut self) {
    if let Some(task) = self.task2.take() {
      task.abort();
    }
    let _ = fs::remove_dir_all(&self.dir);
  }
}

fn cov_member(node: u64) -> CoverageMember {
  CoverageMember {
    node_id: NodeId(node),
    core_id: 0,
    keyspace_id: 0,
  }
}

fn rpc_member(node: u64) -> KvCoverageMember {
  KvCoverageMember {
    node_id: node,
    core_id: 0,
    keyspace_id: 0,
  }
}

async fn setup_two_shard_cluster(tag: &str) -> Result<TestCluster, Box<dyn Error>> {
  let dir = next_test_dir(tag);
  let now = Rc::new(Cell::new(10_000));
  let obj = MemObjStore::new();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv1 = AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster
      .driver(NodeId(1))
      .ok_or("missing consensus peer 1")?,
  };
  let drv2 = AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster
      .driver(NodeId(2))
      .ok_or("missing consensus peer 2")?,
  };
  let mgr1 = make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&now)).await;
  let mgr2 = make_shard_mgr(&dir, 2, obj.clone(), Rc::clone(&now)).await;
  let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv1);
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv2);
  let grant1 = lc1.acquire(LOCAL_SHARD).await?;
  let grant2 = lc2.acquire(REMOTE_SHARD).await?;

  let mut topo = TopoView::default();
  for grant in [grant1, grant2] {
    topo.join_member(
      grant.owner,
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(grant.owner.0),
    )?;
    topo.activate_member(
      grant.owner,
      1,
      NodeRoleMask::DATA,
      DeadlineMs(grant.owner.0 + 10),
    )?;
    topo.set_shard_override_at_ver(
      grant.shard,
      OwnerOverride {
        owner: grant.owner,
        epoch: grant.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      topo.ver(),
    )?;
  }

  let bind = |id| {
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
    )
  };
  let ep2 = bind(2)?;
  let addr2 = ep2.local_addr()?;
  let store2 = ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now));
  let srv2 = KvRpcServer::new(ep2, store2);
  let task2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let ep_cli = bind(1)?;
  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&now));
  let client = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 2, topo)?,
    store1,
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(NodeId(2), RpcClient::new(ep_cli.connect(addr2).await?));

  Ok(TestCluster {
    dir,
    now,
    clock,
    mgr1,
    mgr2,
    grant1,
    grant2,
    client,
    task2: Some(task2),
  })
}

async fn install_roster(env: &TestCluster) -> Result<(), Box<dyn Error>> {
  let roster = CoverageRoster {
    coverage_ver: 1,
    member_li: vec![cov_member(1), cov_member(2)],
  };
  env
    .mgr1
    .set_coverage_roster(LOCAL_SHARD, env.grant1.epoch, roster.clone())
    .await?;
  env
    .mgr2
    .set_coverage_roster(REMOTE_SHARD, env.grant2.epoch, roster)
    .await?;
  Ok(())
}

fn find_key(
  client: &KvRpcClient<PlatDriver, Store>,
  prefix: u8,
  shard: ShardId,
  now_ms: u64,
) -> Result<Vec<u8>, Box<dyn Error>> {
  if prefix == COLOCATION_KEY_TAG {
    return Err("prefix b's' is reserved for COLOCATION_KEY_TAG".into());
  }
  for i in 0..=u8::MAX {
    let key = vec![prefix, i];
    if client
      .route_key(&key, now_ms)
      .is_ok_and(|route| route.shard == shard)
    {
      return Ok(key);
    }
  }
  Err("routable shard key missing".into())
}

#[hio::test]
async fn gv2_19_batch_get_and_leased_reject_over_limit_keys() -> Result<(), Box<dyn Error>> {
  validate_batch_get_len(MAX_BATCH_GET_KEYS)?;
  assert!(matches!(
    validate_batch_get_len(MAX_BATCH_GET_KEYS + 1),
    Err(KvRpcErr::Internal(ref msg)) if msg.contains("exceeds limit")
  ));

  let env = setup_two_shard_cluster("gv2-19-batch-limit").await?;
  install_roster(&env).await?;
  let coord = ClusterTxnCoord::new(
    Rc::clone(&env.client),
    Rc::clone(&env.clock),
    Rc::clone(&env.now),
  )
  .with_coverage_member(rpc_member(1));

  let now_ms = env.now.get();
  let k_remote = find_key(&env.client, b'm', REMOTE_SHARD, now_ms)?;
  let snap = env.clock.now()?;
  let mut reader = coord.open_reader(snap, READER_TTL_MS)?;
  let lease = reader.register_key(&k_remote, None).await?;

  let target = env.client.route_shard(REMOTE_SHARD, now_ms)?;
  let budget = env.client.call_budget(None)?;
  let over_limit_keys: Vec<Vec<u8>> = (0..=MAX_BATCH_GET_KEYS)
    .map(|idx| format!("k-{idx:05}").into_bytes())
    .collect();

  let unleased_err = env
    .client
    .txn_batch_get_shard_with_budget(
      target,
      KvTxnBatchGetReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: REMOTE_SHARD.0,
        epoch: Some(env.grant2.epoch.0),
        read_ms: LATEST.physical_ms,
        read_log: LATEST.logical,
        key_li: over_limit_keys.clone(),
      },
      budget,
      now_ms,
    )
    .await;
  assert!(matches!(
    unleased_err,
    Err(KvRpcErr::Internal(ref msg)) if msg.contains("exceeds limit")
  ));

  let leased_err = env
    .client
    .txn_batch_get_leased_with_budget(
      target,
      KvTxnBatchGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        key_li: over_limit_keys,
      },
      budget,
    )
    .await;
  assert!(matches!(
    leased_err,
    Err(KvRpcErr::Internal(ref msg)) if msg.contains("exceeds limit")
  ));

  // Verify a within-limit batch request still succeeds on the same connection and lease.
  let ok_resp = env
    .client
    .txn_batch_get_leased_with_budget(
      target,
      KvTxnBatchGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        key_li: vec![k_remote],
      },
      budget,
    )
    .await?;
  assert_eq!(ok_resp.item_li.len(), 1);
  assert!(!ok_resp.item_li[0].found);
  reader.release().await?;
  Ok(())
}

#[hio::test]
async fn gv2_19_cluster_and_reader_chunk_5000_same_shard_keys_transparently()
-> Result<(), Box<dyn Error>> {
  let env = setup_two_shard_cluster("gv2-19-chunk-5000").await?;
  install_roster(&env).await?;
  let coord = ClusterTxnCoord::new(
    Rc::clone(&env.client),
    Rc::clone(&env.clock),
    Rc::clone(&env.now),
  )
  .with_coverage_member(rpc_member(1));

  let total = 5000_usize;
  assert!(total > MAX_BATCH_GET_KEYS);
  let now_ms = env.now.get();
  let mut bulk_keys = Vec::with_capacity(total);
  let mut seq = 0_usize;
  while bulk_keys.len() < total {
    let cand = format!("gv2-19-shard1-{seq:06}").into_bytes();
    seq += 1;
    if env
      .client
      .route_key(&cand, now_ms)
      .is_ok_and(|route| route.shard == REMOTE_SHARD)
    {
      bulk_keys.push(cand);
    }
  }

  let seeded_indices = [
    0_usize,
    100,
    MAX_BATCH_GET_KEYS - 1,
    MAX_BATCH_GET_KEYS,
    total - 1,
  ];
  for &idx in &seeded_indices {
    env
      .client
      .put(
        bulk_keys[idx].clone(),
        format!("val-{idx}").into_bytes(),
        env.now.get(),
      )
      .await?;
  }
  let snap = env.clock.now()?;
  let key_refs: Vec<&[u8]> = bulk_keys.iter().map(Vec::as_slice).collect();

  // 1. ClusterTxnCoord::batch_get_at chunks 5000 same-shard keys into 2 RPCs (4096 + 904).
  let rpc_before_latest = env.client.remote_rpc_cnt();
  let latest_vals = coord.batch_get_at(&key_refs, LATEST, None).await?;
  assert_eq!(latest_vals.len(), total);
  assert_eq!(env.client.remote_rpc_cnt(), rpc_before_latest + 2);

  // 2. ReaderLeaseSnapshot::batch_get chunks 5000 same-shard keys under an active lease.
  let mut reader = coord.open_reader(snap, READER_TTL_MS)?;
  let _ = reader.register_key(&bulk_keys[0], None).await?;
  let rpc_before_leased = env.client.remote_rpc_cnt();
  let leased_vals = reader.batch_get(&key_refs, None).await?;
  assert_eq!(leased_vals.len(), total);
  assert_eq!(env.client.remote_rpc_cnt(), rpc_before_leased + 2);
  for idx in 0..total {
    let expected = seeded_indices
      .contains(&idx)
      .then(|| format!("val-{idx}").into_bytes());
    assert_eq!(latest_vals[idx], expected, "latest mismatch at idx {idx}");
    assert_eq!(leased_vals[idx], expected, "leased mismatch at idx {idx}");
  }

  reader.release().await?;
  Ok(())
}

#[derive(Clone, Default)]
struct CountingLeasedKvStore {
  data: Rc<RefCell<BTreeMap<Vec<u8>, Vec<u8>>>>,
  delay: Duration,
  get_calls: Rc<Cell<u32>>,
  get_leased_calls: Rc<Cell<u32>>,
  batch_get_leased_calls: Rc<Cell<u32>>,
  scan_leased_calls: Rc<Cell<u32>>,
}

impl KvLocalStore for CountingLeasedKvStore {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.get_calls.set(self.get_calls.get() + 1);
    if !self.delay.is_zero() {
      sleep(self.delay).await;
    }
    Ok(self.data.borrow().get(key).cloned())
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.data.borrow_mut().insert(key, val);
    Ok(())
  }

  async fn delete(&self, s: ShardId, _e: Option<Epoch>, _k: Vec<u8>) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn scan(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_prepare(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_abort(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_status(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_unlock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_get(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_single_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnPrepareReq,
    _ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_scan(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_lock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnLockReq,
    _d: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_unlock_pess(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_delete_range(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn poll_cdc(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_get_leased(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnGetLeasedReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    self.get_leased_calls.set(self.get_leased_calls.get() + 1);
    if !self.delay.is_zero() {
      sleep(self.delay).await;
    }
    let val = self.data.borrow().get(&req.key).cloned();
    Ok(KvTxnGetResp {
      state: TXN_GET_OK,
      found: val.is_some(),
      val: val.unwrap_or_default(),
      ver_ms: 1,
      ver_log: 0,
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
  }

  async fn txn_batch_get_leased(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnBatchGetLeasedReq,
  ) -> Result<KvTxnBatchGetLeasedResp, KvRpcErr> {
    self
      .batch_get_leased_calls
      .set(self.batch_get_leased_calls.get() + 1);
    if !self.delay.is_zero() {
      sleep(self.delay).await;
    }
    let _ = req;
    Ok(KvTxnBatchGetLeasedResp {
      item_li: Vec::new(),
      lock_li: Vec::new(),
    })
  }

  async fn txn_scan_leased(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnScanLeasedReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    self.scan_leased_calls.set(self.scan_leased_calls.get() + 1);
    if !self.delay.is_zero() {
      sleep(self.delay).await;
    }
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li: Vec::new(),
      has_more: false,
      lock_key: Vec::new(),
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
  }
}

fn v4_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn v6_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
}

fn setup_remote_router(srv_addr: SocketAddr, key: &[u8]) -> Result<ClusterRouter, Box<dyn Error>> {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    let addr = if id == NodeId(2) {
      srv_addr
    } else {
      v4_loopback()
    };
    topo.join_member(
      id,
      1,
      single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  let probe = ClusterRouter::new(NodeId(1), 4, topo.clone())?;
  let shard = probe.shard_for_key(key)?;
  let ver = topo.ver();
  topo.set_shard_override_at_ver(
    shard,
    OwnerOverride {
      owner: NodeId(2),
      epoch: Epoch(1),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    ver,
  )?;
  Ok(ClusterRouter::new(NodeId(1), 4, topo)?)
}

#[hio::test]
async fn gv2_19_multi_nic_leased_reads_never_hedge_and_send_single_stream()
-> Result<(), Box<dyn Error>> {
  let shared = Rc::new(RefCell::new(BTreeMap::new()));
  let ep0 = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 41)).with_mode(PlainMode::Crc32c),
  )?;
  let addr0 = ep0.local_addr()?;
  let ep1 = PlainEndpoint::bind(
    current_net_core(),
    v6_loopback(),
    PlainCfg::new(DcidRoute::new(0, 42)).with_mode(PlainMode::Crc32c),
  )?;
  let addr1 = ep1.local_addr()?;

  let get_calls = Rc::new(Cell::new(0));
  let get_leased_calls = Rc::new(Cell::new(0));
  let batch_get_leased_calls = Rc::new(Cell::new(0));
  let scan_leased_calls = Rc::new(Cell::new(0));

  let store0 = CountingLeasedKvStore {
    data: Rc::clone(&shared),
    delay: Duration::from_millis(60),
    get_calls: Rc::clone(&get_calls),
    get_leased_calls: Rc::clone(&get_leased_calls),
    batch_get_leased_calls: Rc::clone(&batch_get_leased_calls),
    scan_leased_calls: Rc::clone(&scan_leased_calls),
  };
  let store1 = CountingLeasedKvStore {
    data: Rc::clone(&shared),
    // Keep both servers slower than the 15ms hedge delay so the unleased baseline
    // always launches the hedged second stream regardless of primary selection.
    delay: Duration::from_millis(60),
    get_calls: Rc::clone(&get_calls),
    get_leased_calls: Rc::clone(&get_leased_calls),
    batch_get_leased_calls: Rc::clone(&batch_get_leased_calls),
    scan_leased_calls: Rc::clone(&scan_leased_calls),
  };

  let _srv0_h = spawn_local(async move {
    let _ = KvRpcServer::new(ep0, store0).serve().await;
  });
  let _srv1_h = spawn_local(async move {
    let _ = KvRpcServer::new(ep1, store1).serve().await;
  });

  let key = b"gv2-19-leased-key".to_vec();
  let client: KvRpcClient<PlatDriver, _> = KvRpcClient::new(
    setup_remote_router(addr0, &key)?,
    CountingLeasedKvStore::default(),
    Duration::from_secs(2),
    1,
  );
  let cli_v4 = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 43)).with_mode(PlainMode::Crc32c),
  )?;
  let cli_v6 = PlainEndpoint::bind(
    current_net_core(),
    v6_loopback(),
    PlainCfg::new(DcidRoute::new(0, 44)).with_mode(PlainMode::Crc32c),
  )?;
  let conn0 = cli_v4.connect(addr0).await?;
  let conn1 = cli_v6.connect(addr1).await?;

  let meta0 = PathMeta::new(addr0)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(100);
  let meta1 = PathMeta::new(addr1)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(1)
    .with_weight(100);
  let _ = client.add_peer_paths(NodeId(2), [(meta0, conn0), (meta1, conn1)]);

  client.put(key.clone(), b"ok".to_vec(), 1_000).await?;

  // Baseline: unleased point read across two NIC groups triggers hedged dual-send (2 RPCs).
  assert_eq!(client.get(&key, 1_000).await?, Some(b"ok".to_vec()));
  sleep(Duration::from_millis(80)).await;
  assert_eq!(get_calls.get(), 2);

  let target = client.route_key(&key, 1_000)?;
  let budget = client.call_budget(None)?;
  let lease = KvReaderLease {
    shard_id: target.shard.0,
    epoch: 1,
    coverage_ver: 1,
    reader_id: 7,
    token: 1,
    member: rpc_member(1),
    read_ms: 1_000,
    read_log: 0,
    expire_ms: 2_000,
  };

  let got = client
    .txn_get_leased_with_budget(
      target,
      KvTxnGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        key: key.clone(),
      },
      budget,
    )
    .await?;
  assert!(got.found);

  let _ = client
    .txn_batch_get_leased_with_budget(
      target,
      KvTxnBatchGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        key_li: vec![key.clone()],
      },
      budget,
    )
    .await?;

  let _ = client
    .txn_scan_leased_with_budget(
      target,
      KvTxnScanLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        start: Vec::new(),
        end: Vec::new(),
        reverse: false,
        key_only: false,
        limit: 16,
      },
      budget,
    )
    .await?;

  // Allow any would-be hedged slow stream to arrive; each leased read must emit strictly 1 stream.
  sleep(Duration::from_millis(80)).await;
  assert_eq!(get_leased_calls.get(), 1);
  assert_eq!(batch_get_leased_calls.get(), 1);
  assert_eq!(scan_leased_calls.get(), 1);
  Ok(())
}

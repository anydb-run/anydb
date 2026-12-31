//! Regression tests for PF2_05 zero-copy local dispatch, empty batch early-return,
//! small/large key deduplication, and single-shard batch_get fastpaths.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/net.rs"]
mod net;
#[path = "support/shard.rs"]
mod shard;

use core::cell::Cell;
use std::{error::Error, fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvCoverageMember, KvLocalStore, KvPollCdcReq, KvPollCdcResp,
  KvReaderLease, KvReaderRegReq, KvReaderReleaseReq, KvReaderRenewReq, KvRpcClient, KvRpcErr,
  KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnBatchGetLeasedReq, KvTxnBatchGetReq,
  KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetLeasedReq,
  KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareItem, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, ShardKvStore, TXN_GET_LOCKED, TXN_GET_OK,
};
use anydb_kv_shard::{CoverageMember, CoverageRoster, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{WriteCond, WriteOp};
use anydb_spi_type::{COLOCATION_KEY_TAG, DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use shard::make_shard_mgr;

const LOCAL_SHARD: ShardId = ShardId(0);
const REMOTE_SHARD: ShardId = ShardId(1);
const READER_TTL_MS: u64 = 500;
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

fn open_coord(env: &TestCluster) -> ClusterTxnCoord<PlatDriver, Store, SharedWallClock> {
  ClusterTxnCoord::new(
    Rc::clone(&env.client),
    Rc::clone(&env.clock),
    Rc::clone(&env.now),
  )
  .with_coverage_member(rpc_member(1))
}

fn build_test_topo(grant1: LeaseGrant, grant2: LeaseGrant) -> Result<TopoView, Box<dyn Error>> {
  let mut topo = TopoView::default();
  for grant in [grant1, grant2] {
    let eps = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?;
    topo.join_member(
      grant.owner,
      1,
      eps,
      NodeRoleMask::DATA,
      DeadlineMs(grant.owner.0),
    )?;
    topo.activate_member(
      grant.owner,
      1,
      NodeRoleMask::DATA,
      DeadlineMs(grant.owner.0 + 10),
    )?;
    let ov = OwnerOverride {
      owner: grant.owner,
      epoch: grant.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    };
    topo.set_shard_override_at_ver(grant.shard, ov, topo.ver())?;
  }
  Ok(topo)
}

async fn setup_two_shard_cluster(tag: &str) -> Result<TestCluster, Box<dyn Error>> {
  let dir = next_test_dir(tag);
  let now = Rc::new(Cell::new(10_000));
  let obj = MemObjStore::new();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv = |id| -> Result<AutoPumpDriver, Box<dyn Error>> {
    Ok(AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(id)).ok_or("missing consensus peer")?,
    })
  };
  let mgr1 = make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&now)).await;
  let mgr2 = make_shard_mgr(&dir, 2, obj, Rc::clone(&now)).await;
  let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv(1)?);
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2)?);
  let (grant1, grant2) = (
    lc1.acquire(LOCAL_SHARD).await?,
    lc2.acquire(REMOTE_SHARD).await?,
  );
  let topo = build_test_topo(grant1, grant2)?;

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

fn find_keys_for_shard(
  client: &KvRpcClient<PlatDriver, Store>,
  prefix: u8,
  shard: ShardId,
  count: usize,
  now_ms: u64,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  if prefix == COLOCATION_KEY_TAG {
    return Err("prefix b's' is reserved for COLOCATION_KEY_TAG".into());
  }
  let mut out = Vec::with_capacity(count);
  for i in 0..=u8::MAX {
    let key = vec![prefix, i];
    if client
      .route_key(&key, now_ms)
      .is_ok_and(|route| route.shard == shard)
    {
      out.push(key);
      if out.len() == count {
        break;
      }
    }
  }
  if out.len() != count {
    return Err("insufficient keys for shard".into());
  }
  Ok(out)
}

fn make_get_req(epoch: Epoch, key: Vec<u8>) -> KvTxnGetReq {
  KvTxnGetReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: LOCAL_SHARD.0,
    epoch: Some(epoch.0),
    key,
    read_ms: LATEST.physical_ms,
    read_log: LATEST.logical,
  }
}

fn make_batch_req(epoch: Epoch, key_li: Vec<Vec<u8>>) -> KvTxnBatchGetReq {
  KvTxnBatchGetReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: LOCAL_SHARD.0,
    epoch: Some(epoch.0),
    read_ms: LATEST.physical_ms,
    read_log: LATEST.logical,
    key_li,
  }
}

fn make_scan_req(epoch: Epoch, reverse: bool, key_only: bool, limit: u32) -> KvTxnScanReq {
  KvTxnScanReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: LOCAL_SHARD.0,
    epoch: Some(epoch.0),
    start: vec![b'c'],
    end: vec![b'd'],
    reverse,
    key_only,
    limit,
    read_ms: LATEST.physical_ms,
    read_log: LATEST.logical,
  }
}

/// Wrapper implementing `KvLocalStore` without overriding `*_ref` methods so default
/// trait delegation and local-hit stale-epoch retry recovery are both exercised.
struct DefaultRefStore {
  inner: Store,
  expected_epoch: Epoch,
  stale_once: Cell<bool>,
}

macro_rules! fwd_local_methods {
  ($($name:ident($req:ty) -> $resp:ty),+ $(,)?) => { $(
    async fn $name(&self, s: ShardId, e: Option<Epoch>, r: $req) -> Result<$resp, KvRpcErr> {
      self.inner.$name(s, e, r).await
    }
  )+ };
}

macro_rules! stale_retry_methods {
  ($($name:ident($req:ty) -> $resp:ty),+ $(,)?) => { $(
    async fn $name(&self, s: ShardId, e: Option<Epoch>, r: $req) -> Result<$resp, KvRpcErr> {
      if self.stale_once.replace(false) {
        return Err(KvRpcErr::StaleEpoch {
          shard: s,
          expected: self.expected_epoch,
          hint_owner: Some(NodeId(1)),
        });
      }
      self.inner.$name(s, e, r).await
    }
  )+ };
}

impl KvLocalStore for DefaultRefStore {
  fn local_commit_floor(&self, shard: ShardId, epoch: Epoch) -> Result<HlcTs, KvRpcErr> {
    self.inner.local_commit_floor(shard, epoch)
  }
  async fn get(&self, s: ShardId, e: Option<Epoch>, k: &[u8]) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.inner.get(s, e, k).await
  }
  async fn put(
    &self,
    s: ShardId,
    e: Option<Epoch>,
    k: Vec<u8>,
    v: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.inner.put(s, e, k, v).await
  }
  async fn delete(&self, s: ShardId, e: Option<Epoch>, k: Vec<u8>) -> Result<(), KvRpcErr> {
    self.inner.delete(s, e, k).await
  }
  async fn scan(
    &self,
    s: ShardId,
    e: Option<Epoch>,
    r: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    self.inner.scan(s, e, r).await
  }
  async fn txn_single_commit(
    &self,
    s: ShardId,
    e: Option<Epoch>,
    r: KvTxnPrepareReq,
    ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self.inner.txn_single_commit(s, e, r, ts).await
  }
  async fn txn_lock(
    &self,
    s: ShardId,
    e: Option<Epoch>,
    r: KvTxnLockReq,
    dl: Option<anydb_spi_type::DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    self.inner.txn_lock(s, e, r, dl).await
  }
  fwd_local_methods!(
    txn_prepare(KvTxnPrepareReq) -> KvTxnPrepareResp,
    txn_commit(KvTxnCommitReq) -> KvTxnCommitResp,
    txn_abort(KvTxnAbortReq) -> (),
    txn_status(KvTxnStatusReq) -> KvTxnStatusResp,
    txn_unlock(KvTxnUnlockReq) -> (),
    txn_unlock_pess(KvTxnUnlockPessReq) -> (),
    txn_delete_range(KvTxnDeleteRangeReq) -> KvTxnDeleteRangeResp,
    poll_cdc(KvPollCdcReq) -> KvPollCdcResp,
    reader_register(KvReaderRegReq) -> KvReaderLease,
    reader_renew(KvReaderRenewReq) -> KvReaderLease,
    reader_release(KvReaderReleaseReq) -> (),
    txn_get_leased(KvTxnGetLeasedReq) -> KvTxnGetResp,
    txn_batch_get_leased(KvTxnBatchGetLeasedReq) -> anydb_kv_rpc::KvTxnBatchGetLeasedResp,
    txn_scan_leased(KvTxnScanLeasedReq) -> KvTxnScanResp,
  );
  stale_retry_methods!(
    txn_get(KvTxnGetReq) -> KvTxnGetResp,
    txn_batch_get(KvTxnBatchGetReq) -> anydb_kv_rpc::KvTxnBatchGetResp,
    txn_scan(KvTxnScanReq) -> KvTxnScanResp,
  );
}

async fn register_local_lease(
  store: &Store,
  epoch: Epoch,
  reader_id: u64,
  snap: HlcTs,
) -> Result<KvReaderLease, KvRpcErr> {
  store
    .reader_register(
      LOCAL_SHARD,
      Some(epoch),
      KvReaderRegReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: LOCAL_SHARD.0,
        epoch: Some(epoch.0),
        reader_id,
        member: rpc_member(1),
        read_ms: snap.physical_ms,
        read_log: snap.logical,
        ttl_ms: READER_TTL_MS,
      },
    )
    .await
}

async fn release_local_lease(
  store: &Store,
  ep: Epoch,
  lease: KvReaderLease,
) -> Result<(), KvRpcErr> {
  store
    .reader_release(
      LOCAL_SHARD,
      Some(ep),
      KvReaderReleaseReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
      },
    )
    .await
}

#[hio::test]
async fn pf2_05_empty_batch_get_admission_and_early_return() -> Result<(), Box<dyn Error>> {
  let env = setup_two_shard_cluster("pf2-05-empty").await?;
  install_roster(&env).await?;
  let coord = open_coord(&env);

  let store = env.client.local_store();
  let empty_req = make_batch_req(env.grant1.epoch, Vec::new());
  let resp = store
    .txn_batch_get_ref(LOCAL_SHARD, Some(env.grant1.epoch), &empty_req)
    .await?;
  assert!(resp.item_li.is_empty() && resp.lock_li.is_empty());
  assert_eq!(
    store
      .txn_batch_get(LOCAL_SHARD, Some(env.grant1.epoch), empty_req.clone())
      .await?,
    resp
  );

  // Stale epoch and unheld shard checks still reject empty requests.
  let stale_epoch = Epoch(env.grant1.epoch.0 + 7);
  assert!(matches!(
    store
      .txn_batch_get_ref(LOCAL_SHARD, Some(stale_epoch), &empty_req)
      .await,
    Err(KvRpcErr::StaleEpoch { shard, expected, .. })
      if shard == LOCAL_SHARD && expected == env.grant1.epoch
  ));
  assert!(matches!(
    store
      .txn_batch_get_ref(ShardId(99), Some(env.grant1.epoch), &empty_req)
      .await,
    Err(KvRpcErr::NotHeld(ShardId(99)))
  ));

  // Leased empty batch_get passes when lease is valid and rejects stale/expired leases.
  let snap = env.clock.now()?;
  let reg = register_local_lease(store, env.grant1.epoch, 77, snap).await?;
  let empty_leased = KvTxnBatchGetLeasedReq {
    wire_ver: KV_WIRE_VERSION,
    lease: reg,
    key_li: Vec::new(),
  };
  let leased_resp = store
    .txn_batch_get_leased_ref(LOCAL_SHARD, Some(env.grant1.epoch), &empty_leased)
    .await?;
  assert!(leased_resp.item_li.is_empty() && leased_resp.lock_li.is_empty());
  assert_eq!(
    store
      .txn_batch_get_leased(LOCAL_SHARD, Some(env.grant1.epoch), empty_leased.clone())
      .await?,
    leased_resp
  );

  let mut bad_lease_req = empty_leased;
  bad_lease_req.lease.epoch += 1;
  assert!(matches!(
    store
      .txn_batch_get_leased_ref(LOCAL_SHARD, Some(env.grant1.epoch), &bad_lease_req)
      .await,
    Err(KvRpcErr::StaleEpoch { shard, expected, .. })
      if shard == LOCAL_SHARD && expected == env.grant1.epoch
  ));
  bad_lease_req.lease = reg;
  bad_lease_req.lease.shard_id = REMOTE_SHARD.0;
  assert_eq!(
    store
      .txn_batch_get_leased_ref(LOCAL_SHARD, Some(env.grant1.epoch), &bad_lease_req)
      .await,
    Err(KvRpcErr::SnapshotTooOld)
  );
  release_local_lease(store, env.grant1.epoch, reg).await?;

  // Coordinator and SnapshotReader empty batch_get issue zero RPCs or local hits.
  let (local_before, remote_before) = (env.client.local_hit_cnt(), env.client.remote_rpc_cnt());
  assert!(coord.batch_get_at(&[], LATEST, None).await?.is_empty());
  let mut reader = coord.open_reader(snap, READER_TTL_MS)?;
  assert!(reader.batch_get(&[], None).await?.is_empty());
  assert_eq!(env.client.local_hit_cnt(), local_before);
  assert_eq!(env.client.remote_rpc_cnt(), remote_before);
  reader.release().await?;
  Ok(())
}

async fn seed_prefix_vals(
  cli: &KvRpcClient<PlatDriver, Store>,
  keys: &[Vec<u8>],
  pfx: &str,
  now_ms: u64,
) -> Result<(), Box<dyn Error>> {
  for (idx, key) in keys.iter().enumerate() {
    cli
      .put(key.clone(), format!("{pfx}_{idx:02}").into_bytes(), now_ms)
      .await?;
  }
  Ok(())
}

fn expected_prefix_vals(pfx: &str, count: usize) -> Vec<Option<Vec<u8>>> {
  (0..count)
    .map(|i| Some(format!("{pfx}_{i:02}").into_bytes()))
    .collect()
}

fn expected_small_slice(pfx: &str, missing_at_3: bool) -> Vec<Option<Vec<u8>>> {
  let v = |i| Some(format!("{pfx}_{i:02}").into_bytes());
  vec![
    v(0),
    v(1),
    v(0),
    if missing_at_3 { None } else { v(18) },
    v(2),
    v(1),
  ]
}

#[hio::test]
async fn pf2_05_single_and_multi_shard_batch_get_dedup() -> Result<(), Box<dyn Error>> {
  let env = setup_two_shard_cluster("pf2-05-dedup").await?;
  install_roster(&env).await?;
  let coord = open_coord(&env);

  let now_ms = env.now.get();
  let local_keys = find_keys_for_shard(&env.client, b'a', LOCAL_SHARD, 20, now_ms)?;
  let remote_keys = find_keys_for_shard(&env.client, b'b', REMOTE_SHARD, 20, now_ms)?;
  seed_prefix_vals(&env.client, &local_keys, "l_v1", env.now.get()).await?;
  seed_prefix_vals(&env.client, &remote_keys, "r_v1", env.now.get()).await?;
  let snap = env.clock.now()?;
  env.now.set(env.now.get() + 20);
  seed_prefix_vals(&env.client, &local_keys[..18], "l_v2", env.now.get()).await?;
  seed_prefix_vals(&env.client, &remote_keys[..18], "r_v2", env.now.get()).await?;
  env
    .client
    .delete(local_keys[18].clone(), env.now.get())
    .await?;
  env
    .client
    .delete(remote_keys[18].clone(), env.now.get())
    .await?;

  // 1. Single-shard <= 16 keys with duplicates (linear dedup + single-shard fastpath).
  let small_local = [
    local_keys[0].as_slice(),
    local_keys[1].as_slice(),
    local_keys[0].as_slice(),
    local_keys[18].as_slice(),
    local_keys[2].as_slice(),
    local_keys[1].as_slice(),
  ];
  let (lb, rb) = (env.client.local_hit_cnt(), env.client.remote_rpc_cnt());
  assert_eq!(
    coord.batch_get_at(&small_local, LATEST, None).await?,
    expected_small_slice("l_v2", true)
  );
  assert_eq!(env.client.local_hit_cnt(), lb + 1);
  assert_eq!(env.client.remote_rpc_cnt(), rb);

  // 2. Single-shard > 16 keys with duplicates (HashMap dedup + single-shard fastpath).
  let mut large_remote: Vec<&[u8]> = remote_keys[..19].iter().map(Vec::as_slice).collect();
  large_remote.extend_from_slice(&[
    remote_keys[0].as_slice(),
    remote_keys[5].as_slice(),
    remote_keys[18].as_slice(),
  ]);
  let mut expected_large_remote = expected_prefix_vals("r_v2", 18);
  expected_large_remote.extend_from_slice(&[
    None,
    Some(b"r_v2_00".to_vec()),
    Some(b"r_v2_05".to_vec()),
    None,
  ]);
  let (lb, rb) = (env.client.local_hit_cnt(), env.client.remote_rpc_cnt());
  assert_eq!(
    coord.batch_get_at(&large_remote, LATEST, None).await?,
    expected_large_remote
  );
  assert_eq!(env.client.local_hit_cnt(), lb);
  assert_eq!(env.client.remote_rpc_cnt(), rb + 1);

  // 3. SnapshotReader single-shard fastpath + multi-shard with > 16 keys.
  let mut reader = coord.open_reader(snap, READER_TTL_MS)?;
  assert_eq!(
    reader.batch_get(&small_local, None).await?,
    expected_small_slice("l_v1", false)
  );

  let mut mixed_large: Vec<&[u8]> = local_keys[..10].iter().map(Vec::as_slice).collect();
  mixed_large.extend(remote_keys[..10].iter().map(Vec::as_slice));
  mixed_large.extend_from_slice(&[local_keys[3].as_slice(), remote_keys[18].as_slice()]);

  let mut expected_mixed_latest = expected_prefix_vals("l_v2", 10);
  expected_mixed_latest.extend(expected_prefix_vals("r_v2", 10));
  expected_mixed_latest.extend_from_slice(&[Some(b"l_v2_03".to_vec()), None]);
  assert_eq!(
    coord.batch_get_at(&mixed_large, LATEST, None).await?,
    expected_mixed_latest
  );

  let mut expected_mixed_snap = expected_prefix_vals("l_v1", 10);
  expected_mixed_snap.extend(expected_prefix_vals("r_v1", 10));
  expected_mixed_snap.extend_from_slice(&[Some(b"l_v1_03".to_vec()), Some(b"r_v1_18".to_vec())]);
  assert_eq!(
    reader.batch_get(&mixed_large, None).await?,
    expected_mixed_snap
  );
  reader.release().await?;
  Ok(())
}

#[hio::test]
async fn pf2_05_ref_methods_parity_and_default_trait_retry() -> Result<(), Box<dyn Error>> {
  let env = setup_two_shard_cluster("pf2-05-parity").await?;
  install_roster(&env).await?;
  let now_ms = env.now.get();
  let keys = find_keys_for_shard(&env.client, b'c', LOCAL_SHARD, 4, now_ms)?;
  seed_prefix_vals(&env.client, &keys, "v1", env.now.get()).await?;
  let snap = env.clock.now()?;
  env.now.set(env.now.get() + 20);
  seed_prefix_vals(&env.client, &keys, "v2", env.now.get()).await?;
  // Prepare a pending intent on keys[3] to verify locked-state parity too.
  let lock_ts = env.clock.now()?;
  env
    .client
    .local_store()
    .txn_prepare(
      LOCAL_SHARD,
      Some(env.grant1.epoch),
      KvTxnPrepareReq {
        shard_id: LOCAL_SHARD.0,
        epoch: Some(env.grant1.epoch.0),
        txn_id: 4242,
        start_ms: lock_ts.physical_ms,
        start_log: lock_ts.logical,
        primary_key: keys[3].clone(),
        is_primary: true,
        lock_ttl_ms: 5_000,
        item_li: vec![KvTxnPrepareItem::from_parts(
          keys[3].clone(),
          WriteOp::Put(b"pending".to_vec()),
          WriteCond::None,
          0,
          lock_ts,
        )],
      },
    )
    .await?;

  let store = env.client.local_store();
  let ep = Some(env.grant1.epoch);
  for (idx, key) in [&keys[0], &keys[3], b"missing_key".as_slice()]
    .into_iter()
    .enumerate()
  {
    let get_req = make_get_req(env.grant1.epoch, key.to_vec());
    let got_ref = store.txn_get_ref(LOCAL_SHARD, ep, &get_req).await?;
    if idx == 1 {
      assert_eq!(got_ref.state, TXN_GET_LOCKED);
    }
    assert_eq!(got_ref, store.txn_get(LOCAL_SHARD, ep, get_req).await?);
  }

  let batch_req = make_batch_req(
    env.grant1.epoch,
    vec![keys[0].clone(), keys[3].clone(), b"missing_key".to_vec()],
  );
  let batch_ref = store.txn_batch_get_ref(LOCAL_SHARD, ep, &batch_req).await?;
  assert_eq!(batch_ref.item_li.len(), 2);
  assert_eq!(batch_ref.lock_li.len(), 1);
  assert_eq!(
    store.txn_batch_get(LOCAL_SHARD, ep, batch_req).await?,
    batch_ref
  );

  let scan_req = make_scan_req(env.grant1.epoch, true, true, 2);
  assert_eq!(
    store.txn_scan_ref(LOCAL_SHARD, ep, &scan_req).await?,
    store.txn_scan(LOCAL_SHARD, ep, scan_req).await?
  );

  let lease = register_local_lease(store, env.grant1.epoch, 88, snap).await?;

  let get_leased_req = KvTxnGetLeasedReq {
    wire_ver: KV_WIRE_VERSION,
    lease,
    key: keys[0].clone(),
  };
  let got_leased = store
    .txn_get_leased_ref(LOCAL_SHARD, ep, &get_leased_req)
    .await?;
  assert_eq!(
    (got_leased.state, got_leased.val.as_slice()),
    (TXN_GET_OK, b"v1_00".as_slice())
  );
  assert_eq!(
    store
      .txn_get_leased(LOCAL_SHARD, ep, get_leased_req)
      .await?,
    got_leased
  );

  let batch_leased_req = KvTxnBatchGetLeasedReq {
    wire_ver: KV_WIRE_VERSION,
    lease,
    key_li: vec![keys[0].clone(), keys[1].clone(), b"missing".to_vec()],
  };
  assert_eq!(
    store
      .txn_batch_get_leased_ref(LOCAL_SHARD, ep, &batch_leased_req)
      .await?,
    store
      .txn_batch_get_leased(LOCAL_SHARD, ep, batch_leased_req)
      .await?
  );

  let scan_leased_req = KvTxnScanLeasedReq {
    wire_ver: KV_WIRE_VERSION,
    lease,
    start: vec![b'c'],
    end: vec![b'd'],
    reverse: false,
    key_only: false,
    limit: 3,
  };
  assert_eq!(
    store
      .txn_scan_leased_ref(LOCAL_SHARD, ep, &scan_leased_req)
      .await?,
    store
      .txn_scan_leased(LOCAL_SHARD, ep, scan_leased_req)
      .await?
  );
  release_local_lease(store, env.grant1.epoch, lease).await?;

  // Verify default `KvLocalStore::*_ref` trait bodies and `dispatch_slot_ref` retry recovery.
  let wrapper = DefaultRefStore {
    inner: store.clone(),
    expected_epoch: env.grant1.epoch,
    stale_once: Cell::new(false),
  };
  let mut stale_grant1 = env.grant1;
  stale_grant1.epoch = Epoch(0);
  let topo = build_test_topo(stale_grant1, env.grant2)?;
  let cli: KvRpcClient<PlatDriver, DefaultRefStore> = KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 2, topo)?,
    wrapper,
    Duration::from_secs(2),
    2,
  );

  let stale_target = cli.route_shard(LOCAL_SHARD, now_ms)?;
  let budget = cli.call_budget(None)?;
  cli.local_store().stale_once.set(true);
  let resp_get = cli
    .txn_get(&keys[0], LATEST.physical_ms, LATEST.logical, now_ms)
    .await?;
  assert_eq!(resp_get.val, b"v2_00");

  cli.local_store().stale_once.set(true);
  let resp_batch = cli
    .txn_batch_get_shard_with_budget(
      stale_target,
      make_batch_req(stale_grant1.epoch, vec![keys[0].clone(), keys[1].clone()]),
      budget,
      now_ms,
    )
    .await?;
  assert_eq!(resp_batch.item_li.len(), 2);

  cli.local_store().stale_once.set(true);
  let resp_scan = cli
    .txn_scan_shard_with_budget(
      stale_target,
      make_scan_req(stale_grant1.epoch, false, false, 2),
      budget,
      now_ms,
    )
    .await?;
  assert_eq!(resp_scan.item_li.len(), 2);
  Ok(())
}

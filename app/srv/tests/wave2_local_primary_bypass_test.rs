//! Integration tests for same-core zero-copy local-primary bypass on `NodeKvBackend` & `NodeKvTxn`.
#![cfg(all(feature = "role-kv", feature = "role-obj"))]
#![recursion_limit = "256"]

use core::cell::Cell;
use std::{
  env,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KvCoverageMember, KvLocalStore, KvRpcClient, KvRpcServer, KvTxnCommitReq, KvTxnPrepareItem,
  KvTxnPrepareReq, ShardKvStore,
};
use anydb_kv_shard::{
  CoverageMember, CoverageRoster, HotCfg, MemberSafeReport, ShardLeaseClient, ShardMgr,
};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseGrant, LeaseSpi, NodeRoleMask,
  ProposalTicket, Slot,
};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvStore, KvTxn, ScanStatus, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{COLOCATION_KEY_TAG, DeadlineMs, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::{
  bootstrap::ListenerHandle,
  kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
  node_kv::{KvNodeMesh, NodeShardMgr},
  obj_adapter::{LocalDiskObj, NodeObjStore},
};
use hio::{JoinHandle, PlatDriver, current_driver, current_net_core, spawn_local};
use hio_cache::{HybridCfg, RegionCfg};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type LeaseCli = ShardLeaseClient<NodeObjStore, PlatDriver, HybridCache<PlatDriver>, PumpDriver>;

const SHARD_CNT: u32 = 3;
const LOCAL_SHARD_A: ShardId = ShardId(0);
const LOCAL_SHARD_B: ShardId = ShardId(1);
const REMOTE_SHARD: ShardId = ShardId(2);
const NODE_LOCAL: NodeId = NodeId(1);
const NODE_REMOTE: NodeId = NodeId(2);

struct PumpDriver {
  cluster: MemConsensusCluster,
  inner: MemConsensusDriver,
}

impl ConsensusDriver for PumpDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let ticket = self.inner.propose(payload).await?;
    self.cluster.pump();
    Ok(ticket)
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.cluster.pump();
    self.inner.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.inner.committed_slot()
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    self.inner.compact_through(through, state_byte).await
  }

  fn fence(&mut self) {
    self.inner.fence();
  }

  fn is_fenced(&self) -> bool {
    self.inner.is_fenced()
  }
}

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> TestResult<PathBuf> {
  let seq = DIR_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-wave2-bypass-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn make_mgr(
  dir: &Path,
  node: NodeId,
  clock_ms: Option<Rc<Cell<u64>>>,
) -> TestResult<NodeShardMgr> {
  let disk = DiskObjStore::open(DiskCfg::new(dir.join("obj")))
    .await
    .map_err(|err| format!("open disk obj failed: {err}"))?;
  let obj_store = NodeObjStore::Local(LocalDiskObj::new(disk), None);
  let mut region_cfg = RegionCfg::new(dir.join("cache"), 4, 4 * 1024 * 1024);
  region_cfg.direct = false;
  region_cfg.fixed_buf_slots = 16;
  let region = open_region_cache(current_driver(), region_cfg)
    .await
    .map_err(|err| format!("open cache failed: {err}"))?;
  let cache = HybridCache::with_cfg(
    HybridCfg::new(4 * 1024 * 1024),
    region,
    HybridAdmit::default(),
  );
  let mut mgr = ShardMgr::new(node, 60_000, obj_store, cache, HotCfg::default())?;
  if let Some(clock) = clock_ms {
    mgr = mgr.with_clock_ms(clock);
  }
  Ok(Rc::new(mgr))
}

fn cov_member(node: NodeId) -> CoverageMember {
  CoverageMember {
    node_id: node,
    core_id: 0,
    keyspace_id: 0,
  }
}

fn build_topo(grants: &[LeaseGrant]) -> TestResult<TopoView> {
  let mut topo = TopoView::default();
  for id in [NODE_LOCAL, NODE_REMOTE] {
    let eps = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?;
    topo.join_member(id, 1, eps, NodeRoleMask::DATA, DeadlineMs(id.0))?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  for grant in grants {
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

struct BypassEnv {
  dir: PathBuf,
  stop: Shutdown,
  cluster: MemConsensusCluster,
  mgr1: NodeShardMgr,
  mgr2: NodeShardMgr,
  grants: [LeaseGrant; 3],
  client: Rc<KvRpcClient<PlatDriver, NodeLocalKv>>,
  backend: NodeKvBackend,
  srv_tasks: Vec<JoinHandle<()>>,
  ctrl_tasks: Vec<ListenerHandle>,
}

impl Drop for BypassEnv {
  fn drop(&mut self) {
    self.stop.trigger();
    for task in self.srv_tasks.drain(..) {
      task.abort();
    }
    for task in self.ctrl_tasks.drain(..) {
      task.abort();
    }
    let _ = fs::remove_dir_all(&self.dir);
  }
}

impl BypassEnv {
  async fn start(tag: &str, clock_ms: Option<Rc<Cell<u64>>>) -> TestResult<Self> {
    let dir = next_dir(tag)?;
    let stop = Shutdown::new();
    let cluster = MemConsensusCluster::new(&[NODE_LOCAL, NODE_REMOTE, NodeId(3)]);
    let drv = |id| -> TestResult<PumpDriver> {
      Ok(PumpDriver {
        cluster: cluster.clone(),
        inner: cluster.driver(id).ok_or("missing consensus peer")?,
      })
    };

    let mgr1 = make_mgr(&dir.join("n1"), NODE_LOCAL, clock_ms).await?;
    let mgr2 = make_mgr(&dir.join("n2"), NODE_REMOTE, None).await?;
    let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv(NODE_LOCAL)?);
    let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(NODE_REMOTE)?);

    let g0 = lc1.acquire(LOCAL_SHARD_A).await?;
    let g1 = lc1.acquire(LOCAL_SHARD_B).await?;
    let g2 = lc2.acquire(REMOTE_SHARD).await?;
    let grants = [g0, g1, g2];

    let roster = CoverageRoster {
      coverage_ver: 1,
      member_li: vec![cov_member(NODE_LOCAL), cov_member(NODE_REMOTE)],
    };
    mgr1
      .set_coverage_roster(LOCAL_SHARD_A, g0.epoch, roster.clone())
      .await?;
    mgr1
      .set_coverage_roster(LOCAL_SHARD_B, g1.epoch, roster.clone())
      .await?;
    mgr2
      .set_coverage_roster(REMOTE_SHARD, g2.epoch, roster)
      .await?;

    let ep2 = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
    )?;
    let addr2 = ep2.local_addr()?;
    let store2 = ShardKvStore::try_new(Rc::clone(&mgr2))?;
    let srv2 = KvRpcServer::new(ep2, store2);
    let srv2_task = spawn_local(async move {
      let _ = srv2.serve().await;
    });

    let mesh = KvNodeMesh::new(1, SHARD_CNT);
    let topo_h = mesh.topo().spawn_actor(&stop)?;
    let mesh_h = mesh.spawn_mesh_actor(&stop)?;
    mesh.register_shard_owner(LOCAL_SHARD_A.0, 0).await;
    mesh.register_shard_owner(LOCAL_SHARD_B.0, 0).await;
    let dispatch = mesh.dispatch_for_core(0, NODE_LOCAL, Rc::clone(&mgr1))?;
    let topo = build_topo(&grants)?;
    let client = Rc::new(KvRpcClient::new(
      ClusterRouter::new(NODE_LOCAL, SHARD_CNT, topo)?,
      NodeLocalKv::Sharded(Box::new(dispatch)),
      Duration::from_secs(3),
      2,
    ));
    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )?;
    client.add_peer(NODE_REMOTE, RpcClient::new(cli_ep.connect(addr2).await?));
    let remote = RemoteKvStore::new(Rc::clone(&client))?.with_coverage_member(KvCoverageMember {
      node_id: NODE_LOCAL.0,
      core_id: 0,
      keyspace_id: 0,
    });
    let backend = NodeKvBackend::remote(remote);

    Ok(Self {
      dir,
      stop,
      cluster,
      mgr1,
      mgr2,
      grants,
      client,
      backend,
      srv_tasks: vec![srv2_task],
      ctrl_tasks: vec![topo_h, mesh_h],
    })
  }

  fn find_key_for_shard(&self, prefix: u8, shard: ShardId) -> TestResult<Vec<u8>> {
    if prefix == COLOCATION_KEY_TAG {
      return Err("prefix reserved".into());
    }
    let now_ms = self.mgr1.try_current_now_ms()?;
    for i in 0..=u8::MAX {
      let key = vec![prefix, i];
      if self
        .client
        .route_key(&key, now_ms)
        .is_ok_and(|t| t.shard == shard)
      {
        return Ok(key);
      }
    }
    Err("no key found for shard".into())
  }

  fn find_colocated_range_for_shard(&self, shard: ShardId) -> TestResult<(Vec<u8>, Vec<u8>)> {
    let now_ms = self.mgr1.try_current_now_ms()?;
    for tag in 0..=u8::MAX {
      let start = vec![COLOCATION_KEY_TAG, 1, tag, 0x01];
      let end = vec![COLOCATION_KEY_TAG, 1, tag, 0x09];
      if self
        .client
        .route_key(&start, now_ms)
        .is_ok_and(|t| t.shard == shard)
      {
        return Ok((start, end));
      }
    }
    Err("no colocated key found for shard".into())
  }
}

#[hio::test]
async fn wave2_local_primary_bypass_reads_prewrite_checks_and_mvcc_visibility() -> TestResult {
  let env = BypassEnv::start("reads-mvcc", None).await?;
  let k0 = env.find_key_for_shard(b'a', LOCAL_SHARD_A)?;
  let k1 = env.find_key_for_shard(b'b', LOCAL_SHARD_B)?;
  let k2 = env.find_key_for_shard(b'c', REMOTE_SHARD)?;

  let f0 = env.backend.shard_fence(&k0)?;
  let f1 = env.backend.shard_fence(&k1)?;
  let f2 = env.backend.shard_fence(&k2)?;
  assert_eq!(f0.shard, LOCAL_SHARD_A);
  assert_eq!(f1.shard, LOCAL_SHARD_B);
  assert_eq!(f2.shard, REMOTE_SHARD);

  // Seed initial MVCC version v1 across all three shards.
  let _ = env
    .backend
    .write_batch(
      &[f0, f1, f2],
      &[
        WriteItem {
          key: k0.clone(),
          op: WriteOp::Put(b"v1-k0".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k1.clone(),
          op: WriteOp::Put(b"v1-k1".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k2.clone(),
          op: WriteOp::Put(b"v1-k2".to_vec()),
          cond: WriteCond::None,
        },
      ],
      None,
    )
    .await?;

  let snap_v1 = env.backend.snapshot_ts()?.ok_or("missing snapshot_ts")?;

  // Commit v2 on local shards and remote shard.
  let _ = env
    .backend
    .write_batch(
      &[f0, f1, f2],
      &[
        WriteItem {
          key: k0.clone(),
          op: WriteOp::Put(b"v2-k0".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k1.clone(),
          op: WriteOp::Put(b"v2-k1".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k2.clone(),
          op: WriteOp::Put(b"v2-k2".to_vec()),
          cond: WriteCond::None,
        },
      ],
      None,
    )
    .await?;

  // 1. Latest point read on local primary hits direct bypass with 0 RPCs.
  let rpc_before = env.client.remote_rpc_cnt();
  let local_before = env.client.local_hit_cnt();
  assert_eq!(
    env.backend.get(&k0, None, None).await?,
    Some(b"v2-k0".to_vec())
  );
  let ver = env
    .backend
    .get_versioned(&k0, None, None)
    .await?
    .ok_or("missing versioned val")?;
  assert_eq!(ver.val, b"v2-k0");
  assert_eq!(env.client.remote_rpc_cnt(), rpc_before);
  assert_eq!(env.client.local_hit_cnt(), local_before + 2);

  // 2. Unpinned fast & unpinned_at batch reads on local shards hit direct bypass with 0 RPCs
  //    and respect historical MVCC visibility.
  let rpc_before = env.client.remote_rpc_cnt();
  let local_before = env.client.local_hit_cnt();
  assert_eq!(
    env
      .backend
      .batch_get_unpinned_fast(&[&k0, &k1, &k0], None)
      .await?,
    vec![
      Some(b"v2-k0".to_vec()),
      Some(b"v2-k1".to_vec()),
      Some(b"v2-k0".to_vec()),
    ]
  );
  assert_eq!(
    env
      .backend
      .batch_get_unpinned_at(&[&k0, &k1], snap_v1, None)
      .await?,
    vec![Some(b"v1-k0".to_vec()), Some(b"v1-k1".to_vec())]
  );
  assert_eq!(env.client.remote_rpc_cnt(), rpc_before);
  assert!(env.client.local_hit_cnt() >= local_before + 4);

  // 3. Single-shard unpinned latest scan / scan_into hit direct bypass with 0 RPCs,
  //    while unbounded non-colocated scan fans out across local + remote shards.
  let (k_coloc, k_coloc_end) = env.find_colocated_range_for_shard(LOCAL_SHARD_A)?;
  let _ = env
    .backend
    .write_batch(
      &[f0],
      &[WriteItem {
        key: k_coloc.clone(),
        op: WriteOp::Put(b"v2-coloc".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;

  let rpc_before = env.client.remote_rpc_cnt();
  let local_before = env.client.local_hit_cnt();
  let scanned = env
    .backend
    .scan(
      &KeyRange::forward(k_coloc.as_slice(), k_coloc_end.as_slice(), 8),
      None,
      None,
    )
    .await?;
  assert_eq!(scanned.len(), 1);
  assert_eq!(scanned[0].key, k_coloc);
  assert_eq!(scanned[0].val, b"v2-coloc");
  let mut batch = KvBatch::new();
  let status = env
    .backend
    .scan_into(
      &KeyRange::forward(k_coloc.as_slice(), k_coloc_end.as_slice(), 8),
      None,
      &mut batch,
      None,
    )
    .await?;
  assert_eq!(status, ScanStatus::Exhausted);
  assert_eq!(batch.len(), 1);
  assert!(
    batch
      .iter()
      .any(|(k, v)| k == k_coloc.as_slice() && v == b"v2-coloc")
  );
  assert_eq!(env.client.remote_rpc_cnt(), rpc_before);
  assert_eq!(env.client.local_hit_cnt(), local_before + 2);

  let rpc_before = env.client.remote_rpc_cnt();
  let local_before = env.client.local_hit_cnt();
  let all_scanned = env
    .backend
    .scan(&KeyRange::forward(k0.as_slice(), [], 8), None, None)
    .await?;
  assert!(all_scanned.iter().any(|p| p.key == k0 && p.val == b"v2-k0"));
  assert!(all_scanned.iter().any(|p| p.key == k1 && p.val == b"v2-k1"));
  assert!(all_scanned.iter().any(|p| p.key == k2 && p.val == b"v2-k2"));
  assert_eq!(env.client.remote_rpc_cnt(), rpc_before + 1);
  assert!(env.client.local_hit_cnt() >= local_before + 2);

  // 4. Historical leased point/batch reads and transaction pre-write checks on local primary
  //    stay 100% consistent with staged writes and execute with 0 RPCs.
  let rpc_before = env.client.remote_rpc_cnt();
  assert_eq!(
    env.backend.get(&k0, Some(snap_v1), None).await?,
    Some(b"v1-k0".to_vec())
  );
  assert_eq!(
    env
      .backend
      .batch_get(&[&k0, &k1], Some(snap_v1), None)
      .await?,
    vec![Some(b"v1-k0".to_vec()), Some(b"v1-k1".to_vec())]
  );
  let mut txn = env.backend.begin(None).await?;
  assert_eq!(txn.get(&k0, None).await?, Some(b"v2-k0".to_vec()));
  txn.put(k0.clone(), b"staged-k0".to_vec())?;
  assert_eq!(
    txn.batch_get(&[&k0, &k1], None).await?,
    vec![Some(b"staged-k0".to_vec()), Some(b"v2-k1".to_vec())]
  );
  txn.commit(&[f0], None).await?;
  assert_eq!(env.client.remote_rpc_cnt(), rpc_before);
  assert_eq!(
    env.backend.get(&k0, None, None).await?,
    Some(b"staged-k0".to_vec())
  );

  // 5. Mixed local + remote batch read bypasses local shards and sends RPC only for remote shard.
  let rpc_before = env.client.remote_rpc_cnt();
  let local_before = env.client.local_hit_cnt();
  let mixed = env
    .backend
    .batch_get_unpinned_fast(&[&k0, &k1, &k2], None)
    .await?;
  assert_eq!(
    mixed,
    vec![
      Some(b"staged-k0".to_vec()),
      Some(b"v2-k1".to_vec()),
      Some(b"v2-k2".to_vec()),
    ]
  );
  assert_eq!(env.client.remote_rpc_cnt(), rpc_before + 1);
  assert!(env.client.local_hit_cnt() >= local_before + 2);
  Ok(())
}

#[hio::test]
async fn wave2_local_primary_bypass_intent_fallback_drain_and_fail_closed() -> TestResult {
  let env = BypassEnv::start("failover-fence", None).await?;
  let k0 = env.find_key_for_shard(b'd', LOCAL_SHARD_A)?;
  let k1 = env.find_key_for_shard(b'e', LOCAL_SHARD_B)?;
  let f0 = env.backend.shard_fence(&k0)?;
  let f1 = env.backend.shard_fence(&k1)?;

  let ts_before = env.backend.snapshot_ts()?.ok_or("missing snapshot_ts")?;
  let _ = env
    .backend
    .write_batch(
      &[f0, f1],
      &[
        WriteItem {
          key: k0.clone(),
          op: WriteOp::Put(b"base-k0".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k1.clone(),
          op: WriteOp::Put(b"base-k1".to_vec()),
          cond: WriteCond::None,
        },
      ],
      None,
    )
    .await?;

  // 0. Committed-but-not-yet-unlocked 2PC intent triggers seamless intent-resolution fallback.
  let intent_start = env.backend.snapshot_ts()?.ok_or("missing intent_start")?;
  let intent_commit = env.backend.snapshot_ts()?.ok_or("missing intent_commit")?;
  let _ = env
    .client
    .local_store()
    .txn_prepare(
      LOCAL_SHARD_A,
      Some(f0.epoch),
      KvTxnPrepareReq {
        shard_id: LOCAL_SHARD_A.0,
        epoch: Some(f0.epoch.0),
        txn_id: 99_001,
        start_ms: intent_start.physical_ms,
        start_log: intent_start.logical,
        primary_key: k0.clone(),
        is_primary: true,
        lock_ttl_ms: 5_000,
        item_li: vec![KvTxnPrepareItem::from_parts(
          k0.clone(),
          WriteOp::Put(b"intent-resolved-k0".to_vec()),
          WriteCond::None,
          0,
          intent_start,
        )],
      },
    )
    .await?;
  let _ = env
    .client
    .local_store()
    .txn_commit(
      LOCAL_SHARD_A,
      Some(f0.epoch),
      KvTxnCommitReq {
        shard_id: LOCAL_SHARD_A.0,
        epoch: Some(f0.epoch.0),
        txn_id: 99_001,
        start_ms: intent_start.physical_ms,
        start_log: intent_start.logical,
        commit_ms: intent_commit.physical_ms,
        commit_log: intent_commit.logical,
      },
    )
    .await?;
  assert_eq!(
    env.backend.get(&k0, None, None).await?,
    Some(b"intent-resolved-k0".to_vec())
  );
  assert_eq!(
    env
      .backend
      .batch_get_unpinned_fast(&[&k0, &k1], None)
      .await?,
    vec![
      Some(b"intent-resolved-k0".to_vec()),
      Some(b"base-k1".to_vec()),
    ]
  );

  // 1. Advance floor past `ts_before` on local shard A: unpinned_at and leased txn fail closed
  //    with `SnapshotTooOld` without falling back to `LATEST`.
  let after_ts = env.backend.snapshot_ts()?.ok_or("missing after_ts")?;
  let now_ms = env.mgr1.try_current_now_ms()?;
  let reports = [
    MemberSafeReport {
      member: cov_member(NODE_LOCAL),
      owner_epoch: env.grants[0].epoch,
      coverage_ver: 1,
      oldest_active_ts: None,
      safe_upper_ts: after_ts,
      observed_at_ms: now_ms,
      ttl_ms: 5_000,
    },
    MemberSafeReport {
      member: cov_member(NODE_REMOTE),
      owner_epoch: env.grants[0].epoch,
      coverage_ver: 1,
      oldest_active_ts: None,
      safe_upper_ts: after_ts,
      observed_at_ms: now_ms,
      ttl_ms: 5_000,
    },
  ];
  let _ = env
    .mgr1
    .advance_read_floor(LOCAL_SHARD_A, env.grants[0].epoch, 1, &reports)
    .await?;
  assert_eq!(
    env
      .backend
      .batch_get_unpinned_at(&[&k0], ts_before, None)
      .await,
    Err(KvErr::SnapshotTooOld)
  );
  assert_eq!(
    env.backend.get(&k0, Some(ts_before), None).await,
    Err(KvErr::SnapshotTooOld)
  );

  // 2. Start a leased transaction before draining local shard A; draining must fail closed
  //    on subsequent leased reads, and migrating to remote must trigger seamless fallback.
  let leased_txn = env.backend.begin(None).await?;
  assert_eq!(
    leased_txn.get(&k0, None).await?,
    Some(b"intent-resolved-k0".to_vec())
  );

  // Drain local shard A and hand it over to NODE_REMOTE at a higher epoch.
  env.mgr1.drain_shard(LOCAL_SHARD_A).await?;
  let mut lc2: LeaseCli = ShardLeaseClient::new(
    Rc::clone(&env.mgr2),
    PumpDriver {
      cluster: env.cluster.clone(),
      inner: env
        .cluster
        .driver(NODE_REMOTE)
        .ok_or("missing remote driver")?,
    },
  );
  let moved_grant = lc2.acquire(LOCAL_SHARD_A).await?;
  let new_topo = build_topo(&[moved_grant, env.grants[1], env.grants[2]])?;
  let _ = env.client.install_snapshot(&new_topo.snapshot())?;

  // Old leased txn bound to NODE_LOCAL epoch must fail closed after shard migration.
  assert!(leased_txn.get(&k0, None).await.is_err());

  let moved_fence = env.backend.shard_fence(&k0)?;
  assert_eq!(moved_fence.owner, NODE_REMOTE);
  let _ = env
    .backend
    .write_batch(
      &[moved_fence],
      &[WriteItem {
        key: k0.clone(),
        op: WriteOp::Put(b"migrated-k0".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;

  let rpc_before = env.client.remote_rpc_cnt();
  assert_eq!(
    env.backend.get(&k0, None, None).await?,
    Some(b"migrated-k0".to_vec())
  );
  assert!(env.client.remote_rpc_cnt() > rpc_before);

  let mixed = env
    .backend
    .batch_get_unpinned_fast(&[&k0, &k1], None)
    .await?;
  assert_eq!(
    mixed,
    vec![Some(b"migrated-k0".to_vec()), Some(b"base-k1".to_vec())]
  );
  Ok(())
}

#[hio::test]
async fn wave2_local_primary_bypass_expired_lease_fails_closed() -> TestResult {
  let now_ms = Rc::new(Cell::new(10_000));
  let env = BypassEnv::start("expired-lease", Some(Rc::clone(&now_ms))).await?;
  let k0 = env.find_key_for_shard(b'f', LOCAL_SHARD_A)?;
  let f0 = env.backend.shard_fence(&k0)?;
  let _ = env
    .backend
    .write_batch(
      &[f0],
      &[WriteItem {
        key: k0.clone(),
        op: WriteOp::Put(b"live-k0".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;

  let leased_txn = env.backend.begin(None).await?;
  assert_eq!(leased_txn.get(&k0, None).await?, Some(b"live-k0".to_vec()));

  // Expire local lease while ClusterRouter still points to NODE_LOCAL.
  now_ms.set(10_000 + 120_000);
  assert!(matches!(
    env.backend.shard_fence(&k0),
    Err(KvErr::StaleEpoch { .. })
  ));
  assert!(matches!(
    env
      .backend
      .write_batch(
        &[f0],
        &[WriteItem {
          key: k0.clone(),
          op: WriteOp::Put(b"expired-write".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await,
    Err(KvErr::StaleEpoch { .. })
  ));
  assert!(leased_txn.get(&k0, None).await.is_err());
  Ok(())
}

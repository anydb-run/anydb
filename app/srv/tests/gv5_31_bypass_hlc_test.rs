//! Regression tests for GV5_31: rejected `admit_read` on local-primary bypass paths
//! (`admit_unregistered_local` and `ensure_local_lease_on_core`) must not advance local HLC.
#![cfg(all(feature = "role-kv", feature = "role-obj"))]
#![recursion_limit = "256"]

use core::{
  cell::Cell,
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};
use std::{
  env,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{KvCoverageMember, KvLocalStore, KvRpcClient, ShardKvStore};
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
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_type::{COLOCATION_KEY_TAG, DeadlineMs, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::{
  bootstrap::ListenerHandle,
  kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
  node_kv::{KvNodeMesh, NodeShardMgr},
  obj_adapter::{LocalDiskObj, NodeObjStore},
};
use hio::{PlatDriver, current_driver};
use hio_cache::{HybridCfg, RegionCfg};
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type LeaseCli = ShardLeaseClient<NodeObjStore, PlatDriver, HybridCache<PlatDriver>, PumpDriver>;
type LocalStoreRc = Rc<ShardKvStore<NodeObjStore, PlatDriver>>;

const SHARD_CNT: u32 = 2;
const SHARD_A: ShardId = ShardId(0);
const SHARD_B: ShardId = ShardId(1);
const NODE_LOCAL: NodeId = NodeId(1);
const MGR_NOW_MS: u64 = 10_000;

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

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

fn next_dir(tag: &str) -> TestResult<PathBuf> {
  let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed) + 1;
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-gv5-31-bypass-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn make_mgr(dir: &Path, clock_ms: Rc<Cell<u64>>) -> TestResult<NodeShardMgr> {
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
  let mgr =
    ShardMgr::new(NODE_LOCAL, 60_000, obj_store, cache, HotCfg::default())?.with_clock_ms(clock_ms);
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
  let eps = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?;
  topo.join_member(NODE_LOCAL, 1, eps, NodeRoleMask::DATA, DeadlineMs(1))?;
  topo.activate_member(NODE_LOCAL, 1, NodeRoleMask::DATA, DeadlineMs(11))?;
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

struct BypassHlcEnv {
  dir: PathBuf,
  stop: Shutdown,
  _cluster: MemConsensusCluster,
  mgr: NodeShardMgr,
  local_store: LocalStoreRc,
  grant_a: LeaseGrant,
  grant_b: LeaseGrant,
  client: Rc<KvRpcClient<PlatDriver, NodeLocalKv>>,
  backend: NodeKvBackend,
  ctrl_tasks: Vec<ListenerHandle>,
}

impl Drop for BypassHlcEnv {
  fn drop(&mut self) {
    self.stop.trigger();
    for task in self.ctrl_tasks.drain(..) {
      task.abort();
    }
    let _ = fs::remove_dir_all(&self.dir);
  }
}

impl BypassHlcEnv {
  async fn start(tag: &str) -> TestResult<Self> {
    let dir = next_dir(tag)?;
    let stop = Shutdown::new();
    let cluster = MemConsensusCluster::new(&[NODE_LOCAL, NodeId(2), NodeId(3)]);
    let drv = PumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NODE_LOCAL).ok_or("missing consensus peer")?,
    };
    let clock_ms = Rc::new(Cell::new(MGR_NOW_MS));
    let mgr = make_mgr(&dir.join("n1"), clock_ms).await?;
    let mut lc: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr), drv);

    let grant_a = lc.acquire(SHARD_A).await?;
    let grant_b = lc.acquire(SHARD_B).await?;
    let roster = CoverageRoster {
      coverage_ver: 1,
      member_li: vec![cov_member(NODE_LOCAL)],
    };
    mgr
      .set_coverage_roster(SHARD_A, grant_a.epoch, roster.clone())
      .await?;
    mgr
      .set_coverage_roster(SHARD_B, grant_b.epoch, roster)
      .await?;

    let mesh = KvNodeMesh::new(1, SHARD_CNT);
    let topo_h = mesh.topo().spawn_actor(&stop)?;
    let mesh_h = mesh.spawn_mesh_actor(&stop)?;
    mesh.register_shard_owner(SHARD_A.0, 0).await;
    mesh.register_shard_owner(SHARD_B.0, 0).await;
    let dispatch = mesh.dispatch_for_core(0, NODE_LOCAL, Rc::clone(&mgr))?;
    let local_store = Rc::clone(&dispatch.local_store);

    let topo = build_topo(&[grant_a, grant_b])?;
    let client = Rc::new(KvRpcClient::new(
      ClusterRouter::new(NODE_LOCAL, SHARD_CNT, topo)?,
      NodeLocalKv::Sharded(Box::new(dispatch)),
      Duration::from_secs(3),
      2,
    ));
    let remote = RemoteKvStore::new(Rc::clone(&client))?.with_coverage_member(KvCoverageMember {
      node_id: NODE_LOCAL.0,
      core_id: 0,
      keyspace_id: 0,
    });
    let backend = NodeKvBackend::remote(remote);

    Ok(Self {
      dir,
      stop,
      _cluster: cluster,
      mgr,
      local_store,
      grant_a,
      grant_b,
      client,
      backend,
      ctrl_tasks: vec![topo_h, mesh_h],
    })
  }

  fn find_key_for_shard(&self, prefix: u8, shard: ShardId) -> TestResult<Vec<u8>> {
    if prefix == COLOCATION_KEY_TAG {
      return Err("prefix reserved".into());
    }
    let now_ms = self.mgr.try_current_now_ms()?;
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
}

#[hio::test]
async fn gv5_31_rejected_bypass_admit_read_does_not_advance_local_hlc() -> TestResult {
  let env = BypassHlcEnv::start("admit-reject").await?;
  let key_a = env.find_key_for_shard(b'a', SHARD_A)?;
  let target = env.client.route_key(&key_a, MGR_NOW_MS)?;
  assert!(target.is_local);

  // Confirm `local_store` starts with HLC `last == ZERO` before any read/write.
  assert_eq!(
    env
      .local_store
      .local_commit_floor(SHARD_B, env.grant_b.epoch)?,
    HlcTs::ZERO
  );

  // Raise shard A's durable read floor above `read_ts`, while keeping `read_ts` within
  // `DEFAULT_MAX_DRIFT_MS` of system wall time so `observe_read_ts(read_ts)` would succeed
  // and pollute the HLC clock if invoked prior to `admit_read`.
  let wall_ms = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
  let floor_ts = HlcTs::new(wall_ms + 250, 0);
  let rejected_ts = HlcTs::new(wall_ms + 150, 0);
  let admitted_ts = HlcTs::new(wall_ms + 300, 0);

  env
    .mgr
    .advance_read_floor(
      SHARD_A,
      env.grant_a.epoch,
      1,
      &[MemberSafeReport {
        member: cov_member(NODE_LOCAL),
        owner_epoch: env.grant_a.epoch,
        coverage_ver: 1,
        oldest_active_ts: None,
        safe_upper_ts: floor_ts,
        observed_at_ms: MGR_NOW_MS,
        ttl_ms: 5_000,
      }],
    )
    .await?;

  // 1. Unregistered local bypass (`admit_unregistered_local`): must fail with
  // `KvErr::SnapshotTooOld` without advancing `local_store` HLC.
  let unreg_err = env
    .backend
    .batch_get_unpinned_at(&[key_a.as_slice()], rejected_ts, None)
    .await
    .expect_err("unregistered bypass read below floor must reject");
  assert_eq!(unreg_err, KvErr::SnapshotTooOld);
  assert_eq!(
    env
      .local_store
      .local_commit_floor(SHARD_B, env.grant_b.epoch)?,
    HlcTs::ZERO
  );

  // 2. Leased local bypass (`ensure_local_lease_on_core`): must fail with
  // `KvErr::SnapshotTooOld` without advancing `local_store` HLC.
  let leased_err = env
    .backend
    .get_versioned(&key_a, Some(rejected_ts), None)
    .await
    .expect_err("leased bypass read below floor must reject");
  assert_eq!(leased_err, KvErr::SnapshotTooOld);
  assert_eq!(
    env
      .local_store
      .local_commit_floor(SHARD_B, env.grant_b.epoch)?,
    HlcTs::ZERO
  );

  // 3. Positive control: an admitted read at `admitted_ts >= floor_ts` succeeds and
  // observes `admitted_ts` into `local_store`'s HLC clock.
  let vals = env
    .backend
    .batch_get_unpinned_at(&[key_a.as_slice()], admitted_ts, None)
    .await?;
  assert_eq!(vals, vec![None]);
  assert!(
    env
      .local_store
      .local_commit_floor(SHARD_B, env.grant_b.epoch)?
      >= admitted_ts,
    "admitted read must advance local_store HLC to at least admitted_ts"
  );
  Ok(())
}

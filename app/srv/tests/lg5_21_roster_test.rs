//! Regression tests for `LG5_21`: unified reader coverage roster assembly
//! and monotonic version installation.

#![cfg(all(feature = "role-obj", feature = "role-kv"))]

use std::{
  env, error, fs,
  net::SocketAddr,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_cluster_topo::TopoSnapshot;
use anydb_kv_shard::{CoverageMember, HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, MemberInfo, MemberState, NodeRoleMask,
  ProposalTicket, Slot,
};
use anydb_spi_type::{
  DeadlineMs, Epoch, Locality, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId, TopoVer,
};
use anydb_srv::server::{
  node_kv::{NodeShardMgr, build_roster_members, install_shard_coverage_roster},
  obj_adapter::{LocalDiskObj, NodeObjStore},
};
use hio::{Runtime, current_driver};
use hio_cache::{HybridCfg, RegionCfg};

type TestResult = Result<(), Box<dyn error::Error>>;

struct TempDir(PathBuf);

impl TempDir {
  fn create(tag: &str) -> Result<Self, Box<dyn error::Error>> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = env::temp_dir().join(format!("anydb-lg5-21-{tag}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn member(
  id: u64,
  state: MemberState,
  roles: NodeRoleMask,
  ready_roles: NodeRoleMask,
) -> Result<MemberInfo, Box<dyn error::Error>> {
  let addr: SocketAddr = format!("127.0.0.1:{}", 7000 + id).parse()?;
  let endpoint_li = NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL)
    .map_err(|e| format!("{e:?}"))?;
  Ok(MemberInfo {
    id: NodeId::new(id),
    incarnation: 1,
    locality: Locality::default(),
    endpoint_li,
    state,
    roles,
    ready_roles,
    ver: TopoVer::new(1),
    last_seen_ms: DeadlineMs::new(1),
  })
}

fn empty_snap(member_li: Vec<MemberInfo>) -> TopoSnapshot {
  TopoSnapshot {
    ver: TopoVer::new(1),
    tombstone_gc_ver: TopoVer::new(0),
    ring: None,
    member_li,
    shard_override_li: Vec::new(),
    shard_tombstone_li: Vec::new(),
    prefix_override_li: Vec::new(),
    prefix_tombstone_li: Vec::new(),
    shard_max_epoch_li: Vec::new(),
  }
}

fn node_ids(members: &[CoverageMember]) -> Vec<u64> {
  members.iter().map(|m| m.node_id.0).collect()
}

async fn make_shard_mgr(dir: &Path, node: NodeId) -> Result<NodeShardMgr, Box<dyn error::Error>> {
  let disk = DiskObjStore::open(DiskCfg::new(dir.join("obj"))).await?;
  let obj_store = NodeObjStore::Local(LocalDiskObj::new(disk), None);
  let mut region_cfg = RegionCfg::new(dir.join("cache"), 4, 4 * 1024 * 1024);
  region_cfg.direct = false;
  region_cfg.fixed_buf_slots = 16;
  let region = open_region_cache(current_driver(), region_cfg).await?;
  let cache = HybridCache::with_cfg(
    HybridCfg::new(4 * 1024 * 1024),
    region,
    HybridAdmit::default(),
  );
  Ok(Rc::new(ShardMgr::new(
    node,
    5_000,
    obj_store,
    cache,
    HotCfg::default(),
  )?))
}

#[test]
fn lg5_21_build_roster_members_is_order_independent_deduped_and_filters_down() -> TestResult {
  let local = NodeId::new(2);
  let snap_a = empty_snap(vec![
    member(
      5,
      MemberState::Active,
      NodeRoleMask::EMPTY,
      NodeRoleMask::QUERY,
    )?,
    member(
      2,
      MemberState::Active,
      NodeRoleMask::DATA,
      NodeRoleMask::DATA,
    )?,
    member(3, MemberState::Down, NodeRoleMask::DATA, NodeRoleMask::DATA)?,
    member(
      1,
      MemberState::Active,
      NodeRoleMask::DATA,
      NodeRoleMask::EMPTY,
    )?,
    member(
      4,
      MemberState::Active,
      NodeRoleMask::WITNESS,
      NodeRoleMask::WITNESS,
    )?,
    member(
      2,
      MemberState::Active,
      NodeRoleMask::QUERY,
      NodeRoleMask::QUERY,
    )?,
  ]);
  let mut snap_b = snap_a.clone();
  snap_b.member_li.reverse();

  let out_a = build_roster_members(local, &snap_a);
  let out_b = build_roster_members(local, &snap_b);
  assert_eq!(out_a, out_b);
  assert_eq!(node_ids(&out_a), vec![1, 2, 5]);
  Ok(())
}

struct AutoPumpDriver {
  cluster: MemConsensusCluster,
  inner: MemConsensusDriver,
}

impl ConsensusDriver for AutoPumpDriver {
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

#[test]
fn lg5_21_install_shard_coverage_roster_advances_version_and_surfaces_err() -> TestResult {
  let dir = TempDir::create("mgr")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let n1 = NodeId::new(1);
    let shard = ShardId::new(7);
    let mgr = make_shard_mgr(dir.path(), n1).await?;
    let cluster = MemConsensusCluster::new(&[n1, NodeId::new(2), NodeId::new(3)]);
    let mut client = ShardLeaseClient::new(
      Rc::clone(&mgr),
      AutoPumpDriver {
        cluster: cluster.clone(),
        inner: cluster
          .driver(n1)
          .ok_or("missing consensus driver for node 1")?,
      },
    );
    let grant = client.acquire(shard).await?;
    let members = vec![CoverageMember {
      node_id: n1,
      core_id: 0,
      keyspace_id: 0,
    }];

    // 1. No active or inherited coverage: starts at version 1.
    install_shard_coverage_roster(&mgr, shard, grant.epoch, members.clone()).await?;
    assert_eq!(
      mgr.active_coverage(shard, grant.epoch)?.map(|(v, _)| v),
      Some(1)
    );

    // 2. Active coverage exists: increments 1 -> 2.
    install_shard_coverage_roster(&mgr, shard, grant.epoch, members.clone()).await?;
    assert_eq!(
      mgr.active_coverage(shard, grant.epoch)?.map(|(v, _)| v),
      Some(2)
    );

    // 3. Stale epoch write fails and surfaces the underlying error.
    let stale = Epoch::new(grant.epoch.get().saturating_add(100));
    let err = install_shard_coverage_roster(&mgr, shard, stale, members.clone()).await;
    assert!(err.is_err());

    // 4. Reacquiring on a fresh ShardMgr inherits coverage version 2 and advances to 3.
    // Revoke and take over on node 2 whose mock consensus event queue still starts at slot 0,
    // because MemConsensusDriver drains events destructively per node.
    client.revoke(grant).await?;
    drop(client);
    drop(mgr);
    let n2 = NodeId::new(2);
    let mgr2 = make_shard_mgr(dir.path(), n2).await?;
    let mut client2 = ShardLeaseClient::new(
      Rc::clone(&mgr2),
      AutoPumpDriver {
        cluster: cluster.clone(),
        inner: cluster
          .driver(n2)
          .ok_or("missing consensus driver for node 2")?,
      },
    );
    let grant2 = client2.acquire(shard).await?;
    assert!(grant2.epoch.get() > grant.epoch.get());
    assert_eq!(
      mgr2
        .inherited_coverage(shard, grant2.epoch)?
        .map(|(v, _)| v),
      Some(2)
    );
    install_shard_coverage_roster(&mgr2, shard, grant2.epoch, members).await?;
    assert_eq!(
      mgr2.active_coverage(shard, grant2.epoch)?.map(|(v, _)| v),
      Some(3)
    );
    Ok(())
  }))
}

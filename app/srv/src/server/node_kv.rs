//! Per-core `ShardMgr` lease lifecycle, cross-core bounded mailbox KV dispatch, and RPC serving (`P02` + `IF87` + `IF89`).

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
use {
  core::{cell::RefCell, time::Duration},
  std::{collections::BTreeMap, fs},
  anydb_cache_hybrid::{HybridCache, TinyLfuAdmission, open_region_cache},
  anydb_cluster_route::ClusterRouter,
  anydb_cluster_topo::{NodeRoleMask, TopoView},
  anydb_kv_rpc::{KvRpcClient, ShardKvStore},
  anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr},
  anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi},
  anydb_spi_obj::{ListPageReq, ObjStore},
  anydb_spi_type::ShardId,
  hio::{Either, select, time::sleep, try_spawn_local_in},
  hio_cache::{HybridCfg, RegionCfg},
  hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc},
};
use std::rc::Rc;

use anydb_net::Shutdown;

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
pub use super::node_kv_dispatch::NodeCoreKvDispatch;
#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
use super::node_kv_dispatch::{
  CoreKvCmd, KvMeshCmd, LeaseRenewArgs, serve_core_kv_cmd, spawn_kv_mesh_actor,
  spawn_kv_rpc_server, spawn_lease_renew_loop, spawn_shard_ctrl_router,
};
#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
use super::{
  kv_adapter::NodeLocalKv,
  node::{now_ms, service_peer_addr},
  node_topo::{
    MemberUpdate, NodeShardCtrlCmd, NodeTopoCoord, TopoAnnounceReq, TrackedPeers,
    WireShardGrant, announce_to_seeds, bind_client_ep_for, sync_peer_pool, target_for_kv_client,
  },
  sched::BACKGROUND_GROUP,
};
use super::{
  bootstrap::ListenerHandle,
  kv_adapter::{NodeKvBackend, RemoteKvStore},
  node_topo::{build_remote_kv_client, spawn_topo_sync_loops, TopoSyncArgs},
  node_witness::{WitnessRelayMesh, cluster_spi_node_id},
};
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use super::obj_adapter::NodeObjStore;
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
};

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
pub(super) const DEFAULT_LEASE_TTL_MS: u64 = 5_000;
#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
const DEFAULT_VIRTUAL_SHARD_CNT: u32 = 1024;

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
pub enum CoreLeaseCmd {
  Drain { shard_id: u64, reply: MAsyncTx<mpmc::One<Result<u64>>> },
  Acquire { shard_id: u64, reply: MAsyncTx<mpmc::One<Result<u64>>> },
}

/// Bundled per-core boot arguments for [`boot_node_kv_with_mesh`].
pub struct NodeKvBootOpts {
  pub node_id: u32,
  pub core_idx: usize,
  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  pub obj: Option<NodeObjStore>,
  pub mesh: Option<KvNodeMesh>,
}

/// Cross-core shard-ownership, witness relay, and RPC mailbox mesh created once per topology boot.
#[derive(Clone)]
pub struct KvNodeMesh {
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  pub(crate) total_cores: usize,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  pub(crate) incarnation: u64,
  pub(crate) witness: WitnessRelayMesh,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  pub(crate) topo: NodeTopoCoord,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  mesh_tx: MAsyncTx<mpmc::Ring<KvMeshCmd>>,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  mesh_rx: MAsyncRx<mpmc::Ring<KvMeshCmd>>,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  mesh_stopped_tx_slot: MAsyncRx<mpmc::One<CloseHandle<mpmc::Null>>>,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  mesh_stopped_rx: MAsyncRx<mpmc::Null>,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  kv_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreKvCmd>>>,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  kv_rx_li: Vec<MAsyncRx<mpmc::Ring<CoreKvCmd>>>,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  pub(super) ctrl_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreLeaseCmd>>>,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  pub(super) ctrl_rx_li: Vec<MAsyncRx<mpmc::Ring<CoreLeaseCmd>>>,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  pub(super) shard_ctrl_tx: MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>,
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  pub(super) shard_ctrl_rx: MAsyncRx<mpmc::Ring<NodeShardCtrlCmd>>,
}

impl KvNodeMesh {
  /// Allocates bounded cross-core witness & KV forwarding channels for `total_cores`.
  #[must_use]
  pub fn new(total_cores: usize, shard_count_hint: u32) -> Self {
    let cores = total_cores.max(1);
    #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
    let (kv_tx_li, kv_rx_li, ctrl_tx_li, ctrl_rx_li) = {
      let (mut kt, mut kr, mut ct, mut cr) = (
        Vec::with_capacity(cores),
        Vec::with_capacity(cores),
        Vec::with_capacity(cores),
        Vec::with_capacity(cores),
      );
      for _ in 0..cores {
        let (ktx, krx) = mpmc::bounded_async(128);
        let (ctx, crx) = mpmc::bounded_async(16);
        kt.push(ktx);
        kr.push(krx);
        ct.push(ctx);
        cr.push(crx);
      }
      (kt, kr, ct, cr)
    };
    #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
    let ((mesh_tx, mesh_rx), (shard_ctrl_tx, shard_ctrl_rx), (stx, mesh_stopped_rx)) =
      (mpmc::bounded_async(256), mpmc::bounded_async(16), mpmc::null_async());
    #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
    let mesh_stopped_tx_slot = {
      let (slot_tx, slot_rx) = mpmc::one_async();
      let _ = slot_tx.try_send(stx);
      slot_rx
    };
    #[cfg(not(all(feature = "role-kv", feature = "role-consensus")))]
    let _ = shard_count_hint;
    Self {
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      total_cores: cores,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      incarnation: now_ms().max(1),
      witness: WitnessRelayMesh::new(cores),
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      topo: NodeTopoCoord::new(shard_count_hint.max(1)),
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      mesh_tx,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      mesh_rx,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      mesh_stopped_tx_slot,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      mesh_stopped_rx,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      kv_tx_li,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      kv_rx_li,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      ctrl_tx_li,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      ctrl_rx_li,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      shard_ctrl_tx,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      shard_ctrl_rx,
    }
  }

  /// Returns the witness control channel sender for wiring into [`crate::admin::http::AdminState`].
  #[must_use]
  pub fn witness_ctrl_tx(&self) -> super::node_witness::WitnessCtrlTx {
    self.witness.ctrl_tx()
  }

  /// Returns a reference to the shared consensus witness relay hub.
  #[must_use]
  pub fn witness(&self) -> &WitnessRelayMesh {
    &self.witness
  }

  /// Returns the shard control channel sender (`Drain` / `Acquire`).
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  #[must_use]
  pub fn shard_ctrl_tx(&self) -> MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>> {
    self.shard_ctrl_tx.clone()
  }

  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  pub(super) async fn register_shard_owner(&self, shard_id: u64, core_idx: usize) {
    let _ = self.mesh_tx.send(KvMeshCmd::RegisterShard { shard_id, core_idx }).await;
  }

  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  pub(super) async fn remove_shard_owner(&self, shard_id: u64) {
    let _ = self.mesh_tx.send(KvMeshCmd::RemoveShard { shard_id }).await;
  }

  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  pub(super) async fn lookup_shard_owner(&self, shard_id: u64) -> Option<usize> {
    let (reply, rx) = mpmc::one_async();
    if !matches!(
      select(self.mesh_stopped_rx.recv(), self.mesh_tx.send(KvMeshCmd::LookupShard { shard_id, reply })).await,
      Either::Right(Ok(()))
    ) {
      return None;
    }
    match select(self.mesh_stopped_rx.recv(), rx.recv()).await {
      Either::Right(Ok(owner)) => owner,
      Either::Left(_) | Either::Right(Err(_)) => None,
    }
  }

  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  async fn mark_core_ready(&self) {
    let _ = select(self.mesh_stopped_rx.recv(), self.mesh_tx.send(KvMeshCmd::MarkCoreReady)).await;
  }

  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  async fn wait_all_cores_ready(&self, stop: &Shutdown) {
    if stop.hit() {
      return;
    }
    let (reply, rx) = mpmc::one_async();
    if matches!(
      select(self.mesh_stopped_rx.recv(), self.mesh_tx.send(KvMeshCmd::WaitAllReady { reply })).await,
      Either::Right(Ok(()))
    ) {
      let _ = select(stop.wait(), select(self.mesh_stopped_rx.recv(), rx.recv())).await;
    }
  }
}

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
fn host_mem_bytes() -> Option<u64> {
  let raw = fs::read_to_string("/proc/meminfo").ok()?;
  let mut avail_kb = None;
  let mut total_kb = None;
  for line in raw.lines() {
    if let Some(rest) = line.strip_prefix("MemAvailable:") {
      avail_kb = rest.split_whitespace().next()?.parse::<u64>().ok();
      break;
    }
    if total_kb.is_none()
      && let Some(rest) = line.strip_prefix("MemTotal:")
    {
      total_kb = rest.split_whitespace().next()?.parse::<u64>().ok();
    }
  }
  avail_kb.or(total_kb).map(|kb| kb.saturating_mul(1024))
}

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
fn adaptive_cache_budget(cfg: &DaemonCfg, total_cores: usize) -> (usize, u64) {
  const MIB: u64 = 1024 * 1024;
  const GIB: u64 = 1024 * MIB;
  let cores = total_cores.max(1) as u64;
  let ram_budget = host_mem_bytes()
    .map(|bytes| bytes / 4 / cores)
    .unwrap_or_else(|| {
      u64::try_from(cfg.engine.work_mem)
        .unwrap_or(64 * MIB)
        .saturating_mul(4)
    });
  let dram_cap = usize::try_from(ram_budget.clamp(64 * MIB, 2 * GIB)).unwrap_or(64 * 1024 * 1024);
  let zone_bytes = u64::try_from(dram_cap)
    .unwrap_or(64 * MIB)
    .clamp(32 * MIB, 512 * MIB);
  (dram_cap, zone_bytes)
}

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
async fn discover_persisted_shards(obj: &NodeObjStore) -> Vec<u64> {
  let mut found = Vec::new();
  let mut start_after = None;
  loop {
    let Ok(page) = obj
      .list_page(&ListPageReq {
        prefix: Box::from("shard/"),
        start_after,
        limit: 256,
      })
      .await
    else {
      break;
    };
    for meta in &page.item_li {
      if let Some(rest) = meta.key.as_str().strip_prefix("shard/")
        && let Some((id_str, _)) = rest.split_once('/')
        && let Ok(sid) = id_str.parse::<u64>()
        && !found.contains(&sid)
      {
        found.push(sid);
      }
    }
    if !page.truncated || page.next_cursor.is_none() {
      break;
    }
    start_after = page.next_cursor;
  }
  found
}

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
async fn resolve_shard_plan(
  cfg: &DaemonCfg,
  node_id: u32,
  obj: &NodeObjStore,
) -> (u32, Vec<u64>, Option<(usize, usize)>) {
  let shard_count = cfg.node.shard_count.unwrap_or(DEFAULT_VIRTUAL_SHARD_CNT).max(1);
  if cfg.node.consensus_learner {
    return (shard_count, Vec::new(), None);
  }
  if let Some(ref init_li) = cfg.node.init_shard_li {
    return (shard_count, init_li.clone(), None);
  }
  let mut peers: Vec<u32> = cfg.node.consensus_peer_li.iter().map(|(id, _)| *id).collect();
  if !peers.contains(&node_id) {
    peers.push(node_id);
  }
  peers.sort_unstable();
  peers.dedup();
  let node_cnt = peers.len().max(1);
  let rank = peers.iter().position(|id| *id == node_id).unwrap_or(0);
  // Lazy shard opening: reopen persisted held shards on this node, or open one bootstrap shard on fresh boot.
  let persisted: Vec<u64> = discover_persisted_shards(obj)
    .await
    .into_iter()
    .filter(|sid| *sid < u64::from(shard_count) && ((*sid as usize) % node_cnt) == rank)
    .collect();
  if !persisted.is_empty() {
    return (shard_count, persisted, Some((rank, node_cnt)));
  }
  let seed_shard = u64::try_from(rank).unwrap_or(0) % u64::from(shard_count);
  (shard_count, vec![seed_shard], Some((rank, node_cnt)))
}

fn requires_kv_backend(cfg: &DaemonCfg, roles: ResolvedRoles) -> bool {
  roles.sql
    || roles.s3
    || roles.compact
    || roles.worker
    || roles.cron
    || (roles.dns && cfg.conf_dir.join("dns.nt").exists())
    || (roles.mail && cfg.conf_dir.join("mail.nt").exists())
}

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
async fn acquire_with_startup_retry<O, D, C, W>(
  lease_client: &mut ShardLeaseClient<O, D, C, W>,
  shard: ShardId,
  stop: &Shutdown,
) -> Result<LeaseGrant>
where
  O: anydb_spi_obj::ObjStore + Clone,
  C: anydb_spi_cache::BlockCache + Clone,
  W: anydb_spi_cluster::ConsensusDriver,
{
  let mut attempt = 0_u8;
  loop {
    attempt = attempt.saturating_add(1);
    match lease_client.acquire(shard).await {
      Ok(grant) => return Ok(grant),
      Err(DriverErr::NoQuorum) if attempt < 15 && !stop.hit() => {
        if matches!(select(stop.wait(), sleep(Duration::from_millis(100))).await, Either::Left(())) {
          return Err(Error::Server(String::from("shard lease acquisition interrupted by shutdown")));
        }
      }
      Err(err) => {
        return Err(Error::Server(format!("shard `{}` witness lease acquire failed: {err}", shard.0)));
      }
    }
  }
}

/// Boots per-core `ShardMgr`, real `ShardLeaseClient` witness leases, `KvRpcServer`, and remote routing (`P02` + `IF87` + `IF89`).
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub async fn boot_node_kv(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  core_idx: usize,
  obj: Option<NodeObjStore>,
  stop: &Shutdown,
) -> Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)> {
  boot_node_kv_with_mesh(cfg, roles, NodeKvBootOpts { node_id, core_idx, obj, mesh: None }, stop).await
}

/// Boots per-core `ShardMgr`, real `ShardLeaseClient` witness leases, `KvRpcServer`, and remote routing (`P02` + `IF87` + `IF89`).
#[cfg(not(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
)))]
pub async fn boot_node_kv(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  core_idx: usize,
  stop: &Shutdown,
) -> Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)> {
  boot_node_kv_with_mesh(cfg, roles, NodeKvBootOpts { node_id, core_idx, mesh: None }, stop).await
}

/// Boots per-core KV storage or remote client wired to a shared [`KvNodeMesh`] (`IF87` + `IF89`).
pub async fn boot_node_kv_with_mesh(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  opts: NodeKvBootOpts,
  stop: &Shutdown,
) -> Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)> {
  let NodeKvBootOpts {
    node_id,
    core_idx,
    #[cfg(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ))]
    obj,
    mesh: mesh_opt,
  } = opts;
  let mut handles = Vec::new();
  let spi_node = cluster_spi_node_id(node_id)?;

  if roles.kv {
    #[cfg(not(feature = "role-kv"))]
    {
      #[cfg(any(
        feature = "role-obj",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      ))]
      let _ = obj;
      let _ = (cfg, core_idx, mesh_opt, stop, spi_node, &mut handles);
      return Err(Error::Invalid(String::from("role-kv requested without role-kv compiled")));
    }
    #[cfg(all(feature = "role-kv", not(feature = "role-consensus")))]
    {
      let _ = (cfg, core_idx, obj, mesh_opt, stop, spi_node, &mut handles);
      return Err(Error::Invalid(String::from(
        "role-kv requires role-consensus compiled for real ShardLeaseClient quorum",
      )));
    }
    #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
    {
      let mesh = mesh_opt.unwrap_or_else(|| KvNodeMesh::new(1, 1));
      if core_idx == 0 {
        handles.push(mesh.topo.spawn_actor(stop)?);
        handles.push(spawn_kv_mesh_actor(
          mesh.total_cores,
          mesh.mesh_rx.clone(),
          mesh.mesh_stopped_tx_slot.try_recv().ok(),
          stop,
        )?);
      }
      if stop.hit() {
        return Ok((None, handles));
      }
      let obj_store = obj.ok_or_else(|| {
        Error::Invalid(String::from("role-kv requires a configured local or remote ObjStore"))
      })?;
      let base_dir = cfg
        .engine
        .data_dir
        .as_ref()
        .ok_or_else(|| Error::Invalid(String::from("role-kv requires data_dir for region cache")))?;
      let cache_dir = base_dir.join(format!("cache-core-{core_idx}"));
      let (dram_cap, zone_bytes) = adaptive_cache_budget(cfg, mesh.total_cores);
      let mut region_cfg = RegionCfg::new(cache_dir, 4, zone_bytes);
      region_cfg.direct = true;
      region_cfg.fixed_buf_slots = 64;
      let driver = hio::current_driver();
      let region = open_region_cache(driver, region_cfg)
        .await
        .map_err(|err| Error::Server(format!("region cache open failed: {err}")))?;
      let admission = Rc::new(TinyLfuAdmission::new((dram_cap / 4096).max(1024)));
      let cache = HybridCache::with_cfg(HybridCfg::new(dram_cap), region, obj_store.clone(), admission);
      let mgr = Rc::new(
        ShardMgr::new(spi_node, DEFAULT_LEASE_TTL_MS, obj_store.clone(), cache, HotCfg::default())
          .map_err(|err| Error::Server(format!("ShardMgr init failed: {err}")))?,
      );
      let proxy = mesh
        .witness
        .core_proxy(core_idx)
        .ok_or_else(|| Error::Invalid(format!("missing witness proxy slot for core {core_idx}")))?;
      let mut lease_client = ShardLeaseClient::new(Rc::clone(&mgr), proxy)
        .with_quorum_timeout(Duration::from_secs(3));

      let (mut shard_count, node_shards, lazy_shard_owner) = resolve_shard_plan(cfg, node_id, &obj_store).await;
      if stop.hit() {
        return Ok((None, handles));
      }
      if !cfg.node.kv_peer_li.is_empty()
        && cfg.node.consensus_learner
        && let Ok((remote_sc, remote_snap)) =
          super::node_topo::fetch_snapshot_from_seeds(&cfg.node.kv_peer_li, core_idx).await
      {
        shard_count = remote_sc;
        mesh.topo.merge_snapshot(remote_sc, remote_snap).await;
      }
      mesh.topo.set_shard_count(shard_count).await;
      if let Some(peer_base) = cfg.node.peer_listen {
        let kv_addr = service_peer_addr(peer_base, 0).to_string();
        mesh
          .topo
          .upsert_member(MemberUpdate {
            id: spi_node,
            incarnation: mesh.incarnation,
            addr: kv_addr,
            roles: NodeRoleMask::DATA,
            ready_roles: NodeRoleMask::DATA,
            active: true,
          })
          .await;
      }

      let my_shards: Vec<u64> = node_shards
        .into_iter()
        .enumerate()
        .filter(|(idx, _)| (idx % mesh.total_cores) == core_idx)
        .map(|(_, sid)| sid)
        .collect();
      let mut grants: BTreeMap<u64, LeaseGrant> = BTreeMap::new();
      for sid in my_shards {
        let grant = match acquire_with_startup_retry(&mut lease_client, ShardId::new(sid), stop).await {
          Ok(g) => g,
          Err(_) if stop.hit() => return Ok((None, handles)),
          Err(err) => return Err(err),
        };
        mesh.register_shard_owner(sid, core_idx).await;
        mesh.topo.upsert_shard_grant(grant.shard, grant.owner, grant.epoch).await;
        grants.insert(sid, grant);
      }
      mesh.mark_core_ready().await;
      if core_idx == 0 && mesh.total_cores > 1 {
        mesh.wait_all_cores_ready(stop).await;
      }
      if stop.hit() {
        return Ok((None, handles));
      }

      let local_srv = ShardKvStore::new(Rc::clone(&mgr));
      let dispatch = NodeCoreKvDispatch {
        local_core: core_idx,
        total_cores: mesh.total_cores,
        lazy_shard_owner,
        local_store: Rc::new(local_srv),
        mesh_tx: mesh.mesh_tx.clone(),
        mesh_stopped_rx: mesh.mesh_stopped_rx.clone(),
        kv_tx_li: mesh.kv_tx_li.clone(),
        ctrl_tx_li: mesh.ctrl_tx_li.clone(),
      };

      if mesh.total_cores > 1 {
        let kv_rx = mesh.kv_rx_li[core_idx].clone();
        let store_ref = Rc::clone(&dispatch.local_store);
        let mb_stop = stop.clone();
        let h = try_spawn_local_in(BACKGROUND_GROUP, async move {
          loop {
            match select(mb_stop.wait(), kv_rx.recv()).await {
              Either::Left(()) | Either::Right(Err(_)) => break,
              Either::Right(Ok(cmd)) => serve_core_kv_cmd(&store_ref, cmd).await,
            }
          }
          while let Ok(cmd) = kv_rx.try_recv() {
            drop(cmd);
          }
          Ok(())
        })
        .map_err(|err| Error::Server(format!("failed to spawn core kv mailbox loop: {err}")))?;
        handles.push(h);
      }

      let renew_h = spawn_lease_renew_loop(
        LeaseRenewArgs {
          core_idx,
          spi_node,
          mesh: mesh.clone(),
          grants,
          lease_client,
          renew_seeds: cfg.node.kv_peer_li.clone(),
          renew_peer_listen: cfg.node.peer_listen,
        },
        stop,
      )?;
      handles.push(renew_h);

      if core_idx == 0 {
        handles.push(spawn_shard_ctrl_router(&mesh, stop)?);

        if !cfg.node.kv_peer_li.is_empty()
          && let Some(peer_base) = cfg.node.peer_listen
        {
          let (_, _, snap) = match mesh.topo.build_snapshot().await {
            Ok(res) => res,
            Err(_) if stop.hit() => return Ok((None, handles)),
            Err(err) => return Err(err),
          };
          let shard_li = snap
            .shard_override_li
            .iter()
            .filter(|(_, ov, _)| ov.owner == spi_node)
            .map(|(s, ov, _)| WireShardGrant { shard_id: s.0, owner: ov.owner.0, epoch: ov.epoch.0 })
            .collect();
          let req = TopoAnnounceReq {
            node_id: spi_node.0,
            incarnation: mesh.incarnation,
            addr: service_peer_addr(peer_base, 0).to_string(),
            role_bits: NodeRoleMask::DATA.raw(),
            shard_li,
          };
          if let Ok((sc, seed_snap)) = announce_to_seeds(&cfg.node.kv_peer_li, core_idx, &req).await {
            mesh.topo.merge_snapshot(sc, seed_snap).await;
          }
        }

        if let Some(peer_base) = cfg.node.peer_listen {
          handles.push(spawn_kv_rpc_server(core_idx, peer_base, dispatch.clone(), &mesh, stop)?);
        }
      }

      let (_, sc, snap) = match mesh.topo.build_snapshot().await {
        Ok(res) => res,
        Err(_) if stop.hit() => return Ok((None, handles)),
        Err(err) => return Err(err),
      };
      let mut router = ClusterRouter::new(spi_node, sc, TopoView::default())
        .map_err(|err| Error::Server(format!("ClusterRouter init failed: {err}")))?;
      let _ = router
        .install_snapshot(&snap)
        .map_err(|err| Error::Server(format!("ClusterRouter install_snapshot failed: {err}")))?;
      let client = Rc::new(
        KvRpcClient::new(router, NodeLocalKv::Sharded(dispatch), Duration::from_secs(5), 4)
          .with_topo_refresh_queue(),
      );
      let cli_target = target_for_kv_client(&snap, &cfg.node.kv_peer_li, cfg.node.peer_listen);
      let cli_ep = bind_client_ep_for(core_idx, cli_target)?;
      let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
      sync_peer_pool(&client, &cli_ep, spi_node, &tracked, &snap).await;
      let sync_handles = spawn_topo_sync_loops(
        TopoSyncArgs {
          client: Rc::clone(&client),
          ep: cli_ep,
          self_node: spi_node,
          seed_addrs: cfg.node.kv_peer_li.clone(),
          tracked,
          local_topo: Some(mesh.topo.clone()),
        },
        stop,
      )?;
      handles.extend(sync_handles);
      let store = RemoteKvStore::new(client)?;
      return Ok((Some(NodeKvBackend::remote(store)), handles));
    }
  }

  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  let _ = obj;
  let _ = mesh_opt;
  if !cfg.node.kv_peer_li.is_empty() {
    let (client, ep, tracked) = build_remote_kv_client(node_id, &cfg.node.kv_peer_li, core_idx).await?;
    let sync_handles = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep,
        self_node: spi_node,
        seed_addrs: cfg.node.kv_peer_li.clone(),
        tracked,
        local_topo: None,
      },
      stop,
    )?;
    handles.extend(sync_handles);
    let remote = RemoteKvStore::new(client)?;
    return Ok((Some(NodeKvBackend::remote(remote)), handles));
  }

  if requires_kv_backend(cfg, roles) {
    return Err(Error::Invalid(String::from(
      "role requires local role-kv or remote kv_peer_li endpoints",
    )));
  }

  Ok((None, handles))
}

//! Per-core `ShardMgr` lease lifecycle, remote `SVC_LEASE` client, and KV assembly (`P02` + `IF145` + `IF146` + `IF157` + `IF189`).

#[cfg(feature = "role-kv")]
use {
  core::{cell::RefCell, result::Result as CoreResult, time::Duration},
  std::{collections::BTreeMap, net::{IpAddr, Ipv4Addr, SocketAddr}, time::Instant},
  anydb_cache_hybrid::{HybridCache, TinyLfuAdmission, open_region_cache},
  anydb_cluster_route::ClusterRouter,
  anydb_cluster_topo::{TopoSnapshot, TopoView},
  anydb_kv_rpc::{KvRpcClient, ShardKvStore},
  anydb_kv_shard::{HotCfg, RemoteLeaseClient, ShardMgr},
  anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi, NodeRoleMask},
  anydb_spi_type::{Locality, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId},
  hio::{Either, select, time::sleep},
  hio_cache::{HybridCfg, RegionCfg},
  hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc},
  ihash::{HashMap, HashMapExt, HashSet, HashSetExt},
};
#[cfg(all(feature = "role-kv", target_os = "linux"))]
use std::fs;
use std::rc::Rc;

use anydb_net::Shutdown;

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
use super::node_witness::uses_local_witness;
#[cfg(feature = "role-kv")]
pub use super::node_kv_dispatch::NodeCoreKvDispatch;
#[cfg(feature = "role-kv")]
use super::{
  kv_adapter::NodeLocalKv,
  node_kv_dispatch::{
    CoreKvCmd, CoreRelCmd, KvMeshCmd, LeaseRenewArgs, NodeLeaseAuthority, RpcWitnessLeaseAuthority,
    spawn_core_kv_mailbox_loop, spawn_kv_mesh_actor, spawn_kv_rpc_server, spawn_lease_renew_loop,
    spawn_shard_ctrl_router,
  },
  node_topo::{
    MemberUpdate, NodeShardCtrlCmd, NodeTopoCoord, TopoAnnounceReq, TrackedPeers, WireShardGrant,
    allocate_incarnation_from_seeds, announce_to_seeds, bind_client_ep_for, sync_peer_pool,
    target_for_kv_client,
  },
};
use super::{
  bootstrap::ListenerHandle,
  kv_adapter::{NodeKvBackend, RemoteKvStore},
  node_topo::{TopoSyncArgs, build_remote_kv_client, spawn_topo_sync_loops},
  node_witness::{WitnessRelayMesh, cluster_spi_node_id},
};
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
use super::obj_adapter::NodeObjStore;
use crate::{config::DaemonCfg, error::{Error, Result}, role::ResolvedRoles};

#[cfg(feature = "role-kv")]
pub(super) const DEFAULT_LEASE_TTL_MS: u64 = 5_000;
#[cfg(feature = "role-kv")]
use super::node_topo::DEFAULT_VIRTUAL_SHARD_CNT;

/// Per-core lease control command (`IF158` fenced drain + acquire).
#[cfg(feature = "role-kv")]
pub enum CoreLeaseCmd {
  Drain { shard_id: u64, expected_owner: Option<u64>, expected_epoch: Option<u64>, reply: MAsyncTx<mpmc::One<Result<u64>>> },
  Acquire { shard_id: u64, reply: MAsyncTx<mpmc::One<Result<u64>>> },
}

#[cfg(feature = "role-kv")]
#[derive(Clone)]
struct CoreBootPlan { incarnation: u64, shard_count: u32, startup_shard_li: Vec<u64>, topo_seed_li: Vec<SocketAddr> }

/// Per-core KV cache budget computed once during startup planning (`IF185`).
#[cfg(feature = "role-kv")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheBudgetPlan {
  pub dram_cap: usize,
  pub zone_bytes: u64,
}

/// Bundled per-core boot arguments for [`boot_node_kv_with_mesh`].
pub struct NodeKvBootOpts {
  pub node_id: u32,
  pub core_idx: usize,
  #[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
  pub obj: Option<NodeObjStore>,
  pub mesh: Option<KvNodeMesh>,
}

/// Cross-core shard-ownership, witness relay, and RPC mailbox mesh created once per topology boot.
#[derive(Clone)]
pub struct KvNodeMesh {
  #[cfg(feature = "role-kv")]
  pub(crate) total_cores: usize,
  pub(crate) witness: WitnessRelayMesh,
  #[cfg(feature = "role-kv")]
  pub(crate) topo: NodeTopoCoord,
  #[cfg(feature = "role-kv")]
  mesh_tx: MAsyncTx<mpmc::Ring<KvMeshCmd>>,
  #[cfg(feature = "role-kv")]
  mesh_rx: MAsyncRx<mpmc::Ring<KvMeshCmd>>,
  #[cfg(feature = "role-kv")]
  mesh_stopped_tx_slot: MAsyncRx<mpmc::One<CloseHandle<mpmc::Null>>>,
  #[cfg(feature = "role-kv")]
  mesh_stopped_rx: MAsyncRx<mpmc::Null>,
  #[cfg(feature = "role-kv")]
  kv_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreKvCmd>>>,
  #[cfg(feature = "role-kv")]
  kv_rx_li: Vec<MAsyncRx<mpmc::Ring<CoreKvCmd>>>,
  #[cfg(feature = "role-kv")]
  kv_lock_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreKvCmd>>>,
  #[cfg(feature = "role-kv")]
  kv_lock_rx_li: Vec<MAsyncRx<mpmc::Ring<CoreKvCmd>>>,
  #[cfg(feature = "role-kv")]
  kv_rel_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreRelCmd>>>,
  #[cfg(feature = "role-kv")]
  kv_rel_rx_li: Vec<MAsyncRx<mpmc::Ring<CoreRelCmd>>>,
  #[cfg(feature = "role-kv")]
  pub(super) ctrl_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreLeaseCmd>>>,
  #[cfg(feature = "role-kv")]
  pub(super) ctrl_rx_li: Vec<MAsyncRx<mpmc::Ring<CoreLeaseCmd>>>,
  #[cfg(feature = "role-kv")]
  pub(super) shard_ctrl_tx: MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>,
  #[cfg(feature = "role-kv")]
  pub(super) shard_ctrl_rx: MAsyncRx<mpmc::Ring<NodeShardCtrlCmd>>,
  #[cfg(feature = "role-kv")]
  boot_plan_tx_li: Vec<MAsyncTx<mpmc::One<CoreBootPlan>>>,
  #[cfg(feature = "role-kv")]
  boot_plan_rx_li: Vec<MAsyncRx<mpmc::One<CoreBootPlan>>>,
  #[cfg(feature = "role-kv")]
  startup_grant_tx: MAsyncTx<mpmc::Ring<Vec<WireShardGrant>>>,
  #[cfg(feature = "role-kv")]
  startup_grant_rx: MAsyncRx<mpmc::Ring<Vec<WireShardGrant>>>,
  #[cfg(feature = "role-kv")]
  announced_tx_li: Vec<MAsyncTx<mpmc::One<bool>>>,
  #[cfg(feature = "role-kv")]
  announced_rx_li: Vec<MAsyncRx<mpmc::One<bool>>>,
  #[cfg(feature = "role-kv")]
  cache_budget: CoreResult<CacheBudgetPlan, String>,
}

impl KvNodeMesh {
  /// Allocates bounded cross-core witness & KV forwarding channels and plans cache budget once for `total_cores`.
  #[must_use]
  pub fn new(total_cores: usize, shard_count_hint: u32) -> Self {
    Self::new_with_mem_probe(total_cores, shard_count_hint, || {
      #[cfg(feature = "role-kv")]
      {
        probe_host_mem_bytes()
      }
      #[cfg(not(feature = "role-kv"))]
      {
        None
      }
    })
  }

  /// Allocates bounded cross-core channels using a caller-supplied single-shot memory probe (`IF185`).
  #[must_use]
  pub fn new_with_mem_probe<F: FnOnce() -> Option<u64>>(
    total_cores: usize,
    shard_count_hint: u32,
    probe: F,
  ) -> Self {
    let cores = total_cores.max(1);
    #[cfg(feature = "role-kv")]
    let cache_budget = plan_cache_budget(cores, probe());
    #[cfg(not(feature = "role-kv"))]
    let _ = probe;
    #[cfg(feature = "role-kv")]
    let (mut kv_tx_li, mut kv_rx_li, mut kv_lock_tx_li, mut kv_lock_rx_li, mut kv_rel_tx_li, mut kv_rel_rx_li, mut ctrl_tx_li, mut ctrl_rx_li) = (
      Vec::with_capacity(cores), Vec::with_capacity(cores), Vec::with_capacity(cores), Vec::with_capacity(cores),
      Vec::with_capacity(cores), Vec::with_capacity(cores), Vec::with_capacity(cores), Vec::with_capacity(cores),
    );
    #[cfg(feature = "role-kv")]
    for _ in 0..cores {
      let ((ktx, krx), (ltx, lrx), (rtx, rrx), (ctx, crx)) =
        (mpmc::bounded_async(128), mpmc::bounded_async(128), mpmc::bounded_async(64), mpmc::bounded_async(16));
      kv_tx_li.push(ktx); kv_rx_li.push(krx); kv_lock_tx_li.push(ltx); kv_lock_rx_li.push(lrx);
      kv_rel_tx_li.push(rtx); kv_rel_rx_li.push(rrx); ctrl_tx_li.push(ctx); ctrl_rx_li.push(crx);
    }
    #[cfg(feature = "role-kv")]
    let sib = cores.saturating_sub(1);
    #[cfg(feature = "role-kv")]
    let (mut boot_plan_tx_li, mut boot_plan_rx_li, mut announced_tx_li, mut announced_rx_li) =
      (Vec::with_capacity(sib), Vec::with_capacity(sib), Vec::with_capacity(sib), Vec::with_capacity(sib));
    #[cfg(feature = "role-kv")]
    for _ in 0..sib {
      let ((ptx, prx), (atx, arx)) = (mpmc::one_async(), mpmc::one_async());
      boot_plan_tx_li.push(ptx); boot_plan_rx_li.push(prx); announced_tx_li.push(atx); announced_rx_li.push(arx);
    }
    #[cfg(feature = "role-kv")]
    let ((mesh_tx, mesh_rx), (shard_ctrl_tx, shard_ctrl_rx), (startup_grant_tx, startup_grant_rx), (stx, mesh_stopped_rx)) =
      (mpmc::bounded_async(256), mpmc::bounded_async(16), mpmc::bounded_async(cores * 2), mpmc::null_async());
    #[cfg(feature = "role-kv")]
    let mesh_stopped_tx_slot = { let (sx, sr) = mpmc::one_async(); let _ = sx.try_send(stx); sr };
    #[cfg(not(feature = "role-kv"))]
    let _ = shard_count_hint;
    Self {
      #[cfg(feature = "role-kv")] total_cores: cores,
      witness: WitnessRelayMesh::new(cores),
      #[cfg(feature = "role-kv")] topo: NodeTopoCoord::new(shard_count_hint.max(1)),
      #[cfg(feature = "role-kv")] mesh_tx, #[cfg(feature = "role-kv")] mesh_rx,
      #[cfg(feature = "role-kv")] mesh_stopped_tx_slot, #[cfg(feature = "role-kv")] mesh_stopped_rx,
      #[cfg(feature = "role-kv")] kv_tx_li, #[cfg(feature = "role-kv")] kv_rx_li,
      #[cfg(feature = "role-kv")] kv_lock_tx_li, #[cfg(feature = "role-kv")] kv_lock_rx_li,
      #[cfg(feature = "role-kv")] kv_rel_tx_li, #[cfg(feature = "role-kv")] kv_rel_rx_li,
      #[cfg(feature = "role-kv")] ctrl_tx_li, #[cfg(feature = "role-kv")] ctrl_rx_li,
      #[cfg(feature = "role-kv")] shard_ctrl_tx, #[cfg(feature = "role-kv")] shard_ctrl_rx,
      #[cfg(feature = "role-kv")] boot_plan_tx_li, #[cfg(feature = "role-kv")] boot_plan_rx_li,
      #[cfg(feature = "role-kv")] startup_grant_tx, #[cfg(feature = "role-kv")] startup_grant_rx,
      #[cfg(feature = "role-kv")] announced_tx_li, #[cfg(feature = "role-kv")] announced_rx_li,
      #[cfg(feature = "role-kv")] cache_budget,
    }
  }

  /// Returns the startup-planned per-core KV cache budget (`IF185`).
  #[cfg(feature = "role-kv")]
  pub fn cache_budget(&self) -> Result<CacheBudgetPlan> {
    self.cache_budget.clone().map_err(Error::Invalid)
  }

  /// Returns the witness control channel sender for wiring into [`crate::admin::http::AdminState`].
  #[must_use]
  pub fn witness_ctrl_tx(&self) -> super::node_witness::WitnessCtrlTx { self.witness.ctrl_tx() }

  /// Returns a reference to the shared consensus witness relay hub.
  #[must_use]
  pub fn witness(&self) -> &WitnessRelayMesh { &self.witness }

  /// Returns the shard control channel sender (`Drain` / `Acquire`).
  #[cfg(feature = "role-kv")]
  #[must_use]
  pub fn shard_ctrl_tx(&self) -> MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>> { self.shard_ctrl_tx.clone() }

  #[cfg(feature = "role-kv")]
  pub(super) async fn register_shard_owner(&self, shard_id: u64, core_idx: usize) {
    let _ = self.mesh_tx.send(KvMeshCmd::RegisterShard { shard_id, core_idx }).await;
  }

  #[cfg(feature = "role-kv")]
  pub(super) async fn remove_shard_owner(&self, shard_id: u64) {
    let _ = self.mesh_tx.send(KvMeshCmd::RemoveShard { shard_id }).await;
  }

  #[cfg(feature = "role-kv")]
  pub(super) async fn mark_shard_drained(&self, shard_id: u64) {
    let _ = self.mesh_tx.send(KvMeshCmd::MarkDrained { shard_id }).await;
  }

  #[cfg(feature = "role-kv")]
  pub(super) async fn lookup_shard_owner(&self, shard_id: u64) -> Option<usize> {
    let (reply, rx) = mpmc::one_async();
    if !matches!(select(self.mesh_stopped_rx.recv(), self.mesh_tx.send(KvMeshCmd::LookupShard { shard_id, reply })).await, Either::Right(Ok(()))) {
      return None;
    }
    match select(self.mesh_stopped_rx.recv(), rx.recv()).await { Either::Right(Ok(owner)) => owner, _ => None }
  }

  /// Returns total cross-core shard-ownership lookups served by the core-0 mesh actor (`IF88`).
  #[cfg(feature = "role-kv")]
  pub async fn mesh_lookup_cnt(&self) -> u64 {
    let (reply, rx) = mpmc::one_async();
    if !matches!(select(self.mesh_stopped_rx.recv(), self.mesh_tx.send(KvMeshCmd::LookupCount { reply })).await, Either::Right(Ok(()))) {
      return 0;
    }
    match select(self.mesh_stopped_rx.recv(), rx.recv()).await { Either::Right(Ok(cnt)) => cnt, _ => 0 }
  }

  #[cfg(feature = "role-kv")]
  async fn mark_core_ready(&self) {
    let _ = select(self.mesh_stopped_rx.recv(), self.mesh_tx.send(KvMeshCmd::MarkCoreReady)).await;
  }

  #[cfg(feature = "role-kv")]
  async fn wait_all_cores_ready(&self, stop: &Shutdown) {
    if stop.hit() { return; }
    let (reply, rx) = mpmc::one_async();
    if matches!(select(self.mesh_stopped_rx.recv(), self.mesh_tx.send(KvMeshCmd::WaitAllReady { reply })).await, Either::Right(Ok(()))) {
      let _ = select(stop.wait(), select(self.mesh_stopped_rx.recv(), rx.recv())).await;
    }
  }
}

#[cfg(feature = "role-kv")]
pub(super) fn kv_service_peer_addr(base: SocketAddr, port_offset: u16) -> SocketAddr {
  if base.port() == 0 {
    return base;
  }
  SocketAddr::new(base.ip(), base.port().saturating_add(port_offset))
}

#[cfg(all(feature = "role-kv", target_os = "linux"))]
fn probe_host_mem_bytes() -> Option<u64> {
  let raw = fs::read_to_string("/proc/meminfo").ok()?;
  let (mut avail_kb, mut total_kb) = (None, None);
  for line in raw.lines() {
    if let Some(rest) = line.strip_prefix("MemAvailable:") {
      avail_kb = rest.split_whitespace().next()?.parse::<u64>().ok();
      break;
    }
    if total_kb.is_none() && let Some(rest) = line.strip_prefix("MemTotal:") {
      total_kb = rest.split_whitespace().next()?.parse::<u64>().ok();
    }
  }
  avail_kb.or(total_kb).map(|kb| kb.saturating_mul(1024))
}

#[cfg(all(feature = "role-kv", not(target_os = "linux")))]
fn probe_host_mem_bytes() -> Option<u64> {
  std::env::var("ANYDB_HOST_MEM_BYTES")
    .ok()
    .and_then(|raw| raw.trim().parse::<u64>().ok())
    .or(Some(1024 * 1024 * 1024))
}

/// Computes bounded per-core cache DRAM and region budget from one host memory sample (`IF185`).
#[cfg(feature = "role-kv")]
pub fn plan_cache_budget(
  total_cores: usize,
  avail_bytes: Option<u64>,
) -> CoreResult<CacheBudgetPlan, String> {
  const MIB: u64 = 1024 * 1024;
  const GIB: u64 = 1024 * MIB;
  const MIN_PER_CORE_DRAM_BYTE: u64 = 4 * MIB;
  const MIN_PER_CORE_ZONE_BYTE: u64 = 4 * MIB;
  const MAX_PER_CORE_DRAM_BYTE: u64 = 2 * GIB;
  const MAX_PER_CORE_ZONE_BYTE: u64 = 512 * MIB;

  let Some(bytes) = avail_bytes else {
    return Err(String::from(
      "host available memory probe failed; refusing to expand KV cache budget silently",
    ));
  };
  let cores = u64::try_from(total_cores.max(1)).unwrap_or(u64::MAX);
  let total_budget = bytes / 4;
  let per_core = total_budget / cores;
  if per_core < MIN_PER_CORE_DRAM_BYTE {
    return Err(format!(
      "available host memory ({bytes} B) yields {per_core} B per core across {cores} cores, below minimum KV cache budget ({MIN_PER_CORE_DRAM_BYTE} B)"
    ));
  }
  let dram_u64 = per_core.min(MAX_PER_CORE_DRAM_BYTE);
  let dram_cap = usize::try_from(dram_u64)
    .map_err(|_| String::from("per-core KV cache DRAM budget overflows usize"))?;
  let zone_bytes = dram_u64.clamp(MIN_PER_CORE_ZONE_BYTE, MAX_PER_CORE_ZONE_BYTE);
  Ok(CacheBudgetPlan { dram_cap, zone_bytes })
}

#[cfg(feature = "role-kv")]
fn collect_topo_seeds(cfg: &DaemonCfg, roles: ResolvedRoles) -> Vec<SocketAddr> {
  let mut out_li = Vec::new();
  for &addr in &cfg.node.kv_peer_li {
    if !out_li.contains(&addr) { out_li.push(addr); }
  }
  for &(_, addr) in &cfg.node.consensus_peer_li {
    if !out_li.contains(&addr) { out_li.push(addr); }
  }
  if roles.consensus && let Some(pb) = cfg.node.peer_listen {
    let self_w = kv_service_peer_addr(pb, 2);
    if !out_li.contains(&self_w) { out_li.push(self_w); }
  }
  out_li
}

#[cfg(feature = "role-kv")]
fn resolve_authoritative_startup_shards(cfg: &DaemonCfg, spi_node: NodeId, shard_count: u32, snap: &TopoSnapshot) -> Vec<u64> {
  if cfg.node.consensus_learner { return Vec::new(); }
  let (mut seen, mut out_li) = (HashSet::new(), Vec::new());
  for &(shard, ov, _) in &snap.shard_override_li {
    if ov.owner == spi_node && shard.0 < u64::from(shard_count) && seen.insert(shard.0) { out_li.push(shard.0); }
  }
  let is_single_node_bootstrap = cfg.node.kv_peer_li.is_empty()
    && cfg.node.consensus_peer_li.is_empty()
    && snap.member_li.iter().all(|m| m.id == spi_node || !m.is_role_routable(NodeRoleMask::DATA))
    && snap.shard_override_li.iter().all(|&(_, ov, _)| ov.owner == spi_node);
  if let Some(ref init_li) = cfg.node.init_shard_li {
    for &sid in init_li {
      if sid >= u64::from(shard_count) || !seen.insert(sid) { continue; }
      // Static `init_shard_li` only bootstraps unassigned shards; never overwrite persisted handoffs (IF146).
      let reassigned_elsewhere = snap.shard_override_li.iter().any(|&(s, ov, _)| s.0 == sid && ov.owner != spi_node);
      if !reassigned_elsewhere { out_li.push(sid); }
    }
  } else if is_single_node_bootstrap {
    for sid in 0..u64::from(shard_count) {
      if seen.insert(sid) { out_li.push(sid); }
    }
  }
  out_li
}

fn requires_kv_backend(cfg: &DaemonCfg, roles: ResolvedRoles) -> bool {
  roles.sql || roles.s3 || roles.compact || roles.worker || roles.cron
    || (roles.dns && cfg.conf_dir.join("dns.nt").exists())
    || (roles.mail && cfg.conf_dir.join("mail.nt").exists())
}

#[cfg(feature = "role-kv")]
async fn acquire_with_startup_retry<L: LeaseSpi>(lease_client: &mut L, shard: ShardId, stop: &Shutdown) -> Result<LeaseGrant> {
  let mut attempt = 0_u8;
  loop {
    attempt = attempt.saturating_add(1);
    match lease_client.acquire(shard).await {
      Ok(grant) => return Ok(grant),
      Err(
        DriverErr::NoQuorum
        | DriverErr::NotLeader { .. }
        | DriverErr::LeaseExpired
        | DriverErr::Partitioned(_)
        | DriverErr::NotRoutable(_)
        | DriverErr::Io(_),
      ) if attempt < 30 && !stop.hit() => {
        if matches!(select(stop.wait(), sleep(Duration::from_millis(100))).await, Either::Left(())) {
          return Err(Error::Server(String::from("shard lease acquisition interrupted by shutdown")));
        }
      }
      Err(err) => return Err(Error::Server(format!("shard `{}` witness lease acquire failed: {err}", shard.0))),
    }
  }
}

#[cfg(feature = "role-kv")]
async fn revoke_startup_grants(mesh: &KvNodeMesh, grant_li: &[WireShardGrant], spi_node: NodeId) {
  for g in grant_li {
    let c = match mesh.lookup_shard_owner(g.shard_id).await {
      Some(core) => core,
      None => usize::try_from(g.shard_id).unwrap_or(0) % mesh.total_cores.max(1),
    };
    if let Some(tx) = mesh.ctrl_tx_li.get(c) {
      let (reply, rx) = mpmc::one_async();
      let _ = tx
        .send(CoreLeaseCmd::Drain {
          shard_id: g.shard_id,
          expected_owner: Some(spi_node.0),
          expected_epoch: Some(g.epoch),
          reply,
        })
        .await;
      let _ = rx.recv().await;
    }
  }
}

#[cfg(feature = "role-kv")]
async fn build_core_boot_plan(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  spi_node: NodeId,
  mesh: &KvNodeMesh,
  stop: &Shutdown,
) -> Result<Option<CoreBootPlan>> {
  if core_idx != 0 {
    let rx = mesh
      .boot_plan_rx_li
      .get(core_idx - 1)
      .ok_or_else(|| Error::Invalid(format!("missing boot plan slot for core {core_idx}")))?;
    return match select(stop.wait(), rx.recv()).await {
      Either::Right(Ok(p)) => Ok(Some(p)),
      Either::Left(()) => Ok(None),
      Either::Right(Err(_)) => Err(Error::Server(String::from("core 0 boot plan aborted"))),
    };
  }
  let topo_seed_li = collect_topo_seeds(cfg, roles);
  let self_kv_sock = cfg
    .node
    .peer_listen
    .map_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), |pb| kv_service_peer_addr(pb, 0));
  let self_ep_li = NodeEndpointSet::from_addr(self_kv_sock, NetClass::Private, PlaneMask::ALL)
    .map_err(|err| Error::Invalid(format!("invalid self kv endpoint: {err}")))?;
  let mut shard_count = cfg
    .node
    .shard_count
    .unwrap_or_else(|| {
      if topo_seed_li.is_empty() { u32::try_from(mesh.total_cores).unwrap_or(1).max(1) } else { DEFAULT_VIRTUAL_SHARD_CNT }
    })
    .max(1);
  let (incarnation, snap) = if !topo_seed_li.is_empty() {
    let (inc, sc, remote_snap) = allocate_incarnation_from_seeds(
      &topo_seed_li,
      core_idx,
      &MemberUpdate {
        id: spi_node,
        incarnation: 0,
        locality: Locality::default(),
        endpoint_li: self_ep_li.clone(),
        roles: NodeRoleMask::DATA,
        ready_roles: NodeRoleMask::EMPTY,
        active: false,
      },
    )
    .await?;
    if sc > 0 {
      shard_count = sc;
    }
    mesh.topo.merge_snapshot(shard_count, remote_snap).await;
    let (_, cur_snap) = mesh.topo.snapshot().await?;
    (inc, cur_snap)
  } else {
    let inc = mesh
      .topo
      .allocate_incarnation(spi_node, (Locality::default(), self_ep_li), NodeRoleMask::DATA, NodeRoleMask::EMPTY, false)
      .await?;
    mesh.topo.set_shard_count(shard_count).await;
    let (_, cur_snap) = mesh.topo.snapshot().await?;
    (inc, cur_snap)
  };
  let startup_shard_li = resolve_authoritative_startup_shards(cfg, spi_node, shard_count, &snap);
  let plan = CoreBootPlan { incarnation, shard_count, startup_shard_li, topo_seed_li };
  for tx in &mesh.boot_plan_tx_li {
    let _ = tx.try_send(plan.clone());
  }
  Ok(Some(plan))
}

#[cfg(feature = "role-kv")]
async fn announce_core0_ready(
  cfg: &DaemonCfg,
  core_idx: usize,
  spi_node: NodeId,
  plan: &CoreBootPlan,
  mesh: &KvNodeMesh,
  all_grant_li: &[WireShardGrant],
) -> Result<()> {
  let self_sock = cfg
    .node
    .peer_listen
    .map_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), |pb| kv_service_peer_addr(pb, 0));
  let self_ep_li = NodeEndpointSet::from_addr(self_sock, NetClass::Private, PlaneMask::ALL)
    .map_err(|err| Error::Invalid(format!("invalid self kv endpoint: {err}")))?;
  if !plan.topo_seed_li.is_empty() {
    let req = TopoAnnounceReq {
      node_id: spi_node.0,
      incarnation: plan.incarnation,
      locality: Locality::default(),
      endpoint_li: self_ep_li,
      role_bits: NodeRoleMask::DATA.raw(),
      ready_role_bits: NodeRoleMask::DATA.raw(),
      active: true,
      shard_li: all_grant_li.to_vec(),
    };
    let (sc, seed_snap) = announce_to_seeds(&plan.topo_seed_li, core_idx, &req).await?;
    mesh.topo.merge_snapshot(sc, seed_snap).await;
    Ok(())
  } else {
    let update = MemberUpdate {
      id: spi_node,
      incarnation: plan.incarnation,
      locality: Locality::default(),
      endpoint_li: self_ep_li,
      roles: NodeRoleMask::DATA,
      ready_roles: NodeRoleMask::DATA,
      active: true,
    };
    mesh
      .topo
      .authoritative_announce(update, all_grant_li.to_vec(), plan.shard_count)
      .await
      .map(|_| ())
  }
}

/// Boots per-core `ShardMgr`, real witness leases, `KvRpcServer`, and remote routing (`P02` + `IF87` + `IF89`).
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
pub async fn boot_node_kv(
  cfg: &DaemonCfg, roles: ResolvedRoles, node_id: u32, core_idx: usize, obj: Option<NodeObjStore>, stop: &Shutdown,
) -> Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)> {
  boot_node_kv_with_mesh(cfg, roles, NodeKvBootOpts { node_id, core_idx, obj, mesh: None }, stop).await
}

/// Boots per-core `ShardMgr`, real witness leases, `KvRpcServer`, and remote routing (`P02` + `IF87` + `IF89`).
#[cfg(not(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send")))]
pub async fn boot_node_kv(
  cfg: &DaemonCfg, roles: ResolvedRoles, node_id: u32, core_idx: usize, stop: &Shutdown,
) -> Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)> {
  boot_node_kv_with_mesh(cfg, roles, NodeKvBootOpts { node_id, core_idx, mesh: None }, stop).await
}

/// Boots per-core KV storage or remote client wired to a shared [`KvNodeMesh`] (`IF87` + `IF89` + `IF145` + `IF157`).
pub async fn boot_node_kv_with_mesh(cfg: &DaemonCfg, roles: ResolvedRoles, opts: NodeKvBootOpts, stop: &Shutdown) -> Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)> {
  let NodeKvBootOpts {
    node_id, core_idx,
    #[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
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
    #[cfg(feature = "role-kv")]
    {
      let boot_start = Instant::now();
      if core_idx <= 1 { log::info!("kv boot start: node_id={node_id} core_idx={core_idx}"); }
      #[cfg(feature = "role-consensus")]
      let has_local_witness = uses_local_witness(cfg, roles);
      #[cfg(not(feature = "role-consensus"))]
      let has_local_witness = false;

      if !has_local_witness && cfg.node.consensus_peer_li.is_empty() {
        return Err(Error::Invalid(String::from(
          "role-kv requires consensus_peer_li or co-located role-consensus witness",
        )));
      }

      let mesh = match mesh_opt {
        Some(mesh) => mesh,
        None => {
          if hio::try_current_driver().is_some() {
            return Err(Error::Invalid(String::from(
              "role-kv inside worker event loop requires startup-planned KvNodeMesh",
            )));
          }
          KvNodeMesh::new(1, 1)
        }
      };
      let CacheBudgetPlan { dram_cap, zone_bytes } = mesh.cache_budget()?;
      if core_idx == 0 {
        handles.push(mesh.topo.spawn_actor(stop)?);
        handles.push(spawn_kv_mesh_actor(mesh.total_cores, mesh.mesh_rx.clone(), mesh.mesh_stopped_tx_slot.try_recv().ok(), stop)?);
      }
      if stop.hit() { return Ok((None, handles)); }

      let obj_store = obj.ok_or_else(|| Error::Invalid(String::from("role-kv requires a configured local or remote ObjStore")))?;
      let base_dir = cfg.engine.data_dir.as_ref().ok_or_else(|| Error::Invalid(String::from("role-kv requires data_dir for region cache")))?;
      let mut region_cfg = RegionCfg::new(base_dir.join(format!("cache-core-{core_idx}")), 4, zone_bytes);
      region_cfg.direct = true;
      region_cfg.fixed_buf_slots = 64;
      let region = open_region_cache(hio::current_driver(), region_cfg).await.map_err(|err| Error::Server(format!("region cache open failed: {err}")))?;
      let admission = Rc::new(TinyLfuAdmission::new((dram_cap / 4096).max(1024)));
      let cache = HybridCache::with_cfg(HybridCfg::new(dram_cap), region, obj_store.clone(), admission);
      let mgr = Rc::new(ShardMgr::new(spi_node, DEFAULT_LEASE_TTL_MS, obj_store, cache, HotCfg::default()).map_err(|err| Error::Server(format!("ShardMgr init failed: {err}")))?);

      let lease_auth = {
        #[cfg(feature = "role-consensus")]
        if has_local_witness {
          let rpc_peers: Vec<SocketAddr> = cfg
            .node
            .consensus_peer_li
            .iter()
            .filter(|&&(id, _)| id != node_id)
            .map(|&(_, a)| a)
            .collect();
          let rpc_fallback = (!rpc_peers.is_empty()).then(|| RpcWitnessLeaseAuthority::new(core_idx, rpc_peers));
          NodeLeaseAuthority::Local(mesh.witness.clone(), rpc_fallback)
        } else {
          NodeLeaseAuthority::Rpc(RpcWitnessLeaseAuthority::new(core_idx, cfg.node.consensus_peer_li.iter().map(|&(_, a)| a).collect()))
        }
        #[cfg(not(feature = "role-consensus"))]
        NodeLeaseAuthority::Rpc(RpcWitnessLeaseAuthority::new(core_idx, cfg.node.consensus_peer_li.iter().map(|&(_, a)| a).collect()))
      };
      let mut lease_client = RemoteLeaseClient::new(Rc::clone(&mgr), lease_auth);

      let Some(plan) = build_core_boot_plan(cfg, roles, core_idx, spi_node, &mesh, stop).await? else { return Ok((None, handles)); };
      let startup_shards = plan.startup_shard_li.len();
      if stop.hit() { return Ok((None, handles)); }

      let my_shard_li: Vec<u64> = plan.startup_shard_li.iter().copied().filter(|&sid| (usize::try_from(sid).unwrap_or(0) % mesh.total_cores) == core_idx).collect();
      let mut grant_li: BTreeMap<u64, LeaseGrant> = BTreeMap::new();
      for sid in my_shard_li {
        let grant = match acquire_with_startup_retry(&mut lease_client, ShardId::new(sid), stop).await {
          Ok(g) => g,
          Err(_) if stop.hit() => return Ok((None, handles)),
          Err(err) => return Err(err),
        };
        mesh.register_shard_owner(sid, core_idx).await;
        grant_li.insert(sid, grant);
      }
      if core_idx > 0 {
        let my_wire = grant_li.iter().map(|(&sid, g)| WireShardGrant { shard_id: sid, owner: g.owner.0, epoch: g.epoch.0 }).collect();
        let _ = mesh.startup_grant_tx.send(my_wire).await;
      }

      let local_srv = ShardKvStore::new(Rc::clone(&mgr));
      let dispatch = NodeCoreKvDispatch {
        local_core: core_idx, total_cores: mesh.total_cores, self_node: spi_node,
        mgr: Rc::clone(&mgr), local_store: Rc::new(local_srv), topo: mesh.topo.clone(),
        mesh_tx: mesh.mesh_tx.clone(), mesh_stopped_rx: mesh.mesh_stopped_rx.clone(),
        kv_tx_li: mesh.kv_tx_li.clone(), kv_lock_tx_li: mesh.kv_lock_tx_li.clone(),
        kv_rel_tx_li: mesh.kv_rel_tx_li.clone(), ctrl_tx_li: mesh.ctrl_tx_li.clone(),
        remote_core_cache: Rc::new(RefCell::new(HashMap::new())),
      };

      if mesh.total_cores > 1 {
        handles.push(spawn_core_kv_mailbox_loop(
          Rc::clone(&dispatch.local_store), mesh.kv_rx_li[core_idx].clone(),
          mesh.kv_lock_rx_li[core_idx].clone(), mesh.kv_rel_rx_li[core_idx].clone(), stop,
        )?);
      }

      handles.push(spawn_lease_renew_loop(
        LeaseRenewArgs {
          core_idx, spi_node, mesh: mesh.clone(), mgr: Rc::clone(&mgr),
          grant_li: grant_li.clone(), lease_client, renew_seed_li: plan.topo_seed_li.clone(),
        },
        stop,
      )?);

      mesh.mark_core_ready().await;

      if core_idx == 0 {
        if mesh.total_cores > 1 { mesh.wait_all_cores_ready(stop).await; }
        if stop.hit() { return Ok((None, handles)); }
        let mut all_grant_li: Vec<WireShardGrant> = grant_li.iter().map(|(&sid, g)| WireShardGrant { shard_id: sid, owner: g.owner.0, epoch: g.epoch.0 }).collect();
        for _ in 1..mesh.total_cores {
          if let Either::Right(Ok(sib_li)) = select(stop.wait(), mesh.startup_grant_rx.recv()).await {
            all_grant_li.extend(sib_li);
          }
        }
        handles.push(spawn_shard_ctrl_router(&mesh, stop)?);
        if let Some(peer_base) = cfg.node.peer_listen {
          handles.push(spawn_kv_rpc_server(core_idx, peer_base, dispatch.clone(), &mesh, stop)?);
        }
        if let Err(err) = announce_core0_ready(cfg, core_idx, spi_node, &plan, &mesh, &all_grant_li).await {
          revoke_startup_grants(&mesh, &all_grant_li, spi_node).await;
          stop.trigger();
          for tx in &mesh.announced_tx_li { let _ = tx.try_send(false); }
          for h in handles { let _ = h.await; }
          return Err(err);
        }
        for tx in &mesh.announced_tx_li { let _ = tx.try_send(true); }
      } else if let Some(rx) = mesh.announced_rx_li.get(core_idx - 1) {
        let ann = select(stop.wait(), rx.recv()).await;
        if core_idx == 1 {
          log::info!("kv boot announced_rx: node_id={node_id} core_idx=1 elapsed_ms={} ok={}", boot_start.elapsed().as_millis(), matches!(ann, Either::Right(Ok(true))));
        }
        match ann {
          Either::Right(Ok(true)) => {}
          _ => return Ok((None, handles)),
        }
      }

      if stop.hit() { return Ok((None, handles)); }

      let (_, sc, snap) = match mesh.topo.build_snapshot().await {
        Ok(res) => res,
        Err(_) if stop.hit() => return Ok((None, handles)),
        Err(err) => return Err(err),
      };
      let mut router = ClusterRouter::new(spi_node, sc, TopoView::default()).map_err(|err| Error::Server(format!("ClusterRouter init failed: {err}")))?;
      let _ = router.install_snapshot(&snap).map_err(|err| Error::Server(format!("ClusterRouter install_snapshot failed: {err}")))?;
      let client = Rc::new(KvRpcClient::new(router, NodeLocalKv::Sharded(dispatch), Duration::from_secs(5), 4).with_topo_refresh_queue().with_warn_hook(|args| log::warn!("{args}")));
      let cli_target = target_for_kv_client(&snap, &plan.topo_seed_li, cfg.node.peer_listen);
      let cli_ep = bind_client_ep_for(core_idx, cli_target)?;
      let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
      sync_peer_pool(&client, &cli_ep, spi_node, &tracked, &snap).await;
      handles.extend(spawn_topo_sync_loops(
        TopoSyncArgs {
          client: Rc::clone(&client), ep: cli_ep, self_node: spi_node,
          seed_addrs: if core_idx == 0 { plan.topo_seed_li } else { Vec::new() },
          tracked, local_topo: Some(mesh.topo.clone()),
        },
        stop,
      )?);
      if core_idx <= 1 {
        log::info!(
          "kv boot done: node_id={node_id} core_idx={core_idx} elapsed_ms={} shard_count={sc} startup_shards={startup_shards} topo_ver={} routable_members={}",
          boot_start.elapsed().as_millis(), client.topo_ver(), client.routable_members().len(),
        );
      }
      let store = RemoteKvStore::new(client)?;
      return Ok((Some(NodeKvBackend::remote(store)), handles));
    }
  }

  #[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
  let _ = obj;
  let _ = mesh_opt;
  if !cfg.node.kv_peer_li.is_empty() {
    let (client, ep, tracked) = build_remote_kv_client(node_id, &cfg.node.kv_peer_li, core_idx).await?;
    handles.extend(spawn_topo_sync_loops(TopoSyncArgs {
      client: Rc::clone(&client), ep, self_node: spi_node, seed_addrs: cfg.node.kv_peer_li.clone(), tracked, local_topo: None,
    }, stop)?);
    return Ok((Some(NodeKvBackend::remote(RemoteKvStore::new(client)?)), handles));
  }
  if requires_kv_backend(cfg, roles) {
    return Err(Error::Invalid(String::from("role requires local role-kv or remote kv_peer_li endpoints")));
  }
  Ok((None, handles))
}

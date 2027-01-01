//! Per-core `ShardMgr` lease lifecycle, remote `SVC_LEASE` client, and KV assembly (`P02` + `IF145` + `IF146` + `IF157` + `IF189`).

use core::{
  cell::RefCell,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::{
  rc::Rc,
  sync::{Arc, OnceLock, Weak},
};

use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_type::NodeEndpointSet;
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt};
#[cfg(feature = "role-kv")]
use safepoint::SafepointNodeRole;
#[cfg(feature = "role-kv")]
use {
  anydb_kv_rpc::ShardKvStore,
  anydb_net::Shutdown,
  anydb_spi_cluster::LeaseGrant,
  anydb_spi_type::{NodeId, ShardId},
  core::result::Result as CoreResult,
  hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc},
  hio_exec::{Either, select},
  std::{
    net::SocketAddr,
    path::{Path, PathBuf},
  },
};

#[cfg(feature = "role-kv")]
use super::node_kv_dispatch::MeshStopSignal;
#[cfg(feature = "role-kv")]
#[doc(hidden)]
pub use super::node_kv_dispatch::{
  __test_reply_pool, NotDrainedCache, build_roster_members, install_shard_coverage_roster,
};
#[cfg(feature = "role-kv")]
pub use super::node_kv_dispatch::{
  CoreKvCmd, LeaseRenewArgs, NodeCoreKvDispatch, NodeShardMgr, spawn_lease_renew_loop,
};
use super::node_witness::{WitnessCtrlTx, WitnessRelayMesh};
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
#[cfg(feature = "role-kv")]
use super::{
  bootstrap::ListenerHandle,
  node_kv_dispatch::{
    CoreRelCmd, HOT_REPLY_POOL_CAP, KvMeshCmd, PooledReply, is_shard_drained,
    pooled_reply_channel_with_cap, spawn_kv_mesh_actor,
  },
  node_topo::{NodeShardCtrlCmd, NodeTopoCoord, WireShardGrant},
};
#[cfg(feature = "role-kv")]
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

// Keep the unconfigured fallback at 15s so failover (<20s) and single-cycle
// renew (<5.4s) bounds hold; production deployments can override via `consensus.lease_ttl_ms`.
#[cfg(feature = "role-kv")]
pub(super) const DEFAULT_LEASE_TTL_MS: u64 = 15_000;

#[cfg(feature = "role-kv")]
pub(super) fn resolve_lease_ttl_ms(cfg: &DaemonCfg) -> Result<u64> {
  match cfg.dir_services.lease_ttl_ms {
    Some(0) => Err(Error::Invalid(String::from(
      "consensus.lease_ttl_ms must be greater than zero",
    ))),
    Some(ms) => Ok(ms),
    None => Ok(DEFAULT_LEASE_TTL_MS),
  }
}
/// Per-core lease control command (`IF158` fenced drain + acquire).
#[cfg(feature = "role-kv")]
pub enum CoreLeaseCmd {
  Drain {
    shard_id: u64,
    expected_owner: u64,
    expected_epoch: u64,
    redirect: Option<Option<u64>>,
    reply: MAsyncTx<mpmc::One<Result<u64>>>,
  },
  Acquire {
    shard_id: u64,
    reply: PooledReply<CoreResult<u64, AcquireErr>>,
  },
  /// A local routing miss may recover an unheld shard, but must respect a completed drain.
  AcquireOnDemand {
    shard_id: u64,
    reply: PooledReply<CoreResult<u64, AcquireErr>>,
  },
  /// Fenced self-heal: revoke and re-acquire the shard at `epoch + 1` so the engine replays.
  ReopenFenced { shard_id: u64 },
}

#[cfg(feature = "role-kv")]
#[derive(Clone)]
struct CoreBootPlan {
  incarnation: u64,
  shard_count: u32,
  route_alg_ver: u16,
  startup_shard_li: Vec<u64>,
  topo_seed_li: Vec<SocketAddr>,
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

type CoreWakeKey = (usize, usize);
type CoreWakeEntry = (Weak<()>, Rc<Notify>);
static NEXT_MESH_ID: AtomicUsize = AtomicUsize::new(1);

thread_local! {
  static CORE_COMMIT_WAKE: RefCell<HashMap<CoreWakeKey, CoreWakeEntry>> =
    RefCell::new(HashMap::new());
}

#[cfg(feature = "role-kv")]
type DirBudgetEntry = (Option<PathBuf>, CoreResult<CacheBudgetPlan, String>);

/// Cross-core shard-ownership, witness relay, and RPC mailbox mesh created once per topology boot.
#[derive(Clone)]
pub struct KvNodeMesh {
  pub(crate) total_cores: usize,
  commit_wake_id: usize,
  commit_wake_token: Arc<()>,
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
  cache_ctrl_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreCacheCtrlCmd>>>,
  #[cfg(feature = "role-kv")]
  pub(super) cache_ctrl_rx_li: Vec<MAsyncRx<mpmc::Ring<CoreCacheCtrlCmd>>>,
  #[cfg(feature = "role-kv")]
  cache_budget: CoreResult<CacheBudgetPlan, String>,
  #[cfg(feature = "role-kv")]
  dir_budget: Arc<OnceLock<DirBudgetEntry>>,
  #[cfg(feature = "role-kv")]
  safepoint_tx_li: Vec<MAsyncTx<mpmc::Ring<(u64, u64)>>>,
  #[cfg(feature = "role-kv")]
  safepoint_rx_li: Vec<MAsyncRx<mpmc::Ring<(u64, u64)>>>,
  pub(in crate::server) peer_mtls:
    Arc<OnceLock<(Option<ResolvedPeerMtlsCfg>, Option<NodeEndpointSet>)>>,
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
    let cache_budget = plan_cache_budget(total_cores, probe());
    #[cfg(not(feature = "role-kv"))]
    let _ = probe;
    #[cfg(feature = "role-kv")]
    let (kv_tx_li, kv_rx_li): (Vec<_>, Vec<_>) =
      (0..cores).map(|_| mpmc::bounded_async(128)).unzip();
    #[cfg(feature = "role-kv")]
    let (kv_lock_tx_li, kv_lock_rx_li): (Vec<_>, Vec<_>) =
      (0..cores).map(|_| mpmc::bounded_async(128)).unzip();
    #[cfg(feature = "role-kv")]
    let (kv_rel_tx_li, kv_rel_rx_li): (Vec<_>, Vec<_>) =
      (0..cores).map(|_| mpmc::bounded_async(64)).unzip();
    #[cfg(feature = "role-kv")]
    let (ctrl_tx_li, ctrl_rx_li): (Vec<_>, Vec<_>) =
      (0..cores).map(|_| mpmc::bounded_async(16)).unzip();
    #[cfg(feature = "role-kv")]
    let (cache_ctrl_tx_li, cache_ctrl_rx_li): (Vec<_>, Vec<_>) =
      (0..cores).map(|_| mpmc::bounded_async(16)).unzip();
    #[cfg(feature = "role-kv")]
    let sib = cores.saturating_sub(1);
    #[cfg(feature = "role-kv")]
    let (boot_plan_tx_li, boot_plan_rx_li): (Vec<_>, Vec<_>) =
      (0..sib).map(|_| mpmc::one_async()).unzip();
    #[cfg(feature = "role-kv")]
    let (announced_tx_li, announced_rx_li): (Vec<_>, Vec<_>) =
      (0..sib).map(|_| mpmc::one_async()).unzip();
    #[cfg(feature = "role-kv")]
    let (safepoint_tx_li, safepoint_rx_li): (Vec<_>, Vec<_>) =
      (0..sib).map(|_| mpmc::bounded_async(4)).unzip();
    #[cfg(feature = "role-kv")]
    let (
      (mesh_tx, mesh_rx),
      (shard_ctrl_tx, shard_ctrl_rx),
      (startup_grant_tx, startup_grant_rx),
      (stx, mesh_stopped_rx),
    ) = (
      mpmc::bounded_async(256),
      mpmc::bounded_async(16),
      mpmc::bounded_async(cores * 2),
      mpmc::null_async(),
    );
    #[cfg(feature = "role-kv")]
    let mesh_stopped_tx_slot = {
      let (sx, sr) = mpmc::one_async();
      let _ = sx.try_send(stx);
      sr
    };
    #[cfg(not(feature = "role-kv"))]
    let _ = shard_count_hint;
    Self {
      total_cores: cores,
      commit_wake_id: NEXT_MESH_ID.fetch_add(1, Ordering::Relaxed),
      commit_wake_token: Arc::new(()),
      witness: WitnessRelayMesh::new(cores),
      #[cfg(feature = "role-kv")]
      topo: NodeTopoCoord::new(shard_count_hint.max(1)),
      #[cfg(feature = "role-kv")]
      mesh_tx,
      #[cfg(feature = "role-kv")]
      mesh_rx,
      #[cfg(feature = "role-kv")]
      mesh_stopped_tx_slot,
      #[cfg(feature = "role-kv")]
      mesh_stopped_rx,
      #[cfg(feature = "role-kv")]
      kv_tx_li,
      #[cfg(feature = "role-kv")]
      kv_rx_li,
      #[cfg(feature = "role-kv")]
      kv_lock_tx_li,
      #[cfg(feature = "role-kv")]
      kv_lock_rx_li,
      #[cfg(feature = "role-kv")]
      kv_rel_tx_li,
      #[cfg(feature = "role-kv")]
      kv_rel_rx_li,
      #[cfg(feature = "role-kv")]
      ctrl_tx_li,
      #[cfg(feature = "role-kv")]
      ctrl_rx_li,
      #[cfg(feature = "role-kv")]
      shard_ctrl_tx,
      #[cfg(feature = "role-kv")]
      shard_ctrl_rx,
      #[cfg(feature = "role-kv")]
      boot_plan_tx_li,
      #[cfg(feature = "role-kv")]
      boot_plan_rx_li,
      #[cfg(feature = "role-kv")]
      startup_grant_tx,
      #[cfg(feature = "role-kv")]
      startup_grant_rx,
      #[cfg(feature = "role-kv")]
      announced_tx_li,
      #[cfg(feature = "role-kv")]
      announced_rx_li,
      #[cfg(feature = "role-kv")]
      cache_ctrl_tx_li,
      #[cfg(feature = "role-kv")]
      cache_ctrl_rx_li,
      #[cfg(feature = "role-kv")]
      cache_budget,
      #[cfg(feature = "role-kv")]
      dir_budget: Arc::new(OnceLock::new()),
      #[cfg(feature = "role-kv")]
      safepoint_tx_li,
      #[cfg(feature = "role-kv")]
      safepoint_rx_li,
      peer_mtls: Arc::new(OnceLock::new()),
    }
  }

  /// Returns cloned peer mTLS credentials and endpoint classifications if initialized.
  #[cfg(feature = "role-kv")]
  #[must_use]
  pub(in crate::server) fn cloned_peer_mtls(
    &self,
  ) -> (Option<ResolvedPeerMtlsCfg>, Option<NodeEndpointSet>) {
    self
      .peer_mtls
      .get()
      .map_or((None, None), |(pm, eps)| (pm.clone(), eps.clone()))
  }

  /// Builds the per-core `hio_chan`-backed leader or follower role for safe-point floor distribution.
  #[cfg(feature = "role-kv")]
  fn safepoint_role(&self, core_idx: usize) -> Result<SafepointNodeRole> {
    if core_idx == 0 {
      let follower_ch_li = self
        .safepoint_tx_li
        .iter()
        .cloned()
        .zip(self.safepoint_rx_li.iter().cloned())
        .collect();
      Ok(SafepointNodeRole::Leader { follower_ch_li })
    } else {
      let floor_rx = self
        .safepoint_rx_li
        .get(core_idx - 1)
        .cloned()
        .ok_or_else(|| Error::Invalid(format!("missing safepoint channel for core {core_idx}")))?;
      Ok(SafepointNodeRole::Follower {
        floor_rx,
        last_floor: (0, 0),
      })
    }
  }

  /// Resolves injected node-wide memory and same-filesystem capacity before workers start.
  #[cfg(feature = "role-kv")]
  #[must_use]
  pub fn new_with_probes<M, D>(
    total_cores: usize,
    shard_count_hint: u32,
    mem_probe: M,
    disk_probe: D,
  ) -> Self
  where
    M: FnOnce() -> Option<u64>,
    D: FnOnce() -> Option<u64>,
  {
    let mesh = Self::new_with_mem_probe(total_cores, shard_count_hint, mem_probe);
    let disk = disk_probe();
    let plan = mesh.cache_budget.clone().and_then(|plan| {
      let byte = disk.ok_or_else(|| String::from("data_dir disk capacity probe failed"))?;
      clamp_budget_with_avail_disk(plan, total_cores, byte)
    });
    let _ = mesh.dir_budget.set((None, plan));
    mesh
  }

  /// Probes and binds the data directory once before entering worker loops.
  #[cfg(feature = "role-kv")]
  #[must_use]
  pub fn new_for_dir(total_cores: usize, shard_count_hint: u32, data_dir: &Path) -> Self {
    let mesh = Self::new(total_cores, shard_count_hint);
    let _ = mesh.plan_cache_budget_for_dir(data_dir);
    mesh
  }

  /// Prepares a shared directory budget, including cached probe failures.
  #[cfg(feature = "role-kv")]
  pub fn plan_cache_budget_for_dir(&self, data_dir: &Path) -> Result<CacheBudgetPlan> {
    if data_dir.as_os_str().is_empty() {
      return Err(Error::Invalid(String::from(
        "cache budget data_dir is empty or differs from startup directory",
      )));
    }
    let _ = self.dir_budget.get_or_init(|| {
      let plan = self
        .cache_budget
        .clone()
        .and_then(|plan| clamp_budget_for_dir(plan, self.total_cores, data_dir));
      (Some(data_dir.to_path_buf()), plan)
    });
    self.resolve_cache_budget_for_dir(data_dir)
  }

  /// Reuses the pre-loop directory plan without performing any runtime filesystem probe.
  #[cfg(feature = "role-kv")]
  pub fn resolve_cache_budget_for_dir(&self, data_dir: &Path) -> Result<CacheBudgetPlan> {
    let Some((bound_dir, plan)) = self.dir_budget.get() else {
      return Err(Error::Invalid(String::from(
        "cache budget data_dir plan was not initialized before entering the event loop",
      )));
    };
    if data_dir.as_os_str().is_empty() || bound_dir.as_deref().is_some_and(|dir| dir != data_dir) {
      return Err(Error::Invalid(String::from(
        "cache budget data_dir is empty or differs from startup directory",
      )));
    }
    plan.clone().map_err(Error::Invalid)
  }

  /// Returns the startup-planned per-core KV cache budget, preferring the resolved directory plan (`IF185`).
  #[cfg(feature = "role-kv")]
  pub fn cache_budget(&self) -> Result<CacheBudgetPlan> {
    if let Some((_, plan)) = self.dir_budget.get() {
      return plan.clone().map_err(Error::Invalid);
    }
    self.cache_budget.clone().map_err(Error::Invalid)
  }

  /// Returns the cross-core cache metrics and live-resize handle (`SY1_33`).
  #[cfg(feature = "role-kv")]
  #[must_use]
  pub fn cache_ctrl(&self) -> NodeCacheCtrl {
    NodeCacheCtrl::new(self.cache_ctrl_tx_li.clone())
  }

  /// Queries aggregated live hybrid cache metrics across all worker cores (`SY1_33`).
  #[cfg(feature = "role-kv")]
  pub async fn cache_stats(&self) -> Result<NodeCacheStats> {
    self.cache_ctrl().cache_stats().await
  }

  /// Returns the witness control channel sender for wiring into [`crate::admin::http::AdminState`].
  #[must_use]
  pub fn witness_ctrl_tx(&self) -> WitnessCtrlTx {
    self.witness.ctrl_tx()
  }

  /// Returns the per-core commit wakeup notifier for `core_idx` on the calling core thread.
  #[must_use]
  pub fn commit_wake_for_core(&self, core_idx: usize) -> Option<Rc<Notify>> {
    if core_idx >= self.total_cores {
      return None;
    }
    CORE_COMMIT_WAKE.with(|cell| {
      let mut map = cell.borrow_mut();
      let key = (self.commit_wake_id, core_idx);
      if let Some((tok, wake)) = map.get(&key)
        && tok.strong_count() > 0
      {
        return Some(Rc::clone(wake));
      }
      map.retain(|_, (tok, _)| tok.strong_count() > 0);
      let wake = Rc::new(Notify::new());
      map.insert(
        key,
        (Arc::downgrade(&self.commit_wake_token), Rc::clone(&wake)),
      );
      Some(wake)
    })
  }

  /// Returns a reference to the shared consensus witness relay hub.
  #[must_use]
  pub fn witness(&self) -> &WitnessRelayMesh {
    &self.witness
  }

  /// Returns the shard control channel sender (`Drain` / `Acquire`).
  #[cfg(feature = "role-kv")]
  #[must_use]
  pub fn shard_ctrl_tx(&self) -> MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>> {
    self.shard_ctrl_tx.clone()
  }

  /// Spawns the single core-0 shard ownership registry actor for this mesh.
  #[cfg(feature = "role-kv")]
  pub fn spawn_mesh_actor(&self, stop: &Shutdown) -> Result<ListenerHandle> {
    spawn_kv_mesh_actor(
      self.total_cores,
      self.mesh_rx.clone(),
      self.mesh_stopped_tx_slot.try_recv().ok(),
      stop,
    )
  }

  /// Returns a clone of the topology coordinator attached to this mesh.
  #[cfg(feature = "role-kv")]
  #[must_use]
  pub fn topo(&self) -> NodeTopoCoord {
    self.topo.clone()
  }

  /// Returns the general KV forwarding receiver for `core_idx`.
  #[cfg(feature = "role-kv")]
  #[must_use]
  pub fn core_kv_rx(&self, core_idx: usize) -> Option<MAsyncRx<mpmc::Ring<CoreKvCmd>>> {
    self.kv_rx_li.get(core_idx).cloned()
  }

  /// Constructs a [`NodeCoreKvDispatch`] bound to `core_idx` and `mgr` using this mesh's mailboxes.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Server`] if [`ShardKvStore::try_new`] cannot initialize its system HLC clock.
  #[cfg(feature = "role-kv")]
  pub fn dispatch_for_core(
    &self,
    core_idx: usize,
    self_node: NodeId,
    mgr: NodeShardMgr,
  ) -> Result<NodeCoreKvDispatch> {
    let local_srv = ShardKvStore::try_new(Rc::clone(&mgr))
      .map_err(|err| Error::Server(format!("ShardKvStore init failed: {err}")))?;
    Ok(NodeCoreKvDispatch {
      local_core: core_idx,
      total_cores: self.total_cores,
      self_node,
      mgr,
      local_store: Rc::new(local_srv),
      topo: self.topo.clone(),
      mesh_tx: self.mesh_tx.clone(),
      mesh_stopped_rx: self.mesh_stopped_rx.clone(),
      kv_tx_li: self.kv_tx_li.clone(),
      kv_lock_tx_li: self.kv_lock_tx_li.clone(),
      kv_rel_tx_li: self.kv_rel_tx_li.clone(),
      ctrl_tx_li: self.ctrl_tx_li.clone(),
      remote_core_cache: Rc::default(),
      not_drained_cache: Rc::default(),
      stop_signal: MeshStopSignal::new(self.mesh_stopped_rx.clone()),
      commit_wake: self.commit_wake_for_core(core_idx),
    })
  }

  /// Registers `core_idx` as the active shard owner on this mesh.
  #[cfg(feature = "role-kv")]
  pub async fn register_shard_owner(&self, shard_id: u64, core_idx: usize) {
    let _ = self
      .mesh_tx
      .send(KvMeshCmd::RegisterShard { shard_id, core_idx })
      .await;
  }

  /// Make a validated lease immediately visible on this node. A witness-backed
  /// node publishes topology only when it receives a committed snapshot.
  #[cfg(feature = "role-kv")]
  pub async fn register_live_grant(
    &self,
    core_idx: usize,
    grant: LeaseGrant,
    witness_seed_li: &[SocketAddr],
  ) {
    self.register_shard_owner(grant.shard.0, core_idx).await;
    if witness_seed_li.is_empty() {
      self
        .topo
        .upsert_shard_grant(grant.shard, grant.owner, grant.epoch)
        .await;
    }
  }

  #[cfg(feature = "role-kv")]
  pub(super) async fn remove_shard_owner(&self, shard_id: u64) {
    let _ = self.mesh_tx.send(KvMeshCmd::RemoveShard { shard_id }).await;
  }

  #[cfg(feature = "role-kv")]
  pub(super) async fn mark_shard_drained(&self, shard_id: u64, epoch: u64) {
    let _ = self
      .mesh_tx
      .send(KvMeshCmd::MarkDrained { shard_id, epoch })
      .await;
  }

  /// Wakes every core's commit notifier on lease ownership/epoch transitions (`IF175`).
  #[cfg(feature = "role-kv")]
  pub(super) fn notify_all_commit_wakes(&self) {
    CORE_COMMIT_WAKE.with(|cell| {
      for (&(id, _), (tok, wake)) in cell.borrow().iter() {
        if id == self.commit_wake_id && tok.strong_count() > 0 {
          wake.notify_one();
        }
      }
    });
    if self.total_cores > 1 {
      for (idx, tx) in self.kv_tx_li.iter().enumerate() {
        let is_local = CORE_COMMIT_WAKE.with(|cell| {
          cell
            .borrow()
            .get(&(self.commit_wake_id, idx))
            .is_some_and(|(tok, _)| tok.strong_count() > 0)
        });
        if !is_local {
          let _ = tx.try_send(CoreKvCmd::Wake);
        }
      }
    }
  }

  #[cfg(feature = "role-kv")]
  pub(super) async fn may_acquire_on_demand(&self, shard_id: u64, local: NodeId) -> bool {
    let sid = ShardId::new(shard_id);
    let Ok(Some((owner, ep_opt))) = self.topo.shard_owner(sid).await else {
      return false;
    };
    owner == local
      && !is_shard_drained(&self.mesh_tx, &self.mesh_stopped_rx, shard_id, ep_opt).await
      && self.topo.may_acquire_on_demand(sid, local).await
  }

  /// Queries which core currently holds `shard_id` on this mesh.
  #[cfg(feature = "role-kv")]
  pub async fn lookup_shard_owner(&self, shard_id: u64) -> Option<usize> {
    let (reply, rx) = pooled_reply_channel_with_cap::<Option<usize>>(HOT_REPLY_POOL_CAP);
    if !matches!(
      select(
        self.mesh_stopped_rx.recv(),
        self
          .mesh_tx
          .send(KvMeshCmd::LookupShard { shard_id, reply })
      )
      .await,
      Either::Right(Ok(()))
    ) {
      return None;
    }
    match select(self.mesh_stopped_rx.recv(), rx).await {
      Either::Right(Ok(Ok(owner))) => owner,
      _ => None,
    }
  }

  /// Returns total cross-core shard-ownership lookups served by the core-0 mesh actor (`IF88`).
  #[cfg(feature = "role-kv")]
  pub async fn mesh_lookup_cnt(&self) -> u64 {
    let (reply, rx) = mpmc::one_async();
    if !matches!(
      select(
        self.mesh_stopped_rx.recv(),
        self.mesh_tx.send(KvMeshCmd::LookupCount { reply })
      )
      .await,
      Either::Right(Ok(()))
    ) {
      return 0;
    }
    match select(self.mesh_stopped_rx.recv(), rx.recv()).await {
      Either::Right(Ok(cnt)) => cnt,
      _ => 0,
    }
  }

  #[cfg(feature = "role-kv")]
  async fn mark_core_ready(&self) {
    let _ = select(
      self.mesh_stopped_rx.recv(),
      self.mesh_tx.send(KvMeshCmd::MarkCoreReady),
    )
    .await;
  }

  #[cfg(feature = "role-kv")]
  async fn wait_all_cores_ready(&self, stop: &Shutdown) {
    if stop.hit() {
      return;
    }
    let (reply, rx) = mpmc::one_async();
    if matches!(
      select(
        self.mesh_stopped_rx.recv(),
        self.mesh_tx.send(KvMeshCmd::WaitAllReady { reply })
      )
      .await,
      Either::Right(Ok(()))
    ) {
      let _ = select(stop.wait(), select(self.mesh_stopped_rx.recv(), rx.recv())).await;
    }
  }
}
mod boot;
#[cfg(feature = "role-kv")]
mod cache_budget;
#[cfg(feature = "role-kv")]
pub mod compact_sched;
#[cfg(feature = "role-kv")]
mod error;
#[cfg(feature = "role-kv")]
pub mod safepoint;
pub use boot::{boot_node_kv, boot_node_kv_with_mesh, boot_node_kv_with_net};
#[cfg(feature = "role-kv")]
pub use cache_budget::{
  CacheBudgetPlan, CacheSubBudget, CoreCacheCtrlCmd, CoreCacheSnapshot, DEFAULT_CACHE_REGION_CNT,
  NodeCacheCtrl, NodeCacheStats, clamp_budget_for_dir, clamp_budget_with_avail_disk,
  plan_cache_budget, plan_cache_budget_for_dir, plan_cache_budget_with_regions,
  probe_dir_avail_bytes, probe_dir_avail_bytes_checked, probe_host_mem_bytes,
  spawn_core_cache_ctrl_loop,
};
#[cfg(all(feature = "role-kv", feature = "role-compact", feature = "role-sql"))]
pub use compact_sched::reconcile_committed_bottommost_usage;
#[cfg(feature = "role-kv")]
pub use compact_sched::{
  ShardCompactPolicy, authorized_gc_safe_point, drive_held_shard_compaction_once,
  drive_shard_compaction_once, drive_shard_compaction_once_with_gc_floor, scope_for_shard,
  spawn_shard_compact_loop, sweep_expired_usage_reports,
};
#[cfg(feature = "role-kv")]
pub use error::{AcquireErr, AcquireLeaseOpts, acquire_lease_bounded};
#[cfg(feature = "role-kv")]
pub use safepoint::{SafepointRoundReport, drive_safepoint_round, spawn_safepoint_loop};

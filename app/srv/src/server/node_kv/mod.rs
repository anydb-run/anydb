//! Per-core `ShardMgr` lease lifecycle, remote `SVC_LEASE` client, and KV assembly (`P02` + `IF145` + `IF146` + `IF157` + `IF189`).

#[cfg(all(feature = "role-kv", target_os = "linux"))]
use std::fs;

#[cfg(feature = "role-kv")]
use {
  anydb_kv_rpc::{KvRpcErr, ShardKvStore},
  anydb_net::Shutdown,
  anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi},
  anydb_spi_type::{NodeId, ShardId},
  core::{
    cell::RefCell, error::Error as CoreError, fmt, future::Future, result::Result as CoreResult,
    time::Duration,
  },
  hio::{Either, select, time::sleep},
  hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc},
  hio_exec::{Deadline, timeout_at},
  ihash::{HashMap, HashMapExt},
  std::{net::SocketAddr, rc::Rc, time::Instant},
};

#[cfg(feature = "role-kv")]
pub use super::node_kv_dispatch::{CoreKvCmd, NodeCoreKvDispatch, NodeShardMgr};
use super::node_witness::WitnessRelayMesh;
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
  node_kv_dispatch::{CoreRelCmd, KvMeshCmd, spawn_kv_mesh_actor},
  node_topo::{NodeShardCtrlCmd, NodeTopoCoord, WireShardGrant},
};
#[cfg(feature = "role-kv")]
use crate::error::{Error, Result};

#[cfg(feature = "role-kv")]
pub(super) const DEFAULT_LEASE_TTL_MS: u64 = 15_000;
#[cfg(feature = "role-kv")]
const ACQUIRE_RETRY_INIT: Duration = Duration::from_millis(25);
#[cfg(feature = "role-kv")]
const ACQUIRE_RETRY_MAX: Duration = Duration::from_millis(250);

/// Structured shard lease acquisition failure (`RV19_05` + `RV29_01`).
#[cfg(feature = "role-kv")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcquireErr {
  /// Ownership was fenced permanently (`KvRpcErr::NotHeld`).
  Fenced { shard_id: u64, detail: String },
  /// Lease epoch moved ahead concurrently during handoff (`KvRpcErr::NotHeld`;
  /// retryable only when topology still assigns ownership to this node).
  StaleEpoch { shard_id: u64, detail: String },
  /// Active shard lease is already held by another peer node (`KvRpcErr::NotHeld`).
  HeldByPeer {
    shard_id: u64,
    owner: u64,
    detail: String,
  },
  /// Transient leadership, quorum, lease expiry, IO, or routing unavailability.
  Unavailable { shard_id: u64, detail: String },
  /// Non-retryable internal or invalid-argument failure.
  Internal { shard_id: u64, detail: String },
}

#[cfg(feature = "role-kv")]
impl fmt::Display for AcquireErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Fenced { shard_id, detail } => write!(f, "shard `{shard_id}` acquire fenced: {detail}"),
      Self::StaleEpoch { shard_id, detail } => {
        write!(f, "shard `{shard_id}` acquire stale epoch: {detail}")
      }
      Self::HeldByPeer {
        shard_id,
        owner,
        detail,
      } => write!(f, "shard `{shard_id}` held by peer `{owner}`: {detail}"),
      Self::Unavailable { shard_id, detail } => {
        write!(f, "shard `{shard_id}` acquire unavailable: {detail}")
      }
      Self::Internal { shard_id, detail } => {
        write!(f, "shard `{shard_id}` acquire failed: {detail}")
      }
    }
  }
}

#[cfg(feature = "role-kv")]
impl CoreError for AcquireErr {}

#[cfg(feature = "role-kv")]
impl AcquireErr {
  #[must_use]
  pub fn from_driver(shard_id: u64, err: &DriverErr) -> Self {
    let detail = err.to_string();
    match err {
      DriverErr::Fenced => Self::Fenced { shard_id, detail },
      DriverErr::StaleEpoch { .. } => Self::StaleEpoch { shard_id, detail },
      DriverErr::NotLeader { .. }
      | DriverErr::NoQuorum
      | DriverErr::LeaseExpired
      | DriverErr::Partitioned(_)
      | DriverErr::NotRoutable(_)
      | DriverErr::Io(_) => Self::Unavailable { shard_id, detail },
      DriverErr::StaleVer { .. }
      | DriverErr::TornLog { .. }
      | DriverErr::InvalidInput(_)
      | DriverErr::NotFound(_)
      | DriverErr::Internal(_) => Self::Internal { shard_id, detail },
      _ => Self::Internal { shard_id, detail },
    }
  }

  #[must_use]
  pub fn from_srv_err(shard_id: u64, err: Error) -> Self {
    match err {
      Error::Invalid(detail) => Self::Internal { shard_id, detail },
      other => Self::Unavailable {
        shard_id,
        detail: other.to_string(),
      },
    }
  }

  #[inline]
  #[must_use]
  pub const fn is_retryable(&self) -> bool {
    matches!(self, Self::Unavailable { .. })
  }

  #[inline]
  #[must_use]
  pub const fn is_retryable_when_owner(&self, same_owner: bool) -> bool {
    matches!(self, Self::Unavailable { .. })
      || (same_owner && matches!(self, Self::StaleEpoch { .. }))
  }

  #[must_use]
  pub fn into_kv_rpc_err(self, shard: ShardId) -> KvRpcErr {
    match self {
      Self::Fenced { .. } | Self::StaleEpoch { .. } | Self::HeldByPeer { .. } => {
        KvRpcErr::NotHeld(shard)
      }
      Self::Unavailable { .. } => KvRpcErr::Unavailable(self.to_string().into()),
      Self::Internal { .. } => KvRpcErr::Internal(self.to_string().into()),
    }
  }
}

/// Options controlling bounded shard lease acquisition retries (`RV29_01`).
#[cfg(feature = "role-kv")]
#[derive(Debug, Clone, Copy)]
pub struct AcquireLeaseOpts {
  pub shard: ShardId,
  pub self_node: NodeId,
  pub budget: Duration,
  pub retry_quorum: bool,
}

/// Acquires `opts.shard` lease with a single structured retry policy bounded by `opts.budget` (`RV29_01`).
#[cfg(feature = "role-kv")]
pub async fn acquire_lease_bounded<L, T, F, Fut>(
  lease_client: &mut L,
  opts: AcquireLeaseOpts,
  stop: &Shutdown,
  mut check_owner: F,
) -> CoreResult<LeaseGrant, AcquireErr>
where
  L: LeaseSpi,
  F: FnMut(ShardId) -> Fut,
  Fut: Future<Output = Result<Option<(NodeId, T)>>>,
{
  let AcquireLeaseOpts {
    shard,
    self_node,
    budget,
    retry_quorum,
  } = opts;
  let deadline_at = Instant::now() + budget;
  let deadline = Deadline::Instant(deadline_at);
  let mut backoff = ACQUIRE_RETRY_INIT;
  let mut not_leader_retries = 0_u8;
  let mut last_err: Option<AcquireErr> = None;

  loop {
    if stop.hit() {
      return Err(last_err.unwrap_or_else(|| AcquireErr::Unavailable {
        shard_id: shard.0,
        detail: String::from("shard lease acquisition interrupted by shutdown"),
      }));
    }

    let attempt = select(
      stop.wait(),
      timeout_at(deadline, lease_client.acquire(shard)),
    )
    .await;
    let (err, is_quorum_err, not_leader_hint) = match attempt {
      Either::Left(()) => {
        return Err(last_err.unwrap_or_else(|| AcquireErr::Unavailable {
          shard_id: shard.0,
          detail: String::from("shard lease acquisition interrupted by shutdown"),
        }));
      }
      Either::Right(Err(_elapsed)) => {
        return Err(last_err.unwrap_or_else(|| AcquireErr::Unavailable {
          shard_id: shard.0,
          detail: format!("shard `{}` witness lease acquire timed out", shard.0),
        }));
      }
      Either::Right(Ok(Ok(grant))) => return Ok(grant),
      Either::Right(Ok(Err(driver_err))) => {
        let quorum_err = matches!(
          driver_err,
          DriverErr::NoQuorum | DriverErr::Partitioned(_) | DriverErr::NotRoutable(_)
        );
        let nl_hint = match driver_err {
          DriverErr::NotLeader { hint } => Some(hint),
          _ => None,
        };
        (
          AcquireErr::from_driver(shard.0, &driver_err),
          quorum_err,
          nl_hint,
        )
      }
    };

    if !retry_quorum && is_quorum_err {
      return Err(err);
    }
    if let Some(hint) = not_leader_hint {
      not_leader_retries = not_leader_retries.saturating_add(1);
      if not_leader_retries > 2 {
        if let Some(owner) = hint
          && owner != self_node
        {
          return Err(AcquireErr::HeldByPeer {
            shard_id: shard.0,
            owner: owner.0,
            detail: err.to_string(),
          });
        }
        if !retry_quorum {
          return Err(err);
        }
      }
    }

    let retry_unexpired = retry_quorum
      && matches!(&err, AcquireErr::Internal { detail, .. } if detail.contains("active lease not expired"))
      && matches!(check_owner(shard).await, Ok(Some((owner, _))) if owner == self_node);
    let same_owner = if matches!(err, AcquireErr::StaleEpoch { .. }) {
      matches!(check_owner(shard).await, Ok(Some((owner, _))) if owner == self_node)
    } else {
      false
    };
    if !retry_unexpired && !err.is_retryable_when_owner(same_owner) {
      return Err(err);
    }
    last_err = Some(err);

    let rem = deadline_at.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      return Err(last_err.unwrap_or_else(|| AcquireErr::Unavailable {
        shard_id: shard.0,
        detail: format!("shard `{}` witness lease acquire timed out", shard.0),
      }));
    }
    let step = backoff.min(rem);
    if matches!(select(stop.wait(), sleep(step)).await, Either::Left(())) {
      return Err(last_err.unwrap_or_else(|| AcquireErr::Unavailable {
        shard_id: shard.0,
        detail: String::from("shard lease acquisition interrupted by shutdown"),
      }));
    }
    backoff = backoff.saturating_mul(2).min(ACQUIRE_RETRY_MAX);
  }
}

/// Per-core lease control command (`IF158` fenced drain + acquire).
#[cfg(feature = "role-kv")]
pub enum CoreLeaseCmd {
  Drain {
    shard_id: u64,
    expected_owner: Option<u64>,
    expected_epoch: Option<u64>,
    reply: MAsyncTx<mpmc::One<Result<u64>>>,
  },
  Acquire {
    shard_id: u64,
    reply: MAsyncTx<mpmc::One<CoreResult<u64, AcquireErr>>>,
  },
}

#[cfg(feature = "role-kv")]
#[derive(Clone)]
struct CoreBootPlan {
  incarnation: u64,
  shard_count: u32,
  startup_shard_li: Vec<u64>,
  topo_seed_li: Vec<SocketAddr>,
}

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
    let (
      mut kv_tx_li,
      mut kv_rx_li,
      mut kv_lock_tx_li,
      mut kv_lock_rx_li,
      mut kv_rel_tx_li,
      mut kv_rel_rx_li,
      mut ctrl_tx_li,
      mut ctrl_rx_li,
    ) = (
      Vec::with_capacity(cores),
      Vec::with_capacity(cores),
      Vec::with_capacity(cores),
      Vec::with_capacity(cores),
      Vec::with_capacity(cores),
      Vec::with_capacity(cores),
      Vec::with_capacity(cores),
      Vec::with_capacity(cores),
    );
    #[cfg(feature = "role-kv")]
    for _ in 0..cores {
      let ((ktx, krx), (ltx, lrx), (rtx, rrx), (ctx, crx)) = (
        mpmc::bounded_async(128),
        mpmc::bounded_async(128),
        mpmc::bounded_async(64),
        mpmc::bounded_async(16),
      );
      kv_tx_li.push(ktx);
      kv_rx_li.push(krx);
      kv_lock_tx_li.push(ltx);
      kv_lock_rx_li.push(lrx);
      kv_rel_tx_li.push(rtx);
      kv_rel_rx_li.push(rrx);
      ctrl_tx_li.push(ctx);
      ctrl_rx_li.push(crx);
    }
    #[cfg(feature = "role-kv")]
    let sib = cores.saturating_sub(1);
    #[cfg(feature = "role-kv")]
    let (mut boot_plan_tx_li, mut boot_plan_rx_li, mut announced_tx_li, mut announced_rx_li) = (
      Vec::with_capacity(sib),
      Vec::with_capacity(sib),
      Vec::with_capacity(sib),
      Vec::with_capacity(sib),
    );
    #[cfg(feature = "role-kv")]
    for _ in 0..sib {
      let ((ptx, prx), (atx, arx)) = (mpmc::one_async(), mpmc::one_async());
      boot_plan_tx_li.push(ptx);
      boot_plan_rx_li.push(prx);
      announced_tx_li.push(atx);
      announced_rx_li.push(arx);
    }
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
      #[cfg(feature = "role-kv")]
      total_cores: cores,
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
      cache_budget,
    }
  }

  /// Returns the startup-planned per-core KV cache budget (`IF185`).
  #[cfg(feature = "role-kv")]
  pub fn cache_budget(&self) -> Result<CacheBudgetPlan> {
    self.cache_budget.clone().map_err(Error::Invalid)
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
      remote_core_cache: Rc::new(RefCell::new(HashMap::new())),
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

  #[cfg(feature = "role-kv")]
  pub(super) async fn remove_shard_owner(&self, shard_id: u64) {
    let _ = self.mesh_tx.send(KvMeshCmd::RemoveShard { shard_id }).await;
  }

  #[cfg(feature = "role-kv")]
  pub(super) async fn mark_shard_drained(&self, shard_id: u64) {
    let _ = self.mesh_tx.send(KvMeshCmd::MarkDrained { shard_id }).await;
  }

  /// Queries which core currently holds `shard_id` on this mesh.
  #[cfg(feature = "role-kv")]
  pub async fn lookup_shard_owner(&self, shard_id: u64) -> Option<usize> {
    let (reply, rx) = mpmc::one_async();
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
    match select(self.mesh_stopped_rx.recv(), rx.recv()).await {
      Either::Right(Ok(owner)) => owner,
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
    if total_kb.is_none()
      && let Some(rest) = line.strip_prefix("MemTotal:")
    {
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
  const ZONE_ALIGN_BYTE: u64 = 64 * 1024;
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
  // Align down to 64 KiB (covers x86_64 4 KiB and aarch64 4K/16K/64K pages); bounds are 64 KiB-aligned.
  let zone_bytes = (dram_u64.clamp(MIN_PER_CORE_ZONE_BYTE, MAX_PER_CORE_ZONE_BYTE)
    / ZONE_ALIGN_BYTE)
    * ZONE_ALIGN_BYTE;
  Ok(CacheBudgetPlan {
    dram_cap,
    zone_bytes,
  })
}

mod boot;
pub use boot::{boot_node_kv, boot_node_kv_with_mesh};

//! Cluster-wide activity, replication and cancel-signal assembly.
//!
//! The embedded engine keeps a small per-core cache of the coordination tables
//! so the synchronous `MetaSource` contract can answer `pg_stat_activity`,
//! `pg_stat_replication` and cross-node `pg_cancel_backend` without blocking a
//! statement on a lease read. [`EngineCtx::refresh_cluster_view`] refreshes the
//! cache from `SYS_NODE_LEASE` and `SYS_REPL_SLOT`, and
//! [`EngineCtx::flush_cancel_signal_li`] persists staged backend signals to
//! `SYS_CANCEL_SIGNAL`.

mod cancel;
mod db_session;

use core::{future::Future, marker::PhantomData, slice::from_ref};
use std::{rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, EngineKind, LeaseOwnerId, NodeId, TenantId, TimeoutBudget, Tso, now_ms, strinc,
  tso_physical_ms,
};
use anydb_catalog::{
  CancelAuth, CancelReason, CancelSignal, NodeLease, SYS_NOTIFY_LOG, SYS_REPL_SLOT,
  cancel_signal_prefix, table_boundary, table_prefix_with,
};
use anydb_cdc::{Error as AnydbCdcError, PipelineCfg, Result as CdcResult};
use anydb_engine_spi::ChangeOp;
use anydb_kv::{KvClient, ReadMode, ScanReq, TiKvClient};
use anydb_net::{PID_SEQ_BROADCAST, PID_SEQ_MASK, encode_pid, pid_node_id};
use anydb_pg_repl::SlotState;
use anydb_pg_server::{
  Error as AnydbPgServerError, Result as ServerResult,
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi},
  notify::{decode_notification_tag, parse_notify_log_key},
};
use anydb_runtime::{
  Error, Result,
  runtime::{CdcFeedSpi, CdcOpen, GrpcFeed, RuntimeCdcFeed},
};
use anydb_sysview::{ActivityMeta, BackendSignal, BackendSignalKind, ReplicationMeta};
pub(crate) use cancel::SessionCancel;
pub use cancel::{EmbedCancelListener, EmbedNotifyListener};
pub use db_session::{IdleDbAction, LocalAbortHook, PeerDbHook, PeerDbReplyRx, PeerDbReq};
use hio_sync::AbortSource;

use crate::engine::{CancelReg, EngineCtx, node_id_wire};

/// Lifetime of one staged cross-node cancel signal.
pub(crate) const CANCEL_SIGNAL_TTL_MS: u64 = 30_000;
/// Heartbeat lifetime of one compute node lease.
pub(crate) const NODE_LEASE_TTL_MS: u64 = 30_000;
/// Truncation limit of the query text rendered by `pg_stat_activity`.
const ACTIVITY_QUERY_MAX: usize = 128;

/// Stable positive pid that represents one compute node in cluster views.
///
/// The pid uses the node-wide broadcast form of the frozen wire layout: the
/// node id in the high field and the reserved zero sequence in the low field.
pub(crate) fn node_pid_of(node_id: NodeId) -> i32 {
  // The frozen layout tops out at i32::MAX, so the bit pattern reinterprets
  // exactly; a validated node id always has a non-zero node field.
  encode_pid(node_id_wire(node_id), 0, PID_SEQ_BROADCAST) as i32
}

/// Globally unique synthetic backend pid of one embedded session.
///
/// The node identity occupies the high field and the worker core the middle
/// field, so two stateless nodes never share a `pg_stat_activity` pid or a
/// notification sender pid, even though both start their Tier-2 session
/// counter at one. The 13-bit sequence bounds one core to 8191 live synthetic
/// pids, the same per-listener cap the wire allocator enforces.
pub(crate) fn embedded_pid(node_id: NodeId, core_id: usize, tier2_id: u64) -> u32 {
  // The remainder is below the sequence mask, so the narrowing cast is exact.
  let seq = (tier2_id % u64::from(PID_SEQ_MASK)) as u32 + 1;
  encode_pid(node_id_wire(node_id), core_id, seq)
}

/// Owning node identity encoded in the high field of a synthetic pid.
///
/// Both node pids and session pids reserve the high twelve bits for their
/// node, so a cancel signal can address the owning node without a lookup.
pub(crate) const fn node_id_of_pid(pid: u32) -> u64 {
  pid_node_id(pid) as u64
}

/// Cached cluster rows rendered by the virtual system views.
#[derive(Debug, Clone, Default)]
pub struct ClusterViewState {
  /// Live compute-node leases mapped onto the caller's database.
  pub node_lease_li: Vec<NodeLease>,
  /// Active logical replication slots across the cluster.
  pub slot_li: Vec<(u64, u64, SlotState)>,
}

/// One local backend registered in the activity view.
#[derive(Debug, Clone)]
pub struct SessionActivity {
  /// Tenant owning the backend.
  pub tenant_id: TenantId,
  /// Database owning the backend.
  pub db_id: DatabaseId,
  /// Database OID visible in `pg_stat_activity`.
  pub datid: u32,
  /// Database name visible in `pg_stat_activity`.
  pub datname: String,
  /// Authenticated role name.
  pub usename: String,
  /// Authenticated role OID.
  pub usesysid: u32,
  /// Client application name.
  pub application_name: String,
  /// Unix seconds when the backend started.
  pub backend_start: i64,
  /// Current or last query text.
  pub query: String,
  /// Backend state such as `active` or `idle`.
  pub state: String,
}

impl<B: KvClient> EngineCtx<B> {
  /// Stable positive pid that represents this compute node in cluster views.
  #[inline]
  pub fn node_pid(&self) -> i32 {
    node_pid_of(self.node_id)
  }

  /// Wire (32-bit) broadcast pid of this compute node.
  ///
  /// The node field was validated at construction, so the positive 31-bit pid
  /// needs no fallible narrowing before it enters a wire comparison.
  #[inline]
  pub fn node_pid_u32(&self) -> u32 {
    self.node_pid() as u32
  }

  /// Wire (32-bit) view of this core's node identity.
  #[inline]
  pub const fn node_id_wire(&self) -> u32 {
    node_id_wire(self.node_id)
  }

  /// Publishes this node's lease when its applied catalog version advanced.
  ///
  /// Schema-convergence barriers poll `SYS_NODE_LEASE.applied_schema_ver`, so
  /// deferring a new version to the next periodic heartbeat would stall every
  /// local DDL for up to a third of the lease TTL.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub(crate) async fn heartbeat_node_lease(
    &self,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let applied_ver = self.applied_schema_epoch();
    // A starting or ending explicit transaction must reach the cluster lease
    // promptly, otherwise the safe point can pass a snapshot still in use.
    let oldest = self.oldest_active_start_ts();
    let last_ms = self.lease.last_node_lease_ms.get();
    if last_ms != 0
      && applied_ver <= self.lease.last_node_lease_ver.get()
      && oldest == self.lease.last_node_lease_oldest.get()
      && now_ms.saturating_sub(last_ms) < NODE_LEASE_TTL_MS / 3
    {
      return Ok(());
    }
    self.publish_node_lease(budget).await?;
    // Record the observation only after a committed heartbeat, so a failed
    // store call is retried on the next tick instead of waiting for the TTL.
    self.lease.last_node_lease_ms.set(now_ms);
    self.lease.last_node_lease_ver.set(applied_ver);
    self.lease.last_node_lease_oldest.set(oldest);
    Ok(())
  }

  /// Publishes or renews this compute node's `SYS_NODE_LEASE` heartbeat.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub async fn publish_node_lease(&self, budget: TimeoutBudget) -> Result<()> {
    let node_id = self.node_id;
    let template = NodeLease {
      node_id,
      owner_id: LeaseOwnerId::new(self.node_owner_raw()),
      expire_ts_ms: 0,
      applied_schema_ver: self.applied_schema_epoch(),
      oldest_active_start_ts: self.oldest_active_start_ts(),
    };
    // Observe the TSO clock before the commit so the local proof checks can
    // translate their wall clock into the clock that stamped the lease.
    let tso_now = tso_physical_ms(self.store.tso.tso().await.map_err(Error::from)?);
    self
      .lease
      .tso_wall_offset_ms
      .set(tso_now as i64 - now_ms() as i64);
    let current = self
      .catalog
      .kv
      .get_node_lease(node_id.get(), budget)
      .await?;
    let committed = if current.is_some() {
      self
        .catalog
        .kv
        .renew_node_lease(template, NODE_LEASE_TTL_MS, budget)
        .await?
    } else {
      self
        .catalog
        .kv
        .acquire_node_lease(template, NODE_LEASE_TTL_MS, budget)
        .await?
    };
    let Some(lease) = committed else {
      // Another incarnation owns a live lease for this node id or the CAS lost
      // the race, so no heartbeat was committed. The zero-RPC proof must expire
      // and the cluster view must drop this node's stale observation instead of
      // fabricating liveness.
      self.lease.schema_validator.expire_lease();
      self
        .cluster
        .cluster_view
        .borrow_mut()
        .node_lease_li
        .retain(|lease| lease.node_id != node_id);
      return Ok(());
    };
    // A committed heartbeat is also the local lease observation: the zero-RPC
    // schema proof and the cluster view must see the value the store committed
    // without waiting for the next remote scan.
    if !self.lease.schema_validator.observe_lease(&lease, tso_now) {
      log::warn!("anydb: committed node lease was rejected by the local schema proof");
    }
    {
      let mut view = self.cluster.cluster_view.borrow_mut();
      view.node_lease_li.retain(|lease| lease.node_id != node_id);
      view.node_lease_li.push(lease);
    }
    Ok(())
  }

  /// Refreshes the coordination cache from `SYS_NODE_LEASE` and `SYS_REPL_SLOT`.
  ///
  /// # Errors
  ///
  /// Returns the TSO, catalog or backend scan failure.
  pub async fn refresh_cluster_view(&self, budget: TimeoutBudget) -> Result<()> {
    let ts = self.store.tso.tso().await.map_err(Error::from)?;
    let now_ms = tso_physical_ms(ts);
    let lease_li: Vec<NodeLease> = self
      .catalog
      .kv
      .list_node_lease_li(budget)
      .await?
      .into_iter()
      .filter(|lease| lease.is_live(now_ms))
      .collect();
    let begin = table_prefix_with(SYS_REPL_SLOT, 0);
    let end = table_boundary(SYS_REPL_SLOT.saturating_add(1));
    let pair_li = self
      .catalog
      .kv
      .backend()
      .scan(ScanReq {
        begin,
        end,
        limit: u32::MAX,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "internal_catalog".into(),
        budget,
        now: Instant::now(),
      })
      .await?;
    let mut slot_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((tenant_id, db_id, _)) = parse_repl_slot_key(&key) else {
        continue;
      };
      let Ok(slot) = SlotState::decode(&raw) else {
        continue;
      };
      if slot.is_live(now_ms) {
        slot_li.push((tenant_id, db_id, slot));
      }
    }
    *self.cluster.cluster_view.borrow_mut() = ClusterViewState {
      node_lease_li: lease_li,
      slot_li,
    };
    Ok(())
  }

  /// Business activity rows visible to `(tenant, db)`.
  ///
  /// Only real backend sessions belong to a tenant scope; cluster compute-node
  /// rows are not tenant data and are deliberately excluded, so a caller can
  /// never treat a node broadcast pid as one of its own backends. The ACL-aware
  /// system view uses [`Self::cluster_activity_all_li`] instead.
  pub fn cluster_activity_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<ActivityMeta> {
    self.activity_scope_li(Some((tenant, db)))
  }

  /// Activity rows of every scope, filtered later by the session clamp.
  ///
  /// Node rows carry the reserved system scope `(TenantId(0), DatabaseId(0))`
  /// so the view's `admits` rule decides their visibility exactly as it does
  /// for local backends.
  pub fn cluster_activity_all_li(&self) -> Vec<ActivityMeta> {
    self.activity_scope_li(None)
  }

  /// Collects activity rows under an optional exact `(tenant, db)` scope.
  ///
  /// Node rows only appear in the unscoped cluster-wide view; a scoped caller
  /// receives its own business sessions and nothing that is not tenant data.
  fn activity_scope_li(&self, scope: Option<(TenantId, DatabaseId)>) -> Vec<ActivityMeta> {
    let mut row_li: Vec<ActivityMeta> = Vec::new();
    if scope.is_none() {
      row_li.extend(
        self
          .cluster
          .cluster_view
          .borrow()
          .node_lease_li
          .iter()
          .map(|lease| node_activity(lease, TenantId::new(0), DatabaseId::new(0))),
      );
    }
    // Parked wire sessions keep their pid, tenant and quota, so they must stay
    // visible even though their executor was dehydrated.
    for (pid, tenant_id, db_id) in self.parked_session_li() {
      if scope.is_none_or(|(tenant, db)| tenant_id == tenant && db_id == db) {
        row_li.push(parked_activity(pid, tenant_id, db_id));
      }
    }
    let reg = self.cluster.activity_map.borrow();
    for (pid, activity) in reg.iter() {
      let visible =
        scope.is_none_or(|(tenant, db)| activity.tenant_id == tenant && activity.db_id == db);
      if visible {
        row_li.push(local_activity(*pid, activity));
      }
    }
    row_li
  }

  /// WAL sender rows synthesized from live logical replication slots.
  pub fn cluster_replication_li(&self) -> Vec<ReplicationMeta> {
    self
      .cluster
      .cluster_view
      .borrow()
      .slot_li
      .iter()
      .map(|(tenant_id, _, slot)| replication_row(*tenant_id, slot))
      .collect()
  }

  /// Persists every staged `pg_cancel_backend` / `pg_terminate_backend` signal.
  ///
  /// # Errors
  ///
  /// Returns the TSO or catalog write failure.
  pub async fn flush_cancel_signal_li(&self, budget: TimeoutBudget) -> Result<()> {
    let staged_li: Vec<BackendSignal> = self.cluster.signal_li.borrow_mut().drain(..).collect();
    if staged_li.is_empty() {
      return Ok(());
    }
    let ts = self.store.tso.tso().await.map_err(Error::from)?;
    let expire_ts_ms = tso_physical_ms(ts).saturating_add(CANCEL_SIGNAL_TTL_MS);
    let node_pid = self.node_pid_u32();
    for request in staged_li {
      let reason = match request.kind {
        BackendSignalKind::Cancel => CancelReason::Cancel,
        BackendSignalKind::Terminate => CancelReason::Terminate,
      };
      let Ok(pid) = u32::try_from(request.pid) else {
        continue;
      };
      if pid == 0 {
        continue;
      }
      if pid != node_pid && self.cluster.cancel_map.borrow().contains_key(&pid) {
        self.cancel_backend_with(pid, reason);
        continue;
      }
      if pid == node_pid {
        self.cancel_backend_with(pid, reason);
      }
      let signal = CancelSignal {
        origin_id: self.advisory_origin(),
        expire_ts_ms,
        pid,
        reason,
        // Locally staged requests are emitted by this trusted node.
        auth: CancelAuth::Trusted,
      };
      self
        .catalog
        .kv
        .put_cancel_signal(node_id_of_pid(signal.pid), signal.pid, &signal, budget)
        .await?;
    }
    Ok(())
  }

  /// Deletes this node's heartbeat lease during a clean shutdown.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub async fn release_node_lease(&self, budget: TimeoutBudget) -> Result<()> {
    self
      .catalog
      .kv
      .release_node_lease(self.node_id.get(), self.advisory_origin(), budget)
      .await?;
    Ok(())
  }

  /// Registers one local backend for the activity view and cancel routing.
  pub(crate) fn register_session(
    &self,
    pid: u32,
    activity: SessionActivity,
    abort: Rc<AbortSource>,
  ) {
    self.cluster.activity_map.borrow_mut().insert(pid, activity);
    self
      .cluster
      .cancel_map
      .borrow_mut()
      .insert(pid, CancelReg { source: abort });
  }

  /// Removes one local backend from the activity view and cancel routing.
  pub(crate) fn unregister_session(&self, pid: u32) {
    self.cluster.activity_map.borrow_mut().remove(&pid);
    self.cluster.cancel_map.borrow_mut().remove(&pid);
    self.cluster.cancel_reason_map.borrow_mut().remove(&pid);
    // A database drop may be waiting for the last session of the target to go.
    self.cluster.session_drop_wake.notify_one();
  }

  /// Updates the query text and state rendered for one local backend.
  pub(crate) fn mark_session(&self, pid: u32, state: &str, query: &str) {
    if let Some(activity) = self.cluster.activity_map.borrow_mut().get_mut(&pid) {
      activity.state.clear();
      activity.state.push_str(state);
      activity.query.clear();
      // Truncate on a UTF-8 boundary without allocating a temporary string.
      let end = query
        .char_indices()
        .nth(ACTIVITY_QUERY_MAX)
        .map_or(query.len(), |(idx, _)| idx);
      activity.query.push_str(&query[..end]);
    }
  }

  /// Updates the client application name rendered for one local backend.
  pub(crate) fn set_session_application(&self, pid: u32, application_name: &str) {
    if let Some(activity) = self.cluster.activity_map.borrow_mut().get_mut(&pid) {
      activity.application_name.clear();
      activity.application_name.push_str(application_name);
    }
  }

  /// Aborts one local backend, or every local backend for this node's pid.
  pub fn cancel_backend(&self, pid: u32) -> bool {
    self.cancel_backend_with(pid, CancelReason::Cancel)
  }

  /// Aborts every local backend of this node and returns the affected pids.
  ///
  /// The wire listeners of every worker core are aborted through their
  /// registered hook even when this engine has no embedded backend registered:
  /// a node-wide signal must reach parked network connections too, not only the
  /// embedded sessions held in `cancel_map`.
  pub(crate) fn cancel_node_backend_li(&self, reason: CancelReason) -> Vec<u32> {
    let pid_li: Vec<u32> = self.cluster.cancel_map.borrow().keys().copied().collect();
    if !pid_li.is_empty() {
      let mut reason_map = self.cluster.cancel_reason_map.borrow_mut();
      for &local_pid in &pid_li {
        reason_map.insert(local_pid, reason);
      }
      drop(reason_map);
      for reg in self.cluster.cancel_map.borrow().values() {
        reg.source.abort();
      }
    }
    self.abort_local_all(reason);
    pid_li
  }

  /// Aborts one local backend and records why the signal was delivered.
  ///
  /// A pid missing from `cancel_map` may still belong to a network session that
  /// is parked in the wire listener, so the registered local hook is consulted
  /// for every signal instead of returning early.
  pub(crate) fn cancel_backend_with(&self, pid: u32, reason: CancelReason) -> bool {
    if pid == self.node_pid_u32() {
      self.cancel_node_backend_li(reason);
      return true;
    }
    let mut hit = false;
    let source = self
      .cluster
      .cancel_map
      .borrow()
      .get(&pid)
      .map(|reg| Rc::clone(&reg.source));
    if let Some(source) = source {
      self
        .cluster
        .cancel_reason_map
        .borrow_mut()
        .insert(pid, reason);
      source.abort();
      hit = true;
    }
    self.abort_local_pid(pid, reason) || hit
  }

  /// Whether an administrator terminated the local backend `pid`.
  pub(crate) fn session_terminated(&self, pid: u32) -> bool {
    self.cluster.cancel_reason_map.borrow().get(&pid) == Some(&CancelReason::Terminate)
  }

  /// Owner nonce stamped on cancel signals emitted by this core.
  fn advisory_origin(&self) -> LeaseOwnerId {
    LeaseOwnerId::new(self.node_owner_raw())
  }

  /// Fixed owner bytes of this compute node.
  pub(crate) fn node_owner_raw(&self) -> [u8; 16] {
    let mut raw = [0_u8; 16];
    raw[..4].copy_from_slice(&self.node_id_wire().to_be_bytes());
    raw
  }
}

/// One `pg_stat_activity` row per live compute node.
///
/// Node rows are cluster-wide, so they are rendered in the scope that asks for
/// them instead of whichever tenant happened to refresh the view first.
fn node_activity(lease: &NodeLease, tenant: TenantId, db: DatabaseId) -> ActivityMeta {
  let pid = node_pid_of(lease.node_id);
  ActivityMeta {
    tenant_id: tenant,
    db_id: db,
    datid: 0,
    datname: String::new(),
    pid,
    leader_pid: None,
    usesysid: 0,
    usename: String::new(),
    application_name: String::from("anydb"),
    client_addr: None,
    client_hostname: None,
    client_port: None,
    backend_start: 0,
    xact_start: None,
    query_start: None,
    state_change: None,
    wait_event_type: None,
    wait_event: None,
    state: String::from("idle"),
    backend_xid: None,
    backend_xmin: None,
    query_id: None,
    query: format!(
      "applied_schema_ver={} oldest_active_start_ts={}",
      lease.applied_schema_ver, lease.oldest_active_start_ts
    ),
    backend_type: String::from("compute node"),
  }
}

/// One `pg_stat_activity` row for a dehydrated wire backend.
fn parked_activity(pid: u32, tenant_id: TenantId, db_id: DatabaseId) -> ActivityMeta {
  ActivityMeta {
    tenant_id,
    db_id,
    // The OID view is a display field; saturating the raw identifier keeps the
    // conversion exact for every representable `u32` without a lossy fallback.
    datid: db_id.get().min(u64::from(u32::MAX)) as u32,
    datname: String::new(),
    pid: pid as i32,
    leader_pid: None,
    usesysid: 0,
    usename: String::new(),
    application_name: String::new(),
    client_addr: None,
    client_hostname: None,
    client_port: None,
    backend_start: 0,
    xact_start: None,
    query_start: None,
    state_change: None,
    wait_event_type: None,
    wait_event: None,
    state: String::from("idle"),
    backend_xid: None,
    backend_xmin: None,
    query_id: None,
    query: String::new(),
    backend_type: String::from("client backend"),
  }
}

/// One `pg_stat_activity` row for a local backend.
fn local_activity(pid: u32, activity: &SessionActivity) -> ActivityMeta {
  ActivityMeta {
    tenant_id: activity.tenant_id,
    db_id: activity.db_id,
    datid: activity.datid,
    datname: activity.datname.clone(),
    // Registered backend pids are positive 31-bit wire values, so the signed
    // view PostgreSQL reports is exact.
    pid: pid as i32,
    leader_pid: None,
    usesysid: activity.usesysid,
    usename: activity.usename.clone(),
    application_name: activity.application_name.clone(),
    client_addr: None,
    client_hostname: None,
    client_port: None,
    backend_start: activity.backend_start,
    xact_start: None,
    query_start: None,
    state_change: None,
    wait_event_type: None,
    wait_event: None,
    state: activity.state.clone(),
    backend_xid: None,
    backend_xmin: None,
    query_id: None,
    query: activity.query.clone(),
    backend_type: String::from("client backend"),
  }
}

/// One `pg_stat_replication` row per live slot lease.
fn replication_row(tenant_id: u64, slot: &SlotState) -> ReplicationMeta {
  ReplicationMeta {
    tenant_id: TenantId::new(tenant_id),
    pid: i32::try_from(slot.slot_id & 0x7fff_ffff)
      .unwrap_or(i32::MAX)
      .max(1),
    usesysid: 0,
    usename: String::new(),
    application_name: slot.name.clone(),
    client_addr: None,
    client_hostname: None,
    client_port: None,
    backend_start: 0,
    backend_xmin: None,
    state: String::from("streaming"),
    sent_lsn: Some(slot.confirmed_flush_lsn),
    write_lsn: Some(slot.confirmed_flush_lsn),
    flush_lsn: Some(slot.confirmed_flush_lsn),
    replay_lsn: None,
    write_lag: None,
    flush_lag: None,
    replay_lag: None,
    sync_priority: 0,
    sync_state: String::from("async"),
    reply_time: None,
  }
}

/// Parses one `SYS_REPL_SLOT` key into `(tenant, database, slot)`.
fn parse_repl_slot_key(key: &[u8]) -> Option<(u64, u64, u64)> {
  let prefix = table_prefix_with(SYS_REPL_SLOT, 0);
  let tail = key.strip_prefix(prefix.as_slice())?;
  if tail.len() != 24 {
    return None;
  }
  let tenant = u64::from_be_bytes(tail.get(..8)?.try_into().ok()?);
  let db = u64::from_be_bytes(tail.get(8..16)?.try_into().ok()?);
  let slot = u64::from_be_bytes(tail.get(16..24)?.try_into().ok()?);
  Some((tenant, db, slot))
}

/// Node-level cluster hook assembled from the embedded engine.
pub struct EmbedClusterHook<B: KvClient = TiKvClient, S: CdcFeedSpi = GrpcFeed> {
  engine: Rc<EngineCtx<B>>,
  /// Cancel-hub core of the listener server built by this hook.
  cancel_core: Option<usize>,
  /// Whether this hook builds the notification pipeline of its engine.
  notify: bool,
  /// Static CDC feed body selected by this hook.
  cdc: PhantomData<S>,
}

impl<B: KvClient> EmbedClusterHook<B, GrpcFeed> {
  /// Builds the hook over one core engine.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B>>) -> Self {
    Self::with_feed(engine)
  }
}

impl<B: KvClient, S: CdcFeedSpi> EmbedClusterHook<B, S> {
  /// Builds the hook over the selected static feed body.
  #[must_use]
  pub fn with_feed(engine: Rc<EngineCtx<B>>) -> Self {
    Self {
      engine,
      cancel_core: None,
      notify: true,
      cdc: PhantomData,
    }
  }

  /// Restricts the cancel listener to the rows of one cancel-hub core.
  #[must_use]
  pub fn with_cancel_core(mut self, cancel_core: usize) -> Self {
    self.cancel_core = Some(cancel_core);
    self
  }

  /// Leaves the node notification pipeline to the primary listener.
  ///
  /// Every listener sharing one [`EngineCtx`] would otherwise poll its own copy
  /// of the `SYS_NOTIFY_LOG` stream and deliver each remote notice once per
  /// listener. A sibling listener must disable this and let the primary
  /// listener of the same engine own the only pipeline.
  #[must_use]
  pub fn without_notify(mut self) -> Self {
    self.notify = false;
    self
  }
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B>> ClusterHookSpi for EmbedClusterHook<B, S> {
  type Notify = EmbedNotifyListener<B, S>;
  type Cancel = EmbedCancelListener<B, S>;

  async fn notify_listener(&mut self) -> ServerResult<Option<Self::Notify>> {
    if !self.notify {
      return Ok(None);
    }
    EmbedNotifyListener::with_feed(Rc::clone(&self.engine))
      .await
      .map(Some)
  }

  async fn cancel_listener(&mut self) -> ServerResult<Option<Self::Cancel>> {
    let listener = EmbedCancelListener::with_feed(Rc::clone(&self.engine)).await?;
    Ok(Some(match self.cancel_core {
      Some(core) => listener.with_core(core),
      None => listener,
    }))
  }

  fn forward_cancel(
    &self,
    target_node_id: u32,
    pid: u32,
    secret: &[u8],
  ) -> impl Future<Output = ServerResult<()>> {
    EmbedClusterHook::forward_cancel(self, target_node_id, pid, secret)
  }
}

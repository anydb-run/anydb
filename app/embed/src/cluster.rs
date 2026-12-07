//! Cluster-wide activity, replication and cancel-signal assembly.
//!
//! The embedded engine keeps a small per-core cache of the coordination tables
//! so the synchronous `MetaSource` contract can answer `pg_stat_activity`,
//! `pg_stat_replication` and cross-node `pg_cancel_backend` without blocking a
//! statement on a lease read. [`EngineCtx::refresh_cluster_view`] refreshes the
//! cache from `SYS_NODE_LEASE` and `SYS_REPL_SLOT`, and
//! [`EngineCtx::flush_cancel_signals`] persists staged backend signals to
//! `SYS_CANCEL_SIGNAL`.

use core::slice::from_ref;
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, TenantId, TimeoutBudget, tso_physical_ms};
use anydb_catalog::{
  CancelReason, CancelSignal, NodeLease, SYS_CANCEL_SIGNAL, SYS_REPL_SLOT, table_boundary,
  table_prefix_with,
};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_pg_repl::SlotState;
use anydb_pg_server::{
  Result as ServerResult,
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi},
  notify::{decode_notification, parse_notify_log_key},
};
use anydb_sysview::{ActivityMeta, BackendSignal, BackendSignalKind, ReplicationMeta};
use hio_sync::AbortSource;

use crate::{
  engine::EngineCtx,
  error::{Error, Result},
};

/// Lifetime of one staged cross-node cancel signal.
pub(crate) const CANCEL_SIGNAL_TTL_MS: u64 = 30_000;
/// Heartbeat lifetime of one compute node lease.
pub(crate) const NODE_LEASE_TTL_MS: u64 = 30_000;
/// Truncation limit of the query text rendered by `pg_stat_activity`.
const ACTIVITY_QUERY_MAX: usize = 128;

/// Stable positive pid that represents one compute node in cluster views.
///
/// Bit 15 of the low half is reserved for the node, so a node pid can never
/// collide with a synthetic session pid.
pub(crate) fn node_pid_of(node_id: u32) -> i32 {
  let raw = ((node_id & 0x7fff) << 16) | 0x8000;
  i32::try_from(raw).unwrap_or(i32::MAX).max(1)
}

/// Globally unique synthetic backend pid of one embedded session.
///
/// The node identity occupies the high bits so two stateless nodes never share
/// a `pg_stat_activity` pid or a notification sender pid, even though both
/// start their Tier-2 session counter at one.
pub(crate) fn embedded_pid(node_id: u32, tier2_id: u64) -> u32 {
  let high = (node_id & 0x7fff) << 16;
  let low = u32::try_from(tier2_id.saturating_add(1) & 0x7fff).unwrap_or(1);
  (high | low).max(1)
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

impl EngineCtx {
  /// Stable positive pid that represents this compute node in cluster views.
  #[inline]
  pub fn node_pid(&self) -> i32 {
    node_pid_of(self.node_id)
  }

  /// Publishes or renews this compute node's `SYS_NODE_LEASE` heartbeat.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub async fn publish_node_lease(&self, budget: TimeoutBudget) -> Result<()> {
    let Some(node_id) = NodeId::new(u64::from(self.node_id)) else {
      return Ok(());
    };
    let template = NodeLease {
      node_id,
      owner_id: LeaseOwnerId::new(self.node_owner_raw()),
      expire_ts_ms: 0,
      applied_schema_ver: self.catalog_epoch(),
      oldest_active_start_ts: 0,
    };
    let current = self
      .catalog
      .get_node_lease(u64::from(self.node_id), budget)
      .await?;
    if current.is_some() {
      self
        .catalog
        .renew_node_lease(template, NODE_LEASE_TTL_MS, budget)
        .await?;
    } else {
      self
        .catalog
        .acquire_node_lease(template, NODE_LEASE_TTL_MS, budget)
        .await?;
    }
    Ok(())
  }

  /// Refreshes the coordination cache from `SYS_NODE_LEASE` and `SYS_REPL_SLOT`.
  ///
  /// # Errors
  ///
  /// Returns the TSO, catalog or backend scan failure.
  pub async fn refresh_cluster_view(&self, budget: TimeoutBudget) -> Result<()> {
    let ts = self.tso.tso().await.map_err(Error::Kv)?;
    let now_ms = tso_physical_ms(ts);
    let lease_li: Vec<NodeLease> = self
      .catalog
      .list_node_lease_li(budget)
      .await?
      .into_iter()
      .filter(|lease| lease.is_live(now_ms))
      .collect();
    let begin = table_prefix_with(SYS_REPL_SLOT, 0);
    let end = table_boundary(SYS_REPL_SLOT.saturating_add(1));
    let pair_li = self
      .catalog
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
    *self.cluster_view.borrow_mut() = ClusterViewState {
      node_lease_li: lease_li,
      slot_li,
    };
    Ok(())
  }

  /// Activity rows visible to `(tenant, db)`, including local backends.
  pub fn cluster_activity_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<ActivityMeta> {
    let view = self.cluster_view.borrow();
    let mut row_li: Vec<ActivityMeta> = view
      .node_lease_li
      .iter()
      .map(|lease| node_activity(lease, tenant, db))
      .collect();
    let reg = self.activity_map.borrow();
    for (pid, activity) in reg.iter() {
      row_li.push(local_activity(*pid, activity));
    }
    row_li
  }

  /// WAL sender rows synthesized from live logical replication slots.
  pub fn cluster_replication_li(&self) -> Vec<ReplicationMeta> {
    self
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
  pub async fn flush_cancel_signals(&self, budget: TimeoutBudget) -> Result<()> {
    let staged_li: Vec<BackendSignal> = self.signal_li.borrow_mut().drain(..).collect();
    if staged_li.is_empty() {
      return Ok(());
    }
    let ts = self.tso.tso().await.map_err(Error::Kv)?;
    let expire_ts_ms = tso_physical_ms(ts).saturating_add(CANCEL_SIGNAL_TTL_MS);
    for request in staged_li {
      let signal = CancelSignal {
        origin_id: self.advisory_origin(),
        expire_ts_ms,
        pid: u32::try_from(request.pid).unwrap_or(0),
        reason: match request.kind {
          BackendSignalKind::Cancel => CancelReason::Cancel,
          BackendSignalKind::Terminate => CancelReason::Terminate,
        },
      };
      self
        .catalog
        .put_cancel_signal(
          request.tenant_id.get(),
          request.db_id.get(),
          signal.pid,
          &signal,
          budget,
        )
        .await?;
    }
    Ok(())
  }

  /// Registers one local backend for the activity view and cancel routing.
  pub(crate) fn register_session(
    &self,
    pid: u32,
    activity: SessionActivity,
    abort: Rc<AbortSource>,
  ) {
    self.activity_map.borrow_mut().insert(pid, activity);
    self.cancel_map.borrow_mut().insert(pid, abort);
  }

  /// Removes one local backend from the activity view and cancel routing.
  pub(crate) fn unregister_session(&self, pid: u32) {
    self.activity_map.borrow_mut().remove(&pid);
    self.cancel_map.borrow_mut().remove(&pid);
  }

  /// Updates the query text and state rendered for one local backend.
  pub(crate) fn mark_session(&self, pid: u32, state: &str, query: &str) {
    if let Some(activity) = self.activity_map.borrow_mut().get_mut(&pid) {
      activity.state.clear();
      activity.state.push_str(state);
      activity.query.clear();
      activity
        .query
        .push_str(&query.chars().take(ACTIVITY_QUERY_MAX).collect::<String>());
    }
  }

  /// Aborts one local backend, or every local backend for this node's pid.
  pub fn cancel_backend(&self, pid: i32) -> bool {
    let Ok(pid) = u32::try_from(pid) else {
      return false;
    };
    if pid == u32::try_from(self.node_pid()).unwrap_or(0) {
      for source in self.cancel_map.borrow().values() {
        source.abort();
      }
      return true;
    }
    let Some(source) = self.cancel_map.borrow().get(&pid).cloned() else {
      return false;
    };
    source.abort();
    true
  }

  /// Owner nonce stamped on cancel signals emitted by this core.
  fn advisory_origin(&self) -> LeaseOwnerId {
    LeaseOwnerId::new(self.node_owner_raw())
  }

  /// Fixed owner bytes of this compute node.
  fn node_owner_raw(&self) -> [u8; 16] {
    let mut raw = [0_u8; 16];
    raw[..4].copy_from_slice(&self.node_id.to_be_bytes());
    raw
  }
}

/// One `pg_stat_activity` row per live compute node.
fn node_activity(lease: &NodeLease, tenant: TenantId, db: DatabaseId) -> ActivityMeta {
  let pid = node_pid_of(u32::try_from(lease.node_id.get()).unwrap_or(u32::MAX));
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

/// One `pg_stat_activity` row for a local backend.
fn local_activity(pid: u32, activity: &SessionActivity) -> ActivityMeta {
  ActivityMeta {
    tenant_id: activity.tenant_id,
    db_id: activity.db_id,
    datid: activity.datid,
    datname: activity.datname.clone(),
    pid: i32::try_from(pid).unwrap_or(i32::MAX).max(1),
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

/// One node-level notification listener fed by the `SYS_NOTIFY_LOG` CDC stream.
pub struct EmbedNotifyListener {
  engine: Rc<EngineCtx>,
  cdc: Option<EmbedClusterCdc>,
}

impl EmbedNotifyListener {
  /// Builds one listener over a core engine.
  pub fn new(engine: Rc<EngineCtx>) -> Self {
    Self { engine, cdc: None }
  }

  /// Opens the ordered CDC pipeline on first poll.
  async fn ensure_cdc(&mut self) -> anydb_cdc::Result<()> {
    if self.cdc.is_some() {
      return Ok(());
    }
    let start = anydb_base::Tso::new(
      self
        .engine
        .tso
        .tso()
        .await
        .map_err(|_| anydb_cdc::Error::Aborted)?,
    );
    self.cdc = Some(EmbedClusterCdc::open(&self.engine, start));
    Ok(())
  }
}

impl NotifyListenerSpi for EmbedNotifyListener {
  async fn poll(&mut self) -> ServerResult<()> {
    self.ensure_cdc().await?;
    let Some(cdc) = self.cdc.as_mut() else {
      return Ok(());
    };
    let batch = cdc.poll().await?;
    for change in &batch.change_li {
      if change.op != anydb_engine_spi::ChangeOp::Put {
        continue;
      }
      let Some(value) = change.value.as_deref() else {
        continue;
      };
      if parse_notify_log_key(&change.key).is_none() {
        continue;
      }
      let Ok((sender_pid, notification)) = decode_notification(value) else {
        continue;
      };
      // The publisher's own node fanned the notice out synchronously at commit.
      if self.engine.activity_map.borrow().contains_key(&sender_pid) {
        continue;
      }
      self
        .engine
        .tier2
        .deliver_from(sender_pid, from_ref(&notification));
    }
    Ok(())
  }
}

/// One cross-node cancel-signal listener fed by `SYS_CANCEL_SIGNAL`.
pub struct EmbedCancelListener {
  engine: Rc<EngineCtx>,
}

impl EmbedCancelListener {
  /// Builds one listener over a core engine.
  pub fn new(engine: Rc<EngineCtx>) -> Self {
    Self { engine }
  }
}

impl CancelListenerSpi for EmbedCancelListener {
  async fn poll(&mut self) -> ServerResult<()> {
    let ts = self
      .engine
      .tso
      .tso()
      .await
      .map_err(|_| anydb_pg_server::Error::State("cancel signal timestamp failed"))?;
    let now_ms = tso_physical_ms(ts);
    let begin = table_prefix_with(SYS_CANCEL_SIGNAL, 0);
    let end = table_boundary(SYS_CANCEL_SIGNAL.saturating_add(1));
    let pair_li = self
      .engine
      .catalog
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
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await
      .map_err(|_| anydb_pg_server::Error::State("cancel signal scan failed"))?;
    for (key, raw) in pair_li {
      let Ok(signal) = CancelSignal::decode(&raw) else {
        continue;
      };
      if !signal.is_live(now_ms) {
        continue;
      }
      let handled = self
        .engine
        .cancel_backend(i32::try_from(signal.pid).unwrap_or(0));
      if handled {
        let _ = self
          .engine
          .catalog
          .delete_raw_li(&[key], TimeoutBudget::empty())
          .await;
      }
    }
    Ok(())
  }
}

/// Node-level cluster hook assembled from the embedded engine.
pub struct EmbedClusterHook {
  engine: Rc<EngineCtx>,
}

impl EmbedClusterHook {
  /// Builds the hook over one core engine.
  pub fn new(engine: Rc<EngineCtx>) -> Self {
    Self { engine }
  }
}

impl ClusterHookSpi for EmbedClusterHook {
  type Notify = EmbedNotifyListener;
  type Cancel = EmbedCancelListener;

  fn notify_listener(&mut self) -> Option<Self::Notify> {
    Some(EmbedNotifyListener::new(Rc::clone(&self.engine)))
  }

  fn cancel_listener(&mut self) -> Option<Self::Cancel> {
    Some(EmbedCancelListener::new(Rc::clone(&self.engine)))
  }
}

/// Ordered CDC pipeline of the embedded cluster listeners.
enum EmbedClusterCdc {
  /// In-memory mock CDC stream.
  Mock(Box<anydb_cdc::CdcPipeline<anydb_kv::MockCluster>>),
  /// Real gRPC TiCDC stream.
  Grpc(Box<anydb_cdc::CdcPipeline<anydb_kv::GrpcCdcSource>>),
}

impl EmbedClusterCdc {
  /// Opens one ordered feed at `start`.
  fn open(engine: &EngineCtx, start: anydb_base::Tso) -> Self {
    use anydb_base::EngineKind;
    use anydb_cdc::{CdcPipeline, PipelineCfg};
    let mut cfg = PipelineCfg::new(EngineKind::Pg, start);
    cfg.old_value = false;
    cfg.filter_loop = false;
    if let Some(client) = &engine.real_client {
      Self::Grpc(Box::new(CdcPipeline::from_client(client, cfg)))
    } else {
      Self::Mock(Box::new(CdcPipeline::new(
        engine.cluster.clone(),
        engine.keyspace.clone(),
        cfg,
      )))
    }
  }

  /// Polls the next ordered batch.
  async fn poll(&mut self) -> anydb_cdc::Result<anydb_cdc::CdcChangeBatch> {
    match self {
      Self::Mock(pipeline) => pipeline.poll().await,
      Self::Grpc(pipeline) => pipeline.poll().await,
    }
  }
}

/// Keeps one session's cancel source alive while the backend is registered.
pub(crate) struct SessionCancel {
  source: Rc<AbortSource>,
}

impl SessionCancel {
  /// Builds and registers one cancel source.
  pub(crate) fn register(engine: &EngineCtx, pid: u32, activity: SessionActivity) -> Self {
    let source = Rc::new(AbortSource::new());
    engine.register_session(pid, activity, Rc::clone(&source));
    Self { source }
  }

  /// Consumes one cancel signal and installs a fresh source for later requests.
  pub(crate) fn take_cancelled(&mut self, engine: &EngineCtx, pid: u32) -> bool {
    if !self.source.is_aborted() {
      return false;
    }
    let activity = engine.activity_map.borrow().get(&pid).cloned();
    if let Some(activity) = activity {
      *self = Self::register(engine, pid, activity);
    }
    true
  }

  /// Moves the registration from `old_pid` to `new_pid`.
  pub(crate) fn rebind(
    &mut self,
    engine: &EngineCtx,
    old_pid: u32,
    new_pid: u32,
    activity: SessionActivity,
  ) {
    if old_pid == new_pid {
      return;
    }
    engine.unregister_session(old_pid);
    *self = Self::register(engine, new_pid, activity);
  }
}

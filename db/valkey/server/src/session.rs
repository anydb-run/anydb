//! Active Valkey session state, dehydrated overlay and SaaS usage counters.

use core::{net::SocketAddr, time::Duration};
use std::time::Instant;

use anydb_base::{
  DatabaseId, EffectiveTimeout, EngineKind, RoleId, TenantId, TimeoutBudget, TimeoutCfg, Tso,
  UsageSlice, now_ms,
};
use anydb_engine_spi::{ConnLease, SessionIdentity, UsageSinkSpi};
use anydb_usage::UsageSink;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::ReplSession;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
use itoa::Buffer as ItoaBuffer;

use crate::{
  acl::AclPolicy,
  auth::ValkeyAclUser,
  command_monitor::MonitorState,
  error::{Error, Result},
  pubsub::PubSubState,
  txn::TxnState,
};

/// Upper bound of one parked `ValkeyIdle` memory slot.
///
/// The bound covers the whole idle slot, not only the encoded overlay payload:
/// the shared identity and policy handles, the payload box, the peer address,
/// the scalars and the ACL watermark all share this budget. `server.rs` asserts
/// `size_of::<ValkeyIdle>() <= OVERLAY_MAX_BYTE` at compile time.
pub const OVERLAY_MAX_BYTE: usize = 112;
/// Upper bound of one `CLIENT SETNAME` value.
///
/// Valkey accepts names up to 128 bytes. BullMQ derives a library name from the
/// queue prefix, the base64 queue name and its role suffix, which already
/// passes 64 bytes for ordinary queue names.
pub const CLIENT_NAME_MAX_BYTE: usize = 128;
/// Upper bound of one TLS SNI host name carried by an idle overlay.
///
/// A DNS name is at most 253 bytes and its ASCII wire form fits the one-byte
/// length prefix, so the SNI host is never truncated to the shorter client name.
pub const SNI_MAX_BYTE: usize = 255;
/// Format tag of one idle-session overlay.
const IDLE_OVERLAY_TAG: u8 = 2;
/// Upper bound of one `CLIENT SETINFO` value.
pub const CLIENT_INFO_MAX_BYTE: usize = 128;
/// Overlay flag: the deployment default user still requires an explicit `AUTH`.
const IDLE_FLAG_AUTH_REQUIRED: u8 = 1 << 0;
/// Overlay flag: the transport negotiated TLS.
const IDLE_FLAG_TLS: u8 = 1 << 1;
/// Fixed width of one idle overlay, before the optional stamp, SNI and name.
const IDLE_OVERLAY_FIXED_BYTE: usize = 84;

/// Attached state of one outbound replica transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReplAttach {
  /// Next backlog byte the transport must send.
  pub(crate) offset: u64,
  /// Whether the transport still owes a full RDB snapshot.
  pub(crate) full: bool,
  /// Snapshot watermark of the full resync, zero for a partial one.
  pub(crate) snapshot_ts: u64,
  /// Whether the transport expects a `+FULLRESYNC` status line.
  pub(crate) announce: bool,
}

/// Outbound replication handshake negotiated by one connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReplLink {
  /// Per-connection `REPLCONF` state.
  pub(crate) session: ReplSession,
  /// Attached stream state, set once `PSYNC` or `SYNC` succeeded.
  pub(crate) attach: Option<ReplAttach>,
}

/// Per-session bookkeeping of the ACL scans that fed the current policy.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct AclSyncClock {
  /// `(TenantId, timestamp_ms)` of the last handshake scan, used for dedup.
  pub(crate) stamp: Option<(TenantId, u64)>,
  /// `(TenantId, snapshot TSO)` of the scan behind the current policy, so an
  /// older CDC ACL commit never disconnects this session.
  pub(crate) watermark: Option<(TenantId, Tso)>,
}

/// Active Valkey session state independent of the transport.
pub struct ValkeySession {
  /// Authenticated identity, or `None` before a successful `AUTH`.
  pub identity: Option<SessionIdentity>,
  /// Whether the deployment default user requires an explicit `AUTH`.
  ///
  /// A resolved `default` user without a verifier is installed during the
  /// handshake and leaves this flag clear, so the connection stays usable.
  pub auth_required: bool,
  /// Compiled ACL policy of the authenticated user.
  pub policy: AclPolicy,
  /// Negotiated RESP dialect.
  pub version: RespVersion,
  /// Selected logical database.
  pub db_id: DatabaseId,
  /// Wire name of the selected database used by the login request.
  pub db_name: LocalHipStr<'static>,
  /// Client name set through `CLIENT SETNAME`.
  pub client_name: Option<LocalHipStr<'static>>,
  /// Library name reported by `CLIENT SETINFO LIB-NAME`.
  pub lib_name: Option<LocalHipStr<'static>>,
  /// Library version reported by `CLIENT SETINFO LIB-VER`.
  pub lib_ver: Option<LocalHipStr<'static>>,
  /// Wall-clock milliseconds at which the connection was accepted.
  pub connected_at_ms: u64,
  /// Wall-clock milliseconds of the last processed command.
  pub last_cmd_ms: u64,
  /// Name of the command currently being served, if any.
  pub current_cmd: Option<LocalHipStr<'static>>,
  /// Out-of-band `MONITOR` stream of this connection.
  pub(crate) monitor: Option<MonitorState>,
  /// Driver or wire connection identifier.
  pub client_id: u64,
  /// Driver-assigned connection identifier; zero before `conn_started`.
  pub driver_id: u64,
  /// Per-connection cancel secret.
  pub token: [u8; 16],
  /// TLS SNI host captured during the handshake.
  pub sni: Option<LocalHipStr<'static>>,
  /// Peer address used by host ACL matching.
  pub peer: Option<SocketAddr>,
  /// Whether the transport negotiated TLS.
  pub is_tls: bool,
  /// Four-level effective timeouts.
  pub effective: EffectiveTimeout,
  /// Accumulated billing counters of this session window.
  pub usage: UsageSlice,
  cpu_remainder_ns: u16,
  /// Shared per-core usage ring.
  pub usage_sink: Option<UsageSink>,
  /// Whether a multi/exec transaction is open.
  pub in_multi: bool,
  /// Database captured when `MULTI` opened, restored by `DISCARD`.
  pub transaction_start_db_id: Option<DatabaseId>,
  /// Database reached by the queued `SELECT` commands of an open transaction.
  pub transaction_db_id: Option<DatabaseId>,
  /// Whether the session holds a pub/sub subscription.
  pub subscribed: bool,
  /// Pub/sub subscriptions and out-of-band message queue.
  pub pubsub: PubSubState,
  /// Optimistic transaction state.
  pub txn: TxnState,
  /// Bytes of a partially received command still buffered.
  pub buffered_byte: usize,
  /// Whether the buffered bytes end in a partial RESP frame.
  pub partial_frame: bool,
  /// Cluster node identifier stamped into usage slices.
  pub node_id: u64,
  /// Connection slot reserved by the successful login.
  pub lease: Option<ConnLease>,
  /// Handshake dedup stamp and policy scan watermark.
  pub(crate) acl_sync: AclSyncClock,
  /// Outbound replication handshake and attachment of this connection.
  pub(crate) repl_link: Option<ReplLink>,
  /// Highest committed write timestamp per `(tenant, database)` on this session.
  write_ts_map: HashMap<(TenantId, DatabaseId), u64>,
  /// Monotonic start of the pipeline batch currently being served.
  ///
  /// Every statement budget of the batch reuses this one reading instead of
  /// sampling the clock once per command. The active loop refreshes it at each
  /// batch boundary; a session used directly outside the loop keeps the reading
  /// taken at construction.
  batch_now: Instant,
}

impl ValkeySession {
  /// Creates an unauthenticated session with default timeouts.
  #[must_use]
  pub fn new(version: RespVersion, client_id: u64, token: [u8; 16], node_id: u64) -> Self {
    let mut usage = UsageSlice::new(
      EngineKind::Valkey,
      node_id,
      TenantId::new(0),
      DatabaseId::new(0),
      RoleId::new(0),
    );
    usage.window_start_ms = now_ms();
    Self {
      identity: None,
      auth_required: false,
      policy: AclPolicy::default(),
      version,
      db_id: DatabaseId::new(0),
      db_name: LocalHipStr::borrowed("0"),
      client_name: None,
      lib_name: None,
      lib_ver: None,
      connected_at_ms: now_ms(),
      last_cmd_ms: now_ms(),
      current_cmd: None,
      monitor: None,
      client_id,
      driver_id: 0,
      token,
      sni: None,
      peer: None,
      is_tls: false,
      effective: EffectiveTimeout::default(),
      usage,
      cpu_remainder_ns: 0,
      usage_sink: None,
      in_multi: false,
      transaction_start_db_id: None,
      transaction_db_id: None,
      subscribed: false,
      pubsub: PubSubState::new(),
      txn: TxnState::new(),
      buffered_byte: 0,
      partial_frame: false,
      node_id,
      lease: None,
      acl_sync: AclSyncClock::default(),
      repl_link: None,
      write_ts_map: HashMap::new(),
      batch_now: Instant::now(),
    }
  }

  /// Starts one pipeline batch at `now`.
  ///
  /// The reading is shared by every command admitted to the batch, so a
  /// pipelined burst does not sample the monotonic clock per command.
  #[inline]
  pub fn begin_batch(&mut self, now: Instant) {
    self.batch_now = now;
  }

  /// Monotonic start of the current pipeline batch.
  #[inline]
  #[must_use]
  pub const fn batch_now(&self) -> Instant {
    self.batch_now
  }

  /// Records one committed write timestamp for `(tenant_id, db_id)`.
  #[inline]
  pub(crate) fn record_write_ts(&mut self, tenant_id: TenantId, db_id: DatabaseId, commit_ts: u64) {
    if commit_ts == 0 {
      return;
    }
    let slot = self.write_ts_map.entry((tenant_id, db_id)).or_insert(0);
    if commit_ts > *slot {
      *slot = commit_ts;
    }
  }

  /// Records every `(tenant_id, db_id, commit_ts)` write observed during one command.
  pub(crate) fn record_write_li(&mut self, entry_li: &[(TenantId, DatabaseId, u64)]) {
    for &(tenant_id, db_id, commit_ts) in entry_li {
      self.record_write_ts(tenant_id, db_id, commit_ts);
    }
  }

  /// Highest committed write timestamp recorded by this session for `(tenant_id, db_id)`.
  #[inline]
  #[must_use]
  pub(crate) fn last_write_ts(&self, tenant_id: TenantId, db_id: DatabaseId) -> u64 {
    self
      .write_ts_map
      .get(&(tenant_id, db_id))
      .copied()
      .unwrap_or(0)
  }

  /// Whether the session completed a login.
  #[inline]
  #[must_use]
  pub fn authenticated(&self) -> bool {
    self.identity.is_some()
  }

  /// Tenant owning the current identity, or the system tenant before login.
  #[inline]
  #[must_use]
  pub fn tenant_id(&self) -> TenantId {
    self
      .identity
      .as_ref()
      .map_or(TenantId::new(0), |identity| identity.tenant_id)
  }

  /// Relative `idle_session_timeout`, or `0` when unlimited.
  #[inline]
  #[must_use]
  pub const fn idle_timeout_ms(&self) -> u64 {
    self.effective.idle_session_ms
  }

  /// Absolute statement deadline of one command.
  #[must_use]
  pub fn statement_budget(&self, now: Instant) -> TimeoutBudget {
    let deadline = match self.effective.statement_ms {
      0 => None,
      ms => Some(now + Duration::from_millis(ms)),
    };
    TimeoutBudget::new(deadline, None, None)
  }

  /// Whether the session sits at a clean dehydration boundary.
  #[must_use]
  pub fn is_clean_idle(&self) -> bool {
    !self.in_multi
      && !self.subscribed
      && self.monitor.is_none()
      && !self.txn.has_watch()
      && self.buffered_byte == 0
      && !self.partial_frame
  }

  /// Installs one resolved identity and policy.
  pub fn authenticate(&mut self, lookup: ValkeyAclUser) {
    // Pending counters belong to the previous identity and must reach the
    // billing ring before the accumulator is re-scoped.
    self.flush_usage();
    let identity = lookup.auth.identity;
    self.db_id = identity.db_id;
    self.db_name = identity.db_name.clone();
    self.effective = EffectiveTimeout::resolve(
      TimeoutCfg::default(),
      identity.tenant_ceiling,
      identity.db_ceiling,
      identity.role_ceiling,
    );
    self.cpu_remainder_ns = 0;
    self.reset_usage(identity.tenant_id, identity.db_id, identity.role_id);
    self.identity = Some(identity);
    self.policy = lookup.policy;
    self.auth_required = false;
  }

  /// Switches the selected database.
  pub fn select(&mut self, db: u64) {
    // Attribute every pending operation to the database that served it.
    self.flush_usage();
    self.cpu_remainder_ns = 0;
    self.db_id = DatabaseId::new(db);
    let mut buf = ItoaBuffer::new();
    self.db_name = LocalHipStr::from(buf.format(db));
    self.usage.db_id = db;
    self.sync_identity_db();
  }

  /// Sets the negotiated RESP dialect.
  #[inline]
  pub fn set_version(&mut self, version: RespVersion) {
    self.version = version;
  }

  /// Capture the owner before a command can switch logins or logical databases.
  pub(crate) fn cpu_owner(&self) -> (u64, u64, u64, u64) {
    (
      self.usage.tenant_id,
      self.usage.db_id,
      self.usage.role_id,
      self.usage.window_start_ms,
    )
  }

  pub(crate) fn record_cpu(&mut self, owner: (u64, u64, u64, u64), ns: u64) {
    let (tenant, db, role, window) = owner;
    if tenant == 0 {
      return;
    }
    if (tenant, db, role) == (self.usage.tenant_id, self.usage.db_id, self.usage.role_id) {
      let ns = ns.saturating_add(u64::from(self.cpu_remainder_ns));
      self.cpu_remainder_ns = (ns % 1000) as u16;
      self.add_usage(0, 0, 0, ns / 1000);
    } else if let Some(sink) = &self.usage_sink
      && ns >= 1000
    {
      let mut slice = UsageSlice::new(
        EngineKind::Valkey,
        self.node_id,
        TenantId::new(tenant),
        DatabaseId::new(db),
        RoleId::new(role),
      );
      slice.window_start_ms = window;
      slice.sql_cpu_us = ns / 1000;
      let _ = sink.record_slice(slice);
    }
  }

  /// Records one command in the usage window.
  pub fn add_usage(&mut self, net_byte: u64, read_op: u64, write_op: u64, cpu_us: u64) {
    self.usage.net_byte_cnt = self.usage.net_byte_cnt.saturating_add(net_byte);
    self.usage.read_op_cnt = self.usage.read_op_cnt.saturating_add(read_op);
    self.usage.write_op_cnt = self.usage.write_op_cnt.saturating_add(write_op);
    self.usage.sql_cpu_us = self.usage.sql_cpu_us.saturating_add(cpu_us);
  }

  /// Accumulates one signed logical payload byte change of the usage window.
  #[inline]
  pub fn add_logical_byte(&mut self, delta: i64) {
    self.usage.logical_byte_delta = self.usage.logical_byte_delta.saturating_add(delta);
  }

  /// Pushes the accumulated slice to the usage ring and clears the counters.
  pub fn flush_usage(&mut self) {
    if self.usage.is_zero() {
      return;
    }
    if let Some(sink) = &self.usage_sink {
      let _ = sink.record_slice(self.usage);
    }
    let (tenant_id, db_id, role_id) = self.usage_id_li();
    self.reset_usage(tenant_id, db_id, role_id);
  }

  /// Takes the accumulated slice and clears the counters.
  #[must_use]
  pub fn take_usage_slice(&mut self, window_start_ms: u64) -> Option<UsageSlice> {
    if self.usage.is_zero() {
      self.usage.window_start_ms = window_start_ms;
      return None;
    }
    let mut slice = self.usage;
    slice.window_start_ms = window_start_ms;
    let (tenant_id, db_id, role_id) = self.usage_id_li();
    self.reset_usage(tenant_id, db_id, role_id);
    Some(slice)
  }

  /// Encodes the mutable session state into a compact idle overlay.
  ///
  /// The parked slot keeps only shared handles and scalars, so the complete
  /// [`ValkeySession`] is released at the idle boundary and rebuilt from this
  /// payload when the connection resumes.
  #[must_use]
  pub fn encode_idle_overlay(&self) -> Vec<u8> {
    let name_len = self
      .client_name
      .as_ref()
      .map_or(0, |name| name.as_str().len().min(CLIENT_NAME_MAX_BYTE));
    let sni_len = self
      .sni
      .as_ref()
      .map_or(0, |sni| sni.as_str().len().min(SNI_MAX_BYTE));
    let lib_name_len = self
      .lib_name
      .as_ref()
      .map_or(0, |name| name.as_str().len().min(CLIENT_INFO_MAX_BYTE));
    let lib_ver_len = self
      .lib_ver
      .as_ref()
      .map_or(0, |ver| ver.as_str().len().min(CLIENT_INFO_MAX_BYTE));
    let stamp_present = self.acl_sync.stamp.is_some();
    let watermark_len = if self.acl_sync.watermark.is_some() {
      17
    } else {
      1
    };
    let mut out = Vec::with_capacity(
      IDLE_OVERLAY_FIXED_BYTE
        + if stamp_present { 16 } else { 0 }
        + watermark_len
        + sni_len
        + name_len
        + lib_name_len
        + lib_ver_len
        + 20,
    );
    out.push(IDLE_OVERLAY_TAG);
    out.push(match self.version {
      RespVersion::Resp2 => 2,
      RespVersion::Resp3 => 3,
    });
    let mut flags = 0_u8;
    if self.auth_required {
      flags |= IDLE_FLAG_AUTH_REQUIRED;
    }
    if self.is_tls {
      flags |= IDLE_FLAG_TLS;
    }
    out.push(flags);
    out.push(u8::from(stamp_present));
    out.extend_from_slice(&self.db_id.get().to_le_bytes());
    out.extend_from_slice(&self.node_id.to_le_bytes());
    for ms in [
      self.effective.statement_ms,
      self.effective.transaction_ms,
      self.effective.idle_in_txn_ms,
      self.effective.lock_ms,
      self.effective.idle_session_ms,
      self.effective.lock_ttl_cap_ms,
    ] {
      out.extend_from_slice(&ms.to_le_bytes());
    }
    out.extend_from_slice(&self.token);
    if let Some((tenant_id, stamp)) = self.acl_sync.stamp {
      out.extend_from_slice(&tenant_id.get().to_le_bytes());
      out.extend_from_slice(&stamp.to_le_bytes());
    }
    out.push(u8::from(self.acl_sync.watermark.is_some()));
    if let Some((tenant_id, tso)) = self.acl_sync.watermark {
      out.extend_from_slice(&tenant_id.get().to_le_bytes());
      out.extend_from_slice(&tso.get().to_le_bytes());
    }
    out.push(sni_len as u8);
    if let Some(sni) = &self.sni {
      let raw = sni.as_str().as_bytes();
      out.extend_from_slice(&raw[..sni_len.min(raw.len())]);
    }
    out.push(name_len as u8);
    if let Some(name) = &self.client_name {
      let raw = name.as_str().as_bytes();
      out.extend_from_slice(&raw[..name_len.min(raw.len())]);
    }
    out.extend_from_slice(&self.connected_at_ms.to_le_bytes());
    out.extend_from_slice(&self.last_cmd_ms.to_le_bytes());
    out.push(lib_name_len as u8);
    if let Some(name) = &self.lib_name {
      let raw = name.as_str().as_bytes();
      out.extend_from_slice(&raw[..lib_name_len.min(raw.len())]);
    }
    out.push(lib_ver_len as u8);
    if let Some(ver) = &self.lib_ver {
      let raw = ver.as_str().as_bytes();
      out.extend_from_slice(&raw[..lib_ver_len.min(raw.len())]);
    }
    let write_cnt = u32::try_from(self.write_ts_map.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&write_cnt.to_le_bytes());
    for (&(tenant_id, db_id), &ts) in self.write_ts_map.iter().take(write_cnt as usize) {
      out.extend_from_slice(&tenant_id.get().to_le_bytes());
      out.extend_from_slice(&db_id.get().to_le_bytes());
      out.extend_from_slice(&ts.to_le_bytes());
    }
    out
  }

  /// Rebuilds an active session from one parked light handle and overlay.
  #[must_use]
  pub(crate) fn from_idle(
    identity: Option<SessionIdentity>,
    policy: AclPolicy,
    client_id: u64,
    driver_id: u64,
    peer: Option<SocketAddr>,
    state: IdleOverlay,
  ) -> Self {
    let mut session = Self::new(state.version, client_id, state.token, state.node_id);
    if let Some(identity) = &identity {
      session.usage.tenant_id = identity.tenant_id.get();
      session.usage.role_id = identity.role_id.get();
    }
    session.identity = identity;
    session.policy = policy;
    session.db_id = state.db_id;
    let mut buf = ItoaBuffer::new();
    session.db_name = LocalHipStr::from(buf.format(state.db_id.get()));
    session.client_name = state.client_name;
    session.lib_name = state.lib_name;
    session.lib_ver = state.lib_ver;
    session.connected_at_ms = state.connected_at_ms;
    session.last_cmd_ms = state.last_cmd_ms;
    session.sni = state.sni;
    session.peer = peer;
    session.driver_id = driver_id;
    session.is_tls = state.is_tls;
    session.auth_required = state.auth_required;
    session.effective = state.effective;
    session.usage.db_id = state.db_id.get();
    session.acl_sync = state.acl_sync;
    for (tenant_id, db_id, ts) in state.write_ts_li {
      session.record_write_ts(tenant_id, db_id, ts);
    }
    session.sync_identity_db();
    session
  }

  /// Tenant, database and role of the accumulated usage window.
  fn usage_id_li(&self) -> (TenantId, DatabaseId, RoleId) {
    match &self.identity {
      Some(identity) => (
        identity.tenant_id,
        DatabaseId::new(self.usage.db_id),
        identity.role_id,
      ),
      None => (
        TenantId::new(self.usage.tenant_id),
        DatabaseId::new(self.usage.db_id),
        RoleId::new(self.usage.role_id),
      ),
    }
  }

  /// Mirrors the selected database into the authenticated identity.
  fn sync_identity_db(&mut self) {
    if let Some(identity) = &mut self.identity {
      identity.db_id = self.db_id;
      identity.db_name = self.db_name.clone();
    }
  }

  /// Replaces the accumulated slice with a zeroed window.
  fn reset_usage(&mut self, tenant_id: TenantId, db_id: DatabaseId, role_id: RoleId) {
    let mut usage = UsageSlice::new(EngineKind::Valkey, self.node_id, tenant_id, db_id, role_id);
    usage.window_start_ms = now_ms();
    self.usage = usage;
  }
}

/// Mutable state recovered from one idle overlay.
#[derive(Debug, Clone)]
pub(crate) struct IdleOverlay {
  /// Negotiated RESP dialect.
  pub version: RespVersion,
  /// Selected logical database.
  pub db_id: DatabaseId,
  /// Cluster node identifier stamped into usage slices.
  pub node_id: u64,
  /// Per-connection cancel secret.
  pub token: [u8; 16],
  /// Four-level effective timeouts.
  pub effective: EffectiveTimeout,
  /// Client name set through `CLIENT SETNAME`.
  pub client_name: Option<LocalHipStr<'static>>,
  /// Library name reported by `CLIENT SETINFO LIB-NAME`.
  pub lib_name: Option<LocalHipStr<'static>>,
  /// Library version reported by `CLIENT SETINFO LIB-VER`.
  pub lib_ver: Option<LocalHipStr<'static>>,
  /// Wall-clock milliseconds at which the connection was accepted.
  pub connected_at_ms: u64,
  /// Wall-clock milliseconds of the last processed command.
  pub last_cmd_ms: u64,
  /// TLS SNI host captured during the handshake.
  pub sni: Option<LocalHipStr<'static>>,
  /// Whether the deployment default user requires an explicit `AUTH`.
  pub auth_required: bool,
  /// Whether the transport negotiated TLS.
  pub is_tls: bool,
  /// Handshake dedup stamp and policy scan watermark.
  pub acl_sync: AclSyncClock,
  /// Committed write timestamps per `(tenant, database)` preserved across idle parking.
  pub write_ts_li: Vec<(TenantId, DatabaseId, u64)>,
}

/// Decodes one idle overlay produced by [`ValkeySession::encode_idle_overlay`].
///
/// # Errors
///
/// Returns [`Error::Protocol`] for a truncated, trailing or malformed payload.
pub(crate) fn decode_idle_overlay(payload: &[u8]) -> Result<IdleOverlay> {
  if payload.len() < IDLE_OVERLAY_FIXED_BYTE || payload[0] != IDLE_OVERLAY_TAG {
    return Err(Error::Protocol("truncated session overlay"));
  }
  let version = match payload[1] {
    2 => RespVersion::Resp2,
    3 => RespVersion::Resp3,
    _ => return Err(Error::Protocol("invalid session overlay dialect")),
  };
  let flags = payload[2];
  let stamp_present = payload[3];
  let db_id = read_u64(payload, 4)?;
  let node_id = read_u64(payload, 12)?;
  let effective = EffectiveTimeout {
    statement_ms: read_u64(payload, 20)?,
    transaction_ms: read_u64(payload, 28)?,
    idle_in_txn_ms: read_u64(payload, 36)?,
    lock_ms: read_u64(payload, 44)?,
    idle_session_ms: read_u64(payload, 52)?,
    lock_ttl_cap_ms: read_u64(payload, 60)?,
  };
  let token = payload
    .get(68..84)
    .ok_or(Error::Protocol("truncated session overlay token"))?
    .try_into()
    .map_err(|_| Error::Protocol("truncated session overlay token"))?;
  let mut pos = IDLE_OVERLAY_FIXED_BYTE;
  let stamp = if stamp_present != 0 {
    let tenant_id = read_u64(payload, pos)?;
    let stamp = read_u64(payload, pos + 8)?;
    pos += 16;
    Some((TenantId::new(tenant_id), stamp))
  } else {
    None
  };
  let watermark_present = *payload
    .get(pos)
    .ok_or(Error::Protocol("truncated session overlay watermark"))?;
  pos += 1;
  let watermark = if watermark_present != 0 {
    let tenant_id = read_u64(payload, pos)?;
    let tso = read_u64(payload, pos + 8)?;
    pos += 16;
    Some((TenantId::new(tenant_id), Tso::new(tso)))
  } else {
    None
  };
  let (sni, next) = read_text(payload, pos)?;
  pos = next;
  let (client_name, next) = read_text(payload, pos)?;
  pos = next;
  let connected_at_ms = read_u64(payload, pos)?;
  let last_cmd_ms = read_u64(payload, pos + 8)?;
  pos += 16;
  let (lib_name, next) = read_text(payload, pos)?;
  pos = next;
  let (lib_ver, next) = read_text(payload, pos)?;
  pos = next;
  let write_cnt = read_u32(payload, pos)? as usize;
  pos += 4;
  let mut write_ts_li = Vec::with_capacity(write_cnt.min(64));
  for _ in 0..write_cnt {
    let tenant_id = TenantId::new(read_u64(payload, pos)?);
    let db_id = DatabaseId::new(read_u64(payload, pos + 8)?);
    let ts = read_u64(payload, pos + 16)?;
    pos += 24;
    write_ts_li.push((tenant_id, db_id, ts));
  }
  if pos != payload.len() {
    return Err(Error::Protocol("trailing session overlay bytes"));
  }
  Ok(IdleOverlay {
    version,
    db_id: DatabaseId::new(db_id),
    node_id,
    token,
    effective,
    client_name,
    sni,
    lib_name,
    lib_ver,
    connected_at_ms,
    last_cmd_ms,
    auth_required: flags & IDLE_FLAG_AUTH_REQUIRED != 0,
    is_tls: flags & IDLE_FLAG_TLS != 0,
    acl_sync: AclSyncClock { stamp, watermark },
    write_ts_li,
  })
}

/// Reads one little-endian `u32` at `offset`.
fn read_u32(payload: &[u8], offset: usize) -> Result<u32> {
  let raw: [u8; 4] = payload
    .get(offset..offset + 4)
    .ok_or(Error::Protocol("truncated session overlay"))?
    .try_into()
    .map_err(|_| Error::Protocol("truncated session overlay"))?;
  Ok(u32::from_le_bytes(raw))
}

/// Reads one little-endian `u64` at `offset`.
fn read_u64(payload: &[u8], offset: usize) -> Result<u64> {
  let raw: [u8; 8] = payload
    .get(offset..offset + 8)
    .ok_or(Error::Protocol("truncated session overlay"))?
    .try_into()
    .map_err(|_| Error::Protocol("truncated session overlay"))?;
  Ok(u64::from_le_bytes(raw))
}

/// Reads one length-prefixed text field and returns the next offset.
fn read_text(payload: &[u8], offset: usize) -> Result<(Option<LocalHipStr<'static>>, usize)> {
  let len = usize::from(
    *payload
      .get(offset)
      .ok_or(Error::Protocol("truncated session overlay text"))?,
  );
  let start = offset + 1;
  let end = start
    .checked_add(len)
    .ok_or(Error::Protocol("session overlay overflow"))?;
  let raw = payload
    .get(start..end)
    .ok_or(Error::Protocol("truncated session overlay text"))?;
  let text = if len == 0 {
    None
  } else {
    Some(LocalHipStr::from(String::from_utf8_lossy(raw).into_owned()))
  };
  Ok((text, end))
}

//! Active Valkey session state, dehydrated overlay and SaaS usage counters.

use core::{net::SocketAddr, time::Duration};
use std::time::Instant;

use anydb_base::{
  DatabaseId, EffectiveTimeout, EngineKind, RoleId, TenantId, TimeoutBudget, TimeoutCfg,
  UsageSlice, now_ms,
};
use anydb_engine_spi::{ConnLease, SessionIdentity, UsageSinkSpi};
use anydb_usage::UsageSink;
use anydb_valkey_proto::RespVersion;
use hipstr::LocalHipStr;
use itoa::Buffer as ItoaBuffer;

use crate::{
  acl::AclPolicy,
  auth::ValkeyAclUser,
  error::{Error, Result},
  pubsub::PubSubState,
  txn::TxnState,
};

/// Upper bound of one dehydrated overlay.
pub const OVERLAY_MAX_BYTE: usize = 112;
/// Upper bound of one `CLIENT SETNAME` value.
pub const CLIENT_NAME_MAX_BYTE: usize = 64;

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
  /// Shared per-core usage ring.
  pub usage_sink: Option<UsageSink>,
  /// Whether a multi/exec transaction is open.
  pub in_multi: bool,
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
  /// Per-session `(TenantId, timestamp_ms)` stamp for handshake ACL dedup.
  pub(crate) acl_sync_stamp: Option<(TenantId, u64)>,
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
      client_id,
      driver_id: 0,
      token,
      sni: None,
      peer: None,
      is_tls: false,
      effective: EffectiveTimeout::default(),
      usage,
      usage_sink: None,
      in_multi: false,
      subscribed: false,
      pubsub: PubSubState::new(),
      txn: TxnState::new(),
      buffered_byte: 0,
      partial_frame: false,
      node_id,
      lease: None,
      acl_sync_stamp: None,
    }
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
    self.reset_usage(identity.tenant_id, identity.db_id, identity.role_id);
    self.identity = Some(identity);
    self.policy = lookup.policy;
    self.auth_required = false;
  }

  /// Switches the selected database.
  pub fn select(&mut self, db: u64) {
    // Attribute every pending operation to the database that served it.
    self.flush_usage();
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

  /// Records one command in the usage window.
  pub fn add_usage(&mut self, net_byte: u64, read_op: u64, write_op: u64, cpu_us: u64) {
    self.usage.net_byte_cnt = self.usage.net_byte_cnt.saturating_add(net_byte);
    self.usage.read_op_cnt = self.usage.read_op_cnt.saturating_add(read_op);
    self.usage.write_op_cnt = self.usage.write_op_cnt.saturating_add(write_op);
    self.usage.sql_cpu_us = self.usage.sql_cpu_us.saturating_add(cpu_us);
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

  /// Encodes the mutable session state into a compact overlay.
  #[must_use]
  pub fn encode_overlay(&self) -> Vec<u8> {
    let name_len = self
      .client_name
      .as_ref()
      .map_or(0, |name| name.as_str().len().min(CLIENT_NAME_MAX_BYTE));
    let mut out = Vec::with_capacity(19 + name_len);
    out.push(match self.version {
      RespVersion::Resp2 => 2,
      RespVersion::Resp3 => 3,
    });
    out.extend_from_slice(&self.db_id.get().to_le_bytes());
    out.extend_from_slice(&self.client_id.to_le_bytes());
    out.push(u8::from(self.identity.is_some()));
    out.push(name_len as u8);
    if let Some(name) = &self.client_name {
      let raw = name.as_str().as_bytes();
      out.extend_from_slice(&raw[..name_len.min(raw.len())]);
    }
    out
  }

  /// Drops the mutable state already captured by an overlay.
  pub fn clear_dehydrated(&mut self) {
    self.version = RespVersion::Resp2;
    self.db_id = DatabaseId::new(0);
    self.db_name = LocalHipStr::borrowed("0");
    self.client_name = None;
  }

  /// Restores an overlay produced by [`Self::encode_overlay`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for a truncated or trailing payload.
  pub fn restore_overlay(&mut self, payload: &[u8]) -> Result<()> {
    if payload.len() < 19 {
      return Err(Error::Protocol("truncated session overlay"));
    }
    let version = match payload[0] {
      2 => RespVersion::Resp2,
      3 => RespVersion::Resp3,
      _ => return Err(Error::Protocol("invalid session overlay dialect")),
    };
    let db_id = u64::from_le_bytes([
      payload[1], payload[2], payload[3], payload[4], payload[5], payload[6], payload[7],
      payload[8],
    ]);
    let client_id = u64::from_le_bytes([
      payload[9],
      payload[10],
      payload[11],
      payload[12],
      payload[13],
      payload[14],
      payload[15],
      payload[16],
    ]);
    let name_len = usize::from(payload[18]);
    let name_end = 19_usize
      .checked_add(name_len)
      .ok_or(Error::Protocol("session overlay overflow"))?;
    let name = payload
      .get(19..name_end)
      .ok_or(Error::Protocol("truncated session overlay name"))?;
    if name_end != payload.len() {
      return Err(Error::Protocol("trailing session overlay bytes"));
    }
    self.version = version;
    self.db_id = DatabaseId::new(db_id);
    let mut buf = ItoaBuffer::new();
    self.db_name = LocalHipStr::from(buf.format(db_id));
    self.usage.db_id = db_id;
    self.sync_identity_db();
    self.client_id = client_id;
    self.client_name = if name_len == 0 {
      None
    } else {
      Some(LocalHipStr::from(
        String::from_utf8_lossy(name).into_owned(),
      ))
    };
    Ok(())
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

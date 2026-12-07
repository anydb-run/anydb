//! Compile-time protocol module descriptors shared by `app/embed` and `app/srv`.
//!
//! Every enabled engine registers an [`EngineModuleSpi`] implementation selected
//! by its Cargo feature. The descriptors expose the engine kind, the default
//! port and the isolated keyspace suffix without any `dyn` dispatch, so the
//! worker-core listener assembly stays fully monomorphized.

use core::time::Duration;
use std::net::SocketAddr;

use anydb_base::{DatabaseId, EngineKind, Error, RoleId, TenantId, TimeoutBudget, Tso};
use anydb_engine_spi::{
  ConnLease, DehydratedOverlay, EngineAuthSpi, EngineLoginReq, EngineModuleSpi, HandshakeOutcome,
  IdleSessionSpi, LogicalBatch, ProtocolServerSpi, RawConn, ReplSinkSpi, ReplSourceSpi, ReplicaTag,
  ResumedConn, RunOutcome,
};
// The MariaDB module descriptor owns the server and replication types
// directly; the remaining front ends stay linked so the `mariadb` feature
// keeps the whole protocol stack intentional even before the runtime wires
// each seam.
#[cfg(feature = "mariadb")]
use anydb_mariadb_err as _;
#[cfg(feature = "mariadb")]
use anydb_mariadb_parser as _;
#[cfg(feature = "mariadb")]
use anydb_mariadb_proto as _;
#[cfg(feature = "mariadb")]
use anydb_mariadb_psm as _;
#[cfg(feature = "mariadb")]
use anydb_mariadb_repl::{MariaDbReplSink, MariaDbReplSource};
#[cfg(feature = "mariadb")]
use anydb_mariadb_server::{MariaDbAuth, MariaDbServer};
#[cfg(feature = "mariadb")]
use anydb_mariadb_sysview as _;
// The Oracle descriptor binds its server and replication types directly; the
// remaining front ends stay linked so the `oracle` feature keeps the whole
// protocol stack intentional.
#[cfg(feature = "oracle")]
use anydb_oracle_err as _;
#[cfg(feature = "oracle")]
use anydb_oracle_parser as _;
#[cfg(feature = "oracle")]
use anydb_oracle_plsql as _;
#[cfg(feature = "oracle")]
use anydb_oracle_proto as _;
#[cfg(feature = "oracle")]
use anydb_oracle_repl::{OracleReplSink, OracleReplSource};
#[cfg(feature = "oracle")]
use anydb_oracle_server::{OracleAuth, OracleServer};
#[cfg(feature = "oracle")]
use anydb_oracle_sysview as _;
// The Valkey descriptor binds its server and replication types directly; the
// remaining front ends stay linked so the `valkey` feature keeps the whole
// protocol stack intentional.
#[cfg(feature = "valkey")]
use anydb_valkey_json as _;
#[cfg(feature = "valkey")]
use anydb_valkey_lua as _;
#[cfg(feature = "valkey")]
use anydb_valkey_proto as _;
#[cfg(feature = "valkey")]
use anydb_valkey_queue as _;
#[cfg(feature = "valkey")]
use anydb_valkey_repl::{ValkeyReplSink, ValkeyReplSource};
#[cfg(feature = "valkey")]
use anydb_valkey_search as _;
#[cfg(feature = "valkey")]
use anydb_valkey_server::{ValkeyAuth, ValkeyServer};
#[cfg(feature = "valkey")]
use anydb_valkey_store as _;
use hio_sync::AbortToken;

/// Maps a module tag onto its [`EngineKind`].
#[inline]
const fn kind_of(tag: u8) -> EngineKind {
  match tag {
    0 => EngineKind::Pg,
    1 => EngineKind::MariaDb,
    2 => EngineKind::Oracle,
    _ => EngineKind::Valkey,
  }
}

/// Authentication placeholder bound to one protocol module.
///
/// Protocol-specific credential lookup lands with each engine's own server
/// crate; this shared descriptor keeps the contract monomorphized meanwhile.
pub struct ModuleAuth<const TAG: u8>;

impl<const TAG: u8> EngineAuthSpi for ModuleAuth<TAG> {
  type Lookup = EngineKind;

  async fn resolve_auth(
    &self,
    _req: &EngineLoginReq<'_>,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<Self::Lookup, Error> {
    Ok(kind_of(TAG))
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<ConnLease, Error> {
    Ok(ConnLease::new(
      *lookup,
      TenantId::new(0),
      DatabaseId::new(0),
      RoleId::new(0),
    ))
  }

  async fn release_conn_lease(&self, _lease: ConnLease) -> Result<(), Error> {
    Ok(())
  }
}

/// Idle placeholder bound to one protocol module.
pub struct ModuleIdle;

impl IdleSessionSpi for ModuleIdle {
  #[inline]
  fn can_dehydrate(&self) -> bool {
    true
  }

  #[inline]
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _epoch: u64, _payload: &[u8]) -> Result<(), Error> {
    Ok(())
  }
}

/// Replication placeholder serving both inbound and outbound module roles.
pub struct ModuleRepl<const TAG: u8> {
  checkpoint: Tso,
}

impl<const TAG: u8> ReplSourceSpi for ModuleRepl<TAG> {
  const ENGINE: EngineKind = kind_of(TAG);
  type Batch<'b> = LogicalBatch<'b>;
  type Checkpoint = Tso;

  #[inline]
  fn txn_source_tag(&self) -> ReplicaTag {
    ReplicaTag::new(TAG.saturating_add(1)).unwrap_or(ReplicaTag::MIN)
  }

  async fn apply_batch<'b>(
    &mut self,
    batch: &'b Self::Batch<'b>,
    _abort: &'b AbortToken,
  ) -> Result<Tso, Error> {
    self.checkpoint = batch.resolved_ts;
    Ok(self.checkpoint)
  }

  #[inline]
  fn checkpoint(&self) -> Tso {
    self.checkpoint
  }
}

impl<const TAG: u8> ReplSinkSpi for ModuleRepl<TAG> {
  const ENGINE: EngineKind = kind_of(TAG);
  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    _batch: &'b LogicalBatch<'b>,
    _timeout: TimeoutBudget,
    _abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, Error> {
    Ok(None)
  }

  async fn ack_watermark(
    &mut self,
    confirmed_ts: Tso,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<(), Error> {
    self.checkpoint = confirmed_ts;
    Ok(())
  }
}

/// Protocol-server placeholder bound to one protocol module.
///
/// The concrete wire server is assembled by the engine's own server crate in a
/// later wave. Until then this descriptor keeps the static `Server` association
/// monomorphized and rejects every connection at handshake.
pub struct ModuleServer<const TAG: u8>;

impl<const TAG: u8> ProtocolServerSpi for ModuleServer<TAG> {
  type Conn = ();
  type Idle = ModuleIdle;

  async fn handshake(
    &self,
    _raw: RawConn,
    _abort: AbortToken,
  ) -> Result<HandshakeOutcome<Self::Conn>, Error> {
    Err(Error::Protocol("engine protocol server is not wired yet"))
  }

  async fn run_active(
    &self,
    _conn: Self::Conn,
    _abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    RunOutcome::Closed
  }

  async fn resume(
    &self,
    _idle: ResumedConn<Self::Idle>,
    _abort: AbortToken,
  ) -> Result<Self::Conn, Error> {
    Err(Error::Protocol("engine protocol server is not wired yet"))
  }
}

/// Statically registered PostgreSQL module.
#[cfg(feature = "pg")]
pub struct PgModule;

#[cfg(feature = "pg")]
impl EngineModuleSpi for PgModule {
  const KIND: EngineKind = EngineKind::Pg;
  type Auth = ModuleAuth<0>;
  type ReplSource = ModuleRepl<0>;
  type ReplSink = ModuleRepl<0>;
  type Server = ModuleServer<0>;
}

/// Statically registered MariaDB module.
#[cfg(feature = "mariadb")]
pub struct MariaDbModule;

#[cfg(feature = "mariadb")]
impl EngineModuleSpi for MariaDbModule {
  const KIND: EngineKind = EngineKind::MariaDb;
  type Auth = MariaDbAuth;
  type ReplSource = MariaDbReplSource;
  type ReplSink = MariaDbReplSink;
  type Server = MariaDbServer;
}

/// Assembles one MariaDB wire server over an already resolved auth plane.
///
/// The server owns the shared catalog and `AUTO_INCREMENT` cache of its
/// listener, so every session created from it executes on the same storage.
#[cfg(feature = "mariadb")]
#[must_use]
pub fn mariadb_server(auth: MariaDbAuth) -> MariaDbServer {
  MariaDbServer::new(auth)
}

/// Statically registered Oracle module.
#[cfg(feature = "oracle")]
pub struct OracleModule;

#[cfg(feature = "oracle")]
impl EngineModuleSpi for OracleModule {
  const KIND: EngineKind = EngineKind::Oracle;
  type Auth = OracleAuth;
  type ReplSource = OracleReplSource;
  type ReplSink = OracleReplSink;
  type Server = OracleServer;
}

/// Statically registered Valkey module.
#[cfg(feature = "valkey")]
pub struct ValkeyModule;

#[cfg(feature = "valkey")]
impl EngineModuleSpi for ValkeyModule {
  const KIND: EngineKind = EngineKind::Valkey;
  type Auth = ValkeyAuth;
  type ReplSource = ValkeyReplSource;
  type ReplSink = ValkeyReplSink;
  type Server = ValkeyServer;
}

/// Runtime-readable view of one statically registered engine module.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineModuleDesc {
  /// Protocol discriminant.
  pub kind: EngineKind,
  /// Default listener port derived from [`EngineModuleSpi::DEFAULT_PORT`].
  pub default_port: u16,
  /// TiKV API v2 keyspace suffix.
  pub keyspace_suffix: &'static str,
}

/// Projects one [`EngineModuleSpi`] implementation into its runtime descriptor.
#[inline]
#[must_use]
pub fn module_desc<M: EngineModuleSpi>() -> EngineModuleDesc {
  EngineModuleDesc {
    kind: M::KIND,
    default_port: M::DEFAULT_PORT,
    keyspace_suffix: M::KIND.keyspace_suffix(),
  }
}

/// All modules enabled by the compiled Cargo features, in canonical engine order.
///
/// The descriptor array is already ordered by [`EngineKind`], so no runtime sort
/// is needed.
#[must_use]
pub fn module_li() -> Vec<EngineModuleDesc> {
  [
    #[cfg(feature = "pg")]
    module_desc::<PgModule>(),
    #[cfg(feature = "mariadb")]
    module_desc::<MariaDbModule>(),
    #[cfg(feature = "oracle")]
    module_desc::<OracleModule>(),
    #[cfg(feature = "valkey")]
    module_desc::<ValkeyModule>(),
  ]
  .into_iter()
  .collect()
}

/// Resolves a module listener address on the interface of `base`.
#[inline]
#[must_use]
pub fn module_addr(base: SocketAddr, desc: EngineModuleDesc) -> SocketAddr {
  SocketAddr::new(base.ip(), desc.default_port)
}

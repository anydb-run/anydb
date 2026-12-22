//! Static-dispatch bridge exposing [`PgModule`] metadata through `anydb_spi_proto`.

use core::{marker::PhantomData, time::Duration};
use std::rc::Rc;

use anydb_base::EngineKind;
use anydb_engine_spi::EngineModuleSpi as LegacyEngineModuleSpi;
use anydb_pg_engine::PgModule;
use anydb_spi_net::{
  AsyncByteStream, DehydratedOverlay, HandshakeOutcome, IdleSessionSpi, NetErr, NetResult,
  ProtocolServerSpi, RawConn, ResumedConn, RunOutcome,
};
use anydb_spi_proto::{EmptyModule, EngineModuleSpi, ServerModule, ServerModuleSet};
use anydb_spi_rel::TableSchema;
use anydb_spi_type::EngineId;
use hio_sync::AbortToken;

const UNWIRED_TRANSPORT_MSG: &str = "pg server transport adapter is not wired to anydb_spi_net";

/// Maps a legacy [`EngineKind`] discriminant to its open [`EngineId`].
#[inline]
#[must_use]
const fn engine_id_from_kind(kind: EngineKind) -> EngineId {
  match kind {
    EngineKind::Pg => EngineId::PG,
    EngineKind::MariaDb => EngineId::MARIADB,
    EngineKind::Oracle => EngineId::ORACLE,
    EngineKind::Valkey => EngineId::VALKEY,
  }
}

/// Per-core `!Send` placeholder stream for the metadata-level PostgreSQL SPI bridge.
///
/// `anydb_pg_server::PgHandler` still implements the legacy `anydb_engine_spi`
/// server trait over concrete `hio` sockets rather than `anydb_spi_net`.
#[derive(Debug, Default)]
pub struct PgSpiStream {
  _local: PhantomData<Rc<()>>,
}

impl AsyncByteStream for PgSpiStream {
  async fn read_into(&mut self, _dst: &mut [u8]) -> NetResult<usize> {
    Err(NetErr::Internal(Box::from(UNWIRED_TRANSPORT_MSG)))
  }

  async fn write_all(&mut self, _src: &[u8]) -> NetResult<()> {
    Err(NetErr::Internal(Box::from(UNWIRED_TRANSPORT_MSG)))
  }

  async fn flush(&mut self) -> NetResult<()> {
    Err(NetErr::Internal(Box::from(UNWIRED_TRANSPORT_MSG)))
  }

  async fn shutdown(&mut self) -> NetResult<()> {
    Err(NetErr::Internal(Box::from(UNWIRED_TRANSPORT_MSG)))
  }
}

/// Per-core `!Send` placeholder idle session for [`PgSpiServer`].
#[derive(Debug, Default)]
pub struct PgSpiSession {
  _local: PhantomData<Rc<()>>,
}

impl IdleSessionSpi for PgSpiSession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Err(NetErr::Internal(Box::from(UNWIRED_TRANSPORT_MSG)))
  }
}

/// Per-core `!Send` `anydb_spi_net::ProtocolServerSpi` handle associated with [`PgServerModule`].
///
/// Runtime wire handling remains wired through `anydb_pg_server::PgHandler`
/// until the network driver migrates to `anydb_spi_net`.
#[derive(Debug, Default)]
pub struct PgSpiServer {
  _local: PhantomData<Rc<()>>,
}

impl ProtocolServerSpi for PgSpiServer {
  type Stream = PgSpiStream;
  type Conn = ();
  type Session = PgSpiSession;

  async fn handshake(
    &self,
    _raw: RawConn<Self::Stream, Self::Stream>,
    _abort: AbortToken,
  ) -> NetResult<HandshakeOutcome<Self::Conn>> {
    Err(NetErr::Internal(Box::from(UNWIRED_TRANSPORT_MSG)))
  }

  async fn run_active(
    &self,
    _conn: Self::Conn,
    _abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> RunOutcome<Self::Stream, Self::Session> {
    RunOutcome::Closed
  }

  async fn resume(
    &self,
    _idle: ResumedConn<Self::Stream, Self::Session>,
    _abort: AbortToken,
  ) -> NetResult<Self::Conn> {
    Err(NetErr::Internal(Box::from(UNWIRED_TRANSPORT_MSG)))
  }
}

/// `anydb_spi_proto` wrapper exposing [`PgModule`] metadata without `dyn` dispatch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PgServerModule;

impl EngineModuleSpi for PgServerModule {
  const ENGINE: EngineId = engine_id_from_kind(PgModule::KIND);
  const NAME: &'static str = PgModule::KIND.keyspace_suffix();
  const DEFAULT_PORT: u16 = PgModule::DEFAULT_PORT;

  type Server = PgSpiServer;
}

impl ServerModule for PgServerModule {
  const ENGINE: EngineId = engine_id_from_kind(PgModule::KIND);
  const NAME: &'static str = PgModule::KIND.keyspace_suffix();
  const DEFAULT_PORT: u16 = PgModule::DEFAULT_PORT;

  #[inline]
  fn static_schema_li(&self) -> &'static [TableSchema] {
    &[]
  }
}

/// Builds the compile-time [`ServerModuleSet`] containing enabled protocol modules.
#[inline]
#[must_use]
pub fn server_module_set() -> impl ServerModuleSet {
  EmptyModule.chain(PgServerModule)
}

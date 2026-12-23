//! Static-dispatch bridge exposing [`PgModule`] metadata and the real PostgreSQL
//! [`anydb_spi_net::ProtocolServerSpi`] handler through `anydb_spi_proto`.

use std::{io, rc::Rc};

use anydb_pg_engine::{
  EmbedReplBackend, EmbedSqlSession, EngineCtx, KvOpener, PendingKvStore, PgModule, PgOrgAuth,
  cdc_feed::{BackgroundCdcFeed, CdcFeedSpi, CdcOpen},
  cluster::EmbedClusterHook,
};
use anydb_pg_net::NetCfg;
use anydb_pg_repl::PgReplService;
use anydb_pg_server::{Error as PgServerError, PgHandler, Result as PgServerResult, Server, ServerCfg};
use anydb_spi_kv::KvStore;
use anydb_spi_proto::{EmptyModule, ServerModule, ServerModuleSet};
use anydb_spi_rel::TableSchema;
use anydb_spi_type::EngineId;

/// Concrete per-core PostgreSQL [`anydb_spi_net::ProtocolServerSpi`] implementation
/// backed by [`PgHandler`].
pub type PgProtocolServer<B = PendingKvStore, C = BackgroundCdcFeed> = PgHandler<
  EmbedSqlSession<B>,
  PgReplService<EmbedReplBackend<B, C>>,
  PgOrgAuth<B>,
  EmbedClusterHook<B, C>,
  KvOpener<B, C>,
>;

/// `anydb_spi_proto` wrapper exposing [`PgModule`] metadata and real protocol
/// server construction without `dyn` dispatch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PgServerModule;

impl PgServerModule {
  /// Constructs a live per-core PostgreSQL [`PgProtocolServer`] wired to `engine`.
  ///
  /// # Errors
  ///
  /// Returns an auth, opener, or server construction error.
  pub fn open_protocol_server<B, C>(
    engine: Rc<EngineCtx<B>>,
    core_id: u32,
    default_org: Option<&str>,
    cfg: ServerCfg,
    net: NetCfg,
  ) -> PgServerResult<PgProtocolServer<B, C>>
  where
    B: KvStore + Clone + 'static,
    C: CdcFeedSpi + CdcOpen<B> + 'static,
  {
    let auth = PgOrgAuth::new(Rc::clone(&engine), core_id, default_org)
      .map_err(|err| PgServerError::Io(io::Error::other(err.to_string()).into()))?;
    let hook = EmbedClusterHook::<B, C>::with_feed(Rc::clone(&engine));
    let opener = KvOpener::<B, C>::new(engine)
      .map_err(|err| PgServerError::Io(io::Error::other(err.to_string()).into()))?;
    let server = Server::new(cfg, auth, None, hook)?;
    Ok(PgHandler::new(Rc::new(server), opener, net))
  }
}

impl ServerModule for PgServerModule {
  const ENGINE: EngineId = PgModule::ENGINE;
  const NAME: &'static str = PgModule::NAME;
  const CONF_KEY: &'static str = PgModule::CONF_KEY;
  const DEFAULT_PORT: u16 = PgModule::DEFAULT_PORT;
  type ProtocolServer = PgProtocolServer;

  #[inline]
  fn static_schema_li(&self) -> &'static [TableSchema] {
    PgModule.static_schema_li()
  }
}

/// Builds the compile-time [`ServerModuleSet`] containing enabled protocol modules.
#[inline]
#[must_use]
pub fn server_module_set() -> impl ServerModuleSet {
  EmptyModule.chain(PgServerModule)
}

//! Static-dispatch bridge exposing [`PgModule`] metadata and the real PostgreSQL
//! [`anydb_spi_net::ProtocolServerSpi`] handler through `anydb_spi_proto`.

use std::rc::Rc;

use anydb_pg_engine::{
  EmbedReplBackend, EmbedSqlSession, EngineCtx, KvOpener, PgModule, PgOrgAuth,
  cdc_feed::{BackgroundCdcFeed, CdcFeedSpi, CdcOpen},
  cluster::EmbedClusterHook,
};
use anydb_pg_net::NetCfg;
use anydb_pg_repl::PgReplService;
use anydb_pg_server::{PgHandler, Result as PgServerResult, Server, ServerCfg};
use anydb_spi_kv::KvStore;
use anydb_spi_proto::{EmptyModule, ServerModuleSet};

/// Concrete per-core PostgreSQL [`anydb_spi_net::ProtocolServerSpi`] implementation
/// backed by [`PgHandler`].
pub type PgProtocolServer<B, C = BackgroundCdcFeed> = PgHandler<
  EmbedSqlSession<B>,
  PgReplService<EmbedReplBackend<B, C>>,
  PgOrgAuth<B>,
  EmbedClusterHook<B, C>,
  KvOpener<B, C>,
>;

/// Constructs a live per-core PostgreSQL [`PgProtocolServer`] wired to `engine`.
///
/// # Errors
///
/// Returns a server listener configuration or state construction error.
pub fn open_protocol_server<B, C>(
  engine: Rc<EngineCtx<B>>,
  default_org: Option<&str>,
  cfg: ServerCfg,
  net: NetCfg,
) -> PgServerResult<PgProtocolServer<B, C>>
where
  B: KvStore + Clone + 'static,
  C: CdcFeedSpi + CdcOpen<B> + 'static,
{
  let auth = PgOrgAuth::new(Rc::clone(&engine), default_org);
  let hook = EmbedClusterHook::<B, C>::with_feed(Rc::clone(&engine));
  let opener = KvOpener::<B, C>::new(engine);
  let server = Server::new(cfg, auth, None, hook)?;
  Ok(PgHandler::new(Rc::new(server), opener, net))
}

/// Builds the compile-time [`ServerModuleSet`] containing enabled protocol modules.
#[inline]
#[must_use]
pub fn server_module_set() -> impl ServerModuleSet {
  EmptyModule.chain(PgModule)
}

//! Session and replication opener of one PostgreSQL worker core.

use core::time::Duration;
use std::rc::Rc;

use anydb_base::TimeoutBudget;
use anydb_engine_spi::SessionIdentity;
use anydb_kv::{GcPd, KvClient, PdClient, TiKvClient};
use anydb_pg_proto::PgResult;
use anydb_pg_repl::{PgReplService, ReplConfig};
use anydb_pg_server::SessionOpenSpi;
use anydb_runtime::runtime::{CdcFactory, CdcFeedSpi, GrpcFeed};

use crate::{EmbedReplBackend, EmbedSqlSession, EngineCtx};

/// Opens the engine-side session and replication handles of accepted logins.
///
/// The backend, the CDC feed body and the GC source are static generics with
/// production defaults, so a boot path keeps [`TikvOpener::new`] while an
/// injected assembly names its own CDC and GC handles through [`TikvOpener::with_cdc_and_gc`].
pub struct TikvOpener<B: KvClient = TiKvClient, S: CdcFeedSpi = GrpcFeed, G: GcPd = PdClient> {
  engine: Rc<EngineCtx<B>>,
  cdc_factory: Option<CdcFactory<B, S>>,
  gc: Option<Rc<G>>,
}

impl<B: KvClient> TikvOpener<B, GrpcFeed, PdClient> {
  /// Binds the opener to one core's engine and its production ports.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B>>) -> Self {
    let cdc_factory = engine.cdc_factory();
    let gc = engine.gc.clone();
    Self::with_cdc_and_gc(engine, cdc_factory, gc)
  }
}

impl<B: KvClient, S: CdcFeedSpi, G: GcPd> TikvOpener<B, S, G> {
  /// Binds the opener to explicit CDC and GC handles.
  #[must_use]
  pub fn with_cdc_and_gc(
    engine: Rc<EngineCtx<B>>,
    cdc_factory: Option<CdcFactory<B, S>>,
    gc: Option<Rc<G>>,
  ) -> Self {
    Self {
      engine,
      cdc_factory,
      gc,
    }
  }
}

impl<B: KvClient, S: CdcFeedSpi + 'static, G: GcPd + 'static> TikvOpener<B, S, G> {
  /// Opens one embedded session, fail-closed on missing database access.
  ///
  /// # Errors
  ///
  /// Returns the session access validation failure.
  pub async fn open_session(
    &mut self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> PgResult<EmbedSqlSession<B>> {
    self
      .engine
      .validate_session_access(auth, false, TimeoutBudget::empty())
      .await?;
    Ok(EmbedSqlSession::new(Rc::clone(&self.engine), auth.clone()).with_bypass_rls(bypass_rls))
  }

  /// Opens one replication stream handle, fail-closed on missing access.
  ///
  /// # Errors
  ///
  /// Returns the replication access validation failure.
  pub async fn open_repl(
    &mut self,
    auth: &SessionIdentity,
  ) -> PgResult<PgReplService<EmbedReplBackend<B, S, G>>> {
    self
      .engine
      .validate_session_access(auth, true, TimeoutBudget::empty())
      .await?;
    let backend = self
      .engine
      .repl_backend_with(
        auth.tenant_id.get(),
        auth.db_id.get(),
        self.cdc_factory,
        self.gc.clone(),
      )
      .with_idle_poll(Duration::from_millis(10));
    let cfg = ReplConfig::new(auth.tenant_id, auth.db_id, auth.db_name.as_str());
    Ok(PgReplService::new(backend, cfg))
  }
}

impl<B: KvClient, S: CdcFeedSpi + 'static, G: GcPd + 'static> SessionOpenSpi
  for TikvOpener<B, S, G>
{
  type Session = EmbedSqlSession<B>;
  type Repl = PgReplService<EmbedReplBackend<B, S, G>>;

  async fn open_session(
    &mut self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    TikvOpener::open_session(self, auth, bypass_rls).await
  }

  async fn open_repl(&mut self, auth: &SessionIdentity) -> PgResult<Self::Repl> {
    TikvOpener::open_repl(self, auth).await
  }
}

//! Session and replication opener of one PostgreSQL worker core.

use core::{marker::PhantomData, time::Duration};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, PgDiag, TimeoutBudget};
use anydb_ddl::SafePointSet;
use anydb_pg_proto::PgResult;
use anydb_pg_repl::{PgReplService, ReplConfig};
use anydb_pg_server::SessionOpenSpi;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi};
use hio_exec::cold_pin;

use crate::{
  EmbedReplBackend, EmbedSqlSession, EngineCtx,
  auth::SessionAdmission,
  cdc_feed::{BackgroundCdcFeed, CdcFeedSpi, CdcOpen},
};

/// Opens the engine-side session and replication handles of accepted logins.
///
/// The backend and the CDC feed body are static generics with production
/// defaults, so a boot path keeps [`KvOpener::new`] while an injected assembly
/// names its own backend and CDC feed body directly.
pub struct KvOpener<B: KvStore, P: TenantPlaneSpi, S: CdcFeedSpi = BackgroundCdcFeed> {
  engine: Rc<EngineCtx<B, P>>,
  safe_point: Rc<SafePointSet>,
  /// Static CDC feed body opened for this replica stream.
  cdc: PhantomData<S>,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static, S: CdcFeedSpi> KvOpener<B, P, S> {
  /// Binds the opener to one core's engine and its safe-point plane.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B, P>>) -> Self {
    let safe_point = Rc::clone(&engine.runtime.safe_point);
    Self::with_safe_point(engine, safe_point)
  }

  /// Binds the opener to an explicit safe-point plane.
  #[must_use]
  pub fn with_safe_point(engine: Rc<EngineCtx<B, P>>, safe_point: Rc<SafePointSet>) -> Self {
    Self {
      engine,
      safe_point,
      cdc: PhantomData,
    }
  }
}

impl<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
> KvOpener<B, P, S>
{
  /// Opens one embedded session, fail-closed on missing database access.
  ///
  /// # Errors
  ///
  /// Returns the session access validation failure.
  pub async fn open_session(
    &self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> PgResult<EmbedSqlSession<B, P>> {
    let admitted = cold_pin(|| {
      self
        .engine
        .validate_session_access(auth, false, TimeoutBudget::empty())
    })
    .await?;
    Ok(build_admitted_session(
      &self.engine,
      auth,
      admitted,
      bypass_rls,
    ))
  }

  /// Opens one replication stream handle, fail-closed on missing access.
  ///
  /// # Errors
  ///
  /// Returns the replication access validation failure.
  pub async fn open_repl(
    &self,
    auth: &SessionIdentity,
  ) -> PgResult<PgReplService<EmbedReplBackend<B, S>>> {
    cold_pin(|| {
      self
        .engine
        .validate_session_access(auth, true, TimeoutBudget::empty())
    })
    .await?;
    build_repl_service(&self.engine, &self.safe_point, auth)
  }
}

#[inline(never)]
fn build_admitted_session<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &Rc<EngineCtx<B, P>>,
  auth: &SessionIdentity,
  admitted: SessionAdmission,
  bypass_rls: bool,
) -> EmbedSqlSession<B, P> {
  EmbedSqlSession::admitted(Rc::clone(engine), auth.clone(), admitted).with_bypass_rls(bypass_rls)
}

#[inline(never)]
fn build_repl_service<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
>(
  engine: &Rc<EngineCtx<B, P>>,
  safe_point: &Rc<SafePointSet>,
  auth: &SessionIdentity,
) -> PgResult<PgReplService<EmbedReplBackend<B, S>>> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let cfg = ReplConfig::try_new(
    org_id,
    DatabaseId::new(auth.db_id.get()),
    auth.db_name.as_ref(),
  )
  .map_err(|err| Box::new(PgDiag::from(err)))?;
  // The feed itself parks until a change arrives, so the idle window only
  // bounds how long one `poll` waits before returning a keepalive batch. Waking
  // at the keepalive cadence instead of a fixed 10ms tick removes the busy
  // poll while still refreshing the slot lease and `wal_sender_timeout`.
  let idle = Duration::from_millis((cfg.lease_ttl_ms / 3).max(1));
  let backend = engine
    .repl_backend_with_safe_point::<S>(org_id.get(), auth.db_id.get(), Rc::clone(safe_point))
    .with_idle_poll(idle);
  Ok(PgReplService::new(backend, cfg))
}

impl<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
> SessionOpenSpi for KvOpener<B, P, S>
{
  type Session = EmbedSqlSession<B, P>;
  type Repl = PgReplService<EmbedReplBackend<B, S>>;

  async fn open_session(
    &self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    KvOpener::open_session(self, auth, bypass_rls).await
  }

  async fn open_repl(&self, auth: &SessionIdentity) -> PgResult<Self::Repl> {
    KvOpener::open_repl(self, auth).await
  }
}

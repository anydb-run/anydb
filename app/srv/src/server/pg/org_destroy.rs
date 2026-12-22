//! PostgreSQL side of the durable org-destroy cleanup hook.
//!
//! The control plane commits the deletion intent before any irreversible
//! engine work. `DROP ORG` tears down the PostgreSQL databases itself and
//! records `dbs_cleared`; recovery of an interrupted intent uses this hook to
//! drop every remaining database through the same catalog path and only then
//! advances the durable task.

use core::result::Result as CoreResult;
use std::rc::Rc;

use anydb_base::{EngineKind, OrgId, TimeoutBudget};
use anydb_engine_spi::{OrgDestroyError, OrgDestroySpi};
use anydb_kv_spi::KvStore;
use anydb_org::{
  DbCleanupBatch, DbRetireError, DbRetireSpi, DbRetireTarget, register_db_retire_handler,
  register_org_destroy_handler,
};
use anydb_pg_engine::{EmbedOrgStore, EngineCtx};

use crate::error::{Error, Result};

/// PostgreSQL org teardown handler bound to one worker core.
struct PgOrgDestroy<B: KvStore + Clone + 'static> {
  /// Worker engine used to finish database drops of one interrupted org.
  engine: Rc<EngineCtx<B>>,
  /// Control-plane store holding the durable org-destroy task progress.
  store: EmbedOrgStore<B>,
}

impl<B: KvStore + Clone + 'static> PgOrgDestroy<B> {
  /// Finishes the PostgreSQL database teardown of one interrupted org drop.
  async fn finish_db_teardown(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> CoreResult<(), OrgDestroyError> {
    let task = self
      .store
      .get_org_destroy_task(org_id, budget)
      .await
      .map_err(OrgDestroyError::new)?
      .ok_or_else(|| OrgDestroyError::new("pg org destroy task is missing"))?;
    self
      .engine
      .admin_plane()
      .purge_org_admin_rows(org_id, budget)
      .await
      .map_err(OrgDestroyError::new)?;
    if task.dbs_cleared {
      return Ok(());
    }
    self
      .engine
      .recover_org_destroy(org_id, budget)
      .await
      .map_err(|err| OrgDestroyError::new(format!("{} ({})", err.message, err.sqlstate)))?;
    self
      .store
      .mark_org_destroy_dbs_cleared(org_id, budget)
      .await
      .map_err(OrgDestroyError::new)
  }
}

impl<B: KvStore + Clone + 'static> OrgDestroySpi for PgOrgDestroy<B> {
  type Error = OrgDestroyError;

  async fn prepare_org_destroy(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> CoreResult<u64, Self::Error> {
    self.finish_db_teardown(org_id, budget).await?;
    Ok(0)
  }

  async fn finish_org_destroy(
    &self,
    org_id: OrgId,
    _reclaim_token: u64,
    budget: TimeoutBudget,
  ) -> CoreResult<(), Self::Error> {
    self.finish_db_teardown(org_id, budget).await
  }
}

/// PostgreSQL retirement hook bound to one worker core.
struct PgDbRetire<B: KvStore + Clone + 'static> {
  /// Worker engine used to drain sessions and drop one retired database.
  engine: Rc<EngineCtx<B>>,
}

impl<B: KvStore + Clone + 'static> DbRetireSpi for PgDbRetire<B> {
  type Error = DbRetireError;

  async fn prepare_db_retire(
    &self,
    target: DbRetireTarget,
    budget: TimeoutBudget,
  ) -> CoreResult<(), Self::Error> {
    self
      .engine
      .prepare_database_retire(target.org_id, target.db_id, budget)
      .await
      .map_err(|err| DbRetireError::new(format!("{} ({})", err.message, err.sqlstate)))
  }

  async fn cleanup_db_batch(
    &self,
    target: DbRetireTarget,
    cursor: &[u8],
    budget: TimeoutBudget,
  ) -> CoreResult<DbCleanupBatch, Self::Error> {
    let (cursor, done) = self
      .engine
      .cleanup_database_retire_batch(target.org_id, target.db_id, cursor, budget)
      .await
      .map_err(|err| DbRetireError::new(format!("{} ({})", err.message, err.sqlstate)))?;
    Ok(DbCleanupBatch { cursor, done })
  }
}

/// Registers the PostgreSQL org-destroy hook and returns its control store.
///
/// The caller spawns the shared resume task once every module listener of the
/// worker has registered its own engine hook, so an intent recovery sees the
/// complete handler set.
pub(crate) fn install_pg_org_destroy<B>(engine: &Rc<EngineCtx<B>>) -> Result<EmbedOrgStore<B>>
where
  B: KvStore + Clone + 'static,
{
  let store = engine.org_store().map_err(Error::Engine)?;
  register_org_destroy_handler(
    EngineKind::Pg,
    Rc::new(PgOrgDestroy {
      engine: Rc::clone(engine),
      store: store.clone(),
    }),
  );
  register_db_retire_handler(
    EngineKind::Pg,
    Rc::new(PgDbRetire {
      engine: Rc::clone(engine),
    }),
  );
  Ok(store)
}

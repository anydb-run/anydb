//! `PgCronSqlSession` execution adapter running scheduled SQL commands through [`EmbedSqlSession`].

use std::rc::Rc;

use anydb_base::{OrgId, TimeoutBudget};
use anydb_pg_cron::{PgCronExecutor, PgCronSqlSession};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_cron::{CronErr, CronExecOutcome, CronResult};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::TenantId;
use hio_sync::AbortSource;

use crate::{
  EmbedSqlSession,
  auth::try_session_identity,
  cluster::embedded_pid,
  engine::{DbLookupKey, EngineCtx, normalize_db_name},
};

/// Embedded PostgreSQL session adapter backing [`PgCronExecutor`].
pub struct EngineCronSqlSession<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  engine: Rc<EngineCtx<B, P>>,
  tenant_id: TenantId,
  budget: TimeoutBudget,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> Clone
  for EngineCronSqlSession<B, P>
{
  fn clone(&self) -> Self {
    Self {
      engine: Rc::clone(&self.engine),
      tenant_id: self.tenant_id,
      budget: self.budget,
    }
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCronSqlSession<B, P> {
  /// Builds a scheduled SQL runner scoped to `tenant_id`.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B, P>>, tenant_id: TenantId) -> Self {
    Self {
      engine,
      tenant_id,
      budget: TimeoutBudget::empty(),
    }
  }

  /// Attaches an execution timeout budget for scheduled job statements.
  #[must_use]
  pub fn with_budget(mut self, budget: TimeoutBudget) -> Self {
    self.budget = budget;
    self
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> PgCronSqlSession
  for EngineCronSqlSession<B, P>
{
  async fn execute_sql(
    &self,
    database: &str,
    username: &str,
    command: &str,
  ) -> CronResult<CronExecOutcome> {
    if username.is_empty() {
      return Err(CronErr::Target(Box::from("cron job username is empty")));
    }
    let org_id = OrgId::new(self.tenant_id.get());
    self
      .engine
      .begin_org_load_cold(org_id)
      .await
      .map_err(|err| CronErr::Target(err.to_string().into()))?;
    let role_id = self
      .engine
      .resolve_role_id_by_name(org_id, username, self.budget)
      .await
      .map_err(|err| CronErr::Target(err.to_string().into()))?
      .ok_or_else(|| CronErr::Target(format!("role \"{username}\" does not exist").into()))?;
    let snapshot = self
      .engine
      .pg_role_snapshot(org_id, role_id, self.budget)
      .await
      .map_err(|err| CronErr::Target(err.to_string().into()))?
      .ok_or_else(|| CronErr::Target(format!("role \"{username}\" does not exist").into()))?;
    let tenant = snapshot
      .org_meta
      .as_ref()
      .ok_or_else(|| CronErr::Target(Box::from("cron tenant metadata missing")))?;
    let role = snapshot
      .pg_role_of(role_id)
      .filter(|r| r.org_id == org_id && !r.disabled && !r.frozen)
      .ok_or_else(|| CronErr::Target(format!("role \"{username}\" is inactive").into()))?;
    let norm_db = normalize_db_name(database);
    let db_auth = self
      .engine
      .resolve_pg_db_auth(org_id, DbLookupKey::Name(norm_db), self.budget)
      .await
      .map_err(|err| CronErr::Target(err.to_string().into()))?
      .ok_or_else(|| CronErr::Target(format!("database \"{database}\" does not exist").into()))?;
    {
      let mut dir = self.engine.catalog.dir.borrow_mut();
      if dir.database_meta(org_id, db_auth.meta.db_id) != Some(&db_auth.meta) {
        dir.insert_database_meta(org_id, db_auth.meta.clone());
      }
    }
    self
      .engine
      .ensure_db_loaded(org_id, db_auth.meta.db_id, self.budget)
      .await
      .map_err(|err| CronErr::Target(err.to_string().into()))?;
    let identity = try_session_identity(tenant, &db_auth.meta, role)
      .map_err(|err| CronErr::Target(err.to_string().into()))?;
    let mut session = EmbedSqlSession::new(Rc::clone(&self.engine), identity);
    // Session construction allocates the next Tier-2 id and registers the
    // embedded pid derived from it, so the job pid is that id resolved in
    // constant time instead of an activity-map snapshot diff.
    let raw_pid = embedded_pid(
      self.engine.node_id,
      self.engine.cluster.core_id.get(),
      self.engine.tier2.next_session.get().saturating_sub(1),
    );
    let job_pid = i32::try_from(raw_pid).unwrap_or_default();
    let abort = AbortSource::new();
    let outputs = session
      .execute_simple(command, self.budget, &abort.token())
      .await
      .map_err(|diag| CronErr::Target(format!("{} ({})", diag.message, diag.sqlstate).into()))?;
    let return_message = match outputs.last() {
      Some(ExecOutput::Command { cmd_tag }) => Box::from(cmd_tag.as_ref()),
      Some(ExecOutput::RowSet(batch)) => format!("SELECT {}", batch.row_li.len()).into(),
      Some(ExecOutput::FlatRowSet(batch)) => format!("SELECT {}", batch.row_cnt).into(),
      _ => Box::from(""),
    };
    Ok(CronExecOutcome {
      job_pid,
      return_message,
    })
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Builds a per-tenant `pg_cron` SQL session adapter over this core engine.
  #[must_use]
  pub fn cron_sql_session(self: &Rc<Self>, tenant_id: TenantId) -> EngineCronSqlSession<B, P> {
    EngineCronSqlSession::new(Rc::clone(self), tenant_id)
  }

  /// Builds a `PgCronExecutor` executing scheduled jobs through real embedded sessions.
  #[must_use]
  pub fn cron_executor(
    self: &Rc<Self>,
    tenant_id: TenantId,
  ) -> PgCronExecutor<EngineCronSqlSession<B, P>> {
    PgCronExecutor::new(self.cron_sql_session(tenant_id))
  }
}

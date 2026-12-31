//! Synchronous `pg_cron` plugin backend cooperatively driven on the session's `SqlTxn`.

mod codec;
mod session_exec;
mod txn_service;

use core::{
  cell::{Cell, RefCell},
  future::Future,
};
use std::rc::Rc;

use anydb_pg_cron::{PgCronBackend, PgCronContext, PgCronPlugin};
use anydb_pg_sysview::SequenceState;
use anydb_plugin_core::PluginRegistry;
use anydb_spi_cron::{
  CronAlterReq, CronErr, CronJobMeta, CronPruneReq, CronResult, CronRunRecord, CronScheduleReq,
  CronService,
};
use anydb_spi_kv::KvStore;
use anydb_spi_type::{JobId, TenantId};
use anydb_store::{KvRelEngine, SqlTxnHandle};
use hio_exec::{ScopedKeyFuture, scoped_key_future};
pub use session_exec::EngineCronSqlSession;
pub(crate) use txn_service::SqlTxnCronService;

use super::session_replay::{PendingTxn, SessionTxnReplayMap, TxnGuard};
use crate::{Error, Result};

/// Cooperative evaluation hooks bridging [`SequenceEvalGuard`] and `EngineCron`.
pub(crate) trait CronEvalHooks {
  /// Starts one nested retryable evaluation frame for `key`.
  fn begin_eval(&self, key: u64);
  /// Pops the active evaluation frame and drops buffered replies when exiting the outer frame.
  fn finish_eval(&self, key: u64);
}

/// Returns the deterministic per-session cron key derived from `sequence`.
#[inline]
pub(crate) fn cron_key_for(sequence: &Rc<RefCell<SequenceState>>) -> u64 {
  Rc::as_ptr(sequence) as usize as u64
}

/// Queued backend operation captured during a cooperative refill yield.
pub(crate) enum CronOp {
  /// `CronService::schedule`.
  Schedule(CronScheduleReq),
  /// `CronService::alter_job`.
  AlterJob(CronAlterReq),
  /// `CronService::unschedule_by_id`.
  UnscheduleById { tenant_id: TenantId, job_id: JobId },
  /// `CronService::unschedule_by_name`.
  UnscheduleByName {
    tenant_id: TenantId,
    username: Box<str>,
    name: Box<str>,
  },
  /// `CronService::list_jobs`.
  ListJobs(TenantId),
  /// `CronService::list_runs`.
  ListRuns {
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  },
  /// `CronService::prune_runs`.
  PruneRuns(CronPruneReq),
}

/// Completed asynchronous result stored in the session's replay buffer.
pub(crate) enum CronOpResult {
  /// Result of `schedule`.
  Schedule(CronResult<JobId>),
  /// Result of `alter_job`.
  AlterJob(CronResult<()>),
  /// Result of `unschedule_*`.
  Unschedule(CronResult<bool>),
  /// Result of `list_jobs`.
  ListJobs(CronResult<Vec<CronJobMeta>>),
  /// Result of `list_runs`.
  ListRuns(CronResult<Vec<CronRunRecord>>),
  /// Result of `prune_runs`.
  PruneRuns(CronResult<u64>),
}

/// RAII guard binding one [`SqlTxnHandle`] onto a session's active cron stack.
pub(crate) type CronTxnGuard<B> = TxnGuard<CronOp, CronOpResult, SqlTxnHandle<B>>;

/// Synchronous `pg_cron` backend backed by cooperative executor refill inside `SqlTxn`.
pub(crate) struct EngineCron<B: KvStore> {
  sys_backend: B,
  rel_catalog: KvRelEngine<B>,
  split_system: bool,
  states: SessionTxnReplayMap<CronOp, CronOpResult, SqlTxnHandle<B>>,
}

impl<B: KvStore + Clone + 'static> Clone for EngineCron<B> {
  fn clone(&self) -> Self {
    Self {
      sys_backend: self.sys_backend.clone(),
      rel_catalog: self.rel_catalog.clone(),
      split_system: self.split_system,
      states: self.states.clone(),
    }
  }
}

thread_local! {
  /// Session cron key active for the future currently being polled on this core.
  static ACTIVE_CRON_KEY: Cell<u64> = const { Cell::new(0) };
}

/// Wraps `future` so every poll sees `key` as the active session cron scope.
pub(crate) fn keyed_cron_future<F: Future>(key: u64, future: F) -> ScopedKeyFuture<F> {
  scoped_key_future(&ACTIVE_CRON_KEY, key, future)
}

impl<B: KvStore + Clone + 'static> EngineCron<B> {
  /// Builds a per-core cron backend backed by `sys_backend` and `rel_catalog`.
  pub(crate) fn new(sys_backend: B, rel_catalog: KvRelEngine<B>, split_system: bool) -> Self {
    Self {
      sys_backend,
      rel_catalog,
      split_system,
      states: SessionTxnReplayMap::new(),
    }
  }

  /// Pushes `txn` as the active `SqlTxn` for session `key` until the returned guard drops.
  pub(crate) fn bind_txn(&self, key: u64, txn: SqlTxnHandle<B>) -> CronTxnGuard<B> {
    self.states.bind_txn(key, txn)
  }

  /// Starts a retryable evaluation frame for `key`.
  pub(crate) fn begin_eval(&self, key: u64) {
    self.states.begin_eval(key);
  }

  /// Rewinds the replay cursor for `key` to the start of the active evaluation frame.
  pub(crate) fn reset_eval_cursor(&self, key: u64) {
    self.states.reset_eval_cursor(key);
  }

  /// Current replay cursor for `key`, or `0` when no session entry exists.
  pub(crate) fn cursor(&self, key: u64) -> usize {
    self.states.cursor(key)
  }

  /// Advances the replay cursor for `key` by `delta` slots.
  pub(crate) fn advance_cursor(&self, key: u64, delta: usize) {
    self.states.advance_cursor(key, delta);
  }

  /// Drops uncommitted mutation replies from the active evaluation frame and rewinds cursor.
  pub(crate) fn rollback_eval_cursor(&self, key: u64) {
    self.states.rollback_eval_cursor(key);
  }

  /// Records a named savepoint watermark at the start of a session savepoint.
  pub(crate) fn push_savepoint(&self, key: u64, name: &str) {
    self.states.push_savepoint(key, name);
  }

  /// Releases `name` and every savepoint nested inside it while keeping replies.
  pub(crate) fn release_savepoint(&self, key: u64, name: &str) {
    self.states.release_savepoint(key, name);
  }

  /// Discards `name`, nested savepoints and replies recorded after `name`.
  pub(crate) fn rollback_savepoint(&self, key: u64, name: &str) {
    self.states.rollback_savepoint(key, name);
  }

  /// Discards replies recorded after `name` while keeping `name` open.
  pub(crate) fn rollback_savepoint_to(&self, key: u64, name: &str) {
    self.states.rollback_savepoint_to(key, name);
  }

  /// Resets every replay savepoint watermark and residual staged reply for `key`.
  pub(crate) fn clear_savepoints(&self, key: u64) {
    self.states.clear_savepoints(key);
  }

  /// Ends the current evaluation frame for `key` and clears state when exiting the outer frame.
  pub(crate) fn finish_eval(&self, key: u64) {
    self.states.finish_eval(key);
  }

  /// Drops all retained state for session `key`.
  pub(crate) fn clear_session(&self, key: u64) {
    self.states.clear_session(key);
  }

  /// Builds a [`SqlTxnCronService`] over an explicit `SqlTxnHandle`.
  pub(crate) fn service_for(&self, txn: SqlTxnHandle<B>) -> SqlTxnCronService<B> {
    SqlTxnCronService::new(
      txn,
      self.rel_catalog.clone(),
      self.sys_backend.clone(),
      self.split_system,
      self.now_sec(),
    )
  }

  /// Executes all staged cron operations for `key` against the bound `SqlTxn`.
  pub(crate) async fn refill_pending(&self, key: u64) -> Result<()> {
    let (pending, txn) = match self.states.take_pending_with_txn(key) {
      PendingTxn::Empty => return Ok(()),
      PendingTxn::MissingTxn => {
        return Err(Error::Session(Box::new(String::from(
          "cron operation requires an active SQL transaction",
        ))));
      }
      PendingTxn::Ready(pending, txn) => (pending, txn),
    };
    let service = self.service_for(txn);
    let mut results = Vec::with_capacity(pending.len());
    for op in pending {
      let res = match op {
        CronOp::Schedule(req) => CronOpResult::Schedule(service.schedule(req).await),
        CronOp::AlterJob(req) => CronOpResult::AlterJob(service.alter_job(req).await),
        CronOp::UnscheduleById { tenant_id, job_id } => {
          CronOpResult::Unschedule(service.unschedule_by_id(tenant_id, job_id).await)
        }
        CronOp::UnscheduleByName {
          tenant_id,
          username,
          name,
        } => CronOpResult::Unschedule(
          service
            .unschedule_by_name(tenant_id, &username, &name)
            .await,
        ),
        CronOp::ListJobs(tenant_id) => CronOpResult::ListJobs(service.list_jobs(tenant_id).await),
        CronOp::ListRuns {
          tenant_id,
          job_id,
          before_fire_sec,
          limit,
        } => CronOpResult::ListRuns(
          service
            .list_runs(tenant_id, job_id, before_fire_sec, limit)
            .await,
        ),
        CronOp::PruneRuns(req) => CronOpResult::PruneRuns(service.prune_runs(req).await),
      };
      results.push(res);
    }
    self.states.push_replies(key, results);
    Ok(())
  }

  fn active_key(&self) -> u64 {
    ACTIVE_CRON_KEY.with(Cell::get)
  }

  fn stage_or_replay<T>(
    &self,
    extract: impl FnOnce(&CronOpResult) -> Option<CronResult<T>>,
    make_op: impl FnOnce() -> CronOp,
  ) -> CronResult<T> {
    let key = self.active_key();
    if key == 0 {
      return Err(CronErr::Store(Box::from(
        "cron operation invoked outside an active session scope",
      )));
    }
    self
      .states
      .replay_or_stage(key, extract, make_op)
      .unwrap_or(Err(CronErr::AsyncPending))
  }
}

impl<B: KvStore + Clone + 'static> CronEvalHooks for EngineCron<B> {
  fn begin_eval(&self, key: u64) {
    Self::begin_eval(self, key);
  }

  fn finish_eval(&self, key: u64) {
    Self::finish_eval(self, key);
  }
}

impl<B: KvStore + Clone + 'static> PgCronBackend for EngineCron<B> {
  fn schedule(&self, _ctx: &PgCronContext, req: CronScheduleReq) -> CronResult<JobId> {
    self.stage_or_replay(
      |reply| match reply {
        CronOpResult::Schedule(res) => Some(res.clone()),
        _ => None,
      },
      || CronOp::Schedule(req),
    )
  }

  fn alter_job(&self, _ctx: &PgCronContext, req: CronAlterReq) -> CronResult<()> {
    self.stage_or_replay(
      |reply| match reply {
        CronOpResult::AlterJob(res) => Some(res.clone()),
        _ => None,
      },
      || CronOp::AlterJob(req),
    )
  }

  fn unschedule_by_id(&self, ctx: &PgCronContext, job_id: JobId) -> CronResult<bool> {
    let tenant_id = ctx.tenant_id;
    self.stage_or_replay(
      |reply| match reply {
        CronOpResult::Unschedule(res) => Some(res.clone()),
        _ => None,
      },
      || CronOp::UnscheduleById { tenant_id, job_id },
    )
  }

  fn unschedule_by_name(
    &self,
    ctx: &PgCronContext,
    username: &str,
    name: &str,
  ) -> CronResult<bool> {
    let tenant_id = ctx.tenant_id;
    self.stage_or_replay(
      |reply| match reply {
        CronOpResult::Unschedule(res) => Some(res.clone()),
        _ => None,
      },
      || CronOp::UnscheduleByName {
        tenant_id,
        username: Box::from(username),
        name: Box::from(name),
      },
    )
  }

  fn list_jobs(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    self.stage_or_replay(
      |reply| match reply {
        CronOpResult::ListJobs(res) => Some(res.clone()),
        _ => None,
      },
      || CronOp::ListJobs(tenant_id),
    )
  }

  fn list_runs(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> CronResult<Vec<CronRunRecord>> {
    self.stage_or_replay(
      |reply| match reply {
        CronOpResult::ListRuns(res) => Some(res.clone()),
        _ => None,
      },
      || CronOp::ListRuns {
        tenant_id,
        job_id,
        before_fire_sec,
        limit,
      },
    )
  }

  fn prune_runs(&self, req: CronPruneReq) -> CronResult<u64> {
    self.stage_or_replay(
      |reply| match reply {
        CronOpResult::PruneRuns(res) => Some(res.clone()),
        _ => None,
      },
      || CronOp::PruneRuns(req),
    )
  }

  fn now_sec(&self) -> i64 {
    anydb_base::now_us() / 1_000_000
  }
}

/// Registers and preinstalls the built-in `pg_cron` extension in `reg`.
pub(crate) fn register_plugin<B: KvStore + Clone + 'static>(
  reg: &mut PluginRegistry,
  cron: &EngineCron<B>,
) -> Result<()> {
  reg.register_builtin(PgCronPlugin::from_backend(cron.clone()));
  reg
    .install_preinstalled("pg_cron")
    .map_err(|err| Error::Config(Box::new(err.to_string())))?;
  Ok(())
}

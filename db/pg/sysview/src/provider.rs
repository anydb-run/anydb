//! PostgreSQL implementation of the compile-time system-view provider.
//!
//! [`SysViewProviderSpi`] is a zero-sized metadata marker answering the
//! context-free questions the planner asks. Session-dependent work such as
//! builtin evaluation and relation materialization lives on [`PgSysViewProvider`]
//! through [`SysViewHostSpi`], so the executor never names a PostgreSQL type.

use anydb_base::OwnedDatum;
use anydb_exec::{DataRow, Error as ExecError, Result as ExecResult, SysViewHostSpi};
use anydb_sql_dialect::SysViewProviderSpi;

use crate::{
  Error, Lookup, SnapshotSource, SysContext, SysFuncEval, VirtualSysTableScan, is_billing_view,
  relation_by_oid, relation_in,
};

/// System-view provider carrying one session's catalog snapshot.
#[derive(Debug, Clone)]
pub struct PgSysViewProvider {
  /// Session identity, settings and metering snapshot.
  pub ctx: SysContext,
  /// Catalog snapshot of visible objects.
  pub source: SnapshotSource,
}

impl PgSysViewProvider {
  /// Builds a provider over one session and catalog snapshot.
  pub fn new(ctx: SysContext, source: SnapshotSource) -> Self {
    Self { ctx, source }
  }

  /// Commits transaction-local GUC overrides into the session overlay.
  pub fn commit_guc(&self) {
    self.ctx.guc.borrow_mut().commit_local();
  }

  /// Rolls back transaction-local GUC overrides.
  pub fn rollback_guc(&self) {
    self.ctx.guc.borrow_mut().rollback_local();
  }
}

impl SysViewProviderSpi for PgSysViewProvider {
  fn is_billing_view(oid: u32) -> bool {
    is_billing_view(oid)
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    relation_in(schema, name).is_some()
  }
}

impl SysViewHostSpi for PgSysViewProvider {
  fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    let mut eval = SysFuncEval::new(&self.ctx, &self.source);
    eval.eval(name, arg_li).map_err(to_exec_error)
  }

  fn regclass_oid(&self, text: &str) -> ExecResult<u32> {
    let eval = SysFuncEval::new(&self.ctx, &self.source);
    eval
      .regclass_oid(text)
      .ok_or_else(|| ExecError::UnknownRelation(text.to_owned()))
  }

  fn setting(&self, name: &str) -> Option<String> {
    let mut guc = self.ctx.guc.borrow_mut();
    guc.seed(&self.ctx.setting_li);
    guc.get(name).map(str::to_owned)
  }

  fn scan_row_li(&self, oid: u32, attrelid: Option<u32>) -> ExecResult<Vec<DataRow>> {
    let spec = relation_by_oid(oid).ok_or_else(|| ExecError::UnknownRelation(oid.to_string()))?;
    let lookup = attrelid.map_or_else(Lookup::none, Lookup::by_attrelid);
    let mut scan = VirtualSysTableScan::new(spec, &self.source, &self.ctx, lookup);
    Ok(scan.collect())
  }

  fn wait_advisory(&self) -> impl Future<Output = ExecResult<()>> {
    let notify = self.ctx.advisory_wait.borrow_mut().take();
    async move {
      if let Some(notify) = notify {
        notify.notified().await;
      }
      Ok(())
    }
  }

  fn refill_sequence(&self) -> impl Future<Output = ExecResult<()>> {
    let hook = self.ctx.sequence_refill.clone();
    async move {
      let Some(hook) = hook else {
        return Err(ExecError::SequenceRefill);
      };
      hook.call().await.map_err(to_exec_error)
    }
  }

  fn begin_eval(&self) {
    if let Some(state) = &self.ctx.sequence {
      state.borrow_mut().begin_eval();
    }
  }

  fn reset_eval_cursor(&self) {
    if let Some(state) = &self.ctx.sequence {
      state.borrow_mut().reset_eval_cursor();
    }
  }

  fn finish_eval(&self) {
    if let Some(state) = &self.ctx.sequence {
      state.borrow_mut().finish_eval();
    }
  }
}

/// Maps a system-view failure into the executor diagnostic carrier.
fn to_exec_error(err: Error) -> ExecError {
  match err {
    Error::LockNotAvailable(_) => ExecError::AdvisoryLockWait,
    Error::SequenceRefill => ExecError::SequenceRefill,
    _ => ExecError::SysView {
      sqlstate: err.sqlstate(),
      message: err.to_string(),
    },
  }
}

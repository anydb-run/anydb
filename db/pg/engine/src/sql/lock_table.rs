//! `LOCK TABLE` execution and transaction-scoped table lock bookkeeping.
//!
//! Table lock modes follow PostgreSQL's eight-mode compatibility matrix. The
//! durable lock rows live in KV storage beside advisory leases, so every worker core
//! observes the same holder set; each core only keeps the modes it currently
//! holds per session and its savepoint snapshots in single-core state. Locks
//! are released when the owning transaction commits or rolls back, when a
//! savepoint rollback drops them, or when the session disconnects.

use std::rc::Rc;

use anydb_base::TimeoutBudget;
use anydb_pg_proto::PgResult;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_store::SqlTxn;

use super::{EmbedSqlSession, EngineCtx};
use crate::pl_host::EmbedRoutineHost;

mod collect;
mod exec;
mod savepoint;
mod state;

pub(crate) use self::state::flush_engine_table_locks;
pub(in crate::sql) use self::{
  collect::lock_savepoint_name,
  exec::{CachedTableLockMeta, TableLockGuardFailure, select_has_into},
};

/// Borrow the same lock registry for SQL and nested PL transaction control.
pub(crate) struct TableLockSession<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  engine: &'a Rc<EngineCtx<B, P>>,
  session: u64,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedRoutineHost<B, P> {
  pub(crate) fn live_table_locks(&self) -> TableLockSession<'_, B, P> {
    TableLockSession {
      engine: &self.engine,
      session: u64::try_from(self.backend_pid).unwrap_or(0),
    }
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  fn table_locks(&self) -> TableLockSession<'_, B, P> {
    TableLockSession {
      engine: &self.engine,
      session: self.advisory_session(),
    }
  }

  pub(super) async fn release_table_locks_durable(&self, budget: TimeoutBudget) -> PgResult<()> {
    self.table_locks().release(budget).await
  }

  pub(super) async fn guard_commit_table_locks(
    &self,
    txn: &mut SqlTxn<B>,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    self.table_locks().guard_commit(txn, budget).await
  }

  pub(super) fn table_lock_savepoint(&self, name: &str) {
    self.table_locks().savepoint(name);
  }

  pub(super) fn table_lock_release_savepoint(&self, name: &str) {
    self.table_locks().release_savepoint(name);
  }

  pub(super) async fn table_lock_rollback_to(
    &self,
    name: &str,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    self.table_locks().rollback_to(name, budget).await
  }
}

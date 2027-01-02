//! Savepoint snapshots and rollbacks for transaction-scoped table locks.

use anydb_base::TimeoutBudget;
use anydb_pg_proto::PgResult;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::state::reconcile_session;

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> super::TableLockSession<'_, B, P> {
  /// Records the current table-lock set at a savepoint.
  pub(crate) fn savepoint(&self, name: &str) {
    let mut guard = self.engine.cluster.table_locks.borrow_mut();
    let state = guard.sessions.entry(self.session).or_default();
    let snapshot = state.held.clone();
    state.savepoints.push((name.to_owned(), snapshot));
  }

  /// Discards the target savepoint and every savepoint established after it.
  pub(crate) fn release_savepoint(&self, name: &str) {
    let mut guard = self.engine.cluster.table_locks.borrow_mut();
    if let Some(state) = guard.sessions.get_mut(&self.session)
      && let Some(pos) = state
        .savepoints
        .iter()
        .rposition(|(saved, _)| saved == name)
    {
      state.savepoints.truncate(pos);
    }
  }

  /// Restores the table-lock set of one savepoint, releasing and downgrading
  /// the durable rows acquired after it.
  pub(crate) async fn rollback_to(&self, name: &str, budget: TimeoutBudget) -> PgResult<()> {
    let session = self.session;
    let info = {
      let guard = self.engine.cluster.table_locks.borrow();
      let Some(state) = guard.sessions.get(&session) else {
        return Ok(());
      };
      let Some(pos) = state
        .savepoints
        .iter()
        .rposition(|(saved, _)| saved == name)
      else {
        return Ok(());
      };
      (pos, state.savepoints[pos].1.clone())
    };
    let (pos, snapshot) = info;
    {
      let mut guard = self.engine.cluster.table_locks.borrow_mut();
      if let Some(state) = guard.sessions.get_mut(&session) {
        state.held = snapshot;
        state.epoch.retain(|(key, mode), _| {
          state
            .held
            .get(key)
            .is_some_and(|mask| mask & (1_u8 << mode) != 0)
        });
        state.savepoints.truncate(pos + 1);
      }
    }
    let owner = self.engine.cluster.advisory.owner_id();
    let kv = self.engine.catalog.kv.as_ref();
    let (mut touched, first_err) =
      reconcile_session(kv, &self.engine.cluster.table_locks, session, owner, budget).await;
    match kv.flush_table_lock_pending(budget).await {
      Ok(true) => touched = true,
      Ok(false) => {}
      Err(err) => log::warn!("table lock pending cleanup failed: {err}"),
    }
    if touched {
      self.engine.cluster.lock_wake.signal();
    }
    first_err.map_or(Ok(()), Err)
  }
}

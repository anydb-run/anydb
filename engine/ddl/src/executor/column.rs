//! Online column lifecycle and its resumable phase transitions.
//!
//! `ADD COLUMN` and `DROP COLUMN` walk a small forward or reverse state chain.
//! Every phase commit is fenced by the table's durable scheduler lock and the
//! chain is restartable: a caller that retries after a crash resumes from the
//! persisted phase instead of failing on the intermediate descriptor or
//! leaving the column pinned in `WriteReorg`.

use anydb_autoid::AutoIdKey;
use anydb_base::{ColId, TimeoutBudget};
use anydb_catalog::{ColumnMeta, SchemaState, TableMeta};
use anydb_kv::KvClient;
use hio_sync::AbortToken;

use super::{
  AddColumnReport, BackfillJob, DdlCall, DdlExecutor, DropColumnReport, SchemaEpoch,
  index::cleanup_budget, validate_column_li, validate_same_identity, validate_table,
};
use crate::{
  error::{Error, Result},
  job::TableLease,
};

/// Inputs of one `ADD COLUMN` call.
struct AddColumnSpec {
  column: ColumnMeta,
  volatile: bool,
  handle_col: ColId,
}

/// Forward phases of one added column after its initial `DeleteOnly` slot.
const ADD_COLUMN_STAGE_LI: [SchemaState; 2] = [SchemaState::WriteOnly, SchemaState::WriteReorg];

impl<B: KvClient> DdlExecutor<B> {
  /// Adds a column through the five online states.
  ///
  /// A constant default needs no rewrite: the column reaches `Public` after
  /// the transition chain and existing rows read the default lazily. A volatile
  /// default stops at `WriteReorg` and returns the backfill job; the caller
  /// runs [`Self::run_backfill`] and then [`Self::finish_add_column`].
  pub async fn add_column(
    &self,
    meta: &TableMeta,
    column: ColumnMeta,
    volatile: bool,
    handle_col: ColId,
    call: DdlCall<'_>,
  ) -> Result<AddColumnReport> {
    let DdlCall { budget, abort } = call;
    validate_table(meta)?;
    if column.col_id.get() < 1 {
      return Err(Error::InvalidTable("column ids must be at least one"));
    }
    let lease = self
      .queue
      .try_table_lease(
        meta.tenant_id.get(),
        meta.db_id.get(),
        meta.table_id.get(),
        budget,
      )
      .await?
      .ok_or(Error::LeaseLost)?;
    let spec = AddColumnSpec {
      column,
      volatile,
      handle_col,
    };
    let outcome = self
      .add_column_leased(meta, spec, DdlCall { budget, abort }, &lease)
      .await;
    self.finish_column_call(outcome, &lease).await
  }

  /// Publishes an `ADD COLUMN` after its volatile-default backfill completed.
  pub async fn finish_add_column(
    &self,
    meta: &TableMeta,
    col_id: ColId,
    call: DdlCall<'_>,
  ) -> Result<TableMeta> {
    let DdlCall { budget, abort } = call;
    let lease = self
      .queue
      .try_table_lease(
        meta.tenant_id.get(),
        meta.db_id.get(),
        meta.table_id.get(),
        budget,
      )
      .await?
      .ok_or(Error::LeaseLost)?;
    let outcome = async {
      let mut next = meta.clone();
      set_column_state(&mut next, col_id, SchemaState::Public)?;
      self
        .write_table_cas_fenced(&mut next, &lease, budget, abort)
        .await?;
      Ok(next)
    }
    .await;
    self.finish_column_call(outcome, &lease).await
  }

  /// Drops a column through the reverse online states.
  pub async fn drop_column(
    &self,
    meta: &TableMeta,
    col_id: ColId,
    call: DdlCall<'_>,
  ) -> Result<DropColumnReport> {
    let DdlCall { budget, abort } = call;
    let lease = self
      .queue
      .try_table_lease(
        meta.tenant_id.get(),
        meta.db_id.get(),
        meta.table_id.get(),
        budget,
      )
      .await?
      .ok_or(Error::LeaseLost)?;
    let outcome = self
      .drop_column_leased(meta, col_id, budget, abort, &lease)
      .await;
    self.finish_column_call(outcome, &lease).await
  }

  /// Runs the add-column chain while the table lock is held.
  async fn add_column_leased(
    &self,
    meta: &TableMeta,
    spec: AddColumnSpec,
    call: DdlCall<'_>,
    lease: &TableLease<'_, B>,
  ) -> Result<AddColumnReport> {
    let DdlCall { budget, abort } = call;
    let AddColumnSpec {
      column,
      volatile,
      handle_col,
    } = spec;
    let start_ts = self.backend.tso().await?;
    let (current, _ext_li) = self.read_current(meta, start_ts, budget).await?;
    validate_same_identity(&current, meta)?;
    let existing = current.column(column.col_id).cloned();
    // A crash between two phases leaves the column in a non-public state; the
    // retry must resume from there instead of rejecting the descriptor version
    // it already advanced.
    let resuming = existing
      .as_ref()
      .is_some_and(|found| found.state != SchemaState::Public);
    if !resuming && current.table_version != meta.table_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    let mut column = column;
    if volatile {
      column.default_val = None;
    }
    let mut next = current.clone();
    let mut state_li = Vec::new();
    let mut commit_ts = start_ts;
    let mut fence: Option<SchemaEpoch> = None;
    let mut state = match existing {
      Some(found) => {
        if found.dropped || found.state == SchemaState::Absent {
          return Err(Error::InvalidTable("column slot was dropped"));
        }
        if found.name != column.name {
          return Err(Error::InvalidTable("column already exists"));
        }
        // Keep the persisted type and default; only the caller supplied name
        // and id are checked against the descriptor.
        let state = found.state;
        column = found;
        state
      }
      None => {
        if current
          .column_li
          .iter()
          .any(|item| !item.dropped && item.name == column.name)
        {
          return Err(Error::InvalidTable("column name already exists"));
        }
        column.state = SchemaState::DeleteOnly;
        next.column_li.push(column.clone());
        next.column_li.sort_by_key(|item| item.col_id.get());
        validate_column_li(&next)?;
        let (phase_ts, phase_fence) = self
          .write_table_cas_fenced_phase(&mut next, lease, budget)
          .await?;
        commit_ts = phase_ts;
        fence = Some(phase_fence);
        state_li.push(SchemaState::DeleteOnly);
        SchemaState::DeleteOnly
      }
    };
    if state == SchemaState::Public {
      // A retry after the whole chain committed is a no-op report.
      return Ok(AddColumnReport {
        meta: next,
        commit_ts,
        backfill: None,
        state_li,
      });
    }
    for stage in ADD_COLUMN_STAGE_LI {
      if column_state_rank(stage) <= column_state_rank(state) {
        continue;
      }
      set_column_state(&mut next, column.col_id, stage)?;
      let (phase_ts, phase_fence) = self
        .write_table_cas_fenced_phase(&mut next, lease, budget)
        .await?;
      commit_ts = phase_ts;
      fence = Some(phase_fence);
      state_li.push(stage);
      state = stage;
    }
    if !volatile && state != SchemaState::Public {
      set_column_state(&mut next, column.col_id, SchemaState::Public)?;
      let (phase_ts, phase_fence) = self
        .write_table_cas_fenced_phase(&mut next, lease, budget)
        .await?;
      commit_ts = phase_ts;
      fence = Some(phase_fence);
      state_li.push(SchemaState::Public);
      state = SchemaState::Public;
    }
    // Intermediate phases are invisible to the planner; only publication of the
    // final visible state needs the F1 convergence barrier.
    if state == SchemaState::Public
      && let Some(fence) = fence
    {
      self.wait_schema_convergence(fence, budget, abort).await?;
    }
    let backfill = (volatile && state == SchemaState::WriteReorg).then(|| BackfillJob {
      table: next.clone(),
      column,
      handle_col,
    });
    Ok(AddColumnReport {
      meta: next,
      commit_ts,
      backfill,
      state_li,
    })
  }

  /// Runs the drop-column chain while the table lock is held.
  async fn drop_column_leased(
    &self,
    meta: &TableMeta,
    col_id: ColId,
    budget: TimeoutBudget,
    abort: &AbortToken,
    lease: &TableLease<'_, B>,
  ) -> Result<DropColumnReport> {
    let start_ts = self.backend.tso().await?;
    let (current, _ext_li) = self.read_current(meta, start_ts, budget).await?;
    validate_same_identity(&current, meta)?;
    let Some(column) = current.column(col_id).cloned() else {
      return Err(Error::InvalidTable("column is not part of the descriptor"));
    };
    if column.dropped {
      return Ok(DropColumnReport {
        meta: current,
        commit_ts: 0,
        state_li: Vec::new(),
      });
    }
    // A resumed drop already advanced the descriptor; only a fresh drop must
    // match the version the caller planned against.
    if column.state == SchemaState::Public && current.table_version != meta.table_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    if current
      .index_li
      .iter()
      .any(|index| index.key_col_li.contains(&col_id) || index.include_col_li.contains(&col_id))
    {
      return Err(Error::InvalidTable(
        "column is still referenced by a secondary index",
      ));
    }
    for index in &current.index_li {
      for raw in [index.expr_raw.as_deref(), index.pred_raw.as_deref()]
        .into_iter()
        .flatten()
      {
        if expr_references_column(&current, raw, col_id)? {
          return Err(Error::InvalidTable(
            "column is still referenced by a secondary index",
          ));
        }
      }
    }
    let mut next = current;
    let mut state_li = Vec::new();
    let mut state = column.state;
    let mut commit_ts = start_ts;
    let mut fence: Option<SchemaEpoch> = None;
    if state == SchemaState::Absent {
      set_column_state(&mut next, col_id, SchemaState::DeleteOnly)?;
      let (phase_ts, phase_fence) = self
        .write_table_cas_fenced_phase(&mut next, lease, budget)
        .await?;
      commit_ts = phase_ts;
      fence = Some(phase_fence);
      state_li.push(SchemaState::DeleteOnly);
      state = SchemaState::DeleteOnly;
    }
    while state != SchemaState::Absent {
      let stage = match state {
        SchemaState::Public => SchemaState::WriteOnly,
        SchemaState::WriteReorg => SchemaState::WriteOnly,
        SchemaState::WriteOnly => SchemaState::DeleteOnly,
        SchemaState::DeleteOnly | SchemaState::Absent => SchemaState::Absent,
      };
      if let Some(found) = next.column_li.iter_mut().find(|item| item.col_id == col_id) {
        found.state = stage;
        if stage == SchemaState::Absent {
          found.dropped = true;
        }
      }
      if stage == SchemaState::Absent && next.identity_col == Some(col_id) {
        next.identity_col = None;
      }
      let (phase_ts, phase_fence) = self
        .write_table_cas_fenced_phase(&mut next, lease, budget)
        .await?;
      commit_ts = phase_ts;
      fence = Some(phase_fence);
      state_li.push(stage);
      state = stage;
    }
    // Only the terminal absent descriptor is planner-visible, so the reverse
    // chain waits for convergence exactly once.
    if let Some(fence) = fence {
      self.wait_schema_convergence(fence, budget, abort).await?;
    }
    if let Ok(key) = AutoIdKey::column(
      next.tenant_id.get(),
      next.db_id.get(),
      next.table_id.get(),
      col_id.get(),
    ) {
      self.alloc.invalidate(key);
      if let Err(err) = self.alloc.remove(key, budget).await {
        log::warn!(
          "auto-id watermark of dropped column {} stayed: {err}",
          col_id.get()
        );
      }
    }
    Ok(DropColumnReport {
      meta: next,
      commit_ts,
      state_li,
    })
  }

  /// Releases the table lock and keeps the operation's own failure first.
  ///
  /// The statement budget that failed the column change is usually expired by
  /// the time the release runs, so the release always gets a fresh budget.
  async fn finish_column_call<T>(
    &self,
    outcome: Result<T>,
    lease: &TableLease<'_, B>,
  ) -> Result<T> {
    match self.queue.release_table(lease, cleanup_budget()).await {
      Ok(()) => outcome,
      Err(release) => match outcome {
        Ok(_) => Err(release),
        Err(err) => {
          log::warn!("DDL table lease release failed after a column change: {release}");
          Err(err)
        }
      },
    }
  }
}

/// Numeric order of one forward column phase.
fn column_state_rank(state: SchemaState) -> u8 {
  match state {
    SchemaState::Absent => 0,
    SchemaState::DeleteOnly => 1,
    SchemaState::WriteOnly => 2,
    SchemaState::WriteReorg => 3,
    SchemaState::Public => 4,
  }
}

/// Moves one column to the next online phase.
fn set_column_state(meta: &mut TableMeta, col_id: ColId, state: SchemaState) -> Result<()> {
  let column = meta
    .column_li
    .iter_mut()
    .find(|column| column.col_id == col_id)
    .ok_or(Error::InvalidTable("column is not part of the descriptor"))?;
  column.state = state;
  Ok(())
}

/// Whether a compiled index expression or predicate references one column.
///
/// A payload that cannot be compiled is rejected rather than assumed safe:
/// dropping a column under an unverifiable expression would corrupt the index.
fn expr_references_column(meta: &TableMeta, raw: &[u8], col_id: ColId) -> Result<bool> {
  let slot_col_li: Vec<ColId> = meta
    .column_li
    .iter()
    .filter(|column| !column.dropped)
    .map(|column| column.col_id)
    .collect();
  let plan = anydb_index::compile_expr(raw, slot_col_li)
    .map_err(|_| Error::InvalidTable("cannot verify a column reference in an index expression"))?;
  Ok(plan.referenced_col_li().contains(&col_id))
}

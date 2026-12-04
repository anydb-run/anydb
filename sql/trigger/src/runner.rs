//! Firing order, `BEFORE` row revalidation and role filtering.
//!
//! One runner instance drives one DML statement. The executor calls
//! [`TriggerRunner::fire_statement`] before and after the scan, and
//! [`TriggerRunner::before_row`] / [`TriggerRunner::after_row`] around every
//! affected tuple. `BEFORE` row triggers run in `tgname` order; a row rewrite
//! then passes the generated-column, constraint, index and routing checks
//! before the statement is allowed to write it.

use core::marker::PhantomData;

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::{ConstraintKind, IndexMeta, IndexState, TableMeta};
use anydb_sql_dialect::{PgDialect, SqlDialect};
use log::debug;

use crate::{
  error::{EngineError, Error},
  host::TriggerHost,
  meta::{Event, Level, ReplRole, Timing, TriggerMeta, TriggerSet},
  row::{Action, IndexMutation, RowAction, RowImage, changed_col_li, needs_generated},
  spill::{TransitionCapture, TransitionSpill},
  stack::StackGuard,
};

/// Trigger dispatcher bound to one statement, one relation and one host.
pub struct TriggerRunner<
  'a,
  H: TriggerHost,
  S: TransitionSpill<Error = H::Error>,
  D: SqlDialect = PgDialect,
> {
  meta: &'a TableMeta,
  set: &'a TriggerSet,
  host: &'a mut H,
  spill: &'a mut S,
  stack: &'a StackGuard,
  role: ReplRole,
  _dialect: PhantomData<D>,
}

impl<'a, H: TriggerHost, S: TransitionSpill<Error = H::Error>, D: SqlDialect>
  TriggerRunner<'a, H, S, D>
{
  /// Binds a runner to a statement.
  pub fn new(
    meta: &'a TableMeta,
    set: &'a TriggerSet,
    host: &'a mut H,
    spill: &'a mut S,
    stack: &'a StackGuard,
    role: ReplRole,
  ) -> Self {
    Self {
      meta,
      set,
      host,
      spill,
      stack,
      role,
      _dialect: PhantomData,
    }
  }

  /// `session_replication_role` of this statement.
  pub const fn role(&self) -> ReplRole {
    self.role
  }

  /// Fires `BEFORE` or `AFTER` statement triggers in `tgname` order.
  ///
  /// `capture` must be present when any firing trigger declares
  /// `REFERENCING`; otherwise the engine reports a missing capture.
  pub fn fire_statement(
    &mut self,
    timing: Timing,
    event: Event,
    target_col_li: &[ColId],
    capture: Option<&mut TransitionCapture>,
  ) -> Result<(), Error<H::Error>> {
    if !self.set.mask().has(timing, Level::Statement, event) {
      return Ok(());
    }
    let mut capture = capture;
    for &idx in self.set.phase(timing, Level::Statement, event) {
      let Some(trigger) = self.set.trigger(idx) else {
        continue;
      };
      if !self.enabled(trigger, event, target_col_li) {
        continue;
      }
      if let Some(expr) = &trigger.when_expr
        && !self.host.eval_when(expr, None, None)?
      {
        continue;
      }
      if trigger.transition.has_any() {
        let registered = capture.as_deref().is_some_and(|capture| {
          trigger
            .transition
            .old
            .as_ref()
            .is_none_or(|_| capture.old.is_some())
            && trigger
              .transition
              .new
              .as_ref()
              .is_none_or(|_| capture.new.is_some())
        });
        if !registered {
          return Err(EngineError::TransitionMissing.into());
        }
      }
      let mut transition = match capture.as_deref_mut() {
        Some(capture) if trigger.transition.has_any() => {
          Some(capture.view(&mut *self.spill, &trigger.transition))
        }
        _ => None,
      };
      let _token = self.stack.enter()?;
      self
        .host
        .invoke_statement(trigger, event, transition.as_mut())?;
    }
    Ok(())
  }

  /// Fires `BEFORE INSERT` / `BEFORE UPDATE` row triggers and revalidates the
  /// possibly rewritten `NEW` row.
  ///
  /// `target_col_li` is the `SET` target list of an `UPDATE`, the only input
  /// `UPDATE OF` triggers match against; a `BEFORE` rewrite never adds columns
  /// to it. The executor calls this only when [`crate::TriggerMask::has`]
  /// reports a `BEFORE ROW` trigger for the event. Once called, the returned
  /// [`RowAction`] is authoritative: `index_li` and `route` already include
  /// the work the trigger chain implied, even when role filtering skipped
  /// every trigger. `RowAction::changed_col_li` is the maintenance set (target
  /// plus actual rewrites), not the `UPDATE OF` input.
  pub fn before_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: RowImage,
    target_col_li: &[ColId],
  ) -> Result<RowAction, Error<H::Error>> {
    check_row_presence(event, old, Some(&new))?;
    new.check_shape(self.meta)?;
    if let Some(old) = old {
      old.check_shape(self.meta)?;
    }
    let Some(mut row) = self.fire_before_row(event, old, new, target_col_li)? else {
      debug!(
        target: "anydb_trigger",
        "BEFORE {event} row trigger suppressed the row"
      );
      return Ok(RowAction::skip());
    };
    let mut changed = target_col_li.to_vec();
    let index_li = self.revalidate(old, &mut row, &mut changed)?;
    let route = self.host.route_partition(self.meta, &row)?;
    Ok(RowAction::proceed(row, changed, index_li, route))
  }

  /// Fires `BEFORE DELETE` row triggers; `Action::Skip` drops the tuple.
  pub fn before_delete(&mut self, old: &RowImage) -> Result<Action, Error<H::Error>> {
    old.check_shape(self.meta)?;
    if !self
      .set
      .mask()
      .has(Timing::Before, Level::Row, Event::Delete)
    {
      return Ok(Action::Continue);
    }
    for &idx in self.set.phase(Timing::Before, Level::Row, Event::Delete) {
      let Some(trigger) = self.set.trigger(idx) else {
        continue;
      };
      if !self.enabled(trigger, Event::Delete, &[]) {
        continue;
      }
      if let Some(expr) = &trigger.when_expr
        && !self.host.eval_when(expr, Some(old), None)?
      {
        continue;
      }
      let _token = self.stack.enter()?;
      if self
        .host
        .invoke_row(trigger, Event::Delete, Some(old), None)?
        .is_none()
      {
        debug!(
          target: "anydb_trigger",
          "BEFORE DELETE trigger {} suppressed the tuple",
          trigger.name
        );
        return Ok(Action::Skip);
      }
    }
    Ok(Action::Continue)
  }

  /// Fires `AFTER` row triggers. Return values are ignored, as in PostgreSQL.
  ///
  /// The executor queues row events and calls this at statement end, in row
  /// order, after all tuples changed and before `AFTER STATEMENT` triggers.
  /// `target_col_li` must be the `SET` target list, never the maintenance list
  /// returned in [`RowAction::changed_col_li`]; PostgreSQL's `UPDATE OF`
  /// matches only columns named by the statement.
  pub fn after_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    target_col_li: &[ColId],
    capture: Option<&mut TransitionCapture>,
  ) -> Result<(), Error<H::Error>> {
    check_row_presence(event, old, new)?;
    if let Some(old) = old {
      old.check_shape(self.meta)?;
    }
    if let Some(new) = new {
      new.check_shape(self.meta)?;
    }
    if !self.set.mask().has(Timing::After, Level::Row, event) {
      return Ok(());
    }
    let mut capture = capture;
    for &idx in self.set.phase(Timing::After, Level::Row, event) {
      let Some(trigger) = self.set.trigger(idx) else {
        continue;
      };
      if !self.enabled(trigger, event, target_col_li) {
        continue;
      }
      if let Some(expr) = &trigger.when_expr
        && !self.host.eval_when(expr, old, new)?
      {
        continue;
      }
      if trigger.transition.has_any() {
        let registered = capture.as_deref().is_some_and(|capture| {
          trigger
            .transition
            .old
            .as_ref()
            .is_none_or(|_| capture.old.is_some())
            && trigger
              .transition
              .new
              .as_ref()
              .is_none_or(|_| capture.new.is_some())
        });
        let Some(mut table) = capture
          .as_deref_mut()
          .filter(|_| registered)
          .map(|capture| capture.view(&mut *self.spill, &trigger.transition))
        else {
          return Err(EngineError::TransitionMissing.into());
        };
        let _token = self.stack.enter()?;
        let _ = self
          .host
          .invoke_row_with_transition(trigger, event, old, new, &mut table)?;
        continue;
      }
      let _token = self.stack.enter()?;
      let _ = self.host.invoke_row(trigger, event, old, new)?;
    }
    Ok(())
  }

  /// Fires `INSTEAD OF` row triggers on a view.
  ///
  /// The chain behaves like a `BEFORE` row chain: a `NULL` result suppresses
  /// the row and stops dispatch, while a rewritten `INSERT` or `UPDATE` row is
  /// handed to the next trigger and returned to the caller so `RETURNING`
  /// observes it. `DELETE` has no row to rewrite and reports
  /// [`Action::Continue`].
  pub fn instead_of_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: Option<RowImage>,
  ) -> Result<Action, Error<H::Error>> {
    check_row_presence(event, old, new.as_ref())?;
    if let Some(old) = old {
      old.check_shape(self.meta)?;
    }
    if let Some(new) = &new {
      new.check_shape(self.meta)?;
    }
    let mut new_row = new;
    if self.set.mask().has(Timing::InsteadOf, Level::Row, event) {
      for &idx in self.set.phase(Timing::InsteadOf, Level::Row, event) {
        let Some(trigger) = self.set.trigger(idx) else {
          continue;
        };
        if !self.enabled(trigger, event, &[]) {
          continue;
        }
        let depth = self.stack.depth();
        let _token = self.stack.enter()?;
        debug!(
          target: "anydb_trigger",
          "firing INSTEAD OF {event} row trigger {} at depth {depth}",
          trigger.name
        );
        match self
          .host
          .invoke_row(trigger, event, old, new_row.as_ref())?
        {
          Some(rewritten) if matches!(event, Event::Insert | Event::Update) => {
            rewritten.check_shape(self.meta)?;
            new_row = Some(rewritten);
          }
          Some(_) => {}
          None => {
            debug!(
              target: "anydb_trigger",
              "INSTEAD OF {event} trigger {} suppressed the row",
              trigger.name
            );
            return Ok(Action::Skip);
          }
        }
      }
    }
    match new_row {
      Some(row) => Ok(Action::Proceed(row)),
      None => Ok(Action::Continue),
    }
  }

  /// Adds the old/new images of one processed row to the transition capture.
  ///
  /// Takes ownership so the batch path does not clone every tuple.
  pub fn capture_row(
    &mut self,
    capture: &mut TransitionCapture,
    old: Option<RowImage>,
    new: Option<RowImage>,
  ) -> Result<(), Error<H::Error>> {
    if let Some(row) = old {
      capture.push_old(&mut *self.spill, row)?;
    }
    if let Some(row) = new {
      capture.push_new(&mut *self.spill, row)?;
    }
    Ok(())
  }

  /// Whether a trigger fires for this event, column set and replication role.
  fn enabled(&self, trigger: &TriggerMeta, event: Event, target_col_li: &[ColId]) -> bool {
    trigger.enable.fires(self.role)
      && (event != Event::Update || trigger.watches_col(target_col_li))
  }

  /// Runs the `BEFORE` row chain; `None` means a trigger returned `NULL`.
  fn fire_before_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    mut new: RowImage,
    target_col_li: &[ColId],
  ) -> Result<Option<RowImage>, Error<H::Error>> {
    if !self.set.mask().has(Timing::Before, Level::Row, event) {
      return Ok(Some(new));
    }
    for &idx in self.set.phase(Timing::Before, Level::Row, event) {
      let Some(trigger) = self.set.trigger(idx) else {
        continue;
      };
      if !self.enabled(trigger, event, target_col_li) {
        continue;
      }
      if let Some(expr) = &trigger.when_expr
        && !self.host.eval_when(expr, old, Some(&new))?
      {
        continue;
      }
      let _token = self.stack.enter()?;
      match self.host.invoke_row(trigger, event, old, Some(&new))? {
        Some(rewritten) => {
          rewritten.check_shape(self.meta)?;
          new = rewritten;
        }
        None => return Ok(None),
      }
    }
    Ok(Some(new))
  }

  /// Recomputes generated columns, checks constraints, rebuilds index keys and
  /// reports a partition move for a rewritten row.
  fn revalidate(
    &mut self,
    old: Option<&RowImage>,
    new: &mut RowImage,
    changed: &mut Vec<ColId>,
  ) -> Result<Vec<IndexMutation>, Error<H::Error>> {
    let meta = self.meta;
    if needs_generated(meta) {
      self.host.recompute_generated(meta, new)?;
    }
    if let Some(old) = old {
      for col_id in changed_col_li(meta, old, new) {
        if !changed.contains(&col_id) {
          changed.push(col_id);
        }
      }
    }
    check_not_null(meta, new)?;
    for constraint in &meta.constraint_li {
      if !constraint.conenforced {
        continue;
      }
      match constraint.kind {
        ConstraintKind::Check => {
          if let Some(expr_raw) = &constraint.expr_raw
            && !self.host.check_expr(expr_raw, new)?
          {
            return Err(EngineError::CheckViolation(constraint.name.clone()).into());
          }
        }
        ConstraintKind::NotNull => {
          for &col_id in &constraint.col_li {
            if new.get(meta, col_id).is_some_and(OwnedDatum::is_null) {
              let name = column_name(meta, col_id).unwrap_or(constraint.name.as_str());
              return Err(EngineError::NotNullViolation(name.into()).into());
            }
          }
        }
        ConstraintKind::ForeignKey
        | ConstraintKind::PrimaryKey
        | ConstraintKind::Unique
        | ConstraintKind::Trigger
        | ConstraintKind::Exclusion => {}
      }
    }
    let mut index_li = Vec::new();
    for index in &meta.index_li {
      match index.state {
        IndexState::Absent => continue,
        IndexState::DeleteOnly => {
          let Some(old_row) = old else {
            continue;
          };
          if !index_depends(index, changed) {
            continue;
          }
          let old_key = self.host.index_key(index, old_row)?;
          if old_key.is_some() {
            index_li.push(IndexMutation {
              index_id: index.index_id,
              old_key,
              new_key: None,
            });
          }
          continue;
        }
        IndexState::Public | IndexState::WriteOnly | IndexState::WriteReorg => {}
      }
      match old {
        None => {
          let new_key = self.host.index_key(index, new)?;
          if new_key.is_some() {
            index_li.push(IndexMutation {
              index_id: index.index_id,
              old_key: None,
              new_key,
            });
          }
        }
        Some(old_row) => {
          if !index_depends(index, changed) {
            continue;
          }
          let old_key = self.host.index_key(index, old_row)?;
          let new_key = self.host.index_key(index, new)?;
          if old_key != new_key {
            index_li.push(IndexMutation {
              index_id: index.index_id,
              old_key,
              new_key,
            });
          }
        }
      }
    }
    Ok(index_li)
  }
}

/// Validates that the row images match the shape implied by `event`.
///
/// `INSERT` carries only `NEW`, `UPDATE` carries both images, and `DELETE`
/// carries only `OLD`. Any other event has no row-level firing at all.
fn check_row_presence(
  event: Event,
  old: Option<&RowImage>,
  new: Option<&RowImage>,
) -> Result<(), EngineError> {
  match event {
    Event::Insert if old.is_none() && new.is_some() => Ok(()),
    Event::Update if old.is_some() && new.is_some() => Ok(()),
    Event::Delete if old.is_some() && new.is_none() => Ok(()),
    Event::Insert => Err(EngineError::RowShape(
      "INSERT requires a NEW row and no OLD row",
    )),
    Event::Update => Err(EngineError::RowShape("UPDATE requires OLD and NEW rows")),
    Event::Delete => Err(EngineError::RowShape(
      "DELETE requires an OLD row and no NEW row",
    )),
    Event::Truncate => Err(EngineError::RowEvent(event)),
  }
}

/// Checks first-class column `NOT NULL` flags.
fn check_not_null(meta: &TableMeta, new: &RowImage) -> Result<(), EngineError> {
  for (ordinal, column) in meta.column_li.iter().enumerate() {
    if column.dropped || !column.not_null {
      continue;
    }
    if new.val_li.get(ordinal).is_none_or(|value| value.is_null()) {
      return Err(EngineError::NotNullViolation(column.name.clone()));
    }
  }
  Ok(())
}

/// Name of a column in the table shape.
fn column_name(meta: &TableMeta, col_id: ColId) -> Option<&str> {
  let ordinal = RowImage::ordinal(meta, col_id)?;
  meta
    .column_li
    .get(ordinal)
    .map(|column| column.name.as_str())
}

/// Whether an index key can change when `changed_col_li` changes.
///
/// Expression and partial indexes are treated as depending on every column,
/// because their serialized expressions are opaque here.
fn index_depends(index: &IndexMeta, changed_col_li: &[ColId]) -> bool {
  if index.expr_raw.is_some() || index.pred_raw.is_some() {
    return !changed_col_li.is_empty();
  }
  changed_col_li
    .iter()
    .any(|col_id| index.key_col_li.contains(col_id) || index.include_col_li.contains(col_id))
}

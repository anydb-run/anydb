//! Firing order, `BEFORE` row revalidation and role filtering.
//!
//! One runner instance drives one DML statement. The executor calls
//! [`TriggerRunner::fire_statement`] before and after the scan, and
//! [`TriggerRunner::before_row`] / [`TriggerRunner::after_row`] around every
//! affected tuple. `BEFORE` row triggers run in firing order; a row rewrite
//! then recomputes generated columns, routes the new image, and finally passes
//! constraint and index checks before the statement is allowed to write it.
//! Every host call is `!Send` RPITIT, so storage I/O stays on the owning
//! reactor, and every loop enters through a cooperative cancellation
//! checkpoint.

use core::marker::PhantomData;

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::{ConstraintKind, IndexMeta, IndexState, TableMeta};
use anydb_sql_dialect::SqlDialect;
use hio::sync::AbortToken;
use log::debug;

use crate::{
  error::{EngineError, Error},
  host::TriggerHost,
  meta::{Event, Level, ReplRole, Timing, TriggerMeta, TriggerSet},
  row::{
    Action, IndexMutation, RowAction, RowImage, RowView, changed_col_li, merge_col_li,
    needs_generated,
  },
  spill::{TransitionCapture, TransitionSpill},
  stack::StackGuard,
};

/// Trigger dispatcher bound to one statement, one relation and one host.
pub struct TriggerRunner<'a, H: TriggerHost, S: TransitionSpill<Error = H::Error>, D: SqlDialect> {
  meta: &'a TableMeta,
  set: &'a TriggerSet,
  host: &'a mut H,
  spill: &'a mut S,
  stack: &'a StackGuard,
  role: ReplRole,
  abort: Option<AbortToken>,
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
      abort: None,
      _dialect: PhantomData,
    }
  }

  /// Attaches a cooperative cancellation token.
  #[must_use]
  pub fn with_abort(mut self, abort: AbortToken) -> Self {
    self.abort = Some(abort);
    self
  }

  /// Cancellation and deadline checkpoint run before every trigger call.
  async fn checkpoint(&mut self) -> Result<(), Error<H::Error>> {
    if self.abort.as_ref().is_some_and(AbortToken::is_aborted) {
      return Err(EngineError::Canceled.into());
    }
    self.host.checkpoint().await.map_err(Error::Host)
  }

  /// `session_replication_role` of this statement.
  pub const fn role(&self) -> ReplRole {
    self.role
  }

  /// Fires `BEFORE` or `AFTER` statement triggers in firing order.
  pub async fn fire_statement(
    &mut self,
    timing: Timing,
    event: Event,
    target_col_li: &[ColId],
    capture: Option<&TransitionCapture>,
  ) -> Result<(), Error<H::Error>> {
    self.checkpoint().await?;
    if !self.set.mask().has(timing, Level::Statement, event) {
      return Ok(());
    }
    for &idx in self.set.phase(timing, Level::Statement, event) {
      self.checkpoint().await?;
      let Some(trigger) = self.set.trigger(idx) else {
        continue;
      };
      if !self.enabled(trigger, event, target_col_li) {
        continue;
      }
      if let Some(expr) = &trigger.when_expr
        && !self.host.eval_when(expr, None, None).await?
      {
        continue;
      }
      if trigger.transition.has_any() {
        let registered = capture.is_some_and(|capture| {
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
      let transition = match capture {
        Some(capture) if trigger.transition.has_any() => {
          Some(capture.view(&*self.spill, &trigger.transition))
        }
        _ => None,
      };
      let _token = self.stack.enter()?;
      self
        .host
        .invoke_statement(self.meta, trigger, event, transition.as_ref())
        .await?;
    }
    Ok(())
  }

  /// Fires `BEFORE INSERT` / `BEFORE UPDATE` row triggers and revalidates the
  /// possibly rewritten `NEW` row.
  pub async fn before_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: RowImage,
    target_col_li: &[ColId],
  ) -> Result<RowAction, Error<H::Error>> {
    self.checkpoint().await?;
    check_row_presence(event, old, Some(&new))?;
    new.check_shape(self.meta)?;
    if let Some(old) = old {
      old.check_shape(self.meta)?;
    }
    let Some(mut row) = self.fire_before_row(event, old, new, target_col_li).await? else {
      debug!(
        target: "anydb_trigger",
        "BEFORE {event} row trigger suppressed the row"
      );
      return Ok(RowAction::skip());
    };
    // Generated columns may feed the partition key, so recompute them before
    // asking the host where the rewritten row belongs.
    if needs_generated(self.meta) {
      self.checkpoint().await?;
      self.host.recompute_generated(self.meta, &mut row).await?;
    }
    self.checkpoint().await?;
    let route = self.host.route_partition(self.meta, &row).await?;
    let cross_partition = match (old, route) {
      (Some(old), Some(route)) => {
        self.checkpoint().await?;
        self.host.route_partition(self.meta, old).await? != Some(route)
      }
      _ => false,
    };
    let mut changed = target_col_li.to_vec();
    changed.sort_unstable();
    changed.dedup();
    let index_li = self
      .revalidate(old, &row, &mut changed, cross_partition)
      .await?;
    Ok(RowAction::proceed(row, changed, index_li, route))
  }

  /// Fires `BEFORE DELETE` row triggers; `Action::Skip` drops the tuple.
  pub async fn before_delete(&mut self, old: &RowImage) -> Result<Action, Error<H::Error>> {
    self.checkpoint().await?;
    old.check_shape(self.meta)?;
    if !self
      .set
      .mask()
      .has(Timing::Before, Level::Row, Event::Delete)
    {
      return Ok(Action::Continue);
    }
    for &idx in self.set.phase(Timing::Before, Level::Row, Event::Delete) {
      self.checkpoint().await?;
      let Some(trigger) = self.set.trigger(idx) else {
        continue;
      };
      if !self.enabled(trigger, Event::Delete, &[]) {
        continue;
      }
      if let Some(expr) = &trigger.when_expr
        && !self.host.eval_when(expr, Some(old), None).await?
      {
        continue;
      }
      let _token = self.stack.enter()?;
      if self
        .host
        .invoke_row::<S>(
          self.meta,
          trigger,
          Event::Delete,
          RowView::new(Some(old), None),
          None,
        )
        .await?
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

  /// Fires `AFTER` row triggers. Return values are ignored.
  pub async fn after_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    target_col_li: &[ColId],
    capture: Option<&TransitionCapture>,
  ) -> Result<(), Error<H::Error>> {
    self.checkpoint().await?;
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
    for &idx in self.set.phase(Timing::After, Level::Row, event) {
      self.checkpoint().await?;
      let Some(trigger) = self.set.trigger(idx) else {
        continue;
      };
      if !self.enabled(trigger, event, target_col_li) {
        continue;
      }
      if let Some(expr) = &trigger.when_expr
        && !self.host.eval_when(expr, old, new).await?
      {
        continue;
      }
      if trigger.transition.has_any() {
        let registered = capture.is_some_and(|capture| {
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
        let Some(table) = capture
          .filter(|_| registered)
          .map(|capture| capture.view(&*self.spill, &trigger.transition))
        else {
          return Err(EngineError::TransitionMissing.into());
        };
        let _token = self.stack.enter()?;
        let _ = self
          .host
          .invoke_row(
            self.meta,
            trigger,
            event,
            RowView::new(old, new),
            Some(&table),
          )
          .await?;
        continue;
      }
      let _token = self.stack.enter()?;
      let _ = self
        .host
        .invoke_row::<S>(self.meta, trigger, event, RowView::new(old, new), None)
        .await?;
    }
    Ok(())
  }

  /// Fires `INSTEAD OF` row triggers on a view.
  pub async fn instead_of_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: Option<RowImage>,
  ) -> Result<Action, Error<H::Error>> {
    self.checkpoint().await?;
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
        self.checkpoint().await?;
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
          .invoke_row::<S>(
            self.meta,
            trigger,
            event,
            RowView::new(old, new_row.as_ref()),
            None,
          )
          .await?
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
  pub async fn capture_row(
    &mut self,
    capture: &mut TransitionCapture,
    old: Option<RowImage>,
    new: Option<RowImage>,
  ) -> Result<(), Error<H::Error>> {
    let captured = async {
      self.checkpoint().await?;
      if let Some(row) = old {
        capture.push_old(&mut *self.spill, row).await?;
      }
      if let Some(row) = new {
        capture.push_new(&mut *self.spill, row).await?;
      }
      Ok(())
    }
    .await;
    if let Err(err) = captured {
      // A cancelled or failed capture must not leave sealed segments behind.
      if let Err(discard) = capture.clear(&mut *self.spill).await {
        debug!(
          target: "anydb_trigger",
          "transition discard failed during capture rollback: {discard}"
        );
      }
      return Err(err);
    }
    Ok(())
  }

  /// Whether a trigger fires for this event, column set and replication role.
  fn enabled(&self, trigger: &TriggerMeta, event: Event, target_col_li: &[ColId]) -> bool {
    trigger.enable.fires(self.role)
      && (event != Event::Update || trigger.watches_col(target_col_li))
  }

  /// Runs the `BEFORE` row chain; `None` means a trigger returned `NULL`.
  async fn fire_before_row(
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
      self.checkpoint().await?;
      let Some(trigger) = self.set.trigger(idx) else {
        continue;
      };
      if !self.enabled(trigger, event, target_col_li) {
        continue;
      }
      if let Some(expr) = &trigger.when_expr
        && !self.host.eval_when(expr, old, Some(&new)).await?
      {
        continue;
      }
      let _token = self.stack.enter()?;
      match self
        .host
        .invoke_row::<S>(
          self.meta,
          trigger,
          event,
          RowView::new(old, Some(&new)),
          None,
        )
        .await?
      {
        Some(rewritten) => {
          rewritten.check_shape(self.meta)?;
          new = rewritten;
        }
        None => return Ok(None),
      }
    }
    Ok(Some(new))
  }

  /// Checks constraints and rebuilds index entries for a rewritten row.
  ///
  /// Generated columns were already recomputed by [`Self::before_row`] because
  /// they may drive partition routing. `changed` arrives sorted and
  /// duplicate-free; detected differences merge into it in `O(C)`.
  async fn revalidate(
    &mut self,
    old: Option<&RowImage>,
    new: &RowImage,
    changed: &mut Vec<ColId>,
    cross_partition: bool,
  ) -> Result<Vec<IndexMutation>, Error<H::Error>> {
    let meta = self.meta;
    if let Some(old) = old {
      merge_col_li(changed, &changed_col_li(meta, old, new));
    }
    check_not_null::<D>(meta, new)?;
    for constraint in &meta.constraint_li {
      if !constraint.conenforced {
        continue;
      }
      match constraint.kind {
        ConstraintKind::Check => {
          if let Some(expr_raw) = &constraint.expr_raw {
            self.checkpoint().await?;
            if !self.host.check_expr(expr_raw, new).await? {
              return Err(EngineError::CheckViolation(constraint.name.clone()).into());
            }
          }
        }
        ConstraintKind::NotNull => {
          for &col_id in &constraint.col_li {
            let Some(ordinal) = RowImage::ordinal(meta, col_id) else {
              continue;
            };
            let Some(column) = meta.column_li.get(ordinal) else {
              continue;
            };
            // A dropped column keeps its slot but no longer enforces the flag.
            if column.dropped {
              continue;
            }
            if new
              .val_li
              .get(ordinal)
              .is_none_or(|value| is_null::<D>(value))
            {
              return Err(EngineError::NotNullViolation(column.name.clone()).into());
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
    let pk_changed = primary_key_changed(meta, changed);
    let mut index_li = Vec::new();
    for index in &meta.index_li {
      match index.state {
        IndexState::Absent => continue,
        IndexState::DeleteOnly => {
          let Some(old_row) = old else {
            continue;
          };
          if !cross_partition && !index_depends(index, changed, pk_changed) {
            continue;
          }
          self.checkpoint().await?;
          if let Some(old_entry) = self.host.index_entry(index, old_row).await? {
            index_li.push(IndexMutation {
              index_id: index.index_id,
              old: Some(old_entry),
              new: None,
            });
          }
          continue;
        }
        IndexState::Public | IndexState::WriteOnly | IndexState::WriteReorg => {}
      }
      match old {
        None => {
          self.checkpoint().await?;
          if let Some(new_entry) = self.host.index_entry(index, new).await? {
            index_li.push(IndexMutation {
              index_id: index.index_id,
              old: None,
              new: Some(new_entry),
            });
          }
        }
        Some(old_row) => {
          if cross_partition {
            // Every live index still holds an entry in the source partition,
            // even when none of its columns changed. Drop it unconditionally
            // or the move leaves an orphan behind.
            self.checkpoint().await?;
            if let Some(old_entry) = self.host.index_entry(index, old_row).await? {
              index_li.push(IndexMutation {
                index_id: index.index_id,
                old: Some(old_entry),
                new: None,
              });
            }
            continue;
          }
          if !index_depends(index, changed, pk_changed) {
            continue;
          }
          self.checkpoint().await?;
          let old_entry = self.host.index_entry(index, old_row).await?;
          self.checkpoint().await?;
          let new_entry = self.host.index_entry(index, new).await?;
          if old_entry != new_entry {
            index_li.push(IndexMutation {
              index_id: index.index_id,
              old: old_entry,
              new: new_entry,
            });
          }
        }
      }
    }
    Ok(index_li)
  }
}

/// Whether `value` is SQL `NULL`, including Oracle's empty-string equivalence.
fn is_null<D: SqlDialect>(value: &OwnedDatum) -> bool {
  match value {
    OwnedDatum::Null => true,
    OwnedDatum::Text(text) => D::is_empty_str_null(text.as_str()),
    _ => false,
  }
}

/// Validates that the row images match the shape implied by `event`.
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
fn check_not_null<D: SqlDialect>(meta: &TableMeta, new: &RowImage) -> Result<(), EngineError> {
  for (ordinal, column) in meta.column_li.iter().enumerate() {
    if column.dropped || !column.not_null {
      continue;
    }
    if new
      .val_li
      .get(ordinal)
      .is_none_or(|value| is_null::<D>(value))
    {
      return Err(EngineError::NotNullViolation(column.name.clone()));
    }
  }
  Ok(())
}

/// Whether any primary-key or handle column changed.
fn primary_key_changed(meta: &TableMeta, changed_col_li: &[ColId]) -> bool {
  meta.constraint_li.iter().any(|constraint| {
    matches!(constraint.kind, ConstraintKind::PrimaryKey)
      && constraint
        .col_li
        .iter()
        .any(|col_id| changed_col_li.contains(col_id))
  })
}

/// Whether a secondary index can change when `changed_col_li` changes.
///
/// A primary-key or handle rewrite affects every non-absent secondary index.
fn index_depends(index: &IndexMeta, changed_col_li: &[ColId], pk_changed: bool) -> bool {
  if pk_changed {
    return true;
  }
  if index.expr_raw.is_some() || index.pred_raw.is_some() {
    return !changed_col_li.is_empty();
  }
  changed_col_li
    .iter()
    .any(|col_id| index.key_col_li.contains(col_id) || index.include_col_li.contains(col_id))
}

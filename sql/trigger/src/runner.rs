//! Firing order, row dispatch and role filtering.
//!
//! One runner instance drives one DML statement. The executor calls
//! [`TriggerRunner::fire_statement`] before and after the scan, and
//! [`TriggerRunner::before_row`] / [`TriggerRunner::after_row`] around every
//! affected tuple. `BEFORE` row triggers run in firing order and return the
//! possibly rewritten row image directly; generated-column recomputation,
//! constraint validation, partition routing and index maintenance stay in the
//! caller's DML executor. Every host call is `!Send` RPITIT, so storage I/O
//! stays on the owning reactor, and every loop enters through a cooperative
//! cancellation checkpoint.

use core::marker::PhantomData;

use anydb_base::ColId;
use anydb_catalog::TableMeta;
use anydb_sql_dialect::SqlDialect;
use hio_sync::AbortToken;
use log::debug;

use crate::{
  error::{EngineError, Error},
  host::TriggerHost,
  meta::{Event, Level, ReplRole, Timing, TriggerMeta, TriggerSet},
  row::{Action, RowImage, RowView},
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

/// Inputs for dispatching one affected row through [`TriggerRunner::after_row_filtered`].
pub struct AfterRowInput<'a> {
  /// DML event (`Insert`, `Update`, or `Delete`).
  pub event: Event,
  /// Pre-image (`Update` / `Delete`).
  pub old: Option<&'a RowImage>,
  /// Post-image (`Insert` / `Update`).
  pub new: Option<&'a RowImage>,
  /// Target column IDs updated by this statement.
  pub target_col_li: &'a [ColId],
  /// Optional transition table capture state.
  pub capture: Option<&'a TransitionCapture>,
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
    for &idx in self.set.phase(timing, Level::Statement, event)? {
      self.checkpoint().await?;
      let trigger = self
        .set
        .trigger(idx)
        .ok_or(EngineError::CorruptDispatch("trigger index out of bounds"))?;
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

  /// Fires `BEFORE INSERT` / `BEFORE UPDATE` row triggers and returns the
  /// possibly rewritten `NEW` row or [`Action::Skip`].
  pub async fn before_row(
    &mut self,
    event: Event,
    old: Option<&RowImage>,
    new: RowImage,
    target_col_li: &[ColId],
  ) -> Result<Action, Error<H::Error>> {
    self.checkpoint().await?;
    check_row_presence(event, old, Some(&new))?;
    new.check_shape(self.meta)?;
    if let Some(old) = old {
      old.check_shape(self.meta)?;
    }
    match self.fire_before_row(event, old, new, target_col_li).await? {
      Some(row) => Ok(Action::Proceed(row)),
      None => {
        debug!(
          target: "anydb_trigger",
          "BEFORE {event} row trigger suppressed the row"
        );
        Ok(Action::Skip)
      }
    }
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
    for &idx in self.set.phase(Timing::Before, Level::Row, Event::Delete)? {
      self.checkpoint().await?;
      let trigger = self
        .set
        .trigger(idx)
        .ok_or(EngineError::CorruptDispatch("trigger index out of bounds"))?;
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
    let _ = self
      .after_row_filtered(
        AfterRowInput {
          event,
          old,
          new,
          target_col_li,
          capture,
        },
        |_| false,
      )
      .await?;
    Ok(())
  }

  /// Fires immediate `AFTER` row triggers and returns indices of matching
  /// triggers that `is_deferred` flagged for transaction-end deferral.
  pub async fn after_row_filtered<F>(
    &mut self,
    input: AfterRowInput<'_>,
    mut is_deferred: F,
  ) -> Result<Vec<u16>, Error<H::Error>>
  where
    F: FnMut(&TriggerMeta) -> bool,
  {
    let AfterRowInput {
      event,
      old,
      new,
      target_col_li,
      capture,
    } = input;
    self.checkpoint().await?;
    check_row_presence(event, old, new)?;
    if let Some(old) = old {
      old.check_shape(self.meta)?;
    }
    if let Some(new) = new {
      new.check_shape(self.meta)?;
    }
    let mut deferred_li = Vec::new();
    if !self.set.mask().has(Timing::After, Level::Row, event) {
      return Ok(deferred_li);
    }
    for &idx in self.set.phase(Timing::After, Level::Row, event)? {
      self.checkpoint().await?;
      let trigger = self
        .set
        .trigger(idx)
        .ok_or(EngineError::CorruptDispatch("trigger index out of bounds"))?;
      if !self.enabled(trigger, event, target_col_li) {
        continue;
      }
      if let Some(expr) = &trigger.when_expr
        && !self.host.eval_when(expr, old, new).await?
      {
        continue;
      }
      if is_deferred(trigger) {
        deferred_li.push(idx);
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
    Ok(deferred_li)
  }

  /// Fires a single previously queued deferred `AFTER` row trigger.
  ///
  /// `WHEN (...)` and column filters were already checked when the event was
  /// queued at statement end, so only stack depth, cancellation and invocation
  /// run here.
  pub async fn fire_single_after_row(
    &mut self,
    trigger: &TriggerMeta,
    event: Event,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> Result<(), Error<H::Error>> {
    self.checkpoint().await?;
    check_row_presence(event, old, new)?;
    if let Some(old) = old {
      old.check_shape(self.meta)?;
    }
    if let Some(new) = new {
      new.check_shape(self.meta)?;
    }
    let _token = self.stack.enter()?;
    let _ = self
      .host
      .invoke_row::<S>(self.meta, trigger, event, RowView::new(old, new), None)
      .await?;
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
      for &idx in self.set.phase(Timing::InsteadOf, Level::Row, event)? {
        self.checkpoint().await?;
        let trigger = self
          .set
          .trigger(idx)
          .ok_or(EngineError::CorruptDispatch("trigger index out of bounds"))?;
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
    for &idx in self.set.phase(Timing::Before, Level::Row, event)? {
      self.checkpoint().await?;
      let trigger = self
        .set
        .trigger(idx)
        .ok_or(EngineError::CorruptDispatch("trigger index out of bounds"))?;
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

use anydb_base::OwnedDatum;
use anydb_sql_dialect::SqlDialect;

use super::{
  RoutineVm,
  frame::{BlockFrame, Flow, Frame, FrameId, LoopFrame, LoopState, find_target, label_error},
};
use crate::{
  Error, Result,
  diagnostic::{Diagnostic, ExceptionWhen, SqlState, is_fatal},
  host::RoutineHostSpi,
  stmt::{HandlerKind, RoutineBlock},
};

impl<H: RoutineHostSpi, D: SqlDialect> RoutineVm<H, D> {
  /// Applies a normal control-flow transfer.
  pub(super) async fn handle_flow<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
    flow: Flow<'a>,
  ) -> Result<Option<Option<OwnedDatum>>> {
    match flow {
      Flow::Return(value) => {
        while !frame_li.is_empty() {
          self.release_one(frame_li).await?;
        }
        Ok(Some(value))
      }
      Flow::Continue(label) => {
        let Some(target) = find_target(frame_li, label, true) else {
          return Err(label_error(label));
        };
        while frame_li.len() > target + 1 {
          self.release_one(frame_li).await?;
        }
        Ok(None)
      }
      Flow::Exit(label) => {
        let Some(target) = find_target(frame_li, label, false) else {
          return Err(label_error(label));
        };
        while frame_li.len() > target {
          self.release_one(frame_li).await?;
        }
        Ok(None)
      }
    }
  }

  /// Dispatches a condition without an error value (cursor `NOT FOUND`).
  pub(super) async fn dispatch_condition<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
    state: SqlState,
  ) -> Result<()> {
    let Some(target) = frame_li.iter().rposition(|frame| match frame {
      Frame::Block(block) => {
        !block.in_decl
          && !block.handler_active
          && block
            .block
            .handler_li
            .iter()
            .any(|handler| matches_condition(&handler.when, state))
      }
      Frame::Loop(_) => false,
    }) else {
      return Ok(());
    };
    while frame_li.len() > target + 1 {
      self.rollback_one(frame_li).await?;
    }
    let found = {
      let Some(Frame::Block(frame)) = frame_li.last() else {
        return Ok(());
      };
      let Some(position) = frame
        .block
        .handler_li
        .iter()
        .position(|handler| matches_condition(&handler.when, state))
      else {
        return Ok(());
      };
      let handler = &frame.block.handler_li[position];
      let body: &'a RoutineBlock = handler.body.as_ref();
      (handler.kind, body, frame.id, frame.savepoint)
    };
    let (kind, body, id, savepoint) = found;
    if kind == HandlerKind::Exit {
      if savepoint {
        self.host.rollback_savepoint().await?;
        self.savepoint_cnt = self.savepoint_cnt.saturating_sub(1);
      }
      if let Some(Frame::Block(frame)) = frame_li.last_mut() {
        frame.savepoint = false;
        frame.body_pc = frame.block.body_li.len();
        frame.decl_pc = frame.block.decl_li.len();
      }
      self.close_cursor_from(id).await?;
    }
    let diag_base = self.diag_stack.len();
    self.diag_stack.push(condition_diagnostic(state));
    self.enter_handler(frame_li, body, diag_base);
    Ok(())
  }

  /// Routes an error to the nearest matching handler, or propagates it.
  pub(super) async fn handle_error<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
    err: Error,
  ) -> Result<()> {
    let state = err.sqlstate().unwrap_or(SqlState::UNKNOWN);
    if is_fatal(state) {
      return Err(err);
    }
    loop {
      let Some(target) = frame_li.iter().rposition(
        |frame| matches!(frame, Frame::Block(block) if !block.in_decl && !block.handler_active),
      ) else {
        return Err(err);
      };
      while frame_li.len() > target + 1 {
        self.rollback_one(frame_li).await?;
      }
      let found = {
        let Some(Frame::Block(frame)) = frame_li.last() else {
          return Err(err);
        };
        frame
          .block
          .handler_li
          .iter()
          .position(|handler| handler.when.matches(state))
          .map(|position| {
            let handler = &frame.block.handler_li[position];
            let body: &'a RoutineBlock = handler.body.as_ref();
            (handler.kind, body, frame.id, frame.savepoint)
          })
      };
      let Some((kind, body, id, savepoint)) = found else {
        // This block has no matching handler; discard it and look outward.
        self.rollback_one(frame_li).await?;
        continue;
      };
      if kind == HandlerKind::Exit {
        if savepoint {
          self.host.rollback_savepoint().await?;
          self.savepoint_cnt = self.savepoint_cnt.saturating_sub(1);
        }
        if let Some(Frame::Block(frame)) = frame_li.last_mut() {
          frame.savepoint = false;
          frame.body_pc = frame.block.body_li.len();
          frame.decl_pc = frame.block.decl_li.len();
        }
        self.close_cursor_from(id).await?;
      }
      let diag_base = self.diag_stack.len();
      self.diag_stack.push(diagnostic_of(&err));
      self.enter_handler(frame_li, body, diag_base);
      return Ok(());
    }
  }

  pub(super) async fn finish_block<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<()> {
    let Some(Frame::Block(frame)) = frame_li.pop() else {
      return Ok(());
    };
    if frame.handler_body
      && let Some(Frame::Block(owner)) = frame_li.last_mut()
    {
      owner.handler_active = false;
    }
    self.release_block(frame, false).await
  }

  /// Pops one frame on a normal control transfer.
  async fn release_one<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<()> {
    match frame_li.pop() {
      Some(Frame::Block(frame)) => {
        if frame.handler_body
          && let Some(Frame::Block(owner)) = frame_li.last_mut()
        {
          owner.handler_active = false;
        }
        self.release_block(frame, false).await
      }
      Some(Frame::Loop(frame)) => {
        self.pop_loop_scope(&frame);
        Ok(())
      }
      None => Ok(()),
    }
  }

  /// Pops one frame while unwinding an error.
  pub(super) async fn rollback_one<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<()> {
    match frame_li.pop() {
      Some(Frame::Block(frame)) => self.release_block(frame, true).await,
      Some(Frame::Loop(frame)) => {
        self.pop_loop_scope(&frame);
        Ok(())
      }
      None => Ok(()),
    }
  }

  pub(super) async fn unwind_all<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<()> {
    let mut first_err = None;
    while !frame_li.is_empty() {
      if let Err(err) = self.rollback_one(frame_li).await {
        first_err.get_or_insert(err);
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Releases or rolls back one block frame and every resource it owns.
  async fn release_block(&mut self, frame: BlockFrame<'_>, rollback: bool) -> Result<()> {
    let mut first_err = None;
    if frame.savepoint {
      let result = if rollback {
        self.host.rollback_savepoint().await
      } else {
        self.host.release_savepoint().await
      };
      match result {
        Ok(()) => self.savepoint_cnt = self.savepoint_cnt.saturating_sub(1),
        Err(err) => first_err = Some(err),
      }
    }
    if let Err(err) = self.close_cursor_from(frame.id).await {
      first_err.get_or_insert(err);
    }
    self.scope.truncate_frame();
    self.diag_stack.truncate(frame.diag_base);
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  pub(super) fn pop_loop_scope(&mut self, frame: &LoopFrame<'_>) {
    if let LoopState::For(state) = &frame.state
      && state.scope_frame
    {
      self.scope.truncate_frame();
    }
  }

  /// Closes every cursor owned by `owner`, reporting the first host error
  /// after attempting all of them.
  pub(super) async fn close_cursor_from(&mut self, owner: FrameId) -> Result<()> {
    let mut first_err = None;
    let mut index = 0;
    while index < self.cursor_li.len() {
      if self.cursor_li[index].owner == owner {
        let slot = self.cursor_li.remove(index);
        if let Err(err) = self.host.close_cursor(slot.cursor).await {
          first_err.get_or_insert(err);
        }
      } else {
        index += 1;
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }
}

/// Tests a handler predicate against a condition raised without an error
/// value, such as cursor `NOT FOUND`.
///
/// Class `02` conditions are completion markers, so `WHEN OTHERS` must not
/// catch them; only handlers naming the condition explicitly may.
fn matches_condition(when: &ExceptionWhen, state: SqlState) -> bool {
  match when {
    ExceptionWhen::CatchAll => state != SqlState::NO_DATA_FOUND && when.matches(state),
    ExceptionWhen::AnyOf(cond_li) => cond_li.iter().any(|cond| matches_condition(cond, state)),
    _ => when.matches(state),
  }
}

fn condition_diagnostic(state: SqlState) -> Diagnostic {
  let message = if state == SqlState::NO_DATA_FOUND {
    "query returned no rows"
  } else {
    "condition raised"
  };
  Diagnostic::new(state, message)
}

fn diagnostic_of(err: &Error) -> Diagnostic {
  match err {
    Error::Raised(diag) | Error::Host(diag) => (**diag).clone(),
    other => {
      let state = other.sqlstate().unwrap_or(SqlState::UNKNOWN);
      Diagnostic::new(state, other.to_string())
    }
  }
}

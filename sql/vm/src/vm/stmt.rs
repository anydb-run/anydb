use anydb_base::OwnedDatum;
use anydb_sql_dialect::SqlDialect;
use hio_exec::cold_pin;
use hipstr::LocalHipStr;

use super::{
  RoutineVm,
  frame::{BlockAction, Flow, Frame, LoopFrame, LoopState, Step},
};
use crate::{
  Error, Result,
  diagnostic::{Diagnostic, SqlState},
  expr::{as_i64, one_based_index},
  host::RoutineHostSpi,
  scope::{RecordValue, RoutinePlace, VarValue},
  stmt::{DeclareStmt, IfBranch, RoutineBlock, RoutineStmt, VarKind},
};

impl<H: RoutineHostSpi, D: SqlDialect> RoutineVm<H, D> {
  /// Executes one step of the innermost block; `Some` finishes the routine.
  #[inline(never)]
  pub(super) async fn step_block<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
  ) -> Result<Option<Option<OwnedDatum>>> {
    let action = {
      let Some(Frame::Block(frame)) = frame_li.last_mut() else {
        return Ok(None);
      };
      if frame.decl_pc < frame.block.decl_li.len() {
        let decl: &'a DeclareStmt = &frame.block.decl_li[frame.decl_pc];
        frame.decl_pc += 1;
        BlockAction::Decl(decl)
      } else if frame.in_decl {
        frame.in_decl = false;
        BlockAction::BeginBody(frame.block)
      } else if frame.body_pc < frame.block.body_li.len() {
        let stmt: &'a RoutineStmt = &frame.block.body_li[frame.body_pc];
        frame.body_pc += 1;
        BlockAction::Stmt(stmt)
      } else {
        BlockAction::Done
      }
    };
    match action {
      BlockAction::Decl(decl) => {
        if let Err(err) = self.exec_decl(decl).await {
          cold_pin(|| self.unwind_decl_err(frame_li, err)).await?;
        }
      }
      BlockAction::BeginBody(block) => {
        if !block.handler_li.is_empty() {
          cold_pin(|| self.begin_handler_block(frame_li)).await?;
        }
      }
      BlockAction::Stmt(stmt) => match self.exec_stmt(frame_li, stmt).await {
        Ok(Step::Normal) => {}
        Ok(Step::NotFound) => {
          cold_pin(|| self.dispatch_condition(frame_li, SqlState::NO_DATA_FOUND)).await?;
        }
        Ok(Step::Flow(flow)) => {
          if let Some(value) = cold_pin(|| self.handle_flow(frame_li, flow)).await? {
            return Ok(Some(value));
          }
        }
        Err(err) => cold_pin(|| self.handle_error(frame_li, err)).await?,
      },
      BlockAction::Done => {
        if !self.try_finish_block_fast(frame_li) {
          cold_pin(|| self.finish_block(frame_li)).await?;
        }
      }
    }
    if frame_li.is_empty() {
      return Ok(Some(None));
    }
    Ok(None)
  }

  fn try_finish_block_fast<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> bool {
    let Some(Frame::Block(frame)) = frame_li.last() else {
      return true;
    };
    if frame.savepoint || self.cursor_li.iter().any(|slot| slot.owner == frame.id) {
      return false;
    }
    let Some(Frame::Block(frame)) = frame_li.pop() else {
      return true;
    };
    if frame.handler_body
      && let Some(Frame::Block(owner)) = frame_li.last_mut()
    {
      owner.handler_active = false;
    }
    self.scope.truncate_frame();
    self.diag_stack.truncate(frame.diag_base);
    true
  }

  #[inline(never)]
  async fn unwind_decl_err<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>, err: Error) -> Result<()> {
    // A declaration failure bypasses this block's own handlers.
    self.rollback_one(frame_li).await?;
    self.handle_error(frame_li, err).await
  }

  #[inline(never)]
  async fn begin_handler_block<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<()> {
    match self.host.push_savepoint().await {
      Ok(()) => {
        self.savepoint_cnt = self.savepoint_cnt.saturating_add(1);
        if let Some(Frame::Block(frame)) = frame_li.last_mut() {
          frame.savepoint = true;
        }
        Ok(())
      }
      Err(err) => {
        self.rollback_one(frame_li).await?;
        self.handle_error(frame_li, err).await
      }
    }
  }

  #[inline(never)]
  async fn exec_decl(&mut self, decl: &DeclareStmt) -> Result<()> {
    let value = match &decl.kind {
      VarKind::Scalar => match &decl.value {
        Some(expr) => VarValue::Scalar(self.eval_value(expr).await?),
        None => VarValue::Scalar(OwnedDatum::Null),
      },
      VarKind::Record { field_li } => {
        if decl.value.is_some() {
          return Err(Error::TypeMismatch);
        }
        VarValue::Record(RecordValue::all_null(field_li.clone()))
      }
      VarKind::Array => {
        let value = match &decl.value {
          Some(expr) => self.eval_value(expr).await?,
          None => OwnedDatum::Null,
        };
        match value {
          // An uninitialized array is SQL `NULL`, not an empty vector, so a
          // `NOT NULL` declaration rejects it and `IS NULL` observes it.
          OwnedDatum::Null => VarValue::Null,
          _ => return Err(Error::TypeMismatch),
        }
      }
    };
    self
      .scope
      .declare(decl.name.clone(), value, decl.constant, decl.not_null)
      .map(|_| ())
  }

  #[inline(never)]
  async fn exec_stmt<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
    stmt: &'a RoutineStmt,
  ) -> Result<Step<'a>> {
    match stmt {
      RoutineStmt::Assign(assign) => {
        let value = self.eval_value(&assign.value).await?;
        self.assign_place(&assign.place, value).await?;
        Ok(Step::Normal)
      }
      RoutineStmt::If(if_stmt) => {
        match self.choose_branch(&if_stmt.branch_li).await? {
          Some(body) => self.enter_block(frame_li, body),
          None => {
            if let Some(body) = &if_stmt.else_block {
              self.enter_block(frame_li, body);
            }
          }
        }
        Ok(Step::Normal)
      }
      RoutineStmt::While(while_stmt) => {
        frame_li.push(Frame::Loop(LoopFrame {
          label: while_stmt.label.as_deref(),
          state: LoopState::While {
            condition: &while_stmt.condition,
            body: &while_stmt.body,
          },
        }));
        Ok(Step::Normal)
      }
      RoutineStmt::Loop(loop_stmt) => {
        frame_li.push(Frame::Loop(LoopFrame {
          label: loop_stmt.label.as_deref(),
          state: LoopState::Forever {
            body: &loop_stmt.body,
          },
        }));
        Ok(Step::Normal)
      }
      RoutineStmt::Repeat(repeat_stmt) => {
        frame_li.push(Frame::Loop(LoopFrame {
          label: repeat_stmt.label.as_deref(),
          state: LoopState::Repeat {
            until: &repeat_stmt.until,
            body: &repeat_stmt.body,
            entered: false,
          },
        }));
        Ok(Step::Normal)
      }
      RoutineStmt::For(for_stmt) => cold_pin(|| self.exec_for(frame_li, for_stmt)).await,
      RoutineStmt::Exit { label } => Ok(Step::Flow(Flow::Exit(label.as_deref()))),
      RoutineStmt::Continue { label } => Ok(Step::Flow(Flow::Continue(label.as_deref()))),
      RoutineStmt::Return(value) => {
        let value = match value {
          Some(expr) => Some(self.eval_value(expr).await?),
          None => None,
        };
        Ok(Step::Flow(Flow::Return(value)))
      }
      RoutineStmt::ReturnNext(row) => cold_pin(|| self.exec_return_next(row)).await,
      RoutineStmt::ReturnQuery(query) => {
        cold_pin(|| self.exec_return_query(&query.source, &query.arg_li)).await
      }
      RoutineStmt::ReturnRecord(record) => cold_pin(|| self.exec_return_record(record)).await,
      RoutineStmt::ReturnTrigger(image) => {
        self.trigger_image = Some(*image);
        Ok(Step::Flow(Flow::Return(None)))
      }
      RoutineStmt::HostOp(host_op) => cold_pin(|| self.exec_host_op(host_op)).await,
      RoutineStmt::Raise(raise) => cold_pin(|| self.exec_raise(raise)).await,
      RoutineStmt::Rethrow => match self.diag_stack.last().cloned() {
        Some(diagnostic) => Err(Error::raised(diagnostic)),
        None => Err(Error::raised(Diagnostic::new(
          SqlState::UNKNOWN,
          "no stacked diagnostic to re-raise",
        ))),
      },
      RoutineStmt::Execute(execute) => cold_pin(|| self.exec_execute(execute)).await,
      RoutineStmt::OpenCursor(open) => cold_pin(|| self.exec_open_cursor(frame_li, open)).await,
      RoutineStmt::FetchCursor(fetch) => cold_pin(|| self.fetch_cursor(fetch)).await,
      RoutineStmt::CloseCursor { name } => cold_pin(|| self.exec_close_cursor(name.as_str())).await,
      RoutineStmt::Commit => cold_pin(|| self.exec_commit()).await,
      RoutineStmt::Rollback => cold_pin(|| self.exec_rollback()).await,
      RoutineStmt::GetDiag(get_diag) => cold_pin(|| self.exec_get_diag(get_diag)).await,
      RoutineStmt::Block(block) => {
        self.enter_block(frame_li, block);
        Ok(Step::Normal)
      }
    }
  }

  #[inline(never)]
  async fn choose_branch<'a>(
    &mut self,
    branch_li: &'a [IfBranch],
  ) -> Result<Option<&'a RoutineBlock>> {
    for branch in branch_li {
      if self.eval_condition(&branch.condition).await? {
        return Ok(Some(&branch.body));
      }
    }
    Ok(None)
  }

  #[inline(never)]
  pub(super) async fn assign_place(
    &mut self,
    place: &RoutinePlace,
    value: OwnedDatum,
  ) -> Result<()> {
    match place {
      RoutinePlace::Variable(name) => self.scope.assign(name.as_str(), value),
      RoutinePlace::Field { base, field } => {
        let RoutinePlace::Variable(name) = base.as_ref() else {
          return Err(Error::BadPlace);
        };
        self.assign_field(name, field, value)
      }
      RoutinePlace::Index { base, index } => {
        let RoutinePlace::Variable(name) = base.as_ref() else {
          return Err(Error::BadPlace);
        };
        let position = as_i64(&cold_pin(|| self.eval_value(index)).await?)?;
        let position = one_based_index(position)?;
        self.assign_element(name, position, value)
      }
    }
  }

  fn assign_field(&mut self, name: &str, field: &str, value: OwnedDatum) -> Result<()> {
    self.scope.check_assignable(name)?;
    let Some(slot) = self.scope.lookup_mut(name) else {
      return Err(Error::UndefinedVar(LocalHipStr::from(name.to_owned())));
    };
    match &mut slot.value {
      VarValue::Record(record) => {
        *record.field_mut(field).ok_or(Error::BadPlace)? = value;
        Ok(())
      }
      VarValue::Null | VarValue::Scalar(_) | VarValue::Array(_) => Err(Error::NotScalar),
    }
  }

  fn assign_element(&mut self, name: &str, position: usize, value: OwnedDatum) -> Result<()> {
    self.scope.check_assignable(name)?;
    let Some(slot) = self.scope.lookup_mut(name) else {
      return Err(Error::UndefinedVar(LocalHipStr::from(name.to_owned())));
    };
    match &mut slot.value {
      VarValue::Record(record) => {
        *record.item_li.get_mut(position).ok_or(Error::BadPlace)? = value;
        Ok(())
      }
      VarValue::Array(item_li) => {
        *item_li.get_mut(position).ok_or(Error::BadPlace)? = value;
        Ok(())
      }
      // An unassigned array has no storage to index yet.
      VarValue::Null | VarValue::Scalar(_) => Err(Error::BadPlace),
    }
  }
}

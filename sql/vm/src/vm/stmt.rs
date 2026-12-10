use anydb_base::OwnedDatum;
use anydb_sql_dialect::SqlDialect;
use hipstr::LocalHipStr;

use super::{
  RoutineVm,
  frame::{BlockAction, CursorSlot, Flow, ForState, Frame, FrameId, LoopFrame, LoopState, Step},
};
use crate::{
  Error, Result,
  diagnostic::{Diagnostic, SqlState},
  expr::{RoutineExpr, as_i64, one_based_index},
  host::{RoutineCursorSpi, RoutineHostSpi},
  scope::{RecordValue, RoutinePlace, VarValue},
  stmt::{
    DeclareStmt, DiagField, ExecuteStmt, FetchCursorStmt, ForStmt, GetDiagStmt, HostOpStmt,
    IfBranch, OpenCursorStmt, RaiseFormat, RaiseLevel, RaiseOption, RaiseStmt, RoutineBlock,
    RoutineStmt, SqlSource, VarKind,
  },
};

impl<H: RoutineHostSpi, D: SqlDialect> RoutineVm<H, D> {
  /// Executes one step of the innermost block; `Some` finishes the routine.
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
          // A declaration failure bypasses this block's own handlers.
          self.rollback_one(frame_li).await?;
          self.handle_error(frame_li, err).await?;
        }
      }
      BlockAction::BeginBody(block) => {
        if !block.handler_li.is_empty() {
          match self.host.push_savepoint().await {
            Ok(()) => {
              self.savepoint_cnt = self.savepoint_cnt.saturating_add(1);
              if let Some(Frame::Block(frame)) = frame_li.last_mut() {
                frame.savepoint = true;
              }
            }
            Err(err) => {
              self.rollback_one(frame_li).await?;
              self.handle_error(frame_li, err).await?;
            }
          }
        }
      }
      BlockAction::Stmt(stmt) => match self.exec_stmt(frame_li, stmt).await {
        Ok(Step::Normal) => {}
        Ok(Step::NotFound) => {
          self
            .dispatch_condition(frame_li, SqlState::NO_DATA_FOUND)
            .await?
        }
        Ok(Step::Flow(flow)) => {
          if let Some(value) = self.handle_flow(frame_li, flow).await? {
            return Ok(Some(value));
          }
        }
        Err(err) => self.handle_error(frame_li, err).await?,
      },
      BlockAction::Done => self.finish_block(frame_li).await?,
    }
    if frame_li.is_empty() {
      return Ok(Some(None));
    }
    Ok(None)
  }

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
      RoutineStmt::For(for_stmt) => {
        self.push_for(frame_li, for_stmt).await?;
        Ok(Step::Normal)
      }
      RoutineStmt::Exit { label } => Ok(Step::Flow(Flow::Exit(label.as_deref()))),
      RoutineStmt::Continue { label } => Ok(Step::Flow(Flow::Continue(label.as_deref()))),
      RoutineStmt::Return(value) => {
        let value = match value {
          Some(expr) => Some(self.eval_value(expr).await?),
          None => None,
        };
        Ok(Step::Flow(Flow::Return(value)))
      }
      RoutineStmt::ReturnNext(row) => {
        let mut field_li = Vec::with_capacity(row.field_li.len());
        for expr in &row.field_li {
          field_li.push(self.eval_value(expr).await?);
        }
        self.output_row_li.push(field_li);
        Ok(Step::Normal)
      }
      RoutineStmt::ReturnQuery(query) => {
        self.return_query(&query.source, &query.arg_li).await?;
        Ok(Step::Normal)
      }
      RoutineStmt::ReturnRecord(record) => {
        let mut field_li = Vec::with_capacity(record.field_li.len());
        for expr in &record.field_li {
          field_li.push(self.eval_value(expr).await?);
        }
        self.return_record = Some(field_li);
        Ok(Step::Flow(Flow::Return(None)))
      }
      RoutineStmt::ReturnTrigger(image) => {
        self.trigger_image = Some(*image);
        Ok(Step::Flow(Flow::Return(None)))
      }
      RoutineStmt::HostOp(host_op) => self.exec_host_op(host_op).await,
      RoutineStmt::Raise(raise) => self.exec_raise(raise).await,
      RoutineStmt::Rethrow => match self.diag_stack.last().cloned() {
        Some(diagnostic) => Err(Error::raised(diagnostic)),
        None => Err(Error::raised(Diagnostic::new(
          SqlState::UNKNOWN,
          "no stacked diagnostic to re-raise",
        ))),
      },
      RoutineStmt::Execute(execute) => self.exec_execute(execute).await,
      RoutineStmt::OpenCursor(open) => {
        if self.cursor_is_open(open.name.as_str()) {
          return Err(Error::CursorAlreadyOpen(open.name.clone()));
        }
        let cursor = self.open_cursor_stmt(open).await?;
        let owner = frame_li
          .iter()
          .rev()
          .find_map(|frame| match frame {
            Frame::Block(block) => Some(block.id),
            Frame::Loop(_) => None,
          })
          .unwrap_or(FrameId(0));
        self.cursor_li.push(CursorSlot {
          name: open.name.clone(),
          owner,
          cursor,
        });
        Ok(Step::Normal)
      }
      RoutineStmt::FetchCursor(fetch) => self.fetch_cursor(fetch).await,
      RoutineStmt::CloseCursor { name } => {
        self.close_cursor(name).await?;
        Ok(Step::Normal)
      }
      RoutineStmt::Commit => {
        self.host.commit().await?;
        Ok(Step::Normal)
      }
      RoutineStmt::Rollback => {
        self.host.rollback().await?;
        Ok(Step::Normal)
      }
      RoutineStmt::GetDiag(get_diag) => {
        self.get_diag(get_diag).await?;
        Ok(Step::Normal)
      }
      RoutineStmt::Block(block) => {
        self.enter_block(frame_li, block);
        Ok(Step::Normal)
      }
    }
  }

  async fn exec_execute(&mut self, execute: &ExecuteStmt) -> Result<Step<'static>> {
    let sql = self.resolve_source(&execute.source).await?;
    let arg_li = self.eval_arg_li(&execute.arg_li).await?;
    if execute.into_li.is_empty() {
      let row_count = self.host.exec_sql(sql.as_str(), &arg_li).await?;
      self.row_count = row_count;
      self.found = row_count > 0;
      if execute.strict && row_count == 0 {
        return Err(Error::NoDataFound);
      }
      return Ok(Step::Normal);
    }
    let mut cursor = self.host.open_cursor(sql.as_str(), &arg_li).await?;
    let row = cursor.next_row().await;
    // PostgreSQL raises `TOO_MANY_ROWS` as soon as a second row exists, whether
    // or not the statement is `STRICT`.
    let extra = match &row {
      Ok(Some(_)) => cursor.next_row().await,
      _ => Ok(None),
    };
    let closed = self.host.close_cursor(cursor).await;
    let row = row?;
    let extra = extra?;
    closed?;
    if extra.is_some() {
      return Err(Error::TooManyRows);
    }
    match row {
      Some(row) => {
        if row.len() != execute.into_li.len() {
          return Err(Error::RowWidth {
            got: row.len(),
            want: execute.into_li.len(),
          });
        }
        for (place, value) in execute.into_li.iter().zip(row) {
          self.assign_place(place, value).await?;
        }
        self.found = true;
        self.row_count = 1;
        Ok(Step::Normal)
      }
      None if execute.strict => Err(Error::NoDataFound),
      None => {
        for place in &execute.into_li {
          self.assign_place(place, OwnedDatum::Null).await?;
        }
        self.found = false;
        self.row_count = 0;
        Ok(Step::Normal)
      }
    }
  }

  async fn exec_host_op(&mut self, host_op: &HostOpStmt) -> Result<Step<'static>> {
    let arg_li = self.eval_arg_li(&host_op.arg_li).await?;
    let out_li = self.host.exec_host_op(&host_op.op, &arg_li).await?;
    if host_op.into_li.is_empty() {
      return Ok(Step::Normal);
    }
    if out_li.len() != host_op.into_li.len() {
      return Err(Error::RowWidth {
        got: out_li.len(),
        want: host_op.into_li.len(),
      });
    }
    for (place, value) in host_op.into_li.iter().zip(out_li) {
      self.assign_place(place, value).await?;
    }
    Ok(Step::Normal)
  }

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

  async fn assign_place(&mut self, place: &RoutinePlace, value: OwnedDatum) -> Result<()> {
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
        let position = as_i64(&self.eval_value(index).await?)?;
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

  async fn resolve_source(&mut self, source: &SqlSource) -> Result<LocalHipStr<'static>> {
    match source {
      SqlSource::Static(sql) => Ok(sql.clone()),
      SqlSource::Dynamic(expr) => match self.eval_value(expr).await? {
        OwnedDatum::Text(text) => Ok(text),
        _ => Err(Error::TypeMismatch),
      },
    }
  }

  async fn open_cursor_stmt(&mut self, open: &OpenCursorStmt) -> Result<H::Cursor> {
    let sql = self.resolve_source(&open.source).await?;
    let arg_li = self.eval_arg_li(&open.arg_li).await?;
    self.host.open_cursor(sql.as_str(), &arg_li).await
  }

  async fn return_query(&mut self, source: &SqlSource, arg_li: &[RoutineExpr]) -> Result<()> {
    let sql = self.resolve_source(source).await?;
    let arg_li = self.eval_arg_li(arg_li).await?;
    let mut cursor = self.host.open_cursor(sql.as_str(), &arg_li).await?;
    let mut first_err = None;
    loop {
      match cursor.next_row().await {
        Ok(Some(row)) => self.output_row_li.push(row),
        Ok(None) => break,
        Err(err) => {
          first_err = Some(err);
          break;
        }
      }
    }
    if let Err(err) = self.host.close_cursor(cursor).await {
      first_err.get_or_insert(err);
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  async fn exec_raise<'a>(&mut self, raise: &RaiseStmt) -> Result<Step<'a>> {
    let mut diagnostic = if let Some(condition) = &raise.condition {
      condition.clone()
    } else if raise.format == RaiseFormat::Bare {
      return match self.diag_stack.last().cloned() {
        Some(diagnostic) => Err(Error::raised(diagnostic)),
        None => Err(Error::raised(Diagnostic::new(
          SqlState::UNKNOWN,
          "no stacked diagnostic to re-raise",
        ))),
      };
    } else {
      let message = match &raise.message {
        Some(expr) => {
          let template = match self.eval_value(expr).await? {
            OwnedDatum::Text(text) => text,
            _ => LocalHipStr::from("raised condition"),
          };
          let arg_li = self.eval_arg_li(&raise.arg_li).await?;
          format_message(template.as_str(), &arg_li)
        }
        None => LocalHipStr::from("raised condition"),
      };
      Diagnostic::new(SqlState::RAISE_EXCEPTION, message)
    };
    for (option, expr) in &raise.using_li {
      let value = self.eval_value(expr).await?;
      // `USING` accepts any scalar and formats it as text; `NULL` leaves
      // `MESSAGE` unchanged and clears the optional fields.
      let text = if value.is_null() {
        None
      } else {
        Some(datum_text(&value))
      };
      match option {
        RaiseOption::Message => {
          if let Some(text) = text {
            diagnostic.message = text;
          }
        }
        RaiseOption::Detail => diagnostic.detail = text,
        RaiseOption::Hint => diagnostic.hint = text,
        RaiseOption::Errcode => {
          if let Some(code) = text {
            diagnostic.sqlstate = parse_sqlstate(code.as_str())?;
          }
        }
        RaiseOption::Column => diagnostic.column_name = text,
        RaiseOption::Constraint => diagnostic.constraint_name = text,
        RaiseOption::Datatype => diagnostic.datatype_name = text,
        RaiseOption::Table => diagnostic.table_name = text,
        RaiseOption::Schema => diagnostic.schema_name = text,
      }
    }
    if raise.level == RaiseLevel::Exception {
      return Err(Error::raised(diagnostic));
    }
    self.host.emit_notice(diagnostic).await?;
    Ok(Step::Normal)
  }

  async fn get_diag(&mut self, get_diag: &GetDiagStmt) -> Result<()> {
    let diagnostic = if get_diag.stacked {
      self
        .diag_stack
        .last()
        .cloned()
        .ok_or(Error::StackedWithoutHandler)?
    } else {
      self.diag_stack.last().cloned().unwrap_or_else(|| {
        Diagnostic::new(SqlState::SUCCESSFUL_COMPLETION, "successful completion")
      })
    };
    for (field, target) in &get_diag.item_li {
      let value = match field {
        DiagField::RowCount => OwnedDatum::Int8(i64::try_from(self.row_count).unwrap_or(i64::MAX)),
        DiagField::RoutineOid => OwnedDatum::Oid(0),
        DiagField::MessageText => OwnedDatum::Text(diagnostic.message.clone()),
        DiagField::SqlState => OwnedDatum::Text(LocalHipStr::from(diagnostic.sqlstate.to_string())),
        DiagField::ColumnName => optional_text(diagnostic.column_name.clone()),
        DiagField::ConstraintName => optional_text(diagnostic.constraint_name.clone()),
        DiagField::TableName => optional_text(diagnostic.table_name.clone()),
        DiagField::SchemaName => optional_text(diagnostic.schema_name.clone()),
        DiagField::DatatypeName => optional_text(diagnostic.datatype_name.clone()),
        DiagField::Detail => optional_text(diagnostic.detail.clone()),
        DiagField::Hint => optional_text(diagnostic.hint.clone()),
        DiagField::Context => optional_text(diagnostic.context.clone()),
      };
      self.assign_place(target, value).await?;
    }
    Ok(())
  }

  async fn push_for<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
    for_stmt: &'a ForStmt,
  ) -> Result<()> {
    let from = as_i64(&self.eval_value(&for_stmt.from).await?)?;
    let to = as_i64(&self.eval_value(&for_stmt.to).await?)?;
    let step = match &for_stmt.step {
      Some(expr) => as_i64(&self.eval_value(expr).await?)?,
      None => 1,
    };
    if step <= 0 {
      return Err(Error::ValueOutOfRange);
    }
    let step = if for_stmt.reverse {
      -i128::from(step)
    } else {
      i128::from(step)
    };
    frame_li.push(Frame::Loop(LoopFrame {
      label: for_stmt.label.as_deref(),
      state: LoopState::For(Box::new(ForState {
        var: for_stmt.var.as_str(),
        body: for_stmt.body.as_ref(),
        started: false,
        finished: false,
        current: i128::from(from),
        end: i128::from(to),
        step,
        slot: 0,
        scope_frame: false,
      })),
    }));
    Ok(())
  }

  pub(super) async fn step_loop<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<()> {
    let mut body = None;
    let mut finish = false;
    let mut failure = None;
    {
      let Some(Frame::Loop(frame)) = frame_li.last_mut() else {
        return Ok(());
      };
      match &mut frame.state {
        LoopState::While {
          condition,
          body: inner,
        } => {
          let condition = *condition;
          let inner = *inner;
          match self.eval_condition(condition).await {
            Ok(true) => body = Some(inner),
            Ok(false) => finish = true,
            Err(err) => failure = Some(err),
          }
        }
        LoopState::Forever { body: inner } => body = Some(*inner),
        LoopState::For(state) => {
          let mut outcome = Ok(());
          if !state.started {
            state.started = true;
            self.scope.push_frame();
            state.scope_frame = true;
            outcome = self
              .scope
              .declare(
                state.var.to_owned(),
                VarValue::Scalar(OwnedDatum::Null),
                false,
                false,
              )
              .map(|slot| state.slot = slot);
          }
          if state.finished {
            finish = true;
          } else if outcome.is_ok() {
            let proceed = if state.step > 0 {
              state.current <= state.end
            } else {
              state.current >= state.end
            };
            if !proceed {
              finish = true;
            } else {
              match i64::try_from(state.current) {
                Ok(value) => {
                  self
                    .scope
                    .assign_slot(state.slot, VarValue::Scalar(OwnedDatum::Int8(value)));
                  body = Some(state.body);
                  match state.current.checked_add(state.step) {
                    Some(next) => state.current = next,
                    None => state.finished = true,
                  }
                }
                Err(_) => outcome = Err(Error::ValueOutOfRange),
              }
            }
          }
          if let Err(err) = outcome {
            failure = Some(err);
          }
        }
      }
    }
    if let Some(err) = failure {
      self.handle_error(frame_li, err).await?;
      return Ok(());
    }
    if finish {
      self.finish_loop(frame_li);
    }
    if let Some(body) = body {
      self.enter_block(frame_li, body);
    }
    Ok(())
  }

  fn finish_loop<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) {
    if let Some(Frame::Loop(frame)) = frame_li.pop() {
      self.pop_loop_scope(&frame);
    }
  }

  async fn fetch_cursor<'a>(&mut self, fetch: &FetchCursorStmt) -> Result<Step<'a>> {
    let name = fetch.name.as_str();
    let index = self
      .cursor_li
      .iter()
      .position(|slot| slot.name == name)
      .ok_or_else(|| Error::UndefinedCursor(LocalHipStr::from(name.to_owned())))?;
    for target in &fetch.into_li {
      if let RoutinePlace::Variable(name) = target {
        self.scope.check_assignable(name.as_str())?;
      }
    }
    let row = self.cursor_li[index].cursor.next_row().await?;
    match row {
      Some(row) => {
        if row.len() != fetch.into_li.len() {
          return Err(Error::RowWidth {
            got: row.len(),
            want: fetch.into_li.len(),
          });
        }
        for (target, value) in fetch.into_li.iter().zip(row) {
          self.assign_place(target, value).await?;
        }
        self.found = true;
        self.row_count = 1;
        Ok(Step::Normal)
      }
      None => {
        self.found = false;
        self.row_count = 0;
        Ok(Step::NotFound)
      }
    }
  }

  async fn close_cursor(&mut self, name: &str) -> Result<()> {
    let index = self
      .cursor_li
      .iter()
      .position(|slot| slot.name == name)
      .ok_or_else(|| Error::UndefinedCursor(LocalHipStr::from(name.to_owned())))?;
    let slot = self.cursor_li.remove(index);
    self.host.close_cursor(slot.cursor).await
  }
}

fn optional_text(value: Option<LocalHipStr<'static>>) -> OwnedDatum {
  value.map_or(OwnedDatum::Null, OwnedDatum::Text)
}

/// Formats one `RAISE USING` scalar as PostgreSQL text.
fn datum_text(value: &OwnedDatum) -> LocalHipStr<'static> {
  let mut out = LocalHipStr::from("");
  push_datum_text(&mut out, value);
  out
}

/// Validates one `RAISE USING ERRCODE` value.
///
/// A five-character ASCII code is uppercased and accepted. The dialect front
/// end resolves named conditions to SQLSTATEs before lowering, so any other
/// spelling is rejected instead of silently becoming `XX000`.
fn parse_sqlstate(code: &str) -> Result<SqlState> {
  let upper = code.to_ascii_uppercase();
  if upper.len() == 5 && upper.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
    SqlState::new(upper.as_str())
      .ok_or_else(|| Error::InvalidSqlState(LocalHipStr::from(code.to_owned())))
  } else {
    Err(Error::InvalidSqlState(LocalHipStr::from(code.to_owned())))
  }
}

/// Expands the `%` placeholders of one `RAISE` message.
fn format_message(template: &str, arg_li: &[OwnedDatum]) -> LocalHipStr<'static> {
  let mut out = LocalHipStr::from("");
  let mut rest = template;
  let mut index = 0;
  while let Some(position) = rest.find('%') {
    out.push_str(&rest[..position]);
    let tail = &rest[position + 1..];
    if let Some(tail) = tail.strip_prefix('%') {
      out.push_str("%");
      rest = tail;
    } else if let Some(value) = arg_li.get(index) {
      push_datum_text(&mut out, value);
      index += 1;
      rest = tail;
    } else {
      out.push_str("%");
      rest = tail;
    }
  }
  out.push_str(rest);
  out
}

/// Appends the textual form of one `RAISE` argument.
fn push_datum_text(out: &mut LocalHipStr<'static>, value: &OwnedDatum) {
  match value {
    OwnedDatum::Null => out.push_str("<NULL>"),
    OwnedDatum::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
    OwnedDatum::Text(text) => out.push_str(text.as_str()),
    OwnedDatum::Int1(value) => out.push_str(value.to_string().as_str()),
    OwnedDatum::Int2(value) => out.push_str(value.to_string().as_str()),
    OwnedDatum::Int4(value) => out.push_str(value.to_string().as_str()),
    OwnedDatum::Int8(value) => out.push_str(value.to_string().as_str()),
    OwnedDatum::Int128(value) => out.push_str(value.get().to_string().as_str()),
    OwnedDatum::Uint1(value) => out.push_str(value.to_string().as_str()),
    OwnedDatum::Uint2(value) => out.push_str(value.to_string().as_str()),
    OwnedDatum::Uint4(value) => out.push_str(value.to_string().as_str()),
    OwnedDatum::Uint8(value) => out.push_str(value.to_string().as_str()),
    OwnedDatum::Uint128(value) => out.push_str(value.get().to_string().as_str()),
    OwnedDatum::Float4(value) => out.push_str(value.to_string().as_str()),
    OwnedDatum::Float8(value) => out.push_str(value.to_string().as_str()),
    OwnedDatum::Numeric(value) => out.push_str(value.to_string().as_str()),
    other => out.push_str(format!("{other:?}").as_str()),
  }
}

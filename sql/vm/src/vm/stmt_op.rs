use anydb_base::OwnedDatum;
use anydb_sql_dialect::SqlDialect;
use hio_exec::cold_stack;
use hipstr::LocalHipStr;

use super::{
  MAX_STATIC_PLAN_CACHE, RoutineVm,
  frame::{CursorSlot, ForState, Frame, LoopFrame, LoopState, Step},
};
use crate::{
  Error, Result,
  diagnostic::{Diagnostic, SqlState},
  expr::{RoutineExpr, as_i64},
  host::{RoutineCursorSpi, RoutineHostSpi},
  scope::RoutinePlace,
  stmt::{
    DiagField, ExecuteStmt, FetchCursorStmt, ForStmt, GetDiagStmt, HostOpStmt, OpenCursorStmt,
    RaiseFormat, RaiseLevel, RaiseOption, RaiseStmt, ReturnNextStmt, ReturnRecordStmt, SqlSource,
  },
};

impl<H: RoutineHostSpi, D: SqlDialect> RoutineVm<H, D> {
  #[inline(never)]
  pub(super) async fn exec_for<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
    for_stmt: &'a ForStmt,
  ) -> Result<Step<'a>> {
    self.push_for(frame_li, for_stmt).await?;
    Ok(Step::Normal)
  }

  #[inline(never)]
  pub(super) async fn exec_return_next(&mut self, row: &ReturnNextStmt) -> Result<Step<'static>> {
    let mut field_li = Vec::with_capacity(row.field_li.len());
    for expr in &row.field_li {
      field_li.push(self.eval_value(expr).await?);
    }
    self.push_output_row(field_li)?;
    Ok(Step::Normal)
  }

  #[inline(never)]
  pub(super) async fn exec_return_query(
    &mut self,
    source: &SqlSource,
    arg_li: &[RoutineExpr],
  ) -> Result<Step<'static>> {
    self.return_query(source, arg_li).await?;
    Ok(Step::Normal)
  }

  #[inline(never)]
  pub(super) async fn exec_return_record(
    &mut self,
    record: &ReturnRecordStmt,
  ) -> Result<Step<'static>> {
    let mut field_li = Vec::with_capacity(record.field_li.len());
    for expr in &record.field_li {
      field_li.push(self.eval_value(expr).await?);
    }
    self.return_record = Some(field_li);
    Ok(Step::Flow(super::frame::Flow::Return(None)))
  }

  #[inline(never)]
  pub(super) async fn exec_open_cursor<'a>(
    &mut self,
    frame_li: &[Frame<'a>],
    open: &OpenCursorStmt,
  ) -> Result<Step<'static>> {
    if self.cursor_is_open(open.name.as_str()) {
      return Err(Error::CursorAlreadyOpen(open.name.clone()));
    }
    let owner = frame_li
      .iter()
      .rev()
      .find_map(|frame| match frame {
        Frame::Block(block) => Some(block.id),
        Frame::Loop(_) => None,
      })
      .ok_or(Error::Internal("no active block frame for cursor"))?;
    let cursor = self.open_cursor_stmt(open).await?;
    self.cursor_li.push(CursorSlot {
      name: open.name.clone(),
      owner,
      cursor,
    });
    Ok(Step::Normal)
  }

  #[inline(never)]
  pub(super) async fn exec_close_cursor(&mut self, name: &str) -> Result<Step<'static>> {
    self.close_cursor(name).await?;
    Ok(Step::Normal)
  }

  #[inline(never)]
  pub(super) async fn exec_commit(&mut self) -> Result<Step<'static>> {
    self.host.commit().await?;
    Ok(Step::Normal)
  }

  #[inline(never)]
  pub(super) async fn exec_rollback(&mut self) -> Result<Step<'static>> {
    self.host.rollback().await?;
    Ok(Step::Normal)
  }

  #[inline(never)]
  pub(super) async fn exec_get_diag(&mut self, get_diag: &GetDiagStmt) -> Result<Step<'static>> {
    self.get_diag(get_diag).await?;
    Ok(Step::Normal)
  }

  #[inline(never)]
  async fn prepare_static_plan(
    &mut self,
    sql: &LocalHipStr<'static>,
    arg_li: &[OwnedDatum],
  ) -> Result<H::Plan> {
    if let Some(&plan) = self.static_plan_li.get(sql)
      && self.host.plan_valid(&plan)
    {
      return Ok(plan);
    }
    let plan = cold_stack(self.host.prepare(sql.as_str(), arg_li)).await?;
    if self.static_plan_li.len() >= MAX_STATIC_PLAN_CACHE {
      self.static_plan_li.clear();
    }
    self.static_plan_li.insert(sql.clone(), plan);
    Ok(plan)
  }

  #[inline(never)]
  pub(super) async fn exec_execute(&mut self, execute: &ExecuteStmt) -> Result<Step<'static>> {
    if execute.into_li.is_empty() {
      cold_stack(self.exec_execute_void(execute)).await
    } else {
      cold_stack(self.exec_execute_into(execute)).await
    }
  }

  #[inline(never)]
  async fn exec_execute_void(&mut self, execute: &ExecuteStmt) -> Result<Step<'static>> {
    let row_count = match &execute.source {
      SqlSource::Static(sql) => {
        let arg_li = cold_stack(self.eval_arg_li(&execute.arg_li)).await?;
        let plan = cold_stack(self.prepare_static_plan(sql, &arg_li)).await?;
        cold_stack(self.host.exec_plan(&plan, &arg_li)).await?
      }
      SqlSource::Dynamic(expr) => {
        let sql = cold_stack(self.eval_dynamic_sql(expr)).await?;
        let arg_li = cold_stack(self.eval_arg_li(&execute.arg_li)).await?;
        cold_stack(self.host.exec_sql(sql.as_str(), &arg_li)).await?
      }
    };
    self.row_count = row_count;
    self.found = row_count > 0;
    if execute.strict && row_count == 0 {
      return Err(Error::NoDataFound);
    }
    Ok(Step::Normal)
  }

  #[inline(never)]
  async fn exec_execute_into(&mut self, execute: &ExecuteStmt) -> Result<Step<'static>> {
    let mut cursor = cold_stack(self.open_source_cursor(&execute.source, &execute.arg_li)).await?;
    let row = cold_stack(cursor.next_row()).await;
    // Only `INTO STRICT` probes for a second row; a non-strict `INTO` takes
    // the first row and discards the rest.
    let extra = if execute.strict {
      match &row {
        Ok(Some(_)) => cold_stack(cursor.next_row()).await,
        _ => Ok(None),
      }
    } else {
      Ok(None)
    };
    let closed = cold_stack(self.host.close_cursor(cursor)).await;
    let row = row?;
    let extra = extra?;
    closed?;
    if execute.strict && extra.is_some() {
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
          cold_stack(self.assign_place(place, value)).await?;
        }
        self.found = true;
        self.row_count = 1;
        Ok(Step::Normal)
      }
      None if execute.strict => Err(Error::Raised(Box::new(Diagnostic::new(
        SqlState::STRICT_NO_ROW,
        "INTO clause returned no row",
      )))),
      None => {
        for place in &execute.into_li {
          cold_stack(self.assign_place(place, OwnedDatum::Null)).await?;
        }
        self.found = false;
        self.row_count = 0;
        Ok(Step::Normal)
      }
    }
  }

  #[inline(never)]
  pub(super) async fn exec_host_op(&mut self, host_op: &HostOpStmt) -> Result<Step<'static>> {
    let arg_li = cold_stack(self.eval_arg_li(&host_op.arg_li)).await?;
    let out_li = cold_stack(self.host.exec_host_op(&host_op.op, &arg_li)).await?;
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
      cold_stack(self.assign_place(place, value)).await?;
    }
    Ok(Step::Normal)
  }

  async fn eval_dynamic_sql(&mut self, expr: &RoutineExpr) -> Result<LocalHipStr<'static>> {
    match self.eval_value(expr).await? {
      OwnedDatum::Text(text) => Ok(text),
      _ => Err(Error::TypeMismatch),
    }
  }

  #[inline(never)]
  async fn open_source_cursor(
    &mut self,
    source: &SqlSource,
    arg_expr_li: &[RoutineExpr],
  ) -> Result<H::Cursor> {
    match source {
      SqlSource::Static(sql) => {
        let arg_li = cold_stack(self.eval_arg_li(arg_expr_li)).await?;
        let plan = cold_stack(self.prepare_static_plan(sql, &arg_li)).await?;
        cold_stack(self.host.open_cursor_plan(plan, &arg_li)).await
      }
      SqlSource::Dynamic(expr) => {
        let sql = cold_stack(self.eval_dynamic_sql(expr)).await?;
        let arg_li = cold_stack(self.eval_arg_li(arg_expr_li)).await?;
        cold_stack(self.host.open_cursor(sql.as_str(), &arg_li)).await
      }
    }
  }

  #[inline(never)]
  async fn open_cursor_stmt(&mut self, open: &OpenCursorStmt) -> Result<H::Cursor> {
    cold_stack(self.open_source_cursor(&open.source, &open.arg_li)).await
  }

  #[inline(never)]
  async fn return_query(&mut self, source: &SqlSource, arg_li: &[RoutineExpr]) -> Result<()> {
    let mut cursor = cold_stack(self.open_source_cursor(source, arg_li)).await?;
    let mut first_err = None;
    loop {
      if let Err(err) = self.checkpoint().await {
        first_err = Some(err);
        break;
      }
      match cold_stack(cursor.next_row()).await {
        Ok(Some(row)) => {
          if let Err(err) = self.push_output_row(row) {
            first_err = Some(err);
            break;
          }
        }
        Ok(None) => break,
        Err(err) => {
          first_err = Some(err);
          break;
        }
      }
    }
    if let Err(err) = cold_stack(self.host.close_cursor(cursor)).await {
      first_err.get_or_insert(err);
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  #[inline(never)]
  pub(super) async fn exec_raise(&mut self, raise: &RaiseStmt) -> Result<Step<'static>> {
    let mut diagnostic = if let Some(condition) = &raise.condition {
      condition.clone()
    } else if raise.format == RaiseFormat::Bare {
      return match self.diag_stack.last().cloned() {
        Some(diagnostic) => Err(Error::raised(diagnostic)),
        None => Err(Error::StackedWithoutHandler),
      };
    } else {
      let message = match &raise.message {
        Some(expr) => {
          let template = match self.eval_value(expr).await? {
            OwnedDatum::Text(text) => text,
            _ => return Err(Error::TypeMismatch),
          };
          let arg_li = self.eval_arg_li(&raise.arg_li).await?;
          format_message(template.as_str(), &arg_li)?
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
    cold_stack(self.host.emit_notice(diagnostic)).await?;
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
        DiagField::RowCount => {
          OwnedDatum::Int8(i64::try_from(self.row_count).map_err(|_| Error::ValueOutOfRange)?)
        }
        DiagField::RoutineOid => OwnedDatum::Oid(self.cfg.routine_oid),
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

  #[inline(never)]
  pub(super) async fn fetch_cursor<'a>(&mut self, fetch: &FetchCursorStmt) -> Result<Step<'a>> {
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
    let row = cold_stack(self.cursor_li[index].cursor.next_row()).await?;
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
    cold_stack(self.host.close_cursor(slot.cursor)).await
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
fn format_message(template: &str, arg_li: &[OwnedDatum]) -> Result<LocalHipStr<'static>> {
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
      return Err(Error::InvalidRaiseFormat);
    }
  }
  if index != arg_li.len() {
    return Err(Error::InvalidRaiseFormat);
  }
  out.push_str(rest);
  Ok(out)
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

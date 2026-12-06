use core::{marker::PhantomData, mem::take};

use anydb_base::OwnedDatum;
use anydb_sql_dialect::{PgDialect, SqlDialect};
use hio::sync::AbortToken;
use hipstr::LocalHipStr;

use crate::{
  Error, Result,
  diagnostic::{Diagnostic, SqlState},
  expr::{EvalPolicy, RoutineExpr, as_i64},
  host::{RoutineCursorSpi, RoutineHostSpi},
  scope::{RoutinePlace, VarScope, VarValue},
  stmt::{
    DeclareStmt, DiagField, FetchCursorStmt, ForStmt, GetDiagStmt, HandlerKind, IfBranch,
    OpenCursorStmt, RaiseFormat, RaiseLevel, RaiseStmt, RoutineBlock, RoutineStmt, SqlSource,
  },
};

/// Configuration of one routine invocation.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CallCfg {
  /// Bound arguments in declaration order.
  pub arg_li: Vec<OwnedDatum>,
  /// Whether a `SELECT ... INTO` that returns no row raises an error.
  pub strict: bool,
  /// Whether the routine runs in its own transaction.
  pub atomic: bool,
  /// Current call depth, used to enforce the recursion limit.
  pub depth: u16,
  /// Instruction budget; zero uses the VM default.
  pub instruction_budget: u64,
}

/// Result of one routine invocation.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum RoutineOutput {
  /// The routine returned no value.
  #[default]
  Void,
  /// One scalar return value.
  Scalar(OwnedDatum),
  /// One composite return value.
  Record(Vec<OwnedDatum>),
  /// A set of rows produced by `RETURN NEXT` or `RETURN QUERY`.
  Set(Vec<Vec<OwnedDatum>>),
}

/// One open cursor owned by the VM.
struct CursorSlot<C> {
  name: LocalHipStr<'static>,
  cursor: C,
}

/// One statement-level block execution.
struct BlockFrame<'a> {
  block: &'a RoutineBlock,
  decl_pc: usize,
  body_pc: usize,
  cursor_base: usize,
  diag_base: usize,
  entered: bool,
  savepoint: bool,
  in_decl: bool,
}

impl<'a> BlockFrame<'a> {
  const fn new(block: &'a RoutineBlock, cursor_base: usize, diag_base: usize) -> Self {
    Self {
      block,
      decl_pc: 0,
      body_pc: 0,
      cursor_base,
      diag_base,
      entered: false,
      savepoint: false,
      in_decl: true,
    }
  }
}

/// Runtime state of one loop.
enum LoopState<'a> {
  While {
    condition: &'a RoutineExpr,
    body: &'a RoutineBlock,
  },
  Forever {
    body: &'a RoutineBlock,
  },
  For(Box<ForState<'a>>),
}

/// Runtime state of one `FOR` loop.
struct ForState<'a> {
  var: &'a str,
  body: &'a RoutineBlock,
  started: bool,
  current: i128,
  end: i128,
  step: i128,
  slot: usize,
  scope_frame: bool,
}

/// One active loop execution.
struct LoopFrame<'a> {
  label: Option<&'a str>,
  state: LoopState<'a>,
}

/// Explicit execution frame; the interpreter never recurses on the native
/// stack, so deeply nested blocks cannot abort the process.
enum Frame<'a> {
  Block(BlockFrame<'a>),
  Loop(LoopFrame<'a>),
}

/// Non-local control flow produced by one statement.
enum Flow<'a> {
  Continue(Option<&'a str>),
  Exit(Option<&'a str>),
  Return(Option<OwnedDatum>),
}

/// Result of executing one statement.
enum Step<'a> {
  Normal,
  Flow(Flow<'a>),
  NotFound,
}

/// Interpreter for the shared procedural control-flow model.
pub struct RoutineVm<H: RoutineHostSpi, D: SqlDialect> {
  host: H,
  scope: VarScope,
  cursor_li: Vec<CursorSlot<H::Cursor>>,
  diag_stack: Vec<Diagnostic>,
  output_row_li: Vec<Vec<OwnedDatum>>,
  return_record: Option<Vec<OwnedDatum>>,
  found: bool,
  row_count: u64,
  policy: EvalPolicy,
  abort: Option<AbortToken>,
  step_cnt: u64,
  max_step_cnt: u64,
  cfg: CallCfg,
  max_frame_depth: usize,
  _dialect: PhantomData<D>,
}

impl<H: RoutineHostSpi> RoutineVm<H, PgDialect> {
  /// Creates a PostgreSQL VM over `host` with one empty root frame.
  pub fn new(host: H) -> Self {
    Self::with_dialect(host)
  }
}

impl<H: RoutineHostSpi, D: SqlDialect> RoutineVm<H, D> {
  /// Creates a VM over `host` using dialect `D` for expression semantics.
  pub fn with_dialect(host: H) -> Self {
    Self {
      host,
      scope: VarScope::new(),
      cursor_li: Vec::new(),
      diag_stack: Vec::new(),
      output_row_li: Vec::new(),
      return_record: None,
      found: false,
      row_count: 0,
      policy: EvalPolicy::for_dialect::<D>(),
      abort: None,
      step_cnt: 0,
      max_step_cnt: 0,
      cfg: CallCfg::default(),
      max_frame_depth: 0,
      _dialect: PhantomData,
    }
  }

  /// Attaches a cooperative cancellation token.
  #[must_use]
  pub fn with_abort(mut self, token: AbortToken) -> Self {
    self.abort = Some(token);
    self
  }

  /// Attaches the frozen invocation configuration.
  ///
  /// A non-zero [`CallCfg::instruction_budget`] becomes the default statement
  /// budget unless [`Self::set_instruction_budget`] overrides it afterwards.
  #[must_use]
  pub fn with_call_cfg(mut self, cfg: CallCfg) -> Self {
    if cfg.instruction_budget != 0 {
      self.max_step_cnt = cfg.instruction_budget;
    }
    self.cfg = cfg;
    self
  }

  /// Borrows the invocation configuration attached to this VM.
  pub fn call_cfg(&self) -> &CallCfg {
    &self.cfg
  }

  /// Caps the number of executed statements; `0` disables the cap.
  pub fn set_instruction_budget(&mut self, max_step_cnt: u64) {
    self.max_step_cnt = max_step_cnt;
  }

  /// Caps the number of live block and loop frames; `0` disables the cap.
  pub fn set_max_frame_depth(&mut self, max_frame_depth: usize) {
    self.max_frame_depth = max_frame_depth;
  }

  /// Maximum number of live block and loop frames; `0` means unlimited.
  pub fn max_frame_depth(&self) -> usize {
    self.max_frame_depth
  }

  /// Borrows the host.
  pub fn host(&self) -> &H {
    &self.host
  }

  /// Mutably borrows the host.
  pub fn host_mut(&mut self) -> &mut H {
    &mut self.host
  }

  /// Borrows the active variable scope.
  pub fn scope(&self) -> &VarScope {
    &self.scope
  }

  /// Mutably borrows the active variable scope.
  pub fn scope_mut(&mut self) -> &mut VarScope {
    &mut self.scope
  }

  /// Result of the last `FETCH` or DML statement.
  pub fn found(&self) -> bool {
    self.found
  }

  /// Row count reported by the last host statement.
  pub fn row_count(&self) -> u64 {
    self.row_count
  }

  /// Rows produced by `RETURN NEXT` and `RETURN QUERY`.
  pub fn output_row_li(&self) -> &[Vec<OwnedDatum>] {
    &self.output_row_li
  }

  /// Record produced by `RETURN RECORD`.
  pub fn return_record(&self) -> Option<&[OwnedDatum]> {
    self.return_record.as_deref()
  }

  /// Takes the accumulated routine output.
  pub fn take_output(&mut self) -> RoutineOutput {
    if let Some(record) = self.return_record.take() {
      return RoutineOutput::Record(record);
    }
    if !self.output_row_li.is_empty() {
      return RoutineOutput::Set(take(&mut self.output_row_li));
    }
    RoutineOutput::Void
  }

  /// Whether a cursor with `name` is open.
  pub fn cursor_is_open(&self, name: &str) -> bool {
    self.cursor_li.iter().any(|slot| slot.name == name)
  }

  /// Releases every resource the routine still owns.
  ///
  /// Cancellation, timeouts and a client disconnect call this entry so no
  /// spill file, cursor or open savepoint survives the routine.
  pub async fn cleanup(&mut self) -> Result<()> {
    while let Some(slot) = self.cursor_li.pop() {
      let _ = self.host.close_cursor(slot.cursor).await;
    }
    while self.scope.pop_frame().is_some() {}
    self.diag_stack.clear();
    self.output_row_li.clear();
    self.return_record = None;
    Ok(())
  }

  /// Runs one routine block and returns its frozen [`RoutineOutput`].
  pub async fn run(&mut self, block: &RoutineBlock) -> Result<RoutineOutput> {
    let mut frame_li = vec![Frame::Block(BlockFrame::new(
      block,
      self.cursor_li.len(),
      self.diag_stack.len(),
    ))];
    loop {
      self.checkpoint().await?;
      if self.max_frame_depth != 0 && frame_li.len() > self.max_frame_depth {
        return Err(Error::DepthLimit);
      }
      let Some(frame) = frame_li.last() else {
        return Ok(self.finish_output(None));
      };
      match frame {
        Frame::Loop(_) => self.step_loop(&mut frame_li).await?,
        Frame::Block(_) => {
          if let Some(value) = self.step_block(&mut frame_li).await? {
            return Ok(self.finish_output(value));
          }
        }
      }
    }
  }

  /// Combines a `RETURN` value with accumulated `RETURN NEXT` or record output.
  fn finish_output(&mut self, value: Option<OwnedDatum>) -> RoutineOutput {
    if let Some(record) = self.return_record.take() {
      return RoutineOutput::Record(record);
    }
    if !self.output_row_li.is_empty() {
      return RoutineOutput::Set(take(&mut self.output_row_li));
    }
    match value {
      Some(value) => RoutineOutput::Scalar(value),
      None => RoutineOutput::Void,
    }
  }

  async fn checkpoint(&mut self) -> Result<()> {
    if let Some(token) = &self.abort
      && token.is_aborted()
    {
      return Err(Error::Canceled);
    }
    self.step_cnt = self.step_cnt.saturating_add(1);
    if self.max_step_cnt != 0 && self.step_cnt > self.max_step_cnt {
      return Err(Error::DepthLimit);
    }
    self.host.checkpoint().await
  }

  /// Executes one step of the innermost block; `Some` finishes the routine.
  async fn step_block<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
  ) -> Result<Option<Option<OwnedDatum>>> {
    let need_savepoint = {
      let Some(Frame::Block(frame)) = frame_li.last_mut() else {
        return Ok(None);
      };
      if frame.entered {
        None
      } else {
        frame.entered = true;
        let need = !frame.block.handler_li.is_empty();
        frame.savepoint = need;
        Some(need)
      }
    };
    if need_savepoint == Some(true) {
      self.host.push_savepoint().await?;
    }
    let action = {
      let Some(Frame::Block(frame)) = frame_li.last_mut() else {
        return Ok(None);
      };
      if frame.decl_pc < frame.block.decl_li.len() {
        let decl: &'a DeclareStmt = &frame.block.decl_li[frame.decl_pc];
        frame.decl_pc += 1;
        BlockAction::Decl(decl)
      } else {
        frame.in_decl = false;
        if frame.body_pc < frame.block.body_li.len() {
          let stmt: &'a RoutineStmt = &frame.block.body_li[frame.body_pc];
          frame.body_pc += 1;
          BlockAction::Stmt(stmt)
        } else {
          BlockAction::Done
        }
      }
    };
    match action {
      BlockAction::Decl(decl) => {
        if let Err(err) = self.exec_decl(decl).await {
          self.handle_error(frame_li, err).await?;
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
    let value = match &decl.value {
      Some(expr) => VarValue::Scalar(self.eval_value(expr).await?),
      None => VarValue::Scalar(OwnedDatum::Null),
    };
    self.scope.declare(decl.name.clone(), value, decl.constant)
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
        let chosen = self.choose_branch(&if_stmt.branch_li).await?;
        match chosen {
          Some(body) => frame_li.push(Frame::Block(BlockFrame::new(
            body,
            self.cursor_li.len(),
            self.diag_stack.len(),
          ))),
          None => {
            if let Some(body) = &if_stmt.else_block {
              frame_li.push(Frame::Block(BlockFrame::new(
                body,
                self.cursor_li.len(),
                self.diag_stack.len(),
              )));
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
      RoutineStmt::ReturnNext(expr) => {
        let value = self.eval_value(expr).await?;
        self.output_row_li.push(vec![value]);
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
        Ok(Step::Normal)
      }
      RoutineStmt::Raise(raise) => self.exec_raise(raise).await,
      RoutineStmt::Rethrow => match self.diag_stack.pop() {
        Some(diagnostic) => Err(Error::raised(diagnostic)),
        None => Err(Error::raised(Diagnostic::new(
          "XX000",
          "no stacked diagnostic to re-raise",
        ))),
      },
      RoutineStmt::Execute(execute) => {
        let sql = self.resolve_source(&execute.source).await?;
        if execute.into_li.is_empty() {
          let arg_li = self.eval_arg_li(&execute.arg_li).await?;
          self.row_count = self.host.exec_sql(sql.as_str(), &arg_li).await?;
          self.found = self.row_count > 0;
          return Ok(Step::Normal);
        }
        let arg_li = self.eval_arg_li(&execute.arg_li).await?;
        let mut cursor = self.host.open_cursor(sql.as_str(), &arg_li).await?;
        let row = cursor.next_row().await?;
        let _ = self.host.close_cursor(cursor).await;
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
            self.found = false;
            self.row_count = 0;
            Ok(Step::Normal)
          }
        }
      }
      RoutineStmt::OpenCursor(open) => {
        if self.cursor_is_open(open.name.as_str()) {
          return Err(Error::CursorAlreadyOpen(open.name.clone()));
        }
        let cursor = self.open_cursor_stmt(open).await?;
        self.cursor_li.push(CursorSlot {
          name: open.name.clone(),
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
        frame_li.push(Frame::Block(BlockFrame::new(
          block,
          self.cursor_li.len(),
          self.diag_stack.len(),
        )));
        Ok(Step::Normal)
      }
    }
  }

  async fn eval_value(&mut self, expr: &RoutineExpr) -> Result<OwnedDatum> {
    match expr {
      RoutineExpr::HostExpr(host_expr) => self.host.eval_expr(host_expr).await,
      RoutineExpr::Found => Ok(OwnedDatum::Bool(self.found)),
      _ => expr.eval_with(&self.scope, self.policy, 0),
    }
  }

  async fn eval_arg_li(&mut self, arg_li: &[RoutineExpr]) -> Result<Vec<OwnedDatum>> {
    let mut out = Vec::with_capacity(arg_li.len());
    for expr in arg_li {
      out.push(self.eval_value(expr).await?);
    }
    Ok(out)
  }

  async fn eval_condition(&mut self, condition: &RoutineExpr) -> Result<bool> {
    match self.eval_value(condition).await? {
      OwnedDatum::Bool(flag) => Ok(flag),
      OwnedDatum::Null => Ok(false),
      _ => Err(Error::NotBoolean),
    }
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
        let position = field
          .parse::<usize>()
          .ok()
          .and_then(|pos| pos.checked_sub(1))
          .ok_or(Error::BadPlace)?;
        self.assign_element(name, position, value)
      }
      RoutinePlace::Index { base, index } => {
        let RoutinePlace::Variable(name) = base.as_ref() else {
          return Err(Error::BadPlace);
        };
        let position = as_i64(&self.eval_value(index).await?)?;
        let position = usize::try_from(position).map_err(|_| Error::BadPlace)?;
        self.assign_element(name, position, value)
      }
    }
  }

  fn assign_element(&mut self, name: &str, position: usize, value: OwnedDatum) -> Result<()> {
    self.scope.check_assignable(name)?;
    let Some(slot) = self.scope.lookup_mut(name) else {
      return Err(Error::UndefinedVar(LocalHipStr::from(name.to_owned())));
    };
    match &mut slot.value {
      VarValue::Record(item_li) | VarValue::Array(item_li) => {
        *item_li.get_mut(position).ok_or(Error::BadPlace)? = value;
        Ok(())
      }
      VarValue::Scalar(_) => Err(Error::NotScalar),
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
    loop {
      let Some(row) = cursor.next_row().await? else {
        break;
      };
      self.output_row_li.push(row);
    }
    self.host.close_cursor(cursor).await
  }

  async fn exec_raise<'a>(&mut self, raise: &RaiseStmt) -> Result<Step<'a>> {
    let diagnostic = if let Some(condition) = &raise.condition {
      condition.clone()
    } else if raise.format == RaiseFormat::Bare {
      return match self.diag_stack.pop() {
        Some(diagnostic) => Err(Error::raised(diagnostic)),
        None => Err(Error::raised(Diagnostic::new(
          "XX000",
          "no stacked diagnostic to re-raise",
        ))),
      };
    } else {
      let message = match &raise.message {
        Some(expr) => match self.eval_value(expr).await? {
          OwnedDatum::Text(text) => text,
          _ => LocalHipStr::from("raised condition"),
        },
        None => LocalHipStr::from("raised condition"),
      };
      Diagnostic::new("P0001", message)
    };
    if raise.level == RaiseLevel::Exception {
      return Err(Error::raised(diagnostic));
    }
    self.host.emit_notice(diagnostic).await?;
    Ok(Step::Normal)
  }

  async fn get_diag(&mut self, get_diag: &GetDiagStmt) -> Result<()> {
    let diagnostic = self
      .diag_stack
      .last()
      .cloned()
      .unwrap_or_else(|| Diagnostic::new("00000", "successful completion"));
    for (field, target) in &get_diag.item_li {
      let value = match field {
        DiagField::RowCount => OwnedDatum::Int8(i64::try_from(self.row_count).unwrap_or(i64::MAX)),
        DiagField::RoutineOid => OwnedDatum::Oid(0),
        DiagField::MessageText => OwnedDatum::Text(diagnostic.message.clone()),
        DiagField::SqlState => OwnedDatum::Text(LocalHipStr::from(diagnostic.sqlstate.to_string())),
        DiagField::ColumnName => optional_text(diagnostic.column_name.clone()),
        DiagField::ConstraintName => optional_text(diagnostic.constraint_name.clone()),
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
    if step == 0 {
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
        current: i128::from(from),
        end: i128::from(to),
        step,
        slot: 0,
        scope_frame: false,
      })),
    }));
    Ok(())
  }

  async fn step_loop<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<()> {
    let Some(Frame::Loop(mut frame)) = frame_li.pop() else {
      return Ok(());
    };
    let mut push_body = None;
    let mut keep_loop = true;
    let mut deferred_err = None;
    match &mut frame.state {
      LoopState::While { condition, body } => {
        let condition = *condition;
        let body = *body;
        match self.eval_condition(condition).await {
          Ok(true) => push_body = Some(body),
          Ok(false) => keep_loop = false,
          Err(err) => deferred_err = Some(err),
        }
      }
      LoopState::Forever { body } => push_body = Some(*body),
      LoopState::For(state) => {
        if !state.started {
          state.started = true;
          let start = i64::try_from(state.current).map_err(|_| Error::ValueOutOfRange)?;
          self.scope.push_frame();
          state.scope_frame = true;
          self.scope.declare(
            state.var.to_owned(),
            VarValue::Scalar(OwnedDatum::Int8(start)),
            false,
          )?;
          state.slot = self.scope.slot_of(state.var).unwrap_or(0);
        }
        let proceed = if state.step > 0 {
          state.current <= state.end
        } else {
          state.current >= state.end
        };
        if !proceed {
          keep_loop = false;
          if state.scope_frame {
            self.scope.pop_frame();
          }
        } else {
          let value = i64::try_from(state.current).map_err(|_| Error::ValueOutOfRange)?;
          self
            .scope
            .assign_slot(state.slot, VarValue::Scalar(OwnedDatum::Int8(value)));
          push_body = Some(state.body);
          state.current = state.current.saturating_add(state.step);
        }
      }
    }
    if keep_loop {
      frame_li.push(Frame::Loop(frame));
    }
    if let Some(body) = push_body {
      frame_li.push(Frame::Block(BlockFrame::new(
        body,
        self.cursor_li.len(),
        self.diag_stack.len(),
      )));
    }
    if let Some(err) = deferred_err {
      self.handle_error(frame_li, err).await?;
    }
    Ok(())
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

  /// Applies a normal control-flow transfer.
  async fn handle_flow<'a>(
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
          return Err(match label {
            Some(label) => Error::UndefinedLabel(LocalHipStr::from(label.to_owned())),
            None => Error::ControlOutsideLoop,
          });
        };
        while frame_li.len() > target + 1 {
          self.release_one(frame_li).await?;
        }
        Ok(None)
      }
      Flow::Exit(label) => {
        let Some(target) = find_target(frame_li, label, false) else {
          return Err(match label {
            Some(label) => Error::UndefinedLabel(LocalHipStr::from(label.to_owned())),
            None => Error::ControlOutsideLoop,
          });
        };
        while frame_li.len() > target {
          self.release_one(frame_li).await?;
        }
        Ok(None)
      }
    }
  }

  /// Dispatches a condition without an error value (cursor `NOT FOUND`).
  async fn dispatch_condition<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
    state: SqlState,
  ) -> Result<()> {
    let handled = {
      let Some(Frame::Block(frame)) = frame_li.last_mut() else {
        return Ok(());
      };
      if frame.in_decl {
        return Ok(());
      }
      let Some(pos) = frame
        .block
        .handler_li
        .iter()
        .position(|handler| handler.when.matches(state))
      else {
        return Ok(());
      };
      let handler = &frame.block.handler_li[pos];
      let exit = matches!(handler.kind, HandlerKind::Exit);
      let body = handler.body.as_ref();
      if exit {
        frame.body_pc = frame.block.body_li.len();
        frame.decl_pc = frame.block.decl_li.len();
      }
      body
    };
    let diag_base = self.diag_stack.len();
    self
      .diag_stack
      .push(Diagnostic::new("02000", "query returned no rows"));
    frame_li.push(Frame::Block(BlockFrame::new(
      handled,
      self.cursor_li.len(),
      diag_base,
    )));
    Ok(())
  }

  /// Routes an error to the nearest matching handler, or propagates it.
  async fn handle_error<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>, err: Error) -> Result<()> {
    let state = err.sqlstate().unwrap_or(SqlState::UNKNOWN);
    loop {
      let Some(Frame::Block(frame)) = frame_li.last() else {
        if frame_li.is_empty() {
          return Err(err);
        }
        self.rollback_one(frame_li).await?;
        continue;
      };
      if !frame.in_decl
        && let Some(pos) = frame
          .block
          .handler_li
          .iter()
          .position(|handler| handler.when.matches(state))
      {
        let handler = &frame.block.handler_li[pos];
        let exit = matches!(handler.kind, HandlerKind::Exit);
        let body = handler.body.as_ref();
        let cursor_base = frame.cursor_base;
        let need_rollback = frame.savepoint;
        if need_rollback {
          self.host.rollback_savepoint().await?;
        }
        if let Some(Frame::Block(frame)) = frame_li.last_mut() {
          frame.savepoint = false;
          if exit {
            frame.body_pc = frame.block.body_li.len();
            frame.decl_pc = frame.block.decl_li.len();
          }
        }
        self.close_cursors_from(cursor_base).await?;
        let diag_base = self.diag_stack.len();
        self.diag_stack.push(diagnostic_of(&err));
        frame_li.push(Frame::Block(BlockFrame::new(
          body,
          self.cursor_li.len(),
          diag_base,
        )));
        return Ok(());
      }
      self.rollback_one(frame_li).await?;
    }
  }

  async fn finish_block<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<()> {
    let Some(Frame::Block(frame)) = frame_li.pop() else {
      return Ok(());
    };
    if frame.savepoint {
      self.host.release_savepoint().await?;
    }
    self.close_cursors_from(frame.cursor_base).await?;
    self.diag_stack.truncate(frame.diag_base);
    Ok(())
  }

  /// Pops one frame on a normal control transfer.
  async fn release_one<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<()> {
    match frame_li.pop() {
      Some(Frame::Block(frame)) => {
        if frame.savepoint {
          self.host.release_savepoint().await?;
        }
        self.close_cursors_from(frame.cursor_base).await?;
        self.diag_stack.truncate(frame.diag_base);
      }
      Some(Frame::Loop(frame)) => self.pop_loop_scope(&frame),
      None => {}
    }
    Ok(())
  }

  /// Pops one frame while unwinding an error.
  async fn rollback_one<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<()> {
    match frame_li.pop() {
      Some(Frame::Block(frame)) => {
        if frame.savepoint {
          self.host.rollback_savepoint().await?;
        }
        self.close_cursors_from(frame.cursor_base).await?;
      }
      Some(Frame::Loop(frame)) => self.pop_loop_scope(&frame),
      None => {}
    }
    Ok(())
  }

  fn pop_loop_scope(&mut self, frame: &LoopFrame<'_>) {
    if let LoopState::For(state) = &frame.state
      && state.scope_frame
    {
      self.scope.pop_frame();
    }
  }

  async fn close_cursors_from(&mut self, base: usize) -> Result<()> {
    while self.cursor_li.len() > base {
      let Some(slot) = self.cursor_li.pop() else {
        break;
      };
      self.host.close_cursor(slot.cursor).await?;
    }
    Ok(())
  }
}

/// Action selected for the innermost block on one interpreter step.
enum BlockAction<'a> {
  Decl(&'a DeclareStmt),
  Stmt(&'a RoutineStmt),
  Done,
}

/// Finds the target frame for `EXIT` or `CONTINUE`.
fn find_target<'a>(
  frame_li: &[Frame<'a>],
  label: Option<&str>,
  continue_only: bool,
) -> Option<usize> {
  for (index, frame) in frame_li.iter().enumerate().rev() {
    match frame {
      Frame::Loop(loop_frame) => {
        if label.is_none() || loop_frame.label == label {
          return Some(index);
        }
      }
      Frame::Block(block_frame) => {
        if continue_only {
          continue;
        }
        if let Some(label) = label
          && block_frame.block.label.as_deref() == Some(label)
        {
          return Some(index);
        }
      }
    }
  }
  None
}

fn optional_text(value: Option<LocalHipStr<'static>>) -> OwnedDatum {
  value.map_or(OwnedDatum::Null, OwnedDatum::Text)
}

fn diagnostic_of(err: &Error) -> Diagnostic {
  match err {
    Error::Raised(diag) | Error::Host(diag) => (**diag).clone(),
    other => {
      let sqlstate = other.sqlstate().unwrap_or(SqlState::UNKNOWN).to_string();
      Diagnostic::new(&sqlstate, other.to_string())
    }
  }
}

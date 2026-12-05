use core::marker::PhantomData;

use anydb_base::OwnedDatum;
use anydb_sql_dialect::{PgDialect, SqlDialect};
use hio::sync::AbortToken;
use hipstr::LocalHipStr;

use crate::{
  Error, Result,
  diagnostic::{Diagnostic, SqlState},
  expr::{EvalPolicy, RoutineExpr, as_i64},
  host::{RoutineCursorSpi, RoutineHostSpi},
  scope::VarScope,
  stmt::{DeclareStmt, ForStmt, HandlerKind, IfBranch, RoutineBlock, RoutineStmt},
};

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
  For(ForState<'a>),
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
pub struct RoutineVm<H: RoutineHostSpi, D: SqlDialect = PgDialect> {
  host: H,
  scope: VarScope,
  cursor_li: Vec<CursorSlot<H::Cursor>>,
  diag_stack: Vec<Diagnostic>,
  found: bool,
  row_count: u64,
  policy: EvalPolicy,
  abort: Option<AbortToken>,
  step_cnt: u64,
  max_step_cnt: u64,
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
      found: false,
      row_count: 0,
      policy: EvalPolicy::for_dialect::<D>(),
      abort: None,
      step_cnt: 0,
      max_step_cnt: 0,
      _dialect: PhantomData,
    }
  }

  /// Attaches a cooperative cancellation token.
  #[must_use]
  pub fn with_abort(mut self, token: AbortToken) -> Self {
    self.abort = Some(token);
    self
  }

  /// Caps the number of executed statements; `0` disables the cap.
  pub fn set_instruction_budget(&mut self, max_step_cnt: u64) {
    self.max_step_cnt = max_step_cnt;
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

  /// Whether a cursor with `name` is open.
  pub fn cursor_is_open(&self, name: &str) -> bool {
    self.cursor_li.iter().any(|slot| slot.name == name)
  }

  /// Runs one routine block and returns its `RETURN` value.
  pub async fn run(&mut self, block: &RoutineBlock) -> Result<Option<OwnedDatum>> {
    let mut frame_li = vec![Frame::Block(BlockFrame::new(
      block,
      self.cursor_li.len(),
      self.diag_stack.len(),
    ))];
    loop {
      self.checkpoint().await?;
      let Some(frame) = frame_li.last() else {
        return Ok(None);
      };
      match frame {
        Frame::Loop(_) => self.step_loop(&mut frame_li).await?,
        Frame::Block(_) => {
          if let Some(value) = self.step_block(&mut frame_li).await? {
            return Ok(value);
          }
        }
      }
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
        if let Err(err) = self.exec_decl(decl) {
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

  fn exec_decl(&mut self, decl: &DeclareStmt) -> Result<()> {
    let value = match &decl.value {
      Some(expr) => expr.eval_with(&self.scope, self.policy, 0)?,
      None => OwnedDatum::Null,
    };
    self.scope.declare(decl.name.clone(), value, decl.constant)
  }

  async fn exec_stmt<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
    stmt: &'a RoutineStmt,
  ) -> Result<Step<'a>> {
    match stmt {
      RoutineStmt::Assign { name, value } => {
        let value = value.eval_with(&self.scope, self.policy, 0)?;
        self.scope.assign(name.as_str(), value)?;
        Ok(Step::Normal)
      }
      RoutineStmt::If {
        branch_li,
        else_block,
      } => {
        let chosen = self.choose_branch(branch_li)?;
        match chosen {
          Some(body) => frame_li.push(Frame::Block(BlockFrame::new(
            body,
            self.cursor_li.len(),
            self.diag_stack.len(),
          ))),
          None => {
            if let Some(body) = else_block {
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
      RoutineStmt::While {
        label,
        condition,
        body,
      } => {
        frame_li.push(Frame::Loop(LoopFrame {
          label: label.as_deref(),
          state: LoopState::While { condition, body },
        }));
        Ok(Step::Normal)
      }
      RoutineStmt::Loop { label, body } => {
        frame_li.push(Frame::Loop(LoopFrame {
          label: label.as_deref(),
          state: LoopState::Forever { body },
        }));
        Ok(Step::Normal)
      }
      RoutineStmt::For(for_stmt) => {
        self.push_for(frame_li, for_stmt)?;
        Ok(Step::Normal)
      }
      RoutineStmt::Exit { label } => Ok(Step::Flow(Flow::Exit(label.as_deref()))),
      RoutineStmt::Continue { label } => Ok(Step::Flow(Flow::Continue(label.as_deref()))),
      RoutineStmt::Return { value } => {
        let value = match value {
          Some(expr) => Some(expr.eval_with(&self.scope, self.policy, 0)?),
          None => None,
        };
        Ok(Step::Flow(Flow::Return(value)))
      }
      RoutineStmt::Raise(diagnostic) => Err(Error::raised(diagnostic.clone())),
      RoutineStmt::Rethrow => match self.diag_stack.pop() {
        Some(diagnostic) => Err(Error::raised(diagnostic)),
        None => Err(Error::raised(Diagnostic::new(
          "XX000",
          "no stacked diagnostic to re-raise",
        ))),
      },
      RoutineStmt::Execute { sql, arg_li } => {
        let arg_li = self.eval_arg_li(arg_li)?;
        self.row_count = self.host.exec_sql(sql.as_str(), &arg_li).await?;
        self.found = self.row_count > 0;
        Ok(Step::Normal)
      }
      RoutineStmt::OpenCursor { name, sql, arg_li } => {
        if self.cursor_is_open(name.as_str()) {
          return Err(Error::CursorAlreadyOpen(name.clone()));
        }
        let arg_li = self.eval_arg_li(arg_li)?;
        let cursor = self.host.open_cursor(sql.as_str(), &arg_li).await?;
        self.cursor_li.push(CursorSlot {
          name: name.clone(),
          cursor,
        });
        Ok(Step::Normal)
      }
      RoutineStmt::FetchCursor { name, into_li } => self.fetch_cursor(name, into_li).await,
      RoutineStmt::CloseCursor { name } => {
        self.close_cursor(name).await?;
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

  fn choose_branch<'a>(&mut self, branch_li: &'a [IfBranch]) -> Result<Option<&'a RoutineBlock>> {
    for branch in branch_li {
      if self.eval_condition(&branch.condition)? {
        return Ok(Some(&branch.body));
      }
    }
    Ok(None)
  }

  fn push_for<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>, for_stmt: &'a ForStmt) -> Result<()> {
    let from = as_i64(&for_stmt.from.eval_with(&self.scope, self.policy, 0)?)?;
    let to = as_i64(&for_stmt.to.eval_with(&self.scope, self.policy, 0)?)?;
    let step = match &for_stmt.step {
      Some(expr) => as_i64(&expr.eval_with(&self.scope, self.policy, 0)?)?,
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
      state: LoopState::For(ForState {
        var: for_stmt.var.as_str(),
        body: for_stmt.body.as_ref(),
        started: false,
        current: i128::from(from),
        end: i128::from(to),
        step,
        slot: 0,
        scope_frame: false,
      }),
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
        match self.eval_condition(condition) {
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
          self
            .scope
            .declare(state.var.to_owned(), OwnedDatum::Int8(start), false)?;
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
          self.scope.assign_slot(state.slot, OwnedDatum::Int8(value));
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

  async fn fetch_cursor<'a>(
    &mut self,
    name: &str,
    into_li: &[LocalHipStr<'static>],
  ) -> Result<Step<'a>> {
    let index = self
      .cursor_li
      .iter()
      .position(|slot| slot.name == name)
      .ok_or_else(|| Error::UndefinedCursor(LocalHipStr::from(name.to_owned())))?;
    for target in into_li {
      self.scope.check_assignable(target.as_str())?;
    }
    let row = self.cursor_li[index].cursor.next_row().await?;
    match row {
      Some(row) => {
        if row.len() != into_li.len() {
          return Err(Error::RowWidth {
            got: row.len(),
            want: into_li.len(),
          });
        }
        for (target, value) in into_li.iter().zip(row) {
          self.scope.assign(target.as_str(), value)?;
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

  fn eval_arg_li(&self, arg_li: &[RoutineExpr]) -> Result<Vec<OwnedDatum>> {
    arg_li
      .iter()
      .map(|expr| expr.eval_with(&self.scope, self.policy, 0))
      .collect()
  }

  fn eval_condition(&self, condition: &RoutineExpr) -> Result<bool> {
    match condition.eval_with(&self.scope, self.policy, 0)? {
      OwnedDatum::Bool(flag) => Ok(flag),
      OwnedDatum::Null => Ok(false),
      _ => Err(Error::NotBoolean),
    }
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

fn diagnostic_of(err: &Error) -> Diagnostic {
  match err {
    Error::Raised(diag) | Error::Host(diag) => (**diag).clone(),
    other => Diagnostic {
      sqlstate: other.sqlstate().unwrap_or(SqlState::UNKNOWN),
      message: LocalHipStr::from(other.to_string()),
    },
  }
}

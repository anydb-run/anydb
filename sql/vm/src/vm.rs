use anydb_base::OwnedDatum;

use crate::{
  Error, Result,
  expr::{RoutineExpr, as_i64},
  host::{RoutineCursorSpi, RoutineHostSpi},
  scope::VarScope,
  stmt::{IfBranch, RoutineBlock, RoutineFlow, RoutineStmt},
};

/// One open cursor owned by the VM.
struct CursorSlot<C> {
  name: String,
  cursor: C,
}

/// Outcome of feeding a loop body's flow into the enclosing loop.
enum LoopStep {
  Next,
  Break,
  Propagate(RoutineFlow),
}

fn loop_step(flow: RoutineFlow, label: Option<&str>) -> LoopStep {
  match flow {
    RoutineFlow::Normal | RoutineFlow::Continue(None) => LoopStep::Next,
    RoutineFlow::Exit(None) => LoopStep::Break,
    RoutineFlow::Continue(Some(target)) if label == Some(target.as_str()) => LoopStep::Next,
    RoutineFlow::Exit(Some(target)) if label == Some(target.as_str()) => LoopStep::Break,
    other => LoopStep::Propagate(other),
  }
}

/// Interpreter for the shared procedural control-flow model.
///
/// The VM owns variable frames, labelled loops, exception dispatch and cursor
/// handles. The host owns SQL execution and transaction side effects, reaching
/// it only through [`RoutineHostSpi`].
pub struct RoutineVm<H: RoutineHostSpi> {
  host: H,
  scope: VarScope,
  cursor_li: Vec<CursorSlot<H::Cursor>>,
  found: bool,
  row_count: u64,
}

impl<H: RoutineHostSpi> RoutineVm<H> {
  /// Creates a VM over `host` with one empty root frame.
  pub fn new(host: H) -> Self {
    Self {
      host,
      scope: VarScope::new(),
      cursor_li: Vec::new(),
      found: false,
      row_count: 0,
    }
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

  /// Result of the last `FETCH` or `SELECT INTO` host call.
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
  pub fn run(&mut self, block: &RoutineBlock) -> Result<Option<OwnedDatum>> {
    match self.run_block(block)? {
      RoutineFlow::Normal | RoutineFlow::Return(None) => Ok(None),
      RoutineFlow::Return(Some(value)) => Ok(Some(value)),
      RoutineFlow::Exit(Some(label)) | RoutineFlow::Continue(Some(label)) => {
        Err(Error::UndefinedLabel(label))
      }
      RoutineFlow::Exit(None) | RoutineFlow::Continue(None) => Err(Error::ControlOutsideLoop),
    }
  }

  fn run_block(&mut self, block: &RoutineBlock) -> Result<RoutineFlow> {
    self.scope.push_frame();
    let error = match self.run_stmt_li(&block.body_li) {
      Ok(flow) => {
        self.scope.pop_frame();
        return Ok(flow);
      }
      Err(error) => error,
    };
    let handler_index = error.sqlstate().and_then(|sqlstate| {
      block
        .handler_li
        .iter()
        .position(|handler| handler.when.matches(sqlstate))
    });
    let result = match handler_index {
      // Keep the block frame alive so the handler can read block variables.
      Some(index) => self.run_block(&block.handler_li[index].body),
      None => Err(error),
    };
    self.scope.pop_frame();
    result
  }

  fn run_stmt_li(&mut self, stmt_li: &[RoutineStmt]) -> Result<RoutineFlow> {
    for stmt in stmt_li {
      let flow = self.run_stmt(stmt)?;
      if !matches!(flow, RoutineFlow::Normal) {
        return Ok(flow);
      }
    }
    Ok(RoutineFlow::Normal)
  }

  fn run_stmt(&mut self, stmt: &RoutineStmt) -> Result<RoutineFlow> {
    match stmt {
      RoutineStmt::Declare {
        name,
        value,
        constant,
      } => {
        let value = match value {
          Some(expr) => expr.eval(&self.scope)?,
          None => OwnedDatum::Null,
        };
        self.scope.declare(name.clone(), value, *constant)?;
      }
      RoutineStmt::Assign { name, value } => {
        let value = value.eval(&self.scope)?;
        self.scope.assign(name, value)?;
      }
      RoutineStmt::If {
        branch_li,
        else_block,
      } => {
        let flow = self.run_if(branch_li, else_block.as_deref())?;
        return Ok(flow);
      }
      RoutineStmt::While {
        label,
        condition,
        body,
      } => {
        let flow = self.run_while(label.as_deref(), condition, body)?;
        return Ok(flow);
      }
      RoutineStmt::Loop { label, body } => {
        let flow = self.run_loop(label.as_deref(), body)?;
        return Ok(flow);
      }
      RoutineStmt::For {
        label,
        var,
        from,
        to,
        body,
      } => {
        let flow = self.run_for(label.as_deref(), var, from, to, body)?;
        return Ok(flow);
      }
      RoutineStmt::Exit { label } => return Ok(RoutineFlow::Exit(label.clone())),
      RoutineStmt::Continue { label } => return Ok(RoutineFlow::Continue(label.clone())),
      RoutineStmt::Return { value } => {
        let value = match value {
          Some(expr) => Some(expr.eval(&self.scope)?),
          None => None,
        };
        return Ok(RoutineFlow::Return(value));
      }
      RoutineStmt::Raise(diagnostic) => return Err(Error::Raised(diagnostic.clone())),
      RoutineStmt::Execute { sql, arg_li } => {
        let arg_li = self.eval_arg_li(arg_li)?;
        self.row_count = self.host.exec_sql(sql, &arg_li)?;
      }
      RoutineStmt::OpenCursor { name, sql, arg_li } => {
        if self.cursor_is_open(name) {
          return Err(Error::CursorAlreadyOpen(name.clone()));
        }
        let arg_li = self.eval_arg_li(arg_li)?;
        let cursor = self.host.open_cursor(sql, &arg_li)?;
        self.cursor_li.push(CursorSlot {
          name: name.clone(),
          cursor,
        });
      }
      RoutineStmt::FetchCursor { name, into_li } => self.fetch_cursor(name, into_li)?,
      RoutineStmt::CloseCursor { name } => self.close_cursor(name)?,
      RoutineStmt::Block(block) => {
        let flow = self.run_block(block)?;
        return Ok(flow);
      }
    }
    Ok(RoutineFlow::Normal)
  }

  fn run_if(
    &mut self,
    branch_li: &[IfBranch],
    else_block: Option<&RoutineBlock>,
  ) -> Result<RoutineFlow> {
    for branch in branch_li {
      if self.eval_condition(&branch.condition)? {
        return self.run_block(&branch.body);
      }
    }
    match else_block {
      Some(block) => self.run_block(block),
      None => Ok(RoutineFlow::Normal),
    }
  }

  fn run_while(
    &mut self,
    label: Option<&str>,
    condition: &RoutineExpr,
    body: &RoutineBlock,
  ) -> Result<RoutineFlow> {
    while self.eval_condition(condition)? {
      let flow = self.run_block(body)?;
      match loop_step(flow, label) {
        LoopStep::Next => {}
        LoopStep::Break => break,
        LoopStep::Propagate(flow) => return Ok(flow),
      }
    }
    Ok(RoutineFlow::Normal)
  }

  fn run_loop(&mut self, label: Option<&str>, body: &RoutineBlock) -> Result<RoutineFlow> {
    loop {
      let flow = self.run_block(body)?;
      match loop_step(flow, label) {
        LoopStep::Next => {}
        LoopStep::Break => break,
        LoopStep::Propagate(flow) => return Ok(flow),
      }
    }
    Ok(RoutineFlow::Normal)
  }

  fn run_for(
    &mut self,
    label: Option<&str>,
    var: &str,
    from: &RoutineExpr,
    to: &RoutineExpr,
    body: &RoutineBlock,
  ) -> Result<RoutineFlow> {
    let mut value = as_i64(&from.eval(&self.scope)?).ok_or(Error::ValueOutOfRange)?;
    let end = as_i64(&to.eval(&self.scope)?).ok_or(Error::ValueOutOfRange)?;
    while value <= end {
      self.scope.push_frame();
      let result = self
        .scope
        .declare(var, OwnedDatum::Int8(value), false)
        .and_then(|()| self.run_block(body));
      self.scope.pop_frame();
      let flow = result?;
      match loop_step(flow, label) {
        LoopStep::Next => {}
        LoopStep::Break => break,
        LoopStep::Propagate(flow) => return Ok(flow),
      }
      value = value.checked_add(1).ok_or(Error::Overflow)?;
    }
    Ok(RoutineFlow::Normal)
  }

  fn fetch_cursor(&mut self, name: &str, into_li: &[String]) -> Result<()> {
    let index = self
      .cursor_li
      .iter()
      .position(|slot| slot.name == name)
      .ok_or_else(|| Error::UndefinedCursor(name.to_owned()))?;
    let row = self.cursor_li[index].cursor.next_row()?;
    match row {
      Some(row) => {
        if row.len() != into_li.len() {
          return Err(Error::RowWidth {
            got: row.len(),
            want: into_li.len(),
          });
        }
        for (target, value) in into_li.iter().zip(row) {
          self.scope.assign(target, value)?;
        }
        self.found = true;
      }
      None => self.found = false,
    }
    Ok(())
  }

  fn close_cursor(&mut self, name: &str) -> Result<()> {
    let index = self
      .cursor_li
      .iter()
      .position(|slot| slot.name == name)
      .ok_or_else(|| Error::UndefinedCursor(name.to_owned()))?;
    let slot = self.cursor_li.swap_remove(index);
    self.host.close_cursor(slot.cursor)
  }

  fn eval_arg_li(&self, arg_li: &[RoutineExpr]) -> Result<Vec<OwnedDatum>> {
    arg_li.iter().map(|expr| expr.eval(&self.scope)).collect()
  }

  fn eval_condition(&self, condition: &RoutineExpr) -> Result<bool> {
    match condition.eval(&self.scope)? {
      OwnedDatum::Bool(flag) => Ok(flag),
      OwnedDatum::Null => Ok(false),
      _ => Err(Error::NotBoolean),
    }
  }
}

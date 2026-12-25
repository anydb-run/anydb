use core::{marker::PhantomData, mem::take};
use std::collections::BTreeMap;

use anydb_base::OwnedDatum;
use anydb_sql_dialect::{PgDialect, SqlDialect};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use crate::{
  Error, Result,
  diagnostic::Diagnostic,
  expr::EvalPolicy,
  host::RoutineHostSpi,
  scope::VarScope,
  stmt::{RoutineBlock, TriggerImage},
};

mod eval;
mod frame;
mod loop_;
mod stmt;
mod stmt_op;
mod unwind;

use frame::{BlockFrame, CursorSlot, Frame, FrameId};

/// Default maximum number of live block and loop frames.
pub const DEFAULT_MAX_FRAME_DEPTH: usize = 256;

/// Default number of statements one invocation may execute.
pub const DEFAULT_INSTRUCTION_BUDGET: u64 = 10_000_000;

/// Default maximum nested routine call depth.
pub const DEFAULT_MAX_CALL_DEPTH: u16 = 64;

/// Default maximum number of rows one invocation may return.
pub const DEFAULT_MAX_OUTPUT_ROW: usize = 1_000_000;

/// Maximum number of prepared static-SQL handles cached per VM invocation.
const MAX_STATIC_PLAN_CACHE: usize = 256;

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
  /// OID reported by `GET DIAGNOSTICS ... ROUTINE_OID`.
  pub routine_oid: u32,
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
  /// A trigger returned the rewritten `NEW` row.
  TriggerNew,
  /// A trigger returned the unchanged `OLD` row.
  TriggerOld,
}

/// Interpreter for the shared procedural control-flow model.
pub struct RoutineVm<H: RoutineHostSpi, D: SqlDialect> {
  host: H,
  scope: VarScope,
  cursor_li: Vec<CursorSlot<H::Cursor>>,
  diag_stack: Vec<Diagnostic>,
  output_row_li: Vec<Vec<OwnedDatum>>,
  return_record: Option<Vec<OwnedDatum>>,
  trigger_image: Option<TriggerImage>,
  found: bool,
  row_count: u64,
  policy: EvalPolicy,
  abort: Option<AbortToken>,
  step_cnt: u64,
  max_step_cnt: u64,
  max_output_row: usize,
  cfg: CallCfg,
  max_frame_depth: usize,
  savepoint_cnt: usize,
  next_frame_id: u64,
  static_plan_li: BTreeMap<LocalHipStr<'static>, H::Plan>,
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
      trigger_image: None,
      found: false,
      row_count: 0,
      policy: EvalPolicy::for_dialect::<D>(),
      abort: None,
      step_cnt: 0,
      max_step_cnt: DEFAULT_INSTRUCTION_BUDGET,
      max_output_row: DEFAULT_MAX_OUTPUT_ROW,
      cfg: CallCfg::default(),
      max_frame_depth: DEFAULT_MAX_FRAME_DEPTH,
      savepoint_cnt: 0,
      next_frame_id: 0,
      static_plan_li: BTreeMap::new(),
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

  /// Caps the number of rows returned by the routine; `0` disables the cap.
  pub fn set_max_output_row(&mut self, max_output_row: usize) {
    self.max_output_row = max_output_row;
  }

  /// Maximum number of live block and loop frames; `0` means unlimited.
  pub fn max_frame_depth(&self) -> usize {
    self.max_frame_depth
  }

  /// Maximum number of returned rows; `0` means unlimited.
  pub fn max_output_row(&self) -> usize {
    self.max_output_row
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
    if let Some(image) = self.trigger_image.take() {
      return match image {
        TriggerImage::New => RoutineOutput::TriggerNew,
        TriggerImage::Old => RoutineOutput::TriggerOld,
      };
    }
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
  /// cursor, savepoint or lexical frame survives the routine.
  pub async fn cleanup(&mut self) -> Result<()> {
    let mut first_err = None;
    while let Some(slot) = self.cursor_li.pop() {
      if let Err(err) = self.host.close_cursor(slot.cursor).await {
        first_err.get_or_insert(err);
      }
    }
    while self.savepoint_cnt > 0 {
      match self.host.rollback_savepoint().await {
        Ok(()) => self.savepoint_cnt -= 1,
        Err(err) => {
          first_err.get_or_insert(err);
          break;
        }
      }
    }
    while self.scope.depth() > 1 {
      self.scope.truncate_frame();
    }
    self.diag_stack.clear();
    self.output_row_li.clear();
    self.return_record = None;
    self.trigger_image = None;
    self.found = false;
    self.row_count = 0;
    self.static_plan_li.clear();
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Runs one routine block and returns its frozen [`RoutineOutput`].
  #[inline(never)]
  pub async fn run(&mut self, block: &RoutineBlock) -> Result<RoutineOutput> {
    if self.cfg.depth > DEFAULT_MAX_CALL_DEPTH {
      return Err(Error::DepthLimit);
    }
    self.step_cnt = 0;
    self.diag_stack.clear();
    self.output_row_li.clear();
    self.return_record = None;
    self.trigger_image = None;
    self.found = false;
    self.row_count = 0;
    self.static_plan_li.clear();
    let mut frame_li = Vec::new();
    self.enter_block(&mut frame_li, block);
    match self.run_frame(&mut frame_li).await {
      Ok(value) => Ok(self.finish_output(value)),
      Err(err) => {
        // Every early return leaves the VM without an open cursor, savepoint
        // or lexical frame. A rollback failure is fatal and supersedes the
        // original error because the host may still hold live resources.
        Box::pin(self.unwind_all(&mut frame_li)).await?;
        Err(err)
      }
    }
  }

  /// Appends one returned row, enforcing the output budget.
  pub(super) fn push_output_row(&mut self, row: Vec<OwnedDatum>) -> Result<()> {
    if self.max_output_row != 0 && self.output_row_li.len() >= self.max_output_row {
      return Err(Error::OutputLimit);
    }
    self.output_row_li.push(row);
    Ok(())
  }

  #[inline(never)]
  async fn run_frame<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<Option<OwnedDatum>> {
    loop {
      self.checkpoint().await?;
      if self.max_frame_depth != 0 && frame_li.len() > self.max_frame_depth {
        return Err(Error::DepthLimit);
      }
      let Some(frame) = frame_li.last() else {
        return Ok(None);
      };
      match frame {
        Frame::Loop(_) => self.step_loop(frame_li).await?,
        Frame::Block(_) => {
          if let Some(value) = self.step_block(frame_li).await? {
            return Ok(value);
          }
        }
      }
    }
  }

  /// Combines a `RETURN` value with accumulated `RETURN NEXT` or record output.
  fn finish_output(&mut self, value: Option<OwnedDatum>) -> RoutineOutput {
    if let Some(image) = self.trigger_image.take() {
      return match image {
        TriggerImage::New => RoutineOutput::TriggerNew,
        TriggerImage::Old => RoutineOutput::TriggerOld,
      };
    }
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

  #[inline(never)]
  pub(super) async fn checkpoint(&mut self) -> Result<()> {
    if let Some(token) = &self.abort
      && token.is_aborted()
    {
      return Err(Error::Canceled);
    }
    self.step_cnt = self.step_cnt.saturating_add(1);
    if self.max_step_cnt != 0 && self.step_cnt > self.max_step_cnt {
      return Err(Error::InstructionLimit);
    }
    self.host.checkpoint().await
  }

  /// Pushes one block frame with its own lexical scope.
  fn enter_block<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>, block: &'a RoutineBlock) {
    let diag_base = self.diag_stack.len();
    self.enter_block_with_base(frame_li, block, diag_base);
  }

  /// Pushes one block frame with an explicit diagnostic stack baseline.
  fn enter_block_with_base<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
    block: &'a RoutineBlock,
    diag_base: usize,
  ) {
    self.scope.push_frame();
    let id = self.frame_id();
    frame_li.push(Frame::Block(BlockFrame::new(id, block, diag_base)));
  }

  /// Pushes one handler body and marks its owner block as handling.
  ///
  /// While the marker is set the owner cannot catch a condition raised by
  /// its own handler; only an outer block may.
  fn enter_handler<'a>(
    &mut self,
    frame_li: &mut Vec<Frame<'a>>,
    body: &'a RoutineBlock,
    diag_base: usize,
  ) {
    if let Some(Frame::Block(owner)) = frame_li.last_mut() {
      owner.handler_active = true;
    }
    self.enter_block_with_base(frame_li, body, diag_base);
    if let Some(Frame::Block(frame)) = frame_li.last_mut() {
      frame.handler_body = true;
    }
  }

  fn frame_id(&mut self) -> FrameId {
    self.next_frame_id = self.next_frame_id.wrapping_add(1);
    FrameId(self.next_frame_id)
  }
}

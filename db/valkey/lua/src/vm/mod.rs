//! Register/call-frame Lua 5.1 interpreter.
//!
//! The VM is `!Send`, owns no global state and stops on the caller's
//! `AbortToken`, the instruction quota or an expired `TimeoutBudget`. Frames
//! live in one flat stack so coroutine yields preserve every pending call.

mod coroutine;
mod meta;
mod native;
mod op;

use core::{cell::RefCell, marker::PhantomData};
use std::{rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, TimeoutBudget};
use hio_sync::AbortToken;

use self::{native::install_global, op::step};
use crate::{
  DEFAULT_INSTR_BUDGET, Error, Result, compile_source,
  host::{LuaHostSpi, NoopLuaHost},
  proto::{LuaProto, MAX_CONST, MAX_STACK},
  rt::{Frame, Key, Table, TableRef, Thread, Value},
  value::{LuaTable, LuaValue},
};

/// How many instructions run between cooperative yields.
const YIELD_EVERY: u32 = 512;

/// Remaining instruction quota shared by nested calls and coroutines.
pub struct Quota {
  left: u32,
  tick: u32,
}

/// Everything needed to start one execution.
type Setup = (TableRef, Option<TableRef>, Quota, Thread);

/// One call instruction operand bundle.
#[derive(Clone, Copy)]
struct CallSpec {
  dst: u32,
  func: u32,
  base: u32,
  argc: u32,
  retc: u32,
}

/// Per-execution borrow bundle.
pub struct Ctx<'a, H: LuaHostSpi> {
  abort: &'a AbortToken,
  timeout: TimeoutBudget,
  quota: &'a mut Quota,
  host: &'a mut H,
  global: TableRef,
  str_meta: Option<TableRef>,
  /// Coroutine currently driven by this context.
  running: Option<Rc<RefCell<Thread>>>,
}

impl<H: LuaHostSpi> Ctx<'_, H> {
  fn charge(&mut self) -> Result<()> {
    if self.quota.left == 0 {
      return Err(Error::BudgetExhausted);
    }
    self.quota.left -= 1;
    self.quota.tick = self.quota.tick.wrapping_add(1);
    self
      .abort
      .check()
      .map_err(|_| Error::Base(BaseError::Canceled))?;
    if self.quota.tick % 64 == 0 {
      self.check_timeout()?;
    }
    Ok(())
  }

  fn back_edge(&mut self) -> Result<()> {
    self
      .abort
      .check()
      .map_err(|_| Error::Base(BaseError::Canceled))?;
    self.check_timeout()
  }

  fn check_timeout(&mut self) -> Result<()> {
    match self.timeout.expired_kind(Instant::now()) {
      Some(kind) => Err(Error::Base(BaseError::Timeout(kind))),
      None => Ok(()),
    }
  }

  fn global(&self) -> TableRef {
    Rc::clone(&self.global)
  }
}

/// Driver progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecState {
  /// More instructions remain.
  Running,
  /// The top-level chunk returned.
  Done,
  /// The thread yielded.
  Yielded,
}

/// Single-threaded Lua interpreter.
///
/// `PhantomData<*mut ()>` keeps the VM `!Send` even when the host type is
/// `Send`: one script always runs on the core that owns its session.
pub struct LuaVm<H: LuaHostSpi = NoopLuaHost> {
  global_map: LuaTable,
  host: H,
  budget: u32,
  timeout: TimeoutBudget,
  _not_send: PhantomData<*mut ()>,
}

impl LuaVm<NoopLuaHost> {
  /// Builds a VM with the default instruction budget.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::with_budget(DEFAULT_INSTR_BUDGET)
  }

  /// Builds a VM with an explicit instruction budget.
  #[inline]
  #[must_use]
  pub fn with_budget(budget: u32) -> Self {
    Self {
      global_map: LuaTable::new(),
      host: NoopLuaHost,
      budget,
      timeout: TimeoutBudget::empty(),
      _not_send: PhantomData,
    }
  }
}

impl<H: LuaHostSpi> LuaVm<H> {
  /// Builds a VM with a host callback implementation.
  #[inline]
  #[must_use]
  pub fn with_host(host: H) -> Self {
    Self {
      global_map: LuaTable::new(),
      host,
      budget: DEFAULT_INSTR_BUDGET,
      timeout: TimeoutBudget::empty(),
      _not_send: PhantomData,
    }
  }

  /// Builds a VM with a host implementation and an explicit budget.
  #[inline]
  #[must_use]
  pub fn with_host_budget(host: H, budget: u32) -> Self {
    Self {
      global_map: LuaTable::new(),
      host,
      budget,
      timeout: TimeoutBudget::empty(),
      _not_send: PhantomData,
    }
  }

  /// Borrows the host-facing global table.
  #[inline]
  #[must_use]
  pub const fn global(&self) -> &LuaTable {
    &self.global_map
  }

  /// Borrows the host callback implementation.
  #[inline]
  #[must_use]
  pub const fn host(&self) -> &H {
    &self.host
  }

  /// Mutably borrows the host callback implementation.
  #[inline]
  pub fn host_mut(&mut self) -> &mut H {
    &mut self.host
  }

  /// Writes one global field visible to the next execution.
  #[inline]
  pub fn set_global(&mut self, key: &str, value: LuaValue) {
    self.global_map.set(key, value);
  }

  /// Replaces the default statement deadline.
  #[inline]
  pub fn set_timeout(&mut self, timeout: TimeoutBudget) {
    self.timeout = timeout;
  }

  /// Executes one chunk until it returns.
  pub fn execute(&mut self, proto: &LuaProto, abort: &AbortToken) -> Result<LuaValue> {
    let timeout = self.timeout;
    self.run(proto, abort, timeout)
  }

  /// Executes one chunk with an explicit deadline.
  pub fn execute_with_timeout(
    &mut self,
    proto: &LuaProto,
    abort: &AbortToken,
    timeout: TimeoutBudget,
  ) -> Result<LuaValue> {
    self.run(proto, abort, timeout)
  }

  /// Executes one chunk cooperatively, yielding to the core between slices.
  pub async fn execute_async(&mut self, proto: &LuaProto, abort: &AbortToken) -> Result<LuaValue> {
    let timeout = self.timeout;
    self.run_async(proto, abort, timeout).await
  }

  /// Executes one chunk cooperatively with an explicit deadline.
  pub async fn execute_async_with_timeout(
    &mut self,
    proto: &LuaProto,
    abort: &AbortToken,
    timeout: TimeoutBudget,
  ) -> Result<LuaValue> {
    self.run_async(proto, abort, timeout).await
  }

  /// Compiles and executes one source chunk.
  pub fn eval(&mut self, src: &[u8], abort: &AbortToken) -> Result<LuaValue> {
    let proto = compile_source(src)?;
    self.execute(&proto, abort)
  }

  fn setup(&self, proto: &LuaProto) -> Result<Setup> {
    if proto.max_stack > MAX_STACK {
      return Err(Error::StackOverflow);
    }
    if proto.const_li.len() > MAX_CONST {
      return Err(Error::Runtime("lua constant table exceeds the limit"));
    }
    if proto.code.is_empty() {
      return Err(Error::Runtime("lua chunk has no instruction"));
    }
    let global = Table::new_shared();
    let str_meta = install_global(&global);
    seed_global(&global, &self.global_map);
    global
      .borrow_mut()
      .raw_set(Key::Str(Rc::from("_G")), Value::Table(Rc::clone(&global)));
    let quota = Quota {
      left: self.budget,
      tick: 0,
    };
    let thread = Thread::main(Rc::new(proto.clone()));
    Ok((global, str_meta, quota, thread))
  }

  fn snapshot(&mut self, global: &TableRef) {
    let mut out = LuaTable::new();
    {
      let table = global.borrow();
      for (key, value) in table.entry_li() {
        let Some(name) = key.host_name() else {
          continue;
        };
        if matches!(
          name.as_str(),
          "_G" | "_VERSION" | "KEYS" | "ARGV" | "math" | "string" | "table" | "coroutine" | "redis"
        ) {
          continue;
        }
        match value {
          Value::Func(_) | Value::Native(_) | Value::Thread(_) => continue,
          _ => {}
        }
        out.set(&name, value.to_public());
      }
    }
    self.global_map = out;
  }

  fn run(
    &mut self,
    proto: &LuaProto,
    abort: &AbortToken,
    timeout: TimeoutBudget,
  ) -> Result<LuaValue> {
    let (global, str_meta, mut quota, mut thread) = self.setup(proto)?;
    let outcome = {
      let mut ctx = Ctx {
        abort,
        timeout,
        quota: &mut quota,
        host: &mut self.host,
        global: Rc::clone(&global),
        str_meta,
        running: None,
      };
      match ctx.check_timeout() {
        Ok(()) => drive(&mut thread, &mut ctx),
        Err(err) => Err(err),
      }
    };
    if outcome.is_ok() {
      self.snapshot(&global);
    }
    finish(outcome, thread)
  }

  async fn run_async(
    &mut self,
    proto: &LuaProto,
    abort: &AbortToken,
    timeout: TimeoutBudget,
  ) -> Result<LuaValue> {
    let (global, str_meta, mut quota, mut thread) = self.setup(proto)?;
    let outcome = {
      let mut ctx = Ctx {
        abort,
        timeout,
        quota: &mut quota,
        host: &mut self.host,
        global: Rc::clone(&global),
        str_meta,
        running: None,
      };
      ctx.check_timeout()?;
      let mut state = ExecState::Running;
      loop {
        let mut budget = YIELD_EVERY;
        while budget > 0 {
          state = step(&mut thread, &mut ctx)?;
          if state != ExecState::Running {
            break;
          }
          budget -= 1;
        }
        if state != ExecState::Running {
          break;
        }
        hio::yield_now().await;
      }
      Ok::<ExecState, Error>(state)
    };
    if outcome.is_ok() {
      self.snapshot(&global);
    }
    finish(outcome, thread)
  }
}

impl Default for LuaVm<NoopLuaHost> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

fn finish(outcome: Result<ExecState>, thread: Thread) -> Result<LuaValue> {
  match outcome? {
    ExecState::Done => Ok(
      thread
        .ret_li
        .first()
        .cloned()
        .unwrap_or_default()
        .to_public(),
    ),
    ExecState::Yielded => Err(Error::Runtime("cannot yield from the main thread")),
    ExecState::Running => Err(Error::Runtime("lua execution stalled")),
  }
}

fn seed_global(global: &TableRef, host: &LuaTable) {
  for (key, value) in host.entry_li() {
    global
      .borrow_mut()
      .raw_set(Key::Str(Rc::from(key)), Value::from_public(value));
  }
}

pub(super) fn frame(thread: &Thread) -> Result<&Frame> {
  thread
    .frame_li
    .last()
    .ok_or(Error::Runtime("lua frame stack is empty"))
}

pub(super) fn frame_mut(thread: &mut Thread) -> Result<&mut Frame> {
  thread
    .frame_li
    .last_mut()
    .ok_or(Error::Runtime("lua frame stack is empty"))
}

pub(super) fn reg(thread: &Thread, idx: u32) -> Result<Value> {
  frame(thread)?.reg(idx)
}

pub(super) fn set_reg(thread: &mut Thread, idx: u32, value: Value) -> Result<()> {
  frame_mut(thread)?.set_reg(idx, value)
}

/// Drives one thread until it finishes or yields.
pub fn drive<H: LuaHostSpi>(thread: &mut Thread, ctx: &mut Ctx<'_, H>) -> Result<ExecState> {
  loop {
    let state = step(thread, ctx)?;
    if state != ExecState::Running {
      return Ok(state);
    }
  }
}

/// Runs instructions until the frame stack shrinks back to `depth`.
pub(super) fn drive_until<H: LuaHostSpi>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  depth: usize,
) -> Result<ExecState> {
  while thread.frame_li.len() > depth {
    let state = step(thread, ctx)?;
    if state != ExecState::Running {
      return Ok(state);
    }
  }
  Ok(ExecState::Done)
}

/// Whether an engine-level error must escape `pcall` and `coroutine.resume`.
pub(super) fn fatal_error(err: &Error) -> bool {
  matches!(err, Error::Base(_) | Error::BudgetExhausted)
}

/// Converts host values into runtime values.
pub(super) fn value_internal(raw: &LuaValue) -> Value {
  Value::from_public(raw)
}

/// Converts runtime values into host values.
pub(super) fn value_public(raw: &Value) -> LuaValue {
  raw.to_public()
}

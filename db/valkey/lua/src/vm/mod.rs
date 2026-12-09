//! Register/call-frame Lua 5.1 interpreter.
//!
//! The VM is `!Send`, owns no global state and stops on the caller's
//! `AbortToken`, the instruction quota or an expired `TimeoutBudget`. Frames
//! live in one flat stack so coroutine yields preserve every pending call.

mod coroutine;
mod meta;
mod native;
mod op;

use core::{cell::RefCell, marker::PhantomData, mem::take};
use std::{rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, TimeoutBudget};
use anydb_valkey_proto::RespVersion;
use hio_sync::AbortToken;

use self::{native::install_global, op::step};
use crate::{
  DEFAULT_INSTR_BUDGET, Error, Result, compile_source,
  host::{AsyncLuaHostSpi, HostCall, NoopLuaHost, wait_ready},
  proto::{LuaProto, MAX_CONST, MAX_STACK},
  registry::Registration,
  reply::error_table,
  rt::{Frame, Key, RetTarget, Table, TableRef, Thread, ThreadStatus, Value},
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
pub struct Ctx<'a, H: AsyncLuaHostSpi> {
  abort: &'a AbortToken,
  timeout: TimeoutBudget,
  quota: &'a mut Quota,
  host: &'a mut H,
  global: TableRef,
  str_meta: Option<TableRef>,
  /// Coroutine currently driven by this context.
  running: Option<Rc<RefCell<Thread>>>,
  /// Random generator state for `math.random`.
  rng: u64,
  /// Functions registered by `redis.register_function`.
  reg: &'a mut Vec<Registration>,
  /// Per-invocation RESP protocol dialect controlled by `setresp`.
  resp_version: &'a mut RespVersion,
}

impl<H: AsyncLuaHostSpi> Ctx<'_, H> {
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

  fn random_u64(&mut self) -> u64 {
    let mut next = self.rng;
    next ^= next << 13;
    next ^= next >> 7;
    next ^= next << 17;
    self.rng = next;
    next
  }

  fn set_rng(&mut self, seed: u64) {
    self.rng = if seed == 0 {
      0x9E37_79B9_7F4A_7C15
    } else {
      seed
    };
  }

  pub(super) fn register(&mut self, item: Registration) {
    self.reg.push(item);
  }

  pub(super) fn set_resp_version(&mut self, version: RespVersion) {
    *self.resp_version = version;
    self.host.set_resp(version);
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
  /// A host command is suspended waiting for its reply.
  HostCall,
}

/// Single-threaded Lua interpreter.
///
/// `PhantomData<*mut ()>` keeps the VM `!Send` even when the host type is
/// `Send`: one script always runs on the core that owns its session.
pub struct LuaVm<H: AsyncLuaHostSpi = NoopLuaHost> {
  global_map: LuaTable,
  host: H,
  budget: u32,
  timeout: TimeoutBudget,
  reg_out: Vec<Registration>,
  rng: u64,
  resp_version: RespVersion,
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
      reg_out: Vec::new(),
      rng: 0x9E37_79B9_7F4A_7C15,
      resp_version: RespVersion::Resp2,
      _not_send: PhantomData,
    }
  }
}

impl<H: AsyncLuaHostSpi> LuaVm<H> {
  /// Builds a VM with a host callback implementation.
  #[inline]
  #[must_use]
  pub fn with_host(host: H) -> Self {
    Self {
      global_map: LuaTable::new(),
      host,
      budget: DEFAULT_INSTR_BUDGET,
      timeout: TimeoutBudget::empty(),
      reg_out: Vec::new(),
      rng: 0x9E37_79B9_7F4A_7C15,
      resp_version: RespVersion::Resp2,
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
      reg_out: Vec::new(),
      rng: 0x9E37_79B9_7F4A_7C15,
      resp_version: RespVersion::Resp2,
      _not_send: PhantomData,
    }
  }

  /// Active RESP dialect at the end of the last script or function invocation.
  #[inline]
  #[must_use]
  pub const fn resp_version(&self) -> RespVersion {
    self.resp_version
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

  /// Replaces the per-execution instruction budget.
  #[inline]
  pub fn set_budget(&mut self, budget: u32) {
    self.budget = budget;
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

  /// Takes the functions registered by the last library load.
  #[inline]
  pub(crate) fn take_registration(&mut self) -> Vec<Registration> {
    take(&mut self.reg_out)
  }

  /// Executes one chunk until it returns.
  pub fn execute(&mut self, proto: &Rc<LuaProto>, abort: &AbortToken) -> Result<LuaValue> {
    let timeout = self.timeout;
    self.run(proto, abort, timeout)
  }

  /// Executes one chunk with an explicit deadline.
  pub fn execute_with_timeout(
    &mut self,
    proto: &Rc<LuaProto>,
    abort: &AbortToken,
    timeout: TimeoutBudget,
  ) -> Result<LuaValue> {
    self.run(proto, abort, timeout)
  }

  /// Executes one chunk cooperatively, yielding to the core between slices.
  pub async fn execute_async(
    &mut self,
    proto: &Rc<LuaProto>,
    abort: &AbortToken,
  ) -> Result<LuaValue> {
    let timeout = self.timeout;
    self.run_async(proto, abort, timeout).await
  }

  /// Executes one chunk cooperatively with an explicit deadline.
  pub async fn execute_async_with_timeout(
    &mut self,
    proto: &Rc<LuaProto>,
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

  fn setup(&self, proto: &Rc<LuaProto>) -> Result<Setup> {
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
    global.borrow_mut().raw_set(
      Key::Str(Rc::from(b"_G".as_slice())),
      Value::Table(Rc::clone(&global)),
    );
    let quota = Quota {
      left: self.budget,
      tick: 0,
    };
    let thread = Thread::main(Rc::clone(proto));
    Ok((global, str_meta, quota, thread))
  }

  fn run(
    &mut self,
    proto: &Rc<LuaProto>,
    abort: &AbortToken,
    timeout: TimeoutBudget,
  ) -> Result<LuaValue> {
    let (global, str_meta, mut quota, mut thread) = self.setup(proto)?;
    self.reg_out.clear();
    self.resp_version = RespVersion::Resp2;
    self.host.set_resp(RespVersion::Resp2);
    let outcome = {
      let mut ctx = Ctx {
        abort,
        timeout,
        quota: &mut quota,
        host: &mut self.host,
        global: Rc::clone(&global),
        str_meta,
        running: None,
        rng: self.rng,
        reg: &mut self.reg_out,
        resp_version: &mut self.resp_version,
      };
      match ctx.check_timeout() {
        Ok(()) => drive_sync(&mut thread, &mut ctx),
        Err(err) => Err(err),
      }
    };
    finish(outcome, thread)
  }

  async fn run_async(
    &mut self,
    proto: &Rc<LuaProto>,
    abort: &AbortToken,
    timeout: TimeoutBudget,
  ) -> Result<LuaValue> {
    let (global, str_meta, mut quota, mut thread) = self.setup(proto)?;
    self.reg_out.clear();
    self.resp_version = RespVersion::Resp2;
    self.host.set_resp(RespVersion::Resp2);
    let outcome = {
      let mut ctx = Ctx {
        abort,
        timeout,
        quota: &mut quota,
        host: &mut self.host,
        global: Rc::clone(&global),
        str_meta,
        running: None,
        rng: self.rng,
        reg: &mut self.reg_out,
        resp_version: &mut self.resp_version,
      };
      ctx.check_timeout()?;
      drive_async(&mut thread, &mut ctx).await
    };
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
    ExecState::Running | ExecState::HostCall => Err(Error::Runtime("lua execution stalled")),
  }
}

fn seed_global(global: &TableRef, host: &LuaTable) {
  for (key, value) in host.entry_li() {
    let Some(key) = Key::from_lua_key(key) else {
      continue;
    };
    global.borrow_mut().raw_set(key, Value::from_public(value));
  }
}

fn apply_host(thread: &mut Thread, call: HostCall, out: Result<LuaValue>) -> Result<()> {
  let value_li = match out {
    Ok(raw) => vec![value_internal(&raw)],
    Err(err) => {
      if fatal_error(&err) {
        return Err(err);
      }
      if call.is_pcall {
        vec![value_internal(&error_table(format!("{err}").as_bytes()))]
      } else {
        return Err(err);
      }
    }
  };
  let Thread {
    frame_li,
    multi_cnt,
    ..
  } = thread;
  let Some(caller) = frame_li.last_mut() else {
    return Err(Error::Runtime("lua frame stack is empty"));
  };
  op::write_result(caller, call.dst, call.retc, &value_li, multi_cnt)
}

fn drive_sync<H: AsyncLuaHostSpi>(thread: &mut Thread, ctx: &mut Ctx<'_, H>) -> Result<ExecState> {
  loop {
    match step(thread, ctx)? {
      ExecState::HostCall => {
        let Some(call) = thread.pending.take() else {
          return Err(Error::Runtime("missing host call"));
        };
        let out = if call.is_pcall {
          wait_ready(ctx.host.pcall(&call.cmd, &call.arg_li))
        } else {
          wait_ready(ctx.host.call(&call.cmd, &call.arg_li))
        };
        apply_host(thread, call, out)?;
      }
      ExecState::Running => {}
      other => return Ok(other),
    }
  }
}

async fn drive_async<H: AsyncLuaHostSpi>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
) -> Result<ExecState> {
  loop {
    let mut slice = YIELD_EVERY;
    loop {
      match step(thread, ctx)? {
        ExecState::Running => {
          slice -= 1;
          if slice == 0 {
            break;
          }
        }
        ExecState::HostCall => {
          let Some(call) = thread.pending.take() else {
            return Err(Error::Runtime("missing host call"));
          };
          let out = if call.is_pcall {
            ctx.host.pcall(&call.cmd, &call.arg_li).await
          } else {
            ctx.host.call(&call.cmd, &call.arg_li).await
          };
          apply_host(thread, call, out)?;
          break;
        }
        other => return Ok(other),
      }
    }
    hio::yield_now().await;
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
pub fn drive<H: AsyncLuaHostSpi>(thread: &mut Thread, ctx: &mut Ctx<'_, H>) -> Result<ExecState> {
  loop {
    let state = step(thread, ctx)?;
    if state != ExecState::Running {
      return Ok(state);
    }
  }
}

/// Runs instructions until the frame stack shrinks back to `depth`.
pub(super) fn drive_until<H: AsyncLuaHostSpi>(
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

/// Prepares environment, quota, and entry thread for one `call_once` invocation.
fn prepare_call_once<H: AsyncLuaHostSpi>(
  vm: &mut LuaVm<H>,
  func: Value,
  arg_li: Vec<Value>,
) -> Result<Setup> {
  let global = Table::new_shared();
  let str_meta = install_global(&global);
  seed_global(&global, &vm.global_map);
  global.borrow_mut().raw_set(
    Key::Str(Rc::from(b"_G".as_slice())),
    Value::Table(Rc::clone(&global)),
  );
  let quota = Quota {
    left: vm.budget,
    tick: 0,
  };
  let mut thread = Thread::suspended(func.clone());
  thread.status = ThreadStatus::Running;
  match func {
    Value::Func(closure) => thread.frame_li.push(Frame::new(
      Rc::clone(&closure.proto),
      arg_li,
      closure.up_li.clone(),
      RetTarget::Register { dst: 0, cnt: 0 },
    )?),
    Value::Native(_) | Value::Table(_) => {
      return Err(Error::Runtime("function callback must be a Lua closure"));
    }
    _ => return Err(Error::Runtime("function callback is not callable")),
  }
  vm.reg_out.clear();
  Ok((global, str_meta, quota, thread))
}

/// Executes one callable value on a fresh thread and returns its first result.
pub(crate) fn call_once<H: AsyncLuaHostSpi>(
  vm: &mut LuaVm<H>,
  func: Value,
  arg_li: Vec<Value>,
  abort: &AbortToken,
) -> Result<LuaValue> {
  let (global, str_meta, mut quota, mut thread) = prepare_call_once(vm, func, arg_li)?;
  vm.resp_version = RespVersion::Resp2;
  vm.host.set_resp(RespVersion::Resp2);
  let outcome = {
    let mut ctx = Ctx {
      abort,
      timeout: vm.timeout,
      quota: &mut quota,
      host: &mut vm.host,
      global,
      str_meta,
      running: None,
      rng: vm.rng,
      reg: &mut vm.reg_out,
      resp_version: &mut vm.resp_version,
    };
    ctx.check_timeout()?;
    drive_sync(&mut thread, &mut ctx)
  };
  finish(outcome, thread)
}

/// Asynchronously executes one callable value on a fresh thread and returns its first result.
pub(crate) async fn call_once_async<H: AsyncLuaHostSpi>(
  vm: &mut LuaVm<H>,
  func: Value,
  arg_li: Vec<Value>,
  abort: &AbortToken,
) -> Result<LuaValue> {
  let (global, str_meta, mut quota, mut thread) = prepare_call_once(vm, func, arg_li)?;
  vm.resp_version = RespVersion::Resp2;
  vm.host.set_resp(RespVersion::Resp2);
  let outcome = {
    let mut ctx = Ctx {
      abort,
      timeout: vm.timeout,
      quota: &mut quota,
      host: &mut vm.host,
      global,
      str_meta,
      running: None,
      rng: vm.rng,
      reg: &mut vm.reg_out,
      resp_version: &mut vm.resp_version,
    };
    ctx.check_timeout()?;
    drive_async(&mut thread, &mut ctx).await
  };
  finish(outcome, thread)
}

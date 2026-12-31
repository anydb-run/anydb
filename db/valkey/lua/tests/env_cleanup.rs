//! Per-call Lua environments and script-local table cycles are released after
//! normal, error and cancelled runs.

use core::pin::{Pin, pin};
#[cfg(target_os = "linux")]
use std::fs;
use std::{
  cell::Cell,
  error::Error,
  future::{Future, pending, ready},
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_valkey_lua::{
  Error as LuaError, FcallArgs, FunctionRegistry, LuaHost, LuaProto, LuaValue, LuaVm,
  Result as LuaResult, compile_source, recycled_table_cnt,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

type TestResult = Result<(), Box<dyn Error>>;

/// Maximum resident memory growth tolerated across the measured repetitions.
#[cfg(target_os = "linux")]
const MAX_RSS_GROWTH: u64 = 16 * 1024 * 1024;

/// Host that rejects every script command.
struct NullHost;

impl LuaHost for NullHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> {
    ready(Err(LuaError::Runtime("redis.call is not available")))
  }

  fn pcall(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> {
    ready(Err(LuaError::Runtime("redis.pcall is not available")))
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

/// Host whose command call parks forever so the caller can cancel it.
struct PendingHost {
  entered: Rc<Cell<bool>>,
}

impl LuaHost for PendingHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> {
    self.entered.set(true);
    pending::<LuaResult<LuaValue>>()
  }

  fn pcall(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> {
    self.entered.set(true);
    pending::<LuaResult<LuaValue>>()
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

/// Host whose command completes once the test arms it.
struct GateHost {
  entered: Rc<Cell<bool>>,
  armed: Rc<Cell<bool>>,
}

/// Future of one gated host command.
struct GateFuture {
  entered: Rc<Cell<bool>>,
  armed: Rc<Cell<bool>>,
}

impl Future for GateFuture {
  type Output = LuaResult<LuaValue>;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.entered.set(true);
    if self.armed.get() {
      Poll::Ready(Ok(LuaValue::Number(1.0)))
    } else {
      Poll::Pending
    }
  }
}

impl LuaHost for GateHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> {
    GateFuture {
      entered: Rc::clone(&self.entered),
      armed: Rc::clone(&self.armed),
    }
  }

  fn pcall(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> {
    GateFuture {
      entered: Rc::clone(&self.entered),
      armed: Rc::clone(&self.armed),
    }
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

#[cfg(target_os = "linux")]
fn rss_snapshot() -> Result<u64, Box<dyn Error>> {
  let text = fs::read_to_string("/proc/self/status")?;
  for line in text.lines() {
    let Some(rest) = line.strip_prefix("VmRSS:") else {
      continue;
    };
    let kb = rest
      .split_whitespace()
      .next()
      .ok_or("missing VmRSS value")?
      .parse::<u64>()?;
    return Ok(kb.saturating_mul(1024));
  }
  Err("VmRSS is not reported".into())
}

#[cfg(not(target_os = "linux"))]
fn rss_snapshot() -> Result<u64, Box<dyn Error>> {
  Ok(0)
}

#[cfg(target_os = "linux")]
fn assert_rss_growth(before: u64) -> TestResult {
  let after = rss_snapshot()?;
  let growth = after.saturating_sub(before);
  if growth > MAX_RSS_GROWTH {
    return Err(format!("resident memory grew by {growth} bytes").into());
  }
  TestResult::Ok(())
}

#[cfg(not(target_os = "linux"))]
fn assert_rss_growth(_before: u64) -> TestResult {
  TestResult::Ok(())
}

async fn run_normal(
  cycle: &Rc<LuaProto>,
  local_cycle: &Rc<LuaProto>,
  fail: &Rc<LuaProto>,
  abort: &AbortToken,
) -> TestResult {
  let mut vm = LuaVm::with_host(NullHost);
  for proto in [cycle, local_cycle] {
    match vm.execute(proto, abort).await {
      Ok(LuaValue::Number(1.0)) => {}
      other => return Err(format!("unexpected cycle result: {other:?}").into()),
    }
  }
  let mut vm = LuaVm::with_host(NullHost);
  match vm.execute(fail, abort).await {
    Err(LuaError::RaisedValue(LuaValue::Str(raw))) if raw.as_ref() == b"boom".as_slice() => {}
    other => return Err(format!("unexpected error result: {other:?}").into()),
  }
  TestResult::Ok(())
}

/// Runs one script on a reused VM and requires the integer `1` reply.
fn run_repeated(vm: &mut LuaVm<NullHost>, proto: &Rc<LuaProto>, times: usize) -> TestResult {
  let runtime = MockRuntime::new()?;
  let abort = AbortSource::new();
  let token = abort.token();
  for _ in 0..times {
    match runtime.block_on(vm.execute(proto, &token)) {
      Ok(LuaValue::Number(1.0)) => {}
      other => return Err(format!("unexpected cycle result: {other:?}").into()),
    }
  }
  TestResult::Ok(())
}

fn drop_cancelled(proto: &Rc<LuaProto>, abort: &AbortToken) -> TestResult {
  let entered = Rc::new(Cell::new(false));
  let mut vm = LuaVm::with_host(PendingHost {
    entered: Rc::clone(&entered),
  });
  let mut cx = Context::from_waker(Waker::noop());
  {
    let mut future = pin!(vm.execute(proto, abort));
    let mut polls = 0_usize;
    loop {
      if entered.get() {
        break;
      }
      match future.as_mut().poll(&mut cx) {
        Poll::Pending => {
          polls += 1;
          if polls > 1024 {
            return Err("script never reached the suspended host call".into());
          }
        }
        Poll::Ready(outcome) => {
          return Err(format!("cancelled script completed before drop: {outcome:?}").into());
        }
      }
    }
  }
  TestResult::Ok(())
}

fn assert_recycled(before: u64, calls: u64, least: u64) -> TestResult {
  let delta = recycled_table_cnt().saturating_sub(before);
  if delta < least * calls {
    return Err(
      format!(
        "recycled {delta} tables over {calls} calls, expected at least {}",
        least * calls
      )
      .into(),
    );
  }
  TestResult::Ok(())
}

fn poll_until_entered<F: Future<Output = LuaResult<LuaValue>>>(
  future: &mut Pin<Box<F>>,
  entered: &Cell<bool>,
  cx: &mut Context<'_>,
) -> TestResult {
  for _ in 0..1024 {
    if entered.get() {
      return TestResult::Ok(());
    }
    match future.as_mut().poll(cx) {
      Poll::Pending => {}
      Poll::Ready(outcome) => {
        return Err(format!("script completed before suspension: {outcome:?}").into());
      }
    }
  }
  Err("script never reached the suspended host call".into())
}

#[test]
fn local_table_cycles_are_recycled_per_call() -> TestResult {
  let self_cycle = compile_source(b"local t = {}\nt.self = t\nreturn 1")?;
  let pair_cycle = compile_source(b"local a = {}\nlocal b = {}\na.b = b\nb.a = a\nreturn 1")?;
  let mut vm = LuaVm::with_host(NullHost);
  run_repeated(&mut vm, &self_cycle, 8)?;
  run_repeated(&mut vm, &pair_cycle, 8)?;
  let before = recycled_table_cnt();
  run_repeated(&mut vm, &self_cycle, 256)?;
  assert_recycled(before, 256, 1)?;
  let before = recycled_table_cnt();
  run_repeated(&mut vm, &pair_cycle, 256)?;
  assert_recycled(before, 256, 2)
}

#[test]
fn errored_and_cancelled_local_cycles_are_recycled() -> TestResult {
  let runtime = MockRuntime::new()?;
  let fail = compile_source(b"local t = {}\nt.self = t\nerror('boom')")?;
  let cancel = compile_source(b"local t = {}\nt.self = t\nreturn redis.call('PING')")?;
  let abort = AbortSource::new();
  let token = abort.token();
  let mut vm = LuaVm::with_host(NullHost);
  for _ in 0..8 {
    let _ = runtime.block_on(vm.execute(&fail, &token));
    drop_cancelled(&cancel, &token)?;
  }
  let before = recycled_table_cnt();
  for _ in 0..64 {
    match runtime.block_on(vm.execute(&fail, &token)) {
      Err(LuaError::RaisedValue(LuaValue::Str(raw))) if raw.as_ref() == b"boom".as_slice() => {}
      other => return Err(format!("unexpected error result: {other:?}").into()),
    }
  }
  assert_recycled(before, 64, 1)?;
  let before = recycled_table_cnt();
  for _ in 0..64 {
    drop_cancelled(&cancel, &token)?;
  }
  assert_recycled(before, 64, 1)
}

#[test]
fn registered_function_keeps_captured_table_across_calls() -> TestResult {
  const LIBRARY: &[u8] = b"#!lua name=caplib\n\
local captured = { value = 'kept' }\n\
captured.self = captured\n\
redis.register_function('read', function(keys, args) return captured.self.value end)\n";
  let runtime = MockRuntime::new()?;
  let local_cycle = compile_source(b"local t = {}\nt.self = t\nreturn 1")?;
  let abort = AbortSource::new();
  let token = abort.token();
  let mut vm = LuaVm::with_host(NullHost);
  let mut registry = FunctionRegistry::new();
  runtime.block_on(vm.function_load(&mut registry, LIBRARY, &token))?;
  let before = recycled_table_cnt();
  for _ in 0..64 {
    match runtime.block_on(vm.execute(&local_cycle, &token)) {
      Ok(LuaValue::Number(1.0)) => {}
      other => return Err(format!("unexpected cycle result: {other:?}").into()),
    }
    let out = runtime.block_on(vm.fcall(
      &registry,
      b"read",
      FcallArgs {
        key_li: &[],
        arg_li: &[],
        read_only: false,
      },
      &token,
    ))?;
    match out {
      LuaValue::Str(raw) if raw.as_ref() == b"kept".as_slice() => {}
      other => return Err(format!("captured table was lost: {other:?}").into()),
    }
  }
  assert_recycled(before, 64, 1)
}

#[test]
fn interleaved_async_calls_do_not_collect_each_other() -> TestResult {
  let hold_script = compile_source(
    b"local t = {}\n\
t.self = t\n\
rawset(_G, 'keep', { value = 7 })\n\
local gate = redis.call('GATE')\n\
if gate == 1 and _G.keep.value == 7 and t.self == t then return 1 end\n\
return 0",
  )?;
  let short_script = compile_source(
    b"local b = {}\n\
b.self = b\n\
return redis.call('GATE')",
  )?;
  let a_entered = Rc::new(Cell::new(false));
  let a_armed = Rc::new(Cell::new(false));
  let b_entered = Rc::new(Cell::new(false));
  let b_armed = Rc::new(Cell::new(false));
  let mut vm_a = LuaVm::with_host(GateHost {
    entered: Rc::clone(&a_entered),
    armed: Rc::clone(&a_armed),
  });
  let mut vm_b = LuaVm::with_host(GateHost {
    entered: Rc::clone(&b_entered),
    armed: Rc::clone(&b_armed),
  });
  let abort = AbortSource::new();
  let token = abort.token();
  let mut cx = Context::from_waker(Waker::noop());
  let mut a_future = Box::pin(vm_a.execute(&hold_script, &token));
  {
    let mut b_future = Box::pin(vm_b.execute(&short_script, &token));
    poll_until_entered(&mut b_future, &b_entered, &mut cx)?;
    poll_until_entered(&mut a_future, &a_entered, &mut cx)?;
  }
  a_armed.set(true);
  for _ in 0..1024 {
    match a_future.as_mut().poll(&mut cx) {
      Poll::Pending => {}
      Poll::Ready(outcome) => {
        return match outcome {
          Ok(LuaValue::Number(1.0)) => TestResult::Ok(()),
          other => Err(format!("interleaved script lost its tables: {other:?}").into()),
        };
      }
    }
  }
  Err("interleaved script did not complete".into())
}

#[test]
fn call_once_local_table_cycles_are_recycled() -> TestResult {
  const LIBRARY: &[u8] = b"#!lua name=cyclelib\n\
redis.register_function('cycle', function(keys, args)\n\
  local t = {}\n\
  t.self = t\n\
  local a = {}\n\
  local b = {}\n\
  a.b = b\n\
  b.a = a\n\
  return 1\n\
end)\n";
  let runtime = MockRuntime::new()?;
  let abort = AbortSource::new();
  let token = abort.token();
  let mut vm = LuaVm::with_host(NullHost);
  let mut registry = FunctionRegistry::new();
  runtime.block_on(vm.function_load(&mut registry, LIBRARY, &token))?;
  let before = recycled_table_cnt();
  for _ in 0..64 {
    let out = runtime.block_on(vm.fcall(
      &registry,
      b"cycle",
      FcallArgs {
        key_li: &[],
        arg_li: &[],
        read_only: false,
      },
      &token,
    ))?;
    match out {
      LuaValue::Number(1.0) => {}
      other => return Err(format!("unexpected call_once cycle result: {other:?}").into()),
    }
  }
  assert_recycled(before, 64, 3)
}

#[test]
fn repeated_and_cancelled_executions_keep_resident_memory_bounded() -> TestResult {
  let runtime = MockRuntime::new()?;
  let cycle = compile_source(b"rawset(_G, 'self', _G) return 1")?;
  let local_cycle =
    compile_source(b"local t = { blob = string.rep('x', 32768) }\nt.self = t\nreturn 1")?;
  let fail = compile_source(b"error('boom')")?;
  let cancel =
    compile_source(b"rawset(_G, 'blob', string.rep('x', 32768))\nreturn redis.call('PING')")?;
  let abort = AbortSource::new();
  let token = abort.token();
  for _ in 0..32 {
    runtime.block_on(run_normal(&cycle, &local_cycle, &fail, &token))?;
    drop_cancelled(&cancel, &token)?;
  }
  let before = rss_snapshot()?;
  for _ in 0..512 {
    runtime.block_on(run_normal(&cycle, &local_cycle, &fail, &token))?;
  }
  for _ in 0..512 {
    drop_cancelled(&cancel, &token)?;
  }
  assert_rss_growth(before)
}

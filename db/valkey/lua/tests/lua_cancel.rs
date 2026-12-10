use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{Error as BaseError, TimeoutBudget, TimeoutKind};
use anydb_valkey_lua::{Error, LuaValue, LuaVm};
use hio_sync::AbortSource;

fn compile(src: &str) -> Rc<anydb_valkey_lua::LuaProto> {
  anydb_valkey_lua::compile_source(src.as_bytes())
    .unwrap_or_else(|err| panic!("compile failed: {err}"))
}

fn loop_proto() -> Rc<anydb_valkey_lua::LuaProto> {
  compile("local i = 0 while i < 10000 do i = i + 1 end return i")
}

#[test]
fn instruction_budget_and_abort_are_enforced() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host_budget(NullHost, 50);
  assert!(matches!(
    vm.execute_sync(&loop_proto(), &abort),
    Err(Error::BudgetExhausted)
  ));
  let source = AbortSource::new();
  source.abort();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(matches!(
    vm.execute_sync(&loop_proto(), &abort),
    Err(Error::Base(BaseError::Canceled))
  ));
}

#[test]
fn statement_timeout_interrupts_a_runaway_loop() {
  let source = AbortSource::new();
  let abort = source.token();
  let deadline = Instant::now()
    .checked_sub(Duration::from_millis(1))
    .unwrap_or_else(Instant::now);
  let budget = TimeoutBudget::new(Some(deadline), None, None);
  let mut vm = new_vm();
  let err = vm
    .execute_sync_with_timeout(&loop_proto(), &abort, budget)
    .expect_err("timeout must interrupt");
  assert!(matches!(
    err,
    Error::Base(BaseError::Timeout(TimeoutKind::Statement))
  ));
}

#[test]
fn async_execution_completes_and_cancels() {
  let proto = loop_proto();
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host_budget(NullHost, 1_000_000);
  let value = block_on(vm.execute(&proto, &abort)).expect("async execution");
  assert_eq!(value, LuaValue::Number(10_000.0));

  let source = AbortSource::new();
  source.abort();
  let abort = source.token();
  let mut vm = new_vm();
  let err = block_on(vm.execute(&proto, &abort)).expect_err("abort");
  assert!(matches!(err, Error::Base(BaseError::Canceled)));
}

#[test]
fn async_timeout_is_cooperative() {
  let source = AbortSource::new();
  let abort = source.token();
  let deadline = Instant::now()
    .checked_sub(Duration::from_millis(1))
    .unwrap_or_else(Instant::now);
  let budget = TimeoutBudget::new(Some(deadline), None, None);
  let mut vm = new_vm();
  let err = block_on(vm.execute_with_timeout(&loop_proto(), &abort, budget)).expect_err("timeout");
  assert!(matches!(
    err,
    Error::Base(BaseError::Timeout(TimeoutKind::Statement))
  ));
}

#[test]
fn an_already_expired_deadline_fails_before_execution() {
  let source = AbortSource::new();
  let abort = source.token();
  let deadline = Instant::now()
    .checked_sub(Duration::from_millis(1))
    .unwrap_or_else(Instant::now);
  let budget = TimeoutBudget::new(Some(deadline), None, None);
  let proto = compile("return 1 + 2");
  let mut vm = new_vm();
  let err = vm
    .execute_sync_with_timeout(&proto, &abort, budget)
    .expect_err("expired deadline");
  assert!(matches!(
    err,
    Error::Base(BaseError::Timeout(TimeoutKind::Statement))
  ));
}

#[test]
fn pcall_cannot_swallow_a_timeout() {
  let source = AbortSource::new();
  let abort = source.token();
  let deadline = Instant::now() + Duration::from_millis(2);
  let budget = TimeoutBudget::new(Some(deadline), None, None);
  let proto = compile("local ok = pcall(function() while true do end end) return ok");
  let mut vm = new_vm();
  let err = vm
    .execute_sync_with_timeout(&proto, &abort, budget)
    .expect_err("timeout must escape pcall");
  assert!(matches!(
    err,
    Error::Base(BaseError::Timeout(TimeoutKind::Statement))
  ));
}

#[test]
fn long_native_loops_are_charged() {
  let source = AbortSource::new();
  let abort = source.token();
  let proto = compile("return select('#', unpack({}, 1, 500000))");
  let mut vm = LuaVm::with_host_budget(NullHost, 100);
  assert!(matches!(
    vm.execute_sync(&proto, &abort),
    Err(Error::BudgetExhausted)
  ));
}

use core::{
  future::{Future as ShimFuture, ready as shim_ready},
  pin::pin as shim_pin,
  task::{Context as ShimCtx, Poll as ShimPoll, Waker as ShimWaker},
};
use std::rc::Rc as ShimRc;

use anydb_base::TimeoutBudget as ShimBudget;
use anydb_valkey_lua::{
  Error as ShimLuaError, LuaHost as ShimLuaHost, LuaProto as ShimProto, LuaVm as ShimVm,
  Result as ShimResult,
};
use hio_sync::AbortToken as ShimAbort;

struct NullHost;

impl ShimLuaHost for NullHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl ShimFuture<Output = ShimResult<LuaValue>> + '_ {
    shim_ready(Err(ShimLuaError::Runtime("redis.call is not available")))
  }

  fn pcall(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl ShimFuture<Output = ShimResult<LuaValue>> + '_ {
    shim_ready(Err(ShimLuaError::Runtime("redis.pcall is not available")))
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

fn new_vm() -> ShimVm<NullHost> {
  ShimVm::with_host(NullHost)
}

fn block_on<F: ShimFuture>(future: F) -> F::Output {
  let mut future = shim_pin!(future);
  let waker = ShimWaker::noop();
  let mut cx = ShimCtx::from_waker(waker);
  loop {
    match future.as_mut().poll(&mut cx) {
      ShimPoll::Ready(value) => return value,
      ShimPoll::Pending => {}
    }
  }
}

trait ExecExt {
  fn execute_sync(&mut self, proto: &ShimRc<ShimProto>, abort: &ShimAbort) -> ShimResult<LuaValue>;

  fn execute_sync_with_timeout(
    &mut self,
    proto: &ShimRc<ShimProto>,
    abort: &ShimAbort,
    timeout: ShimBudget,
  ) -> ShimResult<LuaValue>;
}

impl<H: ShimLuaHost> ExecExt for ShimVm<H> {
  fn execute_sync(&mut self, proto: &ShimRc<ShimProto>, abort: &ShimAbort) -> ShimResult<LuaValue> {
    block_on(ShimVm::execute(self, proto, abort))
  }

  fn execute_sync_with_timeout(
    &mut self,
    proto: &ShimRc<ShimProto>,
    abort: &ShimAbort,
    timeout: ShimBudget,
  ) -> ShimResult<LuaValue> {
    block_on(ShimVm::execute_with_timeout(self, proto, abort, timeout))
  }
}

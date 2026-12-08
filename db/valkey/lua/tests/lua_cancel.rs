use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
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

fn block_on<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  loop {
    match future.as_mut().poll(&mut cx) {
      Poll::Ready(value) => return value,
      Poll::Pending => {}
    }
  }
}

fn loop_proto() -> Rc<anydb_valkey_lua::LuaProto> {
  compile("local i = 0 while i < 10000 do i = i + 1 end return i")
}

#[test]
fn instruction_budget_and_abort_are_enforced() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_budget(50);
  assert!(matches!(
    vm.execute(&loop_proto(), &abort),
    Err(Error::BudgetExhausted)
  ));
  let source = AbortSource::new();
  source.abort();
  let abort = source.token();
  let mut vm = LuaVm::new();
  assert!(matches!(
    vm.execute(&loop_proto(), &abort),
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
  let mut vm = LuaVm::new();
  let err = vm
    .execute_with_timeout(&loop_proto(), &abort, budget)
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
  let mut vm = LuaVm::with_budget(1_000_000);
  let value = block_on(vm.execute_async(&proto, &abort)).expect("async execution");
  assert_eq!(value, LuaValue::Number(10_000.0));

  let source = AbortSource::new();
  source.abort();
  let abort = source.token();
  let mut vm = LuaVm::new();
  let err = block_on(vm.execute_async(&proto, &abort)).expect_err("abort");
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
  let mut vm = LuaVm::new();
  let err =
    block_on(vm.execute_async_with_timeout(&loop_proto(), &abort, budget)).expect_err("timeout");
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
  let mut vm = LuaVm::new();
  let err = vm
    .execute_with_timeout(&proto, &abort, budget)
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
  let mut vm = LuaVm::new();
  let err = vm
    .execute_with_timeout(&proto, &abort, budget)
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
  let mut vm = LuaVm::with_budget(100);
  assert!(matches!(
    vm.execute(&proto, &abort),
    Err(Error::BudgetExhausted)
  ));
}

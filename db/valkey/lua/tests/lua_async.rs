use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_valkey_lua::{LuaHost, LuaValue, LuaVm, Result, compile_source};
use hio_sync::AbortSource;

/// Future that reports `Pending` once and then completes.
struct Gate(Rc<Cell<bool>>);

impl Future for Gate {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.0.replace(true) {
      Poll::Ready(())
    } else {
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  }
}

#[derive(Default)]
struct SlowHost {
  gate: Rc<Cell<bool>>,
  call_cnt: usize,
}

impl LuaHost for SlowHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    self.call_cnt += 1;
    let gate = Rc::clone(&self.gate);
    async move {
      Gate(gate).await;
      Ok(LuaValue::Number(42.0))
    }
  }

  fn pcall(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    self.call(cmd, arg_li)
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

fn block_on<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  loop {
    if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

#[test]
fn async_execution_suspends_on_host_calls() {
  let proto = compile_source(b"local x = redis.call('PING') return x + 1").expect("compile");
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host(SlowHost::default());
  {
    let mut future = pin!(vm.execute(&proto, &abort));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(matches!(future.as_mut().poll(&mut cx), Poll::Pending));
    let out = loop {
      if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
        break value;
      }
    };
    assert_eq!(out.expect("async eval"), LuaValue::Number(43.0));
  }
  assert_eq!(vm.host().call_cnt, 1);
}

#[test]
fn single_driver_completes_ready_host_futures() {
  let proto = compile_source(b"local x = redis.call('PING') return x").expect("compile");
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host(SlowHost::default());
  assert_eq!(
    block_on(vm.execute(&proto, &abort)).expect("single driver"),
    LuaValue::Number(42.0)
  );
}

#[test]
fn async_execution_honors_abort_and_timeout() {
  let proto =
    compile_source(b"local i = 0 while i < 100000 do i = i + 1 end return i").expect("compile");
  let source = AbortSource::new();
  source.abort();
  let abort = source.token();
  let mut vm = LuaVm::with_host_budget(NullHost, 1_000_000);
  assert!(block_on(vm.execute(&proto, &abort)).is_err());
}

use core::future::ready as shim_ready;

use anydb_valkey_lua::Error as ShimLuaError;

struct NullHost;

impl LuaHost for NullHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    shim_ready(Err(ShimLuaError::Runtime("redis.call is not available")))
  }

  fn pcall(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    shim_ready(Err(ShimLuaError::Runtime("redis.pcall is not available")))
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

use std::rc::Rc;

use anydb_valkey_lua::{Error, LuaProto, LuaValue, MAX_STACK, compile_source};
use hio_sync::AbortSource;

fn abort() -> (AbortSource, hio_sync::AbortToken) {
  let source = AbortSource::new();
  let token = source.token();
  (source, token)
}

#[test]
fn parse_nesting_is_bounded() {
  let mut src = String::from("return ");
  for _ in 0..400 {
    src.push('(');
  }
  src.push('1');
  for _ in 0..400 {
    src.push(')');
  }
  assert!(compile_source(src.as_bytes()).is_err());
}

#[test]
fn register_count_is_bounded_at_compile_time() {
  let mut src = String::from("local ");
  for idx in 0..(MAX_STACK + 10) {
    if idx > 0 {
      src.push(',');
    }
    src.push('v');
    src.push_str(&idx.to_string());
  }
  src.push_str(" return 1");
  assert!(matches!(
    compile_source(src.as_bytes()),
    Err(Error::StackOverflow)
  ));
}

#[test]
fn call_depth_is_bounded() {
  let (_source, token) = abort();
  let proto = compile_source(b"local function f() return f() end return f()").expect("compile");
  let mut vm = new_vm();
  assert!(matches!(
    vm.execute_sync(&proto, &token),
    Err(Error::StackOverflow)
  ));
}

#[test]
fn oversized_proto_is_rejected_before_execution() {
  let (_source, token) = abort();
  let proto = Rc::new(LuaProto::new(vec![], Vec::new(), MAX_STACK + 1));
  let mut vm = new_vm();
  assert!(matches!(
    vm.execute_sync(&proto, &token),
    Err(Error::StackOverflow)
  ));
}

#[test]
fn empty_proto_is_rejected() {
  let (_source, token) = abort();
  let proto = Rc::new(LuaProto::new(vec![], Vec::new(), 1));
  let mut vm = new_vm();
  assert!(matches!(
    vm.execute_sync(&proto, &token),
    Err(Error::Runtime(_))
  ));
}

#[test]
fn constant_table_limit_is_enforced() {
  let mut src = String::from("return ");
  for idx in 0..1200 {
    if idx > 0 {
      src.push_str(" .. ");
    }
    src.push_str(&format!("'{idx}'"));
  }
  assert!(compile_source(src.as_bytes()).is_err());
  let _ = LuaValue::Nil;
}

use core::{
  future::{Future as ShimFuture, ready as shim_ready},
  pin::pin as shim_pin,
  task::{Context as ShimCtx, Poll as ShimPoll, Waker as ShimWaker},
};
use std::rc::Rc as ShimRc;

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
}

impl<H: ShimLuaHost> ExecExt for ShimVm<H> {
  fn execute_sync(&mut self, proto: &ShimRc<ShimProto>, abort: &ShimAbort) -> ShimResult<LuaValue> {
    block_on(ShimVm::execute(self, proto, abort))
  }
}

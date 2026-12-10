use anydb_valkey_lua::LuaValue;
use hio_sync::AbortSource;

fn eval(src: &str) -> LuaValue {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  vm.eval_sync(src.as_bytes(), &abort)
    .unwrap_or_else(|err| panic!("eval failed: {err}\n{src}"))
}

fn text(src: &str) -> Box<[u8]> {
  match eval(src) {
    LuaValue::Str(raw) => raw,
    other => panic!("expected string, got {other:?}"),
  }
}

#[test]
fn pcall_returns_status_and_values() {
  let out = text(
    "local ok, a, b = pcall(function() return 1, 2 end) return tostring(ok) .. ':' .. a .. ':' .. b",
  );
  assert_eq!(out, Box::from(b"true:1:2".as_slice()));
  let out = text(
    "local ok, err = pcall(function() error('boom') end) return tostring(ok) .. ':' .. type(err)",
  );
  assert_eq!(out, Box::from(b"false:string".as_slice()));
  assert_eq!(
    text("local ok = pcall(function() local x = nil return x.y end) return tostring(ok)"),
    Box::from(b"false".as_slice())
  );
}

#[test]
fn xpcall_runs_the_handler() {
  let out = text(
    "local ok, msg = xpcall(function() error('boom') end, function(e) return 'handled' end) return tostring(ok) .. ':' .. msg",
  );
  assert_eq!(out, Box::from(b"false:handled".as_slice()));
  let out = text(
    "local ok, v = xpcall(function(a) return a * 2 end, tostring, 21) return tostring(ok) .. ':' .. v",
  );
  assert_eq!(out, Box::from(b"true:42".as_slice()));
}

#[test]
fn assert_and_error_propagate() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(vm.eval_sync(b"assert(false, 'nope')", &abort).is_err());
  assert!(vm.eval_sync(b"error('bad')", &abort).is_err());
  let value = eval("assert(true, 'unused') return 42");
  assert_eq!(value, LuaValue::Number(42.0));
}

#[test]
fn pcall_catches_nested_metamethod_errors() {
  let out = text(
    "local t = setmetatable({}, {__index = function() error('meta') end}) local ok, err = pcall(function() return t.x end) return tostring(ok) .. ':' .. type(err)",
  );
  assert_eq!(out, Box::from(b"false:string".as_slice()));
}

#[test]
fn runtime_errors_are_errors() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(vm.eval_sync(b"local x = nil return x.y", &abort).is_err());
  assert!(vm.eval_sync(b"return 1 + {}", &abort).is_err());
  assert!(vm.eval_sync(b"return 'a' < 1", &abort).is_err());
}

#[test]
fn pcall_preserves_non_string_error_values() {
  let out = text(
    "local ok, e = pcall(function() error({code = 7}) end) return tostring(ok) .. ':' .. type(e) .. ':' .. e.code",
  );
  assert_eq!(out, Box::from(b"false:table:7".as_slice()));
  let out = text(
    "local ok, e = pcall(function() error(42) end) return tostring(ok) .. ':' .. type(e) .. ':' .. e",
  );
  assert_eq!(out, Box::from(b"false:number:42".as_slice()));
  let out = text(
    "local ok, e = xpcall(function() error({code = 9}) end, function(v) return type(v) .. v.code end) return tostring(ok) .. ':' .. e",
  );
  assert_eq!(out, Box::from(b"false:table9".as_slice()));
}

use core::{
  future::{Future as ShimFuture, ready as shim_ready},
  pin::pin as shim_pin,
  task::{Context as ShimCtx, Poll as ShimPoll, Waker as ShimWaker},
};

use anydb_valkey_lua::{
  Error as ShimLuaError, LuaHost as ShimLuaHost, LuaVm as ShimVm, Result as ShimResult,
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

trait EvalExt {
  fn eval_sync(&mut self, src: &[u8], abort: &ShimAbort) -> ShimResult<LuaValue>;
}

impl<H: ShimLuaHost> EvalExt for ShimVm<H> {
  fn eval_sync(&mut self, src: &[u8], abort: &ShimAbort) -> ShimResult<LuaValue> {
    block_on(ShimVm::eval(self, src, abort))
  }
}

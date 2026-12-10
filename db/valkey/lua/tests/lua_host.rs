use core::{
  future::{Future, ready},
  mem::take,
  str,
};

use anydb_base::{Error as BaseError, TimeoutKind};
use anydb_valkey_lua::{Error, LuaHost, LuaValue, LuaVm, Result};
use hio_sync::AbortSource;

#[derive(Default)]
struct TestHost {
  log_li: Vec<(i32, Vec<u8>)>,
}

impl LuaHost for TestHost {
  fn call(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    ready(match cmd {
      b"GET" => Ok(LuaValue::text("value")),
      b"ECHO" => Ok(arg_li.first().cloned().unwrap_or_default()),
      _ => Err(Error::Runtime("unknown command")),
    })
  }

  fn pcall(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    self.call(cmd, arg_li)
  }

  fn log(&mut self, level: i32, msg: &[u8]) {
    self.log_li.push((level, msg.to_vec()));
  }
}

struct FatalHost {
  err: Option<Error>,
}

impl LuaHost for FatalHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    ready(Err(Error::Runtime("unused")))
  }

  fn pcall(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    ready(match self.err.take() {
      Some(err) => Err(err),
      None => Err(Error::Runtime("no configured error")),
    })
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

fn eval_with_host(src: &str) -> (Result<LuaValue>, TestHost) {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host(TestHost::default());
  let out = vm.eval_sync(src.as_bytes(), &abort);
  let host = take(vm.host_mut());
  (out, host)
}

#[test]
fn host_commands_and_helpers_are_reachable() {
  let (out, host) = eval_with_host(
    "redis.log(2, 'hello') \
     local a = redis.call('GET', 'k') \
     local b = redis.call('ECHO', 7) \
     local c = redis.sha1hex('abc') \
     return a .. ':' .. b .. ':' .. c",
  );
  assert_eq!(
    out.expect("eval"),
    LuaValue::text("value:7:a9993e364706816aba3e25717850c26c9cd0d89d")
  );
  assert_eq!(host.log_li, vec![(2, b"hello".to_vec())]);
}

#[test]
fn redis_call_errors_propagate_but_pcall_returns_an_error_table() {
  let (out, _) = eval_with_host("return type(redis.pcall('MISSING'))");
  assert_eq!(out.expect("pcall type"), LuaValue::text("table"));
  let (out, _) = eval_with_host("return redis.pcall('MISSING').err");
  match out.expect("pcall result") {
    LuaValue::Str(raw) => {
      let text = str::from_utf8(&raw).unwrap_or_default();
      assert!(text.contains("unknown command"));
    }
    other => panic!("expected error text, got {other:?}"),
  }
  let (out, _) = eval_with_host("return redis.call('MISSING')");
  assert!(out.is_err());
}

#[test]
fn host_call_inside_sync_callback_fails_without_corrupting_state() {
  let (out, _) = eval_with_host(
    "local ok, err = pcall(function() return redis.call('GET', 'k') end) \
     local ok2, value = pcall(function() return 2 + 3 end) \
     return tostring(ok) .. ':' .. type(err) .. ':' .. tostring(ok2) .. ':' .. value",
  );
  assert_eq!(out.expect("eval"), LuaValue::text("false:string:true:5"));
}

#[test]
fn host_call_inside_sort_comparator_fails_cleanly() {
  let (out, _) = eval_with_host(
    "local t = {2, 1} \
     local ok, err = pcall(function() \
       table.sort(t, function(a, b) redis.call('GET', 'k') return a < b end) \
     end) \
     return tostring(ok) .. ':' .. type(err)",
  );
  assert_eq!(out.expect("eval"), LuaValue::text("false:string"));
}

fn redis_pcall_with(err: Error) -> Result<LuaValue> {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host(FatalHost { err: Some(err) });
  vm.eval_sync(b"return redis.pcall('GET', 'k')", &abort)
}

#[test]
fn redis_pcall_does_not_swallow_fatal_errors() {
  assert!(matches!(
    redis_pcall_with(Error::BudgetExhausted),
    Err(Error::BudgetExhausted)
  ));
  assert!(matches!(
    redis_pcall_with(Error::Base(BaseError::Canceled)),
    Err(Error::Base(BaseError::Canceled))
  ));
  assert!(matches!(
    redis_pcall_with(Error::Base(BaseError::Timeout(TimeoutKind::Statement))),
    Err(Error::Base(BaseError::Timeout(TimeoutKind::Statement)))
  ));
}

#[test]
fn reply_helpers_versions_and_binary_echo_are_exposed() {
  let (out, _) = eval_with_host("return redis.status_reply('OK').ok");
  assert_eq!(out.expect("status"), LuaValue::text("OK"));
  let (out, _) = eval_with_host("return redis.error_reply('bad').err");
  assert_eq!(out.expect("error"), LuaValue::text("bad"));
  let (out, _) =
    eval_with_host("return redis.replicate_commands() and redis.setresp(3) == nil and 1 or 0");
  assert_eq!(out.expect("repl"), LuaValue::Number(1.0));
  let (out, _) = eval_with_host(
    "return #redis.REDIS_VERSION > 0 and #redis.VALKEY_VERSION > 0 and redis.LOG_WARNING == 3 and 1 or 0",
  );
  assert_eq!(out.expect("versions"), LuaValue::Number(1.0));
  let (out, _) = eval_with_host("return #redis.call('ECHO', string.char(0, 255))");
  assert_eq!(out.expect("binary echo"), LuaValue::Number(2.0));
}

#[test]
fn noop_host_rejects_calls() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(
    vm.eval_sync(b"return redis.call('GET', 'k')", &abort)
      .is_err()
  );
  let out = vm
    .eval_sync(
      b"local ok = redis.pcall('GET', 'k') return tostring(ok ~= nil)",
      &abort,
    )
    .expect("pcall");
  assert_eq!(out, LuaValue::text("true"));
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

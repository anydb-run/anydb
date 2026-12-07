use core::mem::take;

use anydb_base::{Error as BaseError, TimeoutKind};
use anydb_valkey_lua::{Error, LuaHostSpi, LuaValue, LuaVm, NoopLuaHost, Result};
use hio_sync::AbortSource;

#[derive(Default)]
struct TestHost {
  log_li: Vec<(i32, String)>,
}

impl LuaHostSpi for TestHost {
  fn call(&mut self, cmd: &str, arg_li: &[LuaValue]) -> Result<LuaValue> {
    match cmd {
      "GET" => Ok(LuaValue::Str(Box::from("value"))),
      "ECHO" => Ok(arg_li.first().cloned().unwrap_or_default()),
      _ => Err(Error::Runtime("unknown command")),
    }
  }

  fn pcall(&mut self, cmd: &str, arg_li: &[LuaValue]) -> Result<LuaValue> {
    self.call(cmd, arg_li)
  }

  fn log(&mut self, level: i32, msg: &str) {
    self.log_li.push((level, msg.to_owned()));
  }

  fn sha1hex(&mut self, raw: &[u8]) -> Result<Box<str>> {
    Ok(Box::from(format!("{}!", raw.len())))
  }
}

struct FatalHost {
  err: Option<Error>,
}

impl LuaHostSpi for FatalHost {
  fn call(&mut self, _cmd: &str, _arg_li: &[LuaValue]) -> Result<LuaValue> {
    Err(Error::Runtime("unused"))
  }

  fn pcall(&mut self, _cmd: &str, _arg_li: &[LuaValue]) -> Result<LuaValue> {
    match self.err.take() {
      Some(err) => Err(err),
      None => Err(Error::Runtime("no configured error")),
    }
  }

  fn log(&mut self, _level: i32, _msg: &str) {}

  fn sha1hex(&mut self, _raw: &[u8]) -> Result<Box<str>> {
    Ok(Box::from(""))
  }
}

fn eval_with_host(src: &str) -> (Result<LuaValue>, TestHost) {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host(TestHost::default());
  let out = vm.eval(src.as_bytes(), &abort);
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
  assert_eq!(out.expect("eval"), LuaValue::Str(Box::from("value:7:3!")));
  assert_eq!(host.log_li, vec![(2, "hello".to_owned())]);
}

#[test]
fn redis_call_errors_propagate_but_pcall_returns_text() {
  let (out, _) = eval_with_host("return redis.pcall('MISSING')");
  match out.expect("pcall result") {
    LuaValue::Str(raw) => assert!(raw.contains("unknown command")),
    other => panic!("expected error text, got {other:?}"),
  }
  let (out, _) = eval_with_host("return redis.call('MISSING')");
  assert!(out.is_err());
}

fn redis_pcall_with(err: Error) -> Result<LuaValue> {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host(FatalHost { err: Some(err) });
  vm.eval(b"return redis.pcall('GET', 'k')", &abort)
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
fn noop_host_rejects_calls() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::new();
  assert!(vm.eval(b"return redis.call('GET', 'k')", &abort).is_err());
  let out = vm
    .eval(
      b"local ok = redis.pcall('GET', 'k') return tostring(ok ~= nil)",
      &abort,
    )
    .expect("pcall");
  assert_eq!(out, LuaValue::Str(Box::from("true")));
  let _ = NoopLuaHost;
}

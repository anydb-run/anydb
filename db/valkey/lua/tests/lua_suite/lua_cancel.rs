use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{Error as BaseError, TimeoutBudget, TimeoutKind};
use anydb_valkey_lua::{
  Error, FunctionRegistry, LuaValue, LuaVm, ScriptStore, compile_with_timeout,
};
use hio_sync::AbortSource;

use crate::support::{NullHost, block_on, new_vm};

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
    block_on(vm.execute(&loop_proto(), &abort)),
    Err(Error::BudgetExhausted)
  ));
  let source = AbortSource::new();
  source.abort();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(matches!(
    block_on(vm.execute(&loop_proto(), &abort)),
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
  let err = block_on(vm.execute_with_timeout(&loop_proto(), &abort, budget))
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
  let err =
    block_on(vm.execute_with_timeout(&proto, &abort, budget)).expect_err("expired deadline");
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
  // Optimized builds may exhaust the independent instruction quota before the deadline.
  let mut vm = LuaVm::with_host_budget(NullHost, u32::MAX);
  let err = block_on(vm.execute_with_timeout(&proto, &abort, budget))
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
    block_on(vm.execute(&proto, &abort)),
    Err(Error::BudgetExhausted)
  ));
}

#[test]
fn explicit_timeout_escapes_pattern_and_coroutine_without_affecting_next_run() {
  for src in [
    "local ok=pcall(function() while true do end end) return ok",
    "local s=string.rep('a',500) return pcall(function() return string.match(s,'^a*a*a*b') end)",
    "local t=coroutine.create(function() while true do end end) return coroutine.resume(t)",
  ] {
    let source = AbortSource::new();
    let mut vm = LuaVm::with_host_budget(NullHost, u32::MAX);
    let proto = compile(src);
    let timeout = TimeoutBudget::new(None, Some(Instant::now() + Duration::from_millis(1)), None);
    let err = block_on(vm.execute_with_timeout(&proto, &source.token(), timeout)).unwrap_err();
    assert!(
      matches!(
        err,
        Error::Base(BaseError::Timeout(TimeoutKind::Transaction))
      ),
      "{err:?}"
    );
    assert!(block_on(vm.execute(&compile("return 1"), &source.token())).is_ok());
  }
}

#[test]
fn expired_compilation_cannot_publish_a_script_or_library() {
  let source = AbortSource::new();
  let abort = source.token();
  let expired = TimeoutBudget::new(Some(Instant::now()), None, None);
  let src = b"return 1";
  let mut vm = new_vm();
  vm.set_timeout(expired);

  // A timeout must win over syntax errors before lexing the first token.
  assert!(matches!(
    compile_with_timeout(b"@", expired),
    Err(Error::Base(BaseError::Timeout(TimeoutKind::Statement)))
  ));
  let mut store = ScriptStore::new();
  let err = store.prepare_eval(&mut vm, src, &[], &[]).unwrap_err();
  assert!(matches!(
    err,
    Error::Base(BaseError::Timeout(TimeoutKind::Statement))
  ));
  assert!(store.find(&ScriptStore::sha1hex(src)).is_err());

  let mut registry = FunctionRegistry::new();
  let lib = b"#!lua name=lib\nredis.register_function('one', function() return 1 end)";
  let err = block_on(vm.function_load(&mut registry, lib, &abort)).unwrap_err();
  assert!(matches!(
    err,
    Error::Base(BaseError::Timeout(TimeoutKind::Statement))
  ));
  assert!(registry.lib_name_li().next().is_none());
  vm.set_timeout(TimeoutBudget::empty());
  assert_eq!(
    block_on(vm.function_load(&mut registry, lib, &abort)).unwrap(),
    1
  );
}

#[test]
fn deep_pattern_stops_before_exhausting_the_worker_stack() {
  let source = AbortSource::new();
  let mut vm = new_vm();
  let simple = compile("local s=string.rep('a',5000) return string.len(string.match(s,s))");
  assert!(block_on(vm.execute(&simple, &source.token())).is_ok());
  let proto = compile("return string.match(string.rep('a',5000),string.rep('a?',5000))");
  let err = block_on(vm.execute(&proto, &source.token())).unwrap_err();
  assert!(
    matches!(err, Error::Runtime("pattern too complex")),
    "{err:?}"
  );
}

#[test]
fn pattern_find_exhausts_instruction_budget() {
  let source = AbortSource::new();
  let plain_proto = compile("return string.find(string.rep('a', 50000), 'b', 1, true)");
  let mut vm_plain = LuaVm::with_host_budget(NullHost, 32);
  let err_plain = block_on(vm_plain.execute(&plain_proto, &source.token())).unwrap_err();
  assert!(matches!(err_plain, Error::BudgetExhausted), "{err_plain:?}");

  let pat_proto = compile("return string.find(string.rep('a', 25), string.rep('a?', 25) .. 'b')");
  let mut vm_pat = LuaVm::with_host_budget(NullHost, 32);
  let err_pat = block_on(vm_pat.execute(&pat_proto, &source.token())).unwrap_err();
  assert!(matches!(err_pat, Error::BudgetExhausted), "{err_pat:?}");
}

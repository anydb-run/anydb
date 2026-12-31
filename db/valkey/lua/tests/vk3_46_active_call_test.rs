//! Per-resource active execution tracking and cooperative cancellation tests.

use core::future::{Future, ready};
use std::{cell::Cell, rc::Rc};

use anydb_base::{DatabaseId, Error as BaseError, OrgId};
use anydb_valkey_lua::{
  ActiveCallKind, Error, FcallArgs, KillOutcome, LuaHost, LuaValue, LuaVm, Result, ScriptStore,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

/// Host that rejects every `redis.call` and `redis.pcall`.
struct NullHost;

impl LuaHost for NullHost {
  fn call(&mut self, _cmd: &[u8], _arg_li: &[LuaValue]) -> impl Future<Output = Result<LuaValue>> {
    ready(Err(Error::Runtime("redis.call is not available")))
  }

  fn pcall(&mut self, _cmd: &[u8], _arg_li: &[LuaValue]) -> impl Future<Output = Result<LuaValue>> {
    ready(Err(Error::Runtime("redis.pcall is not available")))
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

/// Host that invokes a callback once during `redis.call`.
struct HookHost<F> {
  hook: Option<F>,
}

impl<F: FnOnce() -> Result<LuaValue>> HookHost<F> {
  fn new(hook: F) -> Self {
    Self { hook: Some(hook) }
  }
}

impl<F: FnOnce() -> Result<LuaValue>> LuaHost for HookHost<F> {
  fn call(&mut self, _cmd: &[u8], _arg_li: &[LuaValue]) -> impl Future<Output = Result<LuaValue>> {
    let out = match self.hook.take() {
      Some(hook) => hook(),
      None => Ok(LuaValue::Nil),
    };
    ready(out)
  }

  fn pcall(&mut self, _cmd: &[u8], _arg_li: &[LuaValue]) -> impl Future<Output = Result<LuaValue>> {
    ready(Err(Error::Runtime("redis.pcall is not available")))
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

fn block_on<F: Future>(future: F) -> F::Output {
  MockRuntime::new().expect("mock runtime").block_on(future)
}

#[test]
fn idle_resource_reports_no_active_call_and_not_busy() {
  let store = ScriptStore::for_resource(OrgId::new(4601), DatabaseId::new(1));
  assert_eq!(store.active_call_count(), 0);
  assert!(store.active_call_info().is_none());
  assert_eq!(store.kill_active_script(), KillOutcome::NotBusy);
  assert_eq!(store.kill_active_function(), KillOutcome::NotBusy);
}

#[test]
fn read_only_active_script_and_function_cancel_and_cleanup() {
  let store = ScriptStore::for_resource(OrgId::new(4602), DatabaseId::new(1));
  let parent = AbortSource::new();
  let parent_token = parent.token();

  let guard = store.begin_script_call(b"abc123", &parent_token);
  assert_eq!(store.active_call_count(), 1);
  let info = store.active_call_info().expect("active script info");
  assert_eq!(info.id, guard.id());
  assert_eq!(info.kind, ActiveCallKind::Script);
  assert_eq!(info.name.as_ref(), b"abc123");
  assert!(!info.wrote);
  assert!(!info.killed);
  let _ = info.duration_ms();

  assert_eq!(store.kill_active_function(), KillOutcome::NotBusy);
  assert!(!guard.token().is_aborted());

  assert_eq!(store.kill_active_script(), KillOutcome::Killed);
  assert!(guard.token().is_aborted());
  assert!(!parent.is_aborted());
  assert!(store.active_call_info().expect("killed info").killed);
  assert_eq!(store.kill_active_script(), KillOutcome::NotBusy);

  drop(guard);
  assert_eq!(store.active_call_count(), 0);
  assert!(store.active_call_info().is_none());
  assert_eq!(store.kill_active_script(), KillOutcome::NotBusy);

  let func_guard = store.begin_function_call(b"my_fn", &parent_token);
  assert!(!func_guard.token().is_aborted());
  assert_eq!(store.active_call_count(), 1);
  assert_eq!(store.kill_active_script(), KillOutcome::NotBusy);
  assert_eq!(store.kill_active_function(), KillOutcome::Killed);
  assert!(func_guard.token().is_aborted());
  assert!(!parent.is_aborted());

  drop(func_guard);
  assert_eq!(store.active_call_count(), 0);
  assert!(store.active_call_info().is_none());
}

#[test]
fn wrote_call_refuses_kill_and_remains_unaborted() {
  let store = ScriptStore::for_resource(OrgId::new(4603), DatabaseId::new(1));
  let parent = AbortSource::new();
  let parent_token = parent.token();

  let script_guard = store.begin_script_call(b"writer_sha", &parent_token);
  assert!(script_guard.mark_wrote());
  assert!(store.active_call_info().expect("script info").wrote);
  assert_eq!(store.kill_active_script(), KillOutcome::Unkillable);
  assert!(!script_guard.token().is_aborted());
  drop(script_guard);
  assert_eq!(store.active_call_count(), 0);

  let func_guard = store.begin_function_call(b"writer_fn", &parent_token);
  assert!(store.mark_call_wrote(func_guard.id()));
  assert!(store.active_call_info().expect("func info").wrote);
  assert_eq!(store.kill_active_function(), KillOutcome::Unkillable);
  assert!(!func_guard.token().is_aborted());
  drop(func_guard);
  assert_eq!(store.active_call_count(), 0);

  let ro = store.begin_script_call(b"ro_sha", &parent_token);
  let rw = store.begin_script_call(b"rw_sha", &parent_token);
  assert!(rw.mark_wrote());
  assert_eq!(store.active_call_count(), 2);
  assert_eq!(store.kill_active_script(), KillOutcome::Unkillable);
  assert!(!ro.token().is_aborted());
  assert!(!rw.token().is_aborted());
  drop(ro);
  assert_eq!(store.active_call_count(), 1);
  drop(rw);
  assert_eq!(store.active_call_count(), 0);
}

#[test]
fn active_state_is_isolated_per_resource() {
  let store_a = ScriptStore::for_resource(OrgId::new(4604), DatabaseId::new(1));
  let peer_a = ScriptStore::for_resource(OrgId::new(4604), DatabaseId::new(1));
  let other_db = ScriptStore::for_resource(OrgId::new(4604), DatabaseId::new(2));
  let other_org = ScriptStore::for_resource(OrgId::new(4605), DatabaseId::new(1));
  let parent = AbortSource::new();
  let parent_token = parent.token();

  let guard = store_a.begin_script_call(b"tenant_a", &parent_token);
  assert_eq!(other_db.active_call_count(), 0);
  assert!(other_db.active_call_info().is_none());
  assert_eq!(other_db.kill_active_script(), KillOutcome::NotBusy);
  assert_eq!(other_org.active_call_count(), 0);
  assert!(other_org.active_call_info().is_none());
  assert_eq!(other_org.kill_active_script(), KillOutcome::NotBusy);
  assert!(!guard.token().is_aborted());

  assert_eq!(peer_a.active_call_count(), 1);
  assert_eq!(peer_a.kill_active_script(), KillOutcome::Killed);
  assert!(guard.token().is_aborted());
  drop(guard);
  assert_eq!(peer_a.active_call_count(), 0);
}

#[test]
fn kill_after_finish_is_not_busy_and_next_call_is_clean() {
  let mut store = ScriptStore::for_resource(OrgId::new(4606), DatabaseId::new(1));
  let parent = AbortSource::new();
  let parent_token = parent.token();

  let guard = store.begin_script_call(b"ephemeral", &parent_token);
  let finished_id = guard.id();
  drop(guard);
  assert_eq!(store.active_call_count(), 0);
  assert_eq!(store.kill_active_script(), KillOutcome::NotBusy);
  assert!(!store.mark_call_wrote(finished_id));

  let src = b"redis.call('CHECK') return 42";
  let expected_hex = ScriptStore::sha1hex(src);
  let observer = store.clone();
  let mut vm = LuaVm::with_host(HookHost::new(move || {
    assert_eq!(observer.active_call_count(), 1);
    let info = observer.active_call_info().expect("eval active info");
    assert_eq!(info.kind, ActiveCallKind::Script);
    assert_eq!(info.name.as_ref(), expected_hex.as_ref());
    assert_eq!(observer.kill_active_script(), KillOutcome::Killed);
    assert_eq!(observer.kill_active_script(), KillOutcome::NotBusy);
    Ok(LuaValue::Nil)
  }));
  let err = block_on(store.eval(&mut vm, src, &[], &[], &parent_token))
    .expect_err("killed eval must abort");
  assert!(matches!(err, Error::Base(BaseError::Canceled)));
  assert!(!parent.is_aborted());
  assert_eq!(store.active_call_count(), 0);
  assert_eq!(store.kill_active_script(), KillOutcome::NotBusy);

  let mut next_vm = LuaVm::with_host(NullHost);
  let value = block_on(store.eval(&mut next_vm, b"return 7", &[], &[], &parent_token))
    .expect("next call must not be poisoned");
  assert_eq!(value, LuaValue::Number(7.0));
  assert_eq!(store.active_call_count(), 0);

  let err = block_on(store.eval(&mut next_vm, b"return (", &[], &[], &parent_token))
    .expect_err("syntax error");
  assert!(matches!(err, Error::Syntax(_)));
  assert_eq!(store.active_call_count(), 0);
}

#[test]
fn fcall_tracks_and_cancels_without_double_registration() {
  let mut store = ScriptStore::for_resource(OrgId::new(4607), DatabaseId::new(1));
  let parent = AbortSource::new();
  let parent_token = parent.token();

  let mut compiler = LuaVm::with_host(NullHost);
  let lib_src =
    b"#!lua name=vk46\nredis.register_function('spin', function() return redis.call('CHECK') end)";
  let lib = block_on(compiler.compile_function(lib_src, &parent_token)).expect("compile lib");
  store.install_function(lib, true).expect("install lib");

  let call_guard = store.begin_function_call(b"spin", &parent_token);
  let observer = store.clone();
  let mut vm = LuaVm::with_host(HookHost::new(move || {
    assert_eq!(observer.active_call_count(), 1);
    let info = observer.active_call_info().expect("fcall active info");
    assert_eq!(info.kind, ActiveCallKind::Function);
    assert_eq!(info.name.as_ref(), b"spin");
    assert_eq!(observer.kill_active_script(), KillOutcome::NotBusy);
    assert_eq!(observer.kill_active_function(), KillOutcome::Killed);
    Ok(LuaValue::Nil)
  }));
  let err = block_on(store.fcall(
    &mut vm,
    b"spin",
    FcallArgs {
      key_li: &[],
      arg_li: &[],
      read_only: false,
    },
    call_guard.token(),
  ))
  .expect_err("killed fcall must abort");
  assert!(matches!(err, Error::Base(BaseError::Canceled)));
  assert_eq!(store.active_call_count(), 1);
  drop(call_guard);
  assert_eq!(store.active_call_count(), 0);
  assert!(!parent.is_aborted());

  let mut next_vm = LuaVm::with_host(HookHost::new(|| Ok(LuaValue::Number(9.0))));
  let value = block_on(store.fcall(
    &mut next_vm,
    b"spin",
    FcallArgs {
      key_li: &[],
      arg_li: &[],
      read_only: false,
    },
    &parent_token,
  ))
  .expect("next fcall must succeed");
  assert_eq!(value, LuaValue::Number(9.0));
  assert_eq!(store.active_call_count(), 0);
}

#[test]
fn evalsha_tracks_kills_handles_noscript_and_reuses_outer_guard() {
  let mut store = ScriptStore::for_resource(OrgId::new(4608), DatabaseId::new(1));
  let parent = AbortSource::new();
  let parent_token = parent.token();

  let missing = [b'0'; 40];
  let mut vm = LuaVm::with_host(NullHost);
  let err = block_on(store.evalsha(&mut vm, &missing, &[], &[], &parent_token))
    .expect_err("missing sha must return NOSCRIPT");
  assert!(matches!(err, Error::NoScript));
  assert_eq!(store.active_call_count(), 0);

  let src = b"redis.call('CHECK') return 42";
  let digest = store.load(src).expect("load script");
  let hex = ScriptStore::digest_hex(&digest);

  let observer = store.clone();
  let expected_hex = hex.clone();
  let mut kill_vm = LuaVm::with_host(HookHost::new(move || {
    assert_eq!(observer.active_call_count(), 1);
    let info = observer.active_call_info().expect("evalsha active info");
    assert_eq!(info.kind, ActiveCallKind::Script);
    assert_eq!(info.name.as_ref(), expected_hex.as_ref());
    assert_eq!(observer.kill_active_script(), KillOutcome::Killed);
    Ok(LuaValue::Nil)
  }));
  let err = block_on(store.evalsha(&mut kill_vm, &hex, &[], &[], &parent_token))
    .expect_err("killed evalsha must abort");
  assert!(matches!(err, Error::Base(BaseError::Canceled)));
  assert!(!parent.is_aborted());
  assert_eq!(store.active_call_count(), 0);

  let outer_guard = store.begin_script_call(&hex, &parent_token);
  let outer_id = outer_guard.id();
  let observer = store.clone();
  let mut reuse_vm = LuaVm::with_host(HookHost::new(move || {
    assert_eq!(observer.active_call_count(), 1);
    let info = observer.active_call_info().expect("outer evalsha info");
    assert_eq!(info.id, outer_id);
    assert!(observer.mark_call_wrote(outer_id));
    assert_eq!(observer.kill_active_script(), KillOutcome::Unkillable);
    Ok(LuaValue::Nil)
  }));
  let value = block_on(store.evalsha(&mut reuse_vm, &hex, &[], &[], outer_guard.token()))
    .expect("wrote evalsha must finish");
  assert_eq!(value, LuaValue::Number(42.0));
  assert_eq!(store.active_call_count(), 1);
  drop(outer_guard);
  assert_eq!(store.active_call_count(), 0);
}

#[test]
fn eval_reuses_outer_guard_without_duplicate_registration() {
  let mut store = ScriptStore::for_resource(OrgId::new(4609), DatabaseId::new(1));
  let parent = AbortSource::new();
  let parent_token = parent.token();

  let guard = store.begin_script_call(b"outer_eval", &parent_token);
  let outer_id = guard.id();
  let observer = store.clone();
  let mut vm = LuaVm::with_host(HookHost::new(move || {
    assert_eq!(observer.active_call_count(), 1);
    let info = observer.active_call_info().expect("outer eval info");
    assert_eq!(info.id, outer_id);
    assert_eq!(info.kind, ActiveCallKind::Script);
    assert_eq!(info.name.as_ref(), b"outer_eval");
    Ok(LuaValue::Nil)
  }));
  let value = block_on(store.eval(
    &mut vm,
    b"redis.call('CHECK') return 11",
    &[],
    &[],
    guard.token(),
  ))
  .expect("eval with outer guard must succeed");
  assert_eq!(value, LuaValue::Number(11.0));
  assert_eq!(store.active_call_count(), 1);
  drop(guard);
  assert_eq!(store.active_call_count(), 0);
}

#[test]
fn fcall_self_registers_and_cancels_without_outer_guard() {
  let mut store = ScriptStore::for_resource(OrgId::new(4610), DatabaseId::new(1));
  let parent = AbortSource::new();
  let parent_token = parent.token();

  let mut compiler = LuaVm::with_host(NullHost);
  let lib_src =
    b"#!lua name=vk46self\nredis.register_function('run', function() return redis.call('CHECK') end)";
  let lib = block_on(compiler.compile_function(lib_src, &parent_token)).expect("compile lib");
  store.install_function(lib, true).expect("install lib");

  let observer = store.clone();
  let mut vm = LuaVm::with_host(HookHost::new(move || {
    assert_eq!(observer.active_call_count(), 1);
    let info = observer
      .active_call_info()
      .expect("self-registered fcall info");
    assert_eq!(info.kind, ActiveCallKind::Function);
    assert_eq!(info.name.as_ref(), b"run");
    assert_eq!(observer.kill_active_script(), KillOutcome::NotBusy);
    assert_eq!(observer.kill_active_function(), KillOutcome::Killed);
    Ok(LuaValue::Nil)
  }));
  let err = block_on(store.fcall(
    &mut vm,
    b"run",
    FcallArgs {
      key_li: &[],
      arg_li: &[],
      read_only: false,
    },
    &parent_token,
  ))
  .expect_err("self-registered fcall must abort when killed");
  assert!(matches!(err, Error::Base(BaseError::Canceled)));
  assert!(!parent.is_aborted());
  assert_eq!(store.active_call_count(), 0);
  assert_eq!(store.kill_active_function(), KillOutcome::NotBusy);
}

#[test]
fn on_abort_hook_can_reenter_store_safely() {
  let store = ScriptStore::for_resource(OrgId::new(4611), DatabaseId::new(1));
  let parent = AbortSource::new();
  let guard = store.begin_script_call(b"hooked", &parent.token());
  let call_id = guard.id();
  let observer = store.clone();
  let hook_ran = Rc::new(Cell::new(false));
  let hook_flag = Rc::clone(&hook_ran);

  let _hook = guard.token().on_abort(Rc::new(move || {
    assert_eq!(observer.active_call_count(), 1);
    let info = observer.active_call_info().expect("info inside on_abort");
    assert!(info.killed);
    assert_eq!(observer.kill_active_script(), KillOutcome::NotBusy);
    assert!(observer.mark_call_wrote(call_id));
    hook_flag.set(true);
  }));

  assert_eq!(store.kill_active_script(), KillOutcome::Killed);
  assert!(hook_ran.get());
  assert!(guard.token().is_aborted());
  drop(guard);
  assert_eq!(store.active_call_count(), 0);
}

#[test]
fn function_active_state_is_isolated_per_resource() {
  let store_a = ScriptStore::for_resource(OrgId::new(4612), DatabaseId::new(1));
  let peer_a = ScriptStore::for_resource(OrgId::new(4612), DatabaseId::new(1));
  let other_db = ScriptStore::for_resource(OrgId::new(4612), DatabaseId::new(2));
  let other_org = ScriptStore::for_resource(OrgId::new(4613), DatabaseId::new(1));
  let parent = AbortSource::new();

  let guard = store_a.begin_function_call(b"tenant_fn", &parent.token());
  assert_eq!(other_db.active_call_count(), 0);
  assert!(other_db.active_call_info().is_none());
  assert_eq!(other_db.kill_active_function(), KillOutcome::NotBusy);
  assert_eq!(other_org.active_call_count(), 0);
  assert!(other_org.active_call_info().is_none());
  assert_eq!(other_org.kill_active_function(), KillOutcome::NotBusy);
  assert!(!guard.token().is_aborted());

  assert_eq!(peer_a.active_call_count(), 1);
  assert_eq!(peer_a.kill_active_function(), KillOutcome::Killed);
  assert!(guard.token().is_aborted());
  drop(guard);
  assert_eq!(peer_a.active_call_count(), 0);
}

#[test]
fn concurrent_script_and_function_and_rw_functions_follow_boundaries() {
  let store = ScriptStore::for_resource(OrgId::new(4614), DatabaseId::new(1));
  let parent = AbortSource::new();
  let parent_token = parent.token();

  let rw_script = store.begin_script_call(b"rw_script", &parent_token);
  assert!(rw_script.mark_wrote());
  let ro_fn = store.begin_function_call(b"ro_fn", &parent_token);
  assert_eq!(store.active_call_count(), 2);
  assert_eq!(store.kill_active_function(), KillOutcome::Killed);
  assert!(ro_fn.token().is_aborted());
  assert!(!rw_script.token().is_aborted());
  assert_eq!(store.kill_active_script(), KillOutcome::Unkillable);
  assert!(!rw_script.token().is_aborted());
  drop(ro_fn);
  drop(rw_script);
  assert_eq!(store.active_call_count(), 0);

  let ro_fn = store.begin_function_call(b"ro_fn2", &parent_token);
  let rw_fn = store.begin_function_call(b"rw_fn2", &parent_token);
  assert!(rw_fn.mark_wrote());
  assert_eq!(store.active_call_count(), 2);
  assert_eq!(store.kill_active_function(), KillOutcome::Unkillable);
  assert!(!ro_fn.token().is_aborted());
  assert!(!rw_fn.token().is_aborted());
  drop(ro_fn);
  drop(rw_fn);
  assert_eq!(store.active_call_count(), 0);
}

#[test]
fn parent_abort_cascades_and_kill_reports_not_busy() {
  let store = ScriptStore::for_resource(OrgId::new(4615), DatabaseId::new(1));
  let parent = AbortSource::new();
  let script_guard = store.begin_script_call(b"cascaded_script", &parent.token());
  let func_guard = store.begin_function_call(b"cascaded_fn", &parent.token());

  parent.abort();
  assert!(script_guard.token().is_aborted());
  assert!(func_guard.token().is_aborted());
  assert_eq!(store.kill_active_script(), KillOutcome::NotBusy);
  assert_eq!(store.kill_active_function(), KillOutcome::NotBusy);

  drop(script_guard);
  drop(func_guard);
  assert_eq!(store.active_call_count(), 0);
}

#[test]
fn active_call_guard_outlives_dropped_store_and_detaches_cache() {
  assert_eq!(ScriptStore::resource_count(), 0);
  let store = ScriptStore::for_resource(OrgId::new(4616), DatabaseId::new(1));
  assert_eq!(ScriptStore::resource_count(), 1);
  let parent = AbortSource::new();
  let guard = store.begin_script_call(b"outlive", &parent.token());
  drop(store);
  assert_eq!(ScriptStore::resource_count(), 1);
  assert!(guard.mark_wrote());
  drop(guard);
  assert_eq!(ScriptStore::resource_count(), 0);
}

//! Hostless static dispatch, host-dependent built-in dispatch, and external
//! closure host boundary isolation tests.

#![cfg(all(feature = "citext", feature = "pg_trgm"))]

use core::cell::Cell;
use std::{
  alloc::{GlobalAlloc, Layout, System},
  borrow::Cow,
  rc::Rc,
  time::Instant,
};

use anydb_plugin::{CitextPlugin, PgTrgmPlugin};
use anydb_plugin_core::{
  LocalPluginCallCtx, PluginFuncDef, PluginFuncHandler, PluginRegistry,
  SQLSTATE_UNDEFINED_FUNCTION, ScalarPluginFn, args, err_sqlstate, f32,
};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginHost, PluginResult, PluginScalarDispatch, PluginScope, PluginSqlResult,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId};
use hio_sync::AbortToken;

thread_local! {
  static TRACK_ALLOCS: Cell<bool> = const { Cell::new(false) };
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

fn record_alloc() {
  let _ = TRACK_ALLOCS.try_with(|track| {
    if track.get() {
      let _ = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
    }
  });
}

fn touch_alloc_cells() {
  let _ = TRACK_ALLOCS.try_with(|_| {});
  let _ = ALLOC_CNT.try_with(|_| {});
}

fn begin_alloc_tracking() {
  touch_alloc_cells();
  ALLOC_CNT.with(|cnt| cnt.set(0));
  TRACK_ALLOCS.with(|track| track.set(true));
}

fn end_alloc_tracking() -> usize {
  TRACK_ALLOCS.with(|track| track.set(false));
  ALLOC_CNT.with(Cell::get)
}

struct CountingAlloc;

// SAFETY: Delegates all allocations directly to `System` and only records per-thread counts when enabled.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record_alloc();
    // SAFETY: Caller upholds `GlobalAlloc::alloc` layout invariants; forwarded directly to `System`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: Caller upholds `GlobalAlloc::dealloc` invariants for pointers allocated via `System`.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record_alloc();
    // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` layout invariants; forwarded directly to `System`.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record_alloc();
    // SAFETY: Caller upholds `GlobalAlloc::realloc` invariants; forwarded directly to `System`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

/// Static host counting every [`PluginHost`] call and serving a borrowed GUC value.
struct StaticCountingHost {
  scope: PluginScope,
  thresh: &'static str,
  abort_token: AbortToken,
  aborted: bool,
  get_guc_calls: Cell<usize>,
  set_guc_calls: Cell<usize>,
  exec_sql_calls: Cell<usize>,
  abort_token_calls: Cell<usize>,
  is_aborted_calls: Cell<usize>,
  tenant_id_calls: Cell<usize>,
  db_id_calls: Cell<usize>,
  scope_calls: Cell<usize>,
}

impl StaticCountingHost {
  fn new(thresh: &'static str) -> Self {
    let probe = LocalPluginCallCtx::default();
    Self {
      scope: PluginScope::default(),
      thresh,
      abort_token: probe.abort_token(),
      aborted: false,
      get_guc_calls: Cell::new(0),
      set_guc_calls: Cell::new(0),
      exec_sql_calls: Cell::new(0),
      abort_token_calls: Cell::new(0),
      is_aborted_calls: Cell::new(0),
      tenant_id_calls: Cell::new(0),
      db_id_calls: Cell::new(0),
      scope_calls: Cell::new(0),
    }
  }

  fn reset_counts(&self) {
    self.get_guc_calls.set(0);
    self.set_guc_calls.set(0);
    self.exec_sql_calls.set(0);
    self.abort_token_calls.set(0);
    self.is_aborted_calls.set(0);
    self.tenant_id_calls.set(0);
    self.db_id_calls.set(0);
    self.scope_calls.set(0);
  }
}

impl PluginHost for StaticCountingHost {
  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    self.exec_sql_calls.set(self.exec_sql_calls.get() + 1);
    Ok(PluginSqlResult::default())
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    self.get_guc_calls.set(self.get_guc_calls.get() + 1);
    if name.eq_ignore_ascii_case("pg_trgm.similarity_threshold") {
      Some(Cow::Borrowed(self.thresh))
    } else {
      None
    }
  }

  fn set_guc(&mut self, _name: &str, _value: &str) {
    self.set_guc_calls.set(self.set_guc_calls.get() + 1);
  }

  fn abort_token(&self) -> AbortToken {
    self.abort_token_calls.set(self.abort_token_calls.get() + 1);
    self.abort_token.clone()
  }

  fn is_aborted(&self) -> bool {
    self.is_aborted_calls.set(self.is_aborted_calls.get() + 1);
    self.aborted
  }

  fn tenant_id(&self) -> TenantId {
    self.tenant_id_calls.set(self.tenant_id_calls.get() + 1);
    self.scope.tenant_id
  }

  fn db_id(&self) -> DatabaseId {
    self.db_id_calls.set(self.db_id_calls.get() + 1);
    self.scope.db_id
  }

  fn scope(&self) -> PluginScope {
    self.scope_calls.set(self.scope_calls.get() + 1);
    self.scope
  }
}

/// Host that panics on any call, proving hostless paths never touch [`PluginHost`].
struct PanicHost;

impl PluginHost for PanicHost {
  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    panic!("hostless scalar must not call exec_sql");
  }

  fn get_guc(&self, _name: &str) -> Option<Cow<'_, str>> {
    panic!("hostless scalar must not call get_guc");
  }

  fn set_guc(&mut self, _name: &str, _value: &str) {
    panic!("hostless scalar must not call set_guc");
  }

  fn abort_token(&self) -> AbortToken {
    panic!("hostless scalar must not call abort_token");
  }

  fn is_aborted(&self) -> bool {
    panic!("hostless scalar must not call is_aborted");
  }

  fn tenant_id(&self) -> TenantId {
    panic!("hostless scalar must not call tenant_id");
  }

  fn db_id(&self) -> DatabaseId {
    panic!("hostless scalar must not call db_id");
  }

  fn scope(&self) -> PluginScope {
    panic!("hostless scalar must not call scope");
  }
}

#[test]
fn hostless_10k_zero_alloc_and_zero_host_calls() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(CitextPlugin);
  registry
    .install_builtin("citext", None, None, false, false)
    .expect("install citext");

  let def = registry
    .resolve_func("citext_eq", 2)
    .expect("citext_eq resolved");
  assert!(matches!(
    def.handler,
    PluginFuncHandler::Dispatch(PluginScalarDispatch::Ptr(_))
  ));

  let dispatch = CitextPlugin
    .scalar_dispatch(0)
    .expect("citext_eq static dispatch");
  assert!(matches!(dispatch, PluginScalarDispatch::Ptr(_)));
  let PluginScalarDispatch::Ptr(ptr) = dispatch else {
    panic!("citext_eq must expose a static pointer");
  };

  let mut panic_host = PanicHost;
  let warm_ptr = ptr(&[Datum::Text("Alpha"), Datum::Text("alpha")]).expect("warm ptr");
  assert_eq!(warm_ptr, OwnedDatum::Bool(true));
  let warm_def = def
    .invoke_scalar(
      &[Datum::Text("Alpha"), Datum::Text("beta")],
      &mut panic_host,
    )
    .expect("warm def");
  assert_eq!(warm_def, OwnedDatum::Bool(false));

  begin_alloc_tracking();
  for _ in 0..10_000 {
    let via_ptr = ptr(&[Datum::Text("Alpha"), Datum::Text("alpha")]).expect("ptr");
    assert_eq!(via_ptr, OwnedDatum::Bool(true));
    let via_def = def
      .invoke_scalar(
        &[Datum::Text("Alpha"), Datum::Text("beta")],
        &mut panic_host,
      )
      .expect("def");
    assert_eq!(via_def, OwnedDatum::Bool(false));
  }
  let alloc_cnt = end_alloc_tracking();
  assert_eq!(alloc_cnt, 0, "hostless scalar dispatch must not allocate");

  let null_res = def
    .invoke_scalar(&[Datum::Null, Datum::Text("alpha")], &mut panic_host)
    .expect("strict null");
  assert_eq!(null_res, OwnedDatum::Null);

  let arity_failure = def
    .invoke_scalar(&[Datum::Text("alpha")], &mut panic_host)
    .expect_err("wrong arity must fail");
  assert_eq!(err_sqlstate(&arity_failure), SQLSTATE_UNDEFINED_FUNCTION);

  let missing = CitextPlugin
    .invoke_scalar("citext_missing", &[], &mut panic_host)
    .expect_err("missing name must fail");
  assert!(matches!(missing, PluginErr::NotFound(_)));
}

#[test]
fn host_config_read_10k_zero_dyn_host_and_zero_alloc() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(PgTrgmPlugin);
  registry
    .install_builtin("pg_trgm", None, None, false, false)
    .expect("install pg_trgm");

  let show_limit_def = registry
    .resolve_func("show_limit", 0)
    .expect("show_limit resolved");
  assert!(matches!(
    show_limit_def.handler,
    PluginFuncHandler::Dispatch(PluginScalarDispatch::Host(_))
  ));
  let similarity_op_def = registry
    .resolve_func("similarity_op", 2)
    .expect("similarity_op resolved");
  assert!(matches!(
    similarity_op_def.handler,
    PluginFuncHandler::Dispatch(PluginScalarDispatch::Host(_))
  ));

  let trgm = PgTrgmPlugin;
  let func_li = trgm.func_li();
  let dispatch_host_fn = |name: &str| {
    let idx = func_li
      .iter()
      .position(|def| def.name.as_ref() == name)
      .expect("host-dependent function in func_li");
    match trgm.scalar_dispatch(idx) {
      Some(PluginScalarDispatch::Host(ptr)) => ptr,
      _ => panic!("{name} must dispatch through a host pointer"),
    }
  };
  let show_limit = dispatch_host_fn("show_limit");
  let similarity_op = dispatch_host_fn("similarity_op");

  let mut static_host = StaticCountingHost::new("0.3");
  let warm = show_limit(&[], &mut static_host).expect("warm show_limit");
  assert_eq!(warm, OwnedDatum::Float4(0.3));
  static_host.reset_counts();

  begin_alloc_tracking();
  for _ in 0..10_000 {
    let res = show_limit(&[], &mut static_host).expect("show_limit");
    assert_eq!(res, OwnedDatum::Float4(0.3));
  }
  let alloc_cnt = end_alloc_tracking();
  assert_eq!(
    alloc_cnt, 0,
    "host-dependent static dispatch must not allocate"
  );
  assert_eq!(static_host.get_guc_calls.get(), 10_000);
  assert_eq!(static_host.set_guc_calls.get(), 0);
  assert_eq!(static_host.exec_sql_calls.get(), 0);
  assert_eq!(static_host.abort_token_calls.get(), 0);
  assert_eq!(static_host.is_aborted_calls.get(), 0);
  assert_eq!(static_host.tenant_id_calls.get(), 0);
  assert_eq!(static_host.db_id_calls.get(), 0);
  assert_eq!(static_host.scope_calls.get(), 0);

  // An unparsable threshold falls back to the compiled default; SET-time
  // validation lives in the GUC check hook, not in the call path.
  let mut bad_host = StaticCountingHost::new("bad");
  let fallback = show_limit(&[], &mut bad_host).expect("fallback show_limit");
  assert_eq!(fallback, OwnedDatum::Float4(0.3));

  let missing = PgTrgmPlugin
    .invoke_scalar("unknown_trgm_fn", &[], &mut static_host)
    .expect_err("unknown name must fail");
  assert!(matches!(missing, PluginErr::NotFound(_)));

  let arity_failure =
    show_limit(&[Datum::Text("x")], &mut static_host).expect_err("wrong arity must fail");
  assert_eq!(err_sqlstate(&arity_failure), SQLSTATE_UNDEFINED_FUNCTION);

  let sim = similarity_op(
    &[Datum::Text("word"), Datum::Text("two words")],
    &mut static_host,
  )
  .expect("similarity_op");
  assert_eq!(sim, OwnedDatum::Bool(true));

  let mut low_host = StaticCountingHost::new("0.9");
  let sim = similarity_op(
    &[Datum::Text("word"), Datum::Text("two words")],
    &mut low_host,
  )
  .expect("similarity_op below threshold");
  assert_eq!(sim, OwnedDatum::Bool(false));
}

#[test]
fn external_closure_boundary_preserved() {
  let handler: ScalarPluginFn = Rc::new(|arg_li, host| {
    let [value] = args::<1>(arg_li)?;
    let value = f32(value)?;
    if host.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    let threshold = host
      .get_guc("pg_trgm.similarity_threshold")
      .and_then(|raw| raw.parse::<f32>().ok())
      .unwrap_or(0.0_f32);
    Ok(OwnedDatum::Bool(value >= threshold))
  });
  let def = PluginFuncDef::scalar("ext_probe", vec![SqlType::Float4], SqlType::Bool, handler);
  assert!(matches!(def.handler, PluginFuncHandler::Scalar(_)));

  let mut host = StaticCountingHost::new("0.7");
  let above = def
    .invoke_scalar(&[Datum::Float4(0.8)], &mut host)
    .expect("ext_probe above threshold");
  assert_eq!(above, OwnedDatum::Bool(true));
  assert_eq!(host.get_guc_calls.get(), 1);
  assert_eq!(host.is_aborted_calls.get(), 1);

  let below = def
    .invoke_scalar(&[Datum::Float4(0.5)], &mut host)
    .expect("ext_probe below threshold");
  assert_eq!(below, OwnedDatum::Bool(false));

  let arity_failure = def
    .invoke_scalar(&[], &mut host)
    .expect_err("wrong arity must fail before the closure runs");
  assert_eq!(err_sqlstate(&arity_failure), SQLSTATE_UNDEFINED_FUNCTION);

  let mut aborted_host = LocalPluginCallCtx::default().with_deadline(Instant::now());
  assert!(aborted_host.is_aborted());
  let aborted = def
    .invoke_scalar(&[Datum::Float4(0.8)], &mut aborted_host)
    .expect_err("aborted host must short-circuit the closure");
  assert!(matches!(aborted, PluginErr::Aborted));
}

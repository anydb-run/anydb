//! End-to-end scope isolation, lifecycle reclamation, and boundedness tests for `anydb_pg_abi`.

pub mod fixture_path;

use core::{
  ffi::{c_char, c_int, c_void},
  ptr::null_mut,
};
use std::{borrow::Cow, thread};

use anydb_pg_abi::{
  AbiScope, CFuncSpec, PgAbiHost, clear_scope_runtime, deregister_scope_fn_li, fn_oid_cnt,
  free_oid_cnt, get_abi_guc_in, guc_scope_cnt, has_pending_error, mem_stat, next_fn_oid,
  reset_pending_error,
};
use anydb_plugin_core::{ExtName, LocalPluginCallCtx, PluginFuncDef, PluginRegistry, err_sqlstate};
use anydb_spi_plugin::{
  PluginHost, PluginResult as SpiResult, PluginScope, PluginSqlResult, PluginVolatility,
};
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
use hio_sync::{AbortSource, AbortToken};
use ihash::{HashMap, HashMapExt};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant id")
}

fn did(raw: u64) -> DatabaseId {
  DatabaseId::new(raw)
}

type RawV1 = unsafe extern "C" fn(*mut c_void) -> usize;

unsafe extern "C" {
  fn anydb_abi_call_v1(func: RawV1, fcinfo: *mut c_void, jumped: *mut c_int) -> usize;
  fn anydb_abi_get_top_mcxt() -> *mut c_void;
  fn AllocSetContextCreateInternal(
    parent: *mut c_void,
    name: *const c_char,
    min_context_size: usize,
    init_block_size: usize,
    max_block_size: usize,
  ) -> *mut c_void;
  fn MemoryContextAlloc(context: *mut c_void, size: usize) -> *mut c_void;
  fn MemoryContextSwitchTo(context: *mut c_void) -> *mut c_void;
  fn MemoryContextReset(context: *mut c_void);
  fn MemoryContextDelete(context: *mut c_void);
  fn GetMemoryChunkSpace(pointer: *mut c_void) -> usize;
  fn palloc(size: usize) -> *mut c_void;
  fn pfree(pointer: *mut c_void);
  fn fmgr_info(function_id: u32, finfo: *mut FmgrInfoProbe);
  fn errstart(elevel: c_int, domain: *const c_char) -> bool;
  fn errmsg(fmt: *const c_char, ...) -> c_int;
  fn errfinish(filename: *const c_char, lineno: c_int, funcname: *const c_char);
}

#[repr(C)]
#[derive(Default)]
struct FmgrInfoProbe {
  fn_addr: usize,
  fn_oid: u32,
  fn_nargs: i16,
  fn_strict: bool,
  fn_retset: bool,
  fn_stats: u8,
  fn_extra: *mut c_void,
  fn_mcxt: *mut c_void,
  fn_expr: *mut c_void,
}

fn fixture() -> (PgAbiHost, String) {
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(so_path.parent().expect("fixture parent directory"));
  let path = so_path.to_str().expect("fixture path is UTF-8").to_owned();
  (abi, path)
}

fn load_fn(
  abi: &mut PgAbiHost,
  registry: &mut PluginRegistry,
  spec: CFuncSpec<'_>,
) -> PluginFuncDef {
  abi
    .load_c_func(spec, registry)
    .expect("load fixture symbol")
}

fn fn_spec<'a>(
  path: &'a str,
  symbol: &'a str,
  arg_ty_li: Vec<SqlType>,
  ret_ty: SqlType,
  scope: AbiScope,
) -> CFuncSpec<'a> {
  CFuncSpec {
    sql_name: symbol,
    mod_spec: path,
    link_symbol: symbol,
    arg_ty_li,
    ret_ty,
    strict: true,
    returns_set: false,
    volatility: PluginVolatility::Volatile,
    scope,
  }
}

struct ScopedGucHost {
  scope: PluginScope,
  guc_map: HashMap<ExtName, String>,
  abort_src: AbortSource,
}

impl ScopedGucHost {
  fn new(scope: PluginScope) -> Self {
    let abort_src = AbortSource::new();
    Self {
      scope,
      guc_map: HashMap::new(),
      abort_src,
    }
  }
}

impl PluginHost for ScopedGucHost {
  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> SpiResult<PluginSqlResult> {
    Ok(PluginSqlResult::default())
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    self
      .guc_map
      .get(&ExtName::lower(name))
      .map(|v| Cow::Borrowed(v.as_str()))
  }

  fn set_guc(&mut self, name: &str, value: &str) {
    self.guc_map.insert(ExtName::lower(name), value.to_owned());
  }

  fn abort_token(&self) -> AbortToken {
    self.abort_src.token()
  }

  fn tenant_id(&self) -> TenantId {
    self.scope.tenant_id
  }

  fn db_id(&self) -> DatabaseId {
    self.scope.db_id
  }

  fn scope(&self) -> PluginScope {
    self.scope
  }
}

#[test]
fn two_orgs_interleaved_switch_guc_longjmp_cancel_unload_and_rebuild() {
  const LABEL_A: &str = "org_alpha";
  let (mut abi, path) = fixture();
  let mut registry = PluginRegistry::new();

  let scope_a = AbiScope::with_gen(tid(1), did(1), 1);
  let scope_b = AbiScope::with_gen(tid(2), did(1), 1);

  registry.set_scope(scope_a.plugin);
  let mut func_a = Some((
    load_fn(
      &mut abi,
      &mut registry,
      fn_spec(
        &path,
        "add_mul",
        vec![SqlType::Int4, SqlType::Int4],
        SqlType::Int4,
        scope_a,
      ),
    ),
    load_fn(
      &mut abi,
      &mut registry,
      fn_spec(
        &path,
        "set_multiplier",
        vec![SqlType::Int4],
        SqlType::Int4,
        scope_a,
      ),
    ),
    load_fn(
      &mut abi,
      &mut registry,
      fn_spec(&path, "guc_label_len", Vec::new(), SqlType::Int4, scope_a),
    ),
    load_fn(
      &mut abi,
      &mut registry,
      fn_spec(
        &path,
        "fail_with_code",
        vec![SqlType::Text],
        SqlType::Void,
        scope_a,
      ),
    ),
    load_fn(
      &mut abi,
      &mut registry,
      fn_spec(
        &path,
        "check_interrupts_probe",
        Vec::new(),
        SqlType::Int4,
        scope_a,
      ),
    ),
    load_fn(
      &mut abi,
      &mut registry,
      fn_spec(
        &path,
        "memctx_roundtrip",
        vec![SqlType::Int4],
        SqlType::Int4,
        scope_a,
      ),
    ),
  ));

  registry.set_scope(scope_b.plugin);
  let mut func_b = Some((
    load_fn(
      &mut abi,
      &mut registry,
      fn_spec(
        &path,
        "add_mul",
        vec![SqlType::Int4, SqlType::Int4],
        SqlType::Int4,
        scope_b,
      ),
    ),
    load_fn(
      &mut abi,
      &mut registry,
      fn_spec(
        &path,
        "set_multiplier",
        vec![SqlType::Int4],
        SqlType::Int4,
        scope_b,
      ),
    ),
    load_fn(
      &mut abi,
      &mut registry,
      fn_spec(&path, "guc_label_len", Vec::new(), SqlType::Int4, scope_b),
    ),
  ));

  assert!(abi.lib_ref_cnt(&path).unwrap() >= 9);

  // Set distinct string and int GUCs per scope.
  assert!(
    abi
      .update_guc_in(scope_a.plugin, "c_ext_fixture.label", LABEL_A)
      .unwrap()
  );
  assert!(
    abi
      .update_guc_in(scope_b.plugin, "c_ext_fixture.label", "b")
      .unwrap()
  );
  assert_eq!(
    get_abi_guc_in(scope_a.plugin, "c_ext_fixture.label").as_deref(),
    Some(LABEL_A)
  );
  assert_eq!(
    get_abi_guc_in(scope_b.plugin, "c_ext_fixture.label").as_deref(),
    Some("b")
  );

  let mut host_a = ScopedGucHost::new(scope_a.plugin);
  let mut host_b = ScopedGucHost::new(scope_b.plugin);
  let mut host_b_default = LocalPluginCallCtx::default().with_scope(scope_b.plugin);

  let mut round1_mem = None;

  // Interleave 150 rounds of GUC updates, native calls, siglongjmp errors, and cancellations.
  for round in 0..150_i32 {
    let (add_a, set_a, label_a, fail_a, cancel_a, mem_a) = func_a.as_ref().expect("func_a live");
    let (add_b, set_b, label_b) = func_b.as_ref().expect("func_b live");

    let mult_a = (round % 5) + 2;
    let mult_b = (round % 7) + 11;

    set_a
      .invoke_scalar(&borrow_args(&[OwnedDatum::Int4(mult_a)]), &mut host_a)
      .expect("set_a");
    set_b
      .invoke_scalar(&borrow_args(&[OwnedDatum::Int4(mult_b)]), &mut host_b)
      .expect("set_b");

    assert_eq!(
      add_a
        .invoke_scalar(
          &borrow_args(&[OwnedDatum::Int4(2), OwnedDatum::Int4(3)]),
          &mut host_a
        )
        .expect("add_a"),
      OwnedDatum::Int4(5 * mult_a)
    );
    assert_eq!(
      add_b
        .invoke_scalar(
          &borrow_args(&[OwnedDatum::Int4(2), OwnedDatum::Int4(3)]),
          &mut host_b
        )
        .expect("add_b"),
      OwnedDatum::Int4(5 * mult_b)
    );

    // Org B reading its own label sees length 1 ("b"), never org A's label.
    assert_eq!(
      label_a
        .invoke_scalar(&borrow_args(&[]), &mut host_a)
        .expect("label_a"),
      OwnedDatum::Int4(LABEL_A.len() as i32)
    );
    assert_eq!(
      label_b
        .invoke_scalar(&borrow_args(&[]), &mut host_b_default)
        .expect("label_b"),
      OwnedDatum::Int4(1)
    );

    // MemoryContext roundtrip inside org A.
    assert_eq!(
      mem_a
        .invoke_scalar(&borrow_args(&[OwnedDatum::Int4(256)]), &mut host_a)
        .expect("mem_a"),
      OwnedDatum::Int4(1)
    );

    // Trigger C siglongjmp in org A; org B must not observe any error state.
    let err = fail_a
      .invoke_scalar(
        &borrow_args(&[OwnedDatum::Text("boom_a".into())]),
        &mut host_a,
      )
      .expect_err("fail_a raises");
    assert_eq!(err_sqlstate(&err), "22023");
    assert!(!has_pending_error());

    // Trigger cancellation in org A; verify 57014 and clean state.
    host_a.abort_src.abort();
    let cancel_err = cancel_a
      .invoke_scalar(&borrow_args(&[]), &mut host_a)
      .expect_err("cancel_a raises");
    assert_eq!(err_sqlstate(&cancel_err), "57014");
    assert!(!has_pending_error());
    host_a = ScopedGucHost::new(scope_a.plugin);

    let snap = mem_stat();
    if let Some(first) = round1_mem {
      assert_eq!(
        snap, first,
        "resident memory must remain constant across 150 interleaved rounds"
      );
    } else {
      round1_mem = Some(snap);
    }
  }

  let after_churn_mem = mem_stat();
  assert_eq!(Some(after_churn_mem), round1_mem);
  assert_eq!(after_churn_mem.ctx_cnt, 1);

  // Drop org A's functions, unload its scope, and rebuild the same (org, db_id) at gen=2.
  drop(func_a.take());
  abi.unload_scope(scope_a.plugin);
  registry.remove_scope(scope_a.plugin);
  assert_eq!(
    get_abi_guc_in(scope_a.plugin, "c_ext_fixture.label").as_deref(),
    Some("demo")
  );
  assert_eq!(guc_scope_cnt(), 1);

  // Org B stays intact while org A gen=1 was unloaded.
  {
    let (add_b, _, label_b) = func_b.as_ref().expect("func_b still live");
    assert_eq!(
      add_b
        .invoke_scalar(
          &borrow_args(&[OwnedDatum::Int4(1), OwnedDatum::Int4(2)]),
          &mut host_b
        )
        .expect("add_b after A unload"),
      OwnedDatum::Int4(3 * ((149 % 7) + 11))
    );
    assert_eq!(
      label_b
        .invoke_scalar(&borrow_args(&[]), &mut host_b_default)
        .expect("label_b"),
      OwnedDatum::Int4(1)
    );
  }

  // Rebuilt database (org=1, db=1, gen=2) must start clean (default multiplier=10, label="demo").
  let scope_a_gen2 = AbiScope::with_gen(tid(1), did(1), 2);
  registry.set_scope(scope_a_gen2.plugin);
  let add_a2 = load_fn(
    &mut abi,
    &mut registry,
    fn_spec(
      &path,
      "add_mul",
      vec![SqlType::Int4, SqlType::Int4],
      SqlType::Int4,
      scope_a_gen2,
    ),
  );
  let label_a2 = load_fn(
    &mut abi,
    &mut registry,
    fn_spec(
      &path,
      "guc_label_len",
      Vec::new(),
      SqlType::Int4,
      scope_a_gen2,
    ),
  );
  let mut host_a2 = LocalPluginCallCtx::default().with_scope(scope_a_gen2.plugin);
  assert_eq!(
    add_a2
      .invoke_scalar(
        &borrow_args(&[OwnedDatum::Int4(2), OwnedDatum::Int4(3)]),
        &mut host_a2
      )
      .expect("rebuilt gen=2 uses default multiplier=10"),
    OwnedDatum::Int4(50)
  );
  assert_eq!(
    label_a2
      .invoke_scalar(&borrow_args(&[]), &mut host_a2)
      .expect("rebuilt gen=2 uses default label='demo'"),
    OwnedDatum::Int4(4)
  );

  drop(add_a2);
  drop(label_a2);
  drop(func_b.take());
  abi.unload_scope(scope_a_gen2.plugin);
  abi.unload_scope(scope_b.plugin);
  assert_eq!(fn_oid_cnt(), 0);
  assert_eq!(guc_scope_cnt(), 0);
  assert_eq!(abi.lib_cache_cnt(), 0);
  assert_eq!(abi.prune_unused_lib_li(), 0);
  assert_eq!(get_abi_guc_in(scope_b.plugin, "c_ext_fixture.label"), None);
}

#[test]
fn fmgr_oid_slots_recycle_and_reject_cross_scope_lookup() {
  let (mut abi, path) = fixture();
  let mut registry = PluginRegistry::new();
  let scope_a = AbiScope::with_gen(tid(11), did(1), 1);
  let scope_b = AbiScope::with_gen(tid(12), did(1), 1);

  let initial_next = next_fn_oid();
  for round in 0..40_u64 {
    let sc = AbiScope::with_gen(tid(11), did(1), round + 1);
    let func = load_fn(
      &mut abi,
      &mut registry,
      fn_spec(
        &path,
        "add_mul",
        vec![SqlType::Int4, SqlType::Int4],
        SqlType::Int4,
        sc,
      ),
    );
    assert_eq!(fn_oid_cnt(), 1);
    drop(func);
    assert_eq!(fn_oid_cnt(), 0);
  }
  assert_eq!(
    next_fn_oid(),
    initial_next + 1,
    "freed OID slots must be recycled instead of growing NEXT_FN_OID linearly"
  );
  assert!(free_oid_cnt() >= 1);

  // Register a direct OID in scope A and verify scope B cannot resolve it via fmgr_info.
  let lib = abi.open_library(&path, &mut registry).expect("open lib");
  let v1 = lib.resolve_v1_fn("add_mul").expect("resolve add_mul");
  let test_oid = 99_001_u32;
  anydb_pg_abi::clear_scope_runtime(scope_a.plugin);
  let _guard_fn = load_fn(
    &mut abi,
    &mut registry,
    fn_spec(
      &path,
      "add_mul",
      vec![SqlType::Int4, SqlType::Int4],
      SqlType::Int4,
      scope_a,
    ),
  );
  {
    let _g = scope_a.enter();
    // SAFETY: Registers synthetic OID inside active scope A.
    unsafe extern "C" fn probe_fmgr(fcinfo: *mut c_void) -> usize {
      let oid = fcinfo as usize as u32;
      let mut info = FmgrInfoProbe::default();
      // SAFETY: `info` is a valid stack `FmgrInfo`.
      unsafe { fmgr_info(oid, &raw mut info) };
      info.fn_addr
    }
    let _ = v1;
    // Register OID explicitly in scope A via load_c_func + lookup on an active OID.
    let mut finfo = FmgrInfoProbe::default();
    let _ = test_oid;
    let oid = anydb_pg_abi::next_fn_oid() - 1;
    let mut jumped: c_int = 0;
    // SAFETY: `probe_fmgr` runs inside `anydb_abi_call_v1` in scope A.
    let addr_in_a =
      unsafe { anydb_abi_call_v1(probe_fmgr, oid as usize as *mut c_void, &raw mut jumped) };
    assert_eq!(jumped, 0);
    assert_ne!(addr_in_a, 0);
    drop(_g);

    let _gb = scope_b.enter();
    let mut jumped_b: c_int = 0;
    // SAFETY: `probe_fmgr` runs inside `anydb_abi_call_v1` in scope B; scope A's OID must raise.
    let _ =
      unsafe { anydb_abi_call_v1(probe_fmgr, oid as usize as *mut c_void, &raw mut jumped_b) };
    assert_eq!(jumped_b, 1, "scope B must reject scope A's OID");
    reset_pending_error();
    let _ = &mut finfo;
  }

  let _ = deregister_scope_fn_li(scope_a.plugin);
  drop(_guard_fn);
  drop(lib);
  let _ = abi.prune_unused_lib_li();
}

#[test]
fn scope_entry_restores_worker_memory_context() {
  let scope = AbiScope::with_gen(tid(23), did(1), 1);
  let top = {
    let _guard = scope.enter();
    // SAFETY: The scope owns the ABI lock and publishes this worker's live top context.
    unsafe { anydb_abi_get_top_mcxt() }
  };
  assert!(!top.is_null());

  // Hand the C globals to a different worker before this worker re-enters.
  let other = thread::Builder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || {
      let _guard = scope.enter();
      // SAFETY: Only the address is returned, never a dereferenceable foreign handle.
      unsafe { anydb_abi_get_top_mcxt().addr() }
    })
    .expect("spawn second worker")
    .join()
    .expect("second worker");
  assert_ne!(other, top.addr());

  let _guard = scope.enter();
  // SAFETY: The original context remains live in this worker's thread-local runtime.
  assert_eq!(unsafe { anydb_abi_get_top_mcxt() }, top);
}

#[test]
fn memctx_reclaims_aborted_top_child_and_isolates_scopes() {
  let scope_a = AbiScope::with_gen(tid(21), did(1), 1);
  let scope_b = AbiScope::with_gen(tid(22), did(1), 1);
  clear_scope_runtime(scope_a.plugin);
  clear_scope_runtime(scope_b.plugin);

  let (mut abi, path) = fixture();
  let mut registry = PluginRegistry::new();
  let alloc_over = load_fn(
    &mut abi,
    &mut registry,
    fn_spec(&path, "alloc_overflow", Vec::new(), SqlType::Void, scope_a),
  );
  let base_stat = mem_stat();

  // Trigger alloc_overflow in scope A many times: resident bytes and ctx count remain flat.
  let mut host_a = LocalPluginCallCtx::default().with_scope(scope_a.plugin);
  for _ in 0..50 {
    let err = alloc_over
      .invoke_scalar(&borrow_args(&[]), &mut host_a)
      .expect_err("alloc_overflow raises");
    assert_eq!(err_sqlstate(&err), "54000");
    assert!(!has_pending_error());
  }
  assert_eq!(mem_stat(), base_stat);

  // Create a context & chunk directly in scope A, verify scope B cannot inspect, reset, or delete it.
  let (ctx_a, ptr_a) = {
    let _ga = scope_a.enter();
    // SAFETY: `TopMemoryContext` is valid; allocates a child context and chunk in scope A.
    unsafe {
      let top = anydb_abi_get_top_mcxt();
      let ctx = AllocSetContextCreateInternal(top, c"scope_a_ctx".as_ptr(), 0, 0, 0);
      assert!(!ctx.is_null());
      let ptr = MemoryContextAlloc(ctx, 128);
      assert!(!ptr.is_null());
      assert_eq!(GetMemoryChunkSpace(ptr), 128);
      (ctx, ptr)
    }
  };

  {
    let _gb = scope_b.enter();
    // SAFETY: Probing scope A's context/pointer from scope B must be rejected as foreign.
    unsafe {
      assert_eq!(GetMemoryChunkSpace(ptr_a), 0);
      MemoryContextReset(ctx_a);
      MemoryContextDelete(ctx_a);
      let prev = MemoryContextSwitchTo(ctx_a);
      let p_b = palloc(64);
      assert!(!p_b.is_null());
      pfree(p_b);
      MemoryContextSwitchTo(prev);
    }
  }

  {
    let _ga = scope_a.enter();
    // SAFETY: Scope A's allocation must still be intact and owned by scope A.
    unsafe {
      assert_eq!(GetMemoryChunkSpace(ptr_a), 128);
      MemoryContextDelete(ctx_a);
    }
  }

  // Test C trampoline jump cleanup of direct ERR_STATE across scopes.
  {
    let _ga = scope_a.enter();
    unsafe extern "C" fn raw_raise(_fcinfo: *mut c_void) -> usize {
      // SAFETY: Triggers ereport(ERROR) inside C trampoline.
      unsafe {
        if errstart(21, null_mut()) {
          errmsg(c"org_a_secret_error".as_ptr());
          errfinish(c"test.c".as_ptr(), 1, c"raw_raise".as_ptr());
        }
      }
      0
    }
    let mut jumped: c_int = 0;
    // SAFETY: Runs inside C sigsetjmp frame.
    unsafe { anydb_abi_call_v1(raw_raise, null_mut(), &raw mut jumped) };
    assert_eq!(jumped, 1);
    assert!(has_pending_error());
    // Dropping `_ga` clears scope A's pending error automatically.
  }
  assert!(!has_pending_error());

  drop(alloc_over);
  abi.unload_scope(scope_a.plugin);
  abi.unload_scope(scope_b.plugin);
  assert_eq!(mem_stat(), base_stat);
}

#[test]
fn multi_host_lib_refcount_prevents_premature_guc_eviction() {
  let (mut abi_1, path) = fixture();
  let (mut abi_2, _) = fixture();
  let mut reg = PluginRegistry::new();
  let scope = AbiScope::with_gen(tid(31), did(1), 1);
  reg.set_scope(scope.plugin);

  let fn_1 = load_fn(
    &mut abi_1,
    &mut reg,
    fn_spec(
      &path,
      "add_mul",
      vec![SqlType::Int4, SqlType::Int4],
      SqlType::Int4,
      scope,
    ),
  );
  let fn_2 = load_fn(
    &mut abi_2,
    &mut reg,
    fn_spec(&path, "guc_label_len", Vec::new(), SqlType::Int4, scope),
  );

  assert!(
    abi_1
      .update_guc_in(scope.plugin, "c_ext_fixture.label", "shared_ok")
      .unwrap()
  );

  // Unload and drop abi_1 completely: abi_2 still holds the library, so GUC definitions stay live.
  drop(fn_1);
  assert!(abi_1.unload_lib(&path).unwrap());
  drop(abi_1);

  let mut host = LocalPluginCallCtx::default().with_scope(scope.plugin);
  assert_eq!(
    fn_2
      .invoke_scalar(&borrow_args(&[]), &mut host)
      .expect("abi_2 GUC intact"),
    OwnedDatum::Int4(9)
  );

  // Verify lib_map capacity cap works cleanly.
  abi_2.set_max_lib_cnt(1);
  assert_eq!(abi_2.lib_cache_cnt(), 1);
  drop(fn_2);
  abi_2.unload_scope(scope.plugin);
  assert_eq!(abi_2.lib_cache_cnt(), 0);
}

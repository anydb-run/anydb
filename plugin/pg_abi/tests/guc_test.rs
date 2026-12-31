//! GUC store borrow discipline when a host-side allocation fails.

pub mod fixture_path;

use core::{
  ffi::{c_int, c_void},
  ptr::null_mut,
  slice, str,
};
use std::borrow::Cow;

use anydb_pg_abi::{
  AbiScope, CFuncSpec, PgAbiHost, clear_db_guc, clear_scope_guc, get_abi_guc_in, guc_scope_cnt,
  set_guc_max_scope_cnt,
};
use anydb_plugin_core::{
  LocalPluginCallCtx, PluginFuncDef, PluginRegistry, SQLSTATE_INVALID_PARAMETER_VALUE, err_sqlstate,
};
use anydb_spi_plugin::{
  PluginHost, PluginResult as SpiResult, PluginScope, PluginSqlResult, PluginVolatility,
};
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
use hio_sync::{AbortSource, AbortToken};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

fn test_scope() -> AbiScope {
  AbiScope::new(
    TenantId::new(1).expect("non-zero tenant id"),
    DatabaseId::new(1),
  )
}

/// Scope cap matching `DEFAULT_MAX_GUC_SCOPE_CNT` in `src/guc/store.rs`.
const DEFAULT_SCOPE_CAP: usize = 512;

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant id")
}

fn did(raw: u64) -> DatabaseId {
  DatabaseId::new(raw)
}

fn scope_of(tenant: u64, db: u64, db_gen: u64) -> PluginScope {
  PluginScope::with_gen(tid(tenant), did(db), db_gen)
}

type RawV1 = unsafe extern "C" fn(*mut c_void) -> usize;

unsafe extern "C" {
  fn anydb_abi_call_v1(func: RawV1, fcinfo: *mut c_void, jumped: *mut c_int) -> usize;
}

/// Stack payload handed to the protected callback.
#[repr(C)]
struct LargeGucReq {
  abi: *mut PgAbiHost,
  value: *const u8,
  len: usize,
}

unsafe extern "C" fn write_large_guc(fcinfo: *mut c_void) -> usize {
  // SAFETY: `fcinfo` points at a live `LargeGucReq` owned by the test stack.
  let req = unsafe { &*fcinfo.cast::<LargeGucReq>() };
  // SAFETY: The mapping is readable for `req.len` bytes; the allocator rejects the
  // over-limit copy before any byte is inspected.
  let raw_slice = unsafe { slice::from_raw_parts(req.value, req.len) };
  // SAFETY: Zero-filled anonymous pages are valid UTF-8, and the string is never read.
  let text = unsafe { str::from_utf8_unchecked(raw_slice) };
  // SAFETY: `req.abi` stays alive and unborrowed for the whole protected call.
  match unsafe { (*req.abi).update_guc_in(test_scope().plugin, "c_ext_fixture.label", text) } {
    Ok(true) => 1,
    Ok(false) => 0,
    Err(_) => 2,
  }
}

fn fixture() -> (PgAbiHost, String) {
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(so_path.parent().expect("fixture parent directory"));
  let path = so_path.to_str().expect("fixture path is UTF-8").to_owned();
  (abi, path)
}

fn load_probe(
  abi: &mut PgAbiHost,
  path: &str,
  symbol: &'static str,
  arg_ty_li: Vec<SqlType>,
) -> PluginFuncDef {
  let scope = test_scope();
  let mut registry = PluginRegistry::new();
  abi
    .load_c_func(
      CFuncSpec {
        sql_name: symbol,
        mod_spec: path,
        link_symbol: symbol,
        arg_ty_li,
        ret_ty: SqlType::Int4,
        strict: true,
        returns_set: false,
        volatility: PluginVolatility::Immutable,
        scope,
      },
      &mut registry,
    )
    .expect("load fixture function")
}

fn label_len(probe: &PluginFuncDef) -> i32 {
  let mut host = LocalPluginCallCtx::default();
  match probe
    .invoke_scalar(&borrow_args(&[]), &mut host)
    .expect("read GUC label")
  {
    OwnedDatum::Int4(len) => len,
    other => panic!("unexpected label length: {other:?}"),
  }
}

#[test]
fn failed_string_allocation_releases_the_store_borrow() {
  let (mut abi, path) = fixture();
  // Loading the fixture runs `_PG_init`, which registers the string GUC.
  let _multiplier = load_probe(
    &mut abi,
    &path,
    "add_mul",
    vec![SqlType::Int4, SqlType::Int4],
  );
  let read_probe = load_probe(&mut abi, &path, "guc_label_len", Vec::new());

  let scope = test_scope().plugin;
  assert!(
    abi
      .update_guc_in(scope, "c_ext_fixture.label", "ok")
      .unwrap()
  );
  assert_eq!(label_len(&read_probe), 2);

  // Map just past `MAX_ALLOC_SIZE` without touching any page. The GUC copy must
  // return an error instead of longjmping out of the Rust caller.
  let len = 0x3fff_ffff_usize;
  // SAFETY: `mmap` returns a fresh readable mapping or `MAP_FAILED`.
  let raw = unsafe {
    libc::mmap(
      null_mut(),
      len,
      libc::PROT_READ,
      libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
      -1,
      0,
    )
  };
  assert_ne!(raw, libc::MAP_FAILED, "mmap failed");
  let mut req = LargeGucReq {
    abi: &raw mut abi,
    value: raw.cast::<u8>(),
    len,
  };
  let mut jumped: c_int = 0;
  // SAFETY: The callback and its stack payload stay live for the protected call.
  let code = unsafe {
    anydb_abi_call_v1(
      write_large_guc,
      (&raw mut req).cast::<c_void>(),
      &raw mut jumped,
    )
  };
  // SAFETY: Releases the mapping created above.
  unsafe { libc::munmap(raw, len) };
  assert_eq!(jumped, 0, "over-limit GUC allocation must not longjmp");
  assert_eq!(code, 2, "over-limit GUC allocation must return an error");

  // The failed write must have released the store borrow before jumping.
  assert!(
    abi
      .update_guc_in(scope, "c_ext_fixture.label", "after")
      .unwrap()
  );
  assert_eq!(label_len(&read_probe), 5);
}

/// Host whose session GUC value deliberately fails.
struct FailingGucHost {
  multiplier: Option<&'static str>,
}

impl PluginHost for FailingGucHost {
  fn tenant_id(&self) -> TenantId {
    test_scope().plugin.tenant_id
  }

  fn db_id(&self) -> DatabaseId {
    test_scope().plugin.db_id
  }

  fn scope(&self) -> PluginScope {
    test_scope().plugin
  }

  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> SpiResult<PluginSqlResult> {
    Ok(PluginSqlResult::default())
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    if name != "c_ext_fixture.multiplier" {
      return None;
    }
    self.multiplier.map(Cow::Borrowed)
  }

  fn set_guc(&mut self, _name: &str, _value: &str) {}

  fn abort_token(&self) -> AbortToken {
    AbortSource::new().token()
  }
}

#[test]
fn invalid_session_guc_value_fails_the_native_call() {
  let (mut abi, path) = fixture();
  let probe = load_probe(
    &mut abi,
    &path,
    "add_mul",
    vec![SqlType::Int4, SqlType::Int4],
  );
  let mut host = FailingGucHost {
    multiplier: Some("not-a-number"),
  };
  let err = probe
    .invoke_scalar(
      &borrow_args(&[OwnedDatum::Int4(1), OwnedDatum::Int4(2)]),
      &mut host,
    )
    .expect_err("an invalid multiplier must abort the native call");
  assert_eq!(err_sqlstate(&err), SQLSTATE_INVALID_PARAMETER_VALUE);
}

#[test]
fn single_scope_cap_keeps_the_latest_scope_resident() {
  let (mut abi, path) = fixture();
  let _multiplier = load_probe(
    &mut abi,
    &path,
    "add_mul",
    vec![SqlType::Int4, SqlType::Int4],
  );
  let scope_a = scope_of(1, 1, 0);
  let scope_b = scope_of(2, 1, 0);

  set_guc_max_scope_cnt(1);
  assert!(
    abi
      .update_guc_in(scope_a, "c_ext_fixture.label", "aa")
      .unwrap()
  );
  assert_eq!(guc_scope_cnt(), 1);
  assert_eq!(
    get_abi_guc_in(scope_a, "c_ext_fixture.label").as_deref(),
    Some("aa")
  );

  // Admitting a second scope evicts the older one, which then reads the default.
  assert!(
    abi
      .update_guc_in(scope_b, "c_ext_fixture.label", "bb")
      .unwrap()
  );
  assert_eq!(guc_scope_cnt(), 1);
  assert_eq!(
    get_abi_guc_in(scope_b, "c_ext_fixture.label").as_deref(),
    Some("bb")
  );
  assert_eq!(
    get_abi_guc_in(scope_a, "c_ext_fixture.label").as_deref(),
    Some("demo")
  );

  // A zero cap is clamped to one entry, so refreshing a scope cannot spin.
  set_guc_max_scope_cnt(0);
  assert!(
    abi
      .update_guc_in(scope_a, "c_ext_fixture.label", "a2")
      .unwrap()
  );
  assert_eq!(guc_scope_cnt(), 1);
  assert_eq!(
    get_abi_guc_in(scope_a, "c_ext_fixture.label").as_deref(),
    Some("a2")
  );
  assert_eq!(
    get_abi_guc_in(scope_b, "c_ext_fixture.label").as_deref(),
    Some("demo")
  );

  set_guc_max_scope_cnt(DEFAULT_SCOPE_CAP);
  clear_scope_guc(scope_a);
  assert_eq!(guc_scope_cnt(), 0);
}

#[test]
fn shrinking_the_scope_cap_keeps_the_active_scope_resident() {
  let (mut abi, path) = fixture();
  let _multiplier = load_probe(
    &mut abi,
    &path,
    "add_mul",
    vec![SqlType::Int4, SqlType::Int4],
  );
  let active = AbiScope::new(tid(1), did(1));
  let other = AbiScope::new(tid(2), did(1));

  assert!(
    abi
      .update_guc_in(active.plugin, "c_ext_fixture.label", "aa")
      .unwrap()
  );
  assert!(
    abi
      .update_guc_in(other.plugin, "c_ext_fixture.label", "bb")
      .unwrap()
  );
  assert_eq!(guc_scope_cnt(), 2);

  // `other` was written last, but the entered scope must survive the shrink.
  let guard = active.enter();
  set_guc_max_scope_cnt(1);
  assert_eq!(guc_scope_cnt(), 1);
  assert_eq!(
    get_abi_guc_in(active.plugin, "c_ext_fixture.label").as_deref(),
    Some("aa")
  );
  assert_eq!(
    get_abi_guc_in(other.plugin, "c_ext_fixture.label").as_deref(),
    Some("demo")
  );
  drop(guard);

  set_guc_max_scope_cnt(DEFAULT_SCOPE_CAP);
  clear_scope_guc(active.plugin);
  assert_eq!(guc_scope_cnt(), 0);
}

#[test]
fn clear_db_guc_drops_every_generation_of_one_database() {
  let (mut abi, path) = fixture();
  let _multiplier = load_probe(
    &mut abi,
    &path,
    "add_mul",
    vec![SqlType::Int4, SqlType::Int4],
  );
  let gen1 = scope_of(1, 1, 1);
  let gen2 = scope_of(1, 1, 2);
  let other_db = scope_of(1, 2, 1);
  let other_tenant = scope_of(2, 1, 1);

  for scope in [gen1, gen2, other_db, other_tenant] {
    assert!(
      abi
        .update_guc_in(scope, "c_ext_fixture.label", "cached")
        .unwrap()
    );
  }
  assert_eq!(guc_scope_cnt(), 4);

  clear_db_guc(tid(1), did(1));
  assert_eq!(guc_scope_cnt(), 2);
  assert_eq!(
    get_abi_guc_in(gen1, "c_ext_fixture.label").as_deref(),
    Some("demo")
  );
  assert_eq!(
    get_abi_guc_in(gen2, "c_ext_fixture.label").as_deref(),
    Some("demo")
  );
  assert_eq!(
    get_abi_guc_in(other_db, "c_ext_fixture.label").as_deref(),
    Some("cached")
  );
  assert_eq!(
    get_abi_guc_in(other_tenant, "c_ext_fixture.label").as_deref(),
    Some("cached")
  );

  clear_db_guc(tid(1), did(2));
  clear_db_guc(tid(2), did(1));
  assert_eq!(guc_scope_cnt(), 0);
}

#[test]
fn dropping_the_last_library_handle_prunes_scope_overrides() {
  let scope_a = scope_of(3, 1, 1);
  let scope_b = scope_of(4, 1, 1);
  {
    let (mut abi, path) = fixture();
    let probe = load_probe(
      &mut abi,
      &path,
      "add_mul",
      vec![SqlType::Int4, SqlType::Int4],
    );
    for scope in [scope_a, scope_b] {
      assert!(
        abi
          .update_guc_in(scope, "c_ext_fixture.label", "cached")
          .unwrap()
      );
    }
    assert_eq!(guc_scope_cnt(), 2);
    drop(probe);
    // Dropping the host releases the only library handle, which deregisters its GUCs.
  }
  assert_eq!(get_abi_guc_in(scope_a, "c_ext_fixture.label"), None);
  assert_eq!(get_abi_guc_in(scope_b, "c_ext_fixture.label"), None);
  assert_eq!(guc_scope_cnt(), 0);
}

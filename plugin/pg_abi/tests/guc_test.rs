//! GUC store borrow discipline when a host-side allocation fails.

use core::{
  ffi::{c_int, c_void},
  ptr::null_mut,
  slice, str,
};
use anydb_pg_abi::{AbiScope, CFuncSpec, PgAbiHost};
use anydb_plugin_core::{
  LocalPluginCallCtx, PluginAbort, PluginFuncDef, PluginHost, PluginRegistry,
  PluginResult as SpiResult, PluginScope, PluginSqlResult, PluginVolatility, err_sqlstate,
  plugin_err,
  sqlstate::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE},
};
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};

fn test_scope() -> AbiScope {
  AbiScope::new(
    TenantId::new(1).expect("non-zero tenant id"),
    DatabaseId::new(1),
  )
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
  match unsafe {
    (*req.abi).update_guc_in(test_scope().plugin, "c_ext_fixture.label", text)
  } {
    Ok(true) => 1,
    Ok(false) => 0,
    Err(_) => 2,
  }
}

fn fixture() -> (PgAbiHost, String) {
  let so_path = PgAbiHost::fixture_so_path().expect("compiled C fixture must be available");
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
  match probe.eval_scalar(&[], &mut host).expect("read GUC label") {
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

/// Host whose session GUC value or write path deliberately fails.
struct FailingGucHost {
  multiplier: Option<&'static str>,
  reject_write: bool,
  abort: PluginAbort,
}

impl PluginHost for FailingGucHost {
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

  fn get_guc(&self, name: &str) -> Option<String> {
    if name != "c_ext_fixture.multiplier" {
      return None;
    }
    self.multiplier.map(str::to_owned)
  }

  fn set_guc(&mut self, _name: &str, _value: &str) -> SpiResult<()> {
    if self.reject_write {
      return Err(plugin_err(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "host rejects GUC writes",
      ));
    }
    Ok(())
  }

  fn abort(&self) -> &PluginAbort {
    &self.abort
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
    reject_write: false,
    abort: PluginAbort::none(),
  };
  let err = probe
    .eval_scalar(&[OwnedDatum::Int4(1), OwnedDatum::Int4(2)], &mut host)
    .expect_err("an invalid multiplier must abort the native call");
  assert_eq!(err_sqlstate(&err), SQLSTATE_INVALID_PARAMETER_VALUE);
}

#[test]
fn host_guc_write_rejection_surfaces_as_a_pg_error() {
  let (mut abi, path) = fixture();
  let set_probe = load_probe(&mut abi, &path, "set_multiplier", vec![SqlType::Int4]);
  let mut host = FailingGucHost {
    multiplier: None,
    reject_write: true,
    abort: PluginAbort::none(),
  };
  let err = set_probe
    .eval_scalar(&[OwnedDatum::Int4(7)], &mut host)
    .expect_err("the C GUC hook must propagate the host rejection");
  assert!(
    err.to_string().contains("host rejects GUC writes"),
    "unexpected diagnostic: {err}"
  );
}

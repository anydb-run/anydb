//! GUC store borrow discipline when a host-side allocation fails.

use core::{
  ffi::{c_int, c_void},
  ptr::null_mut,
  slice, str,
};

use anydb_base::{DatabaseId, OwnedDatum, SqlType, TenantId};
use anydb_pg_abi::{AbiScope, CFuncSpec, PgAbiHost};
use anydb_plugin_spi::{LocalPluginCallCtx, PluginFuncDef, PluginRegistry, PluginVolatility};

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
  let updated = unsafe { (*req.abi).update_guc("c_ext_fixture.label", text) };
  usize::from(updated)
}

fn fixture() -> Option<(PgAbiHost, String)> {
  let so_path = PgAbiHost::fixture_so_path()?;
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(so_path.parent().expect("fixture parent directory"));
  let path = so_path.to_str().expect("fixture path is UTF-8").to_owned();
  Some((abi, path))
}

fn load_probe(
  abi: &mut PgAbiHost,
  path: &str,
  symbol: &'static str,
  arg_ty_li: Vec<SqlType>,
) -> PluginFuncDef {
  let scope = AbiScope::new(TenantId::new(1), DatabaseId::new(1));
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
  let Some((mut abi, path)) = fixture() else {
    return;
  };
  // Loading the fixture runs `_PG_init`, which registers the string GUC.
  let _multiplier = load_probe(
    &mut abi,
    &path,
    "add_mul",
    vec![SqlType::Int4, SqlType::Int4],
  );
  let read_probe = load_probe(&mut abi, &path, "guc_label_len", Vec::new());

  assert!(abi.update_guc("c_ext_fixture.label", "ok"));
  assert_eq!(label_len(&read_probe), 2);

  // Map just past `MAX_ALLOC_SIZE` without touching any page. The GUC copy then
  // fails inside `set_config_option`'s allocation path and `siglongjmp`s out.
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
  unsafe {
    anydb_abi_call_v1(
      write_large_guc,
      (&raw mut req).cast::<c_void>(),
      &raw mut jumped,
    );
  }
  // SAFETY: Releases the mapping created above.
  unsafe { libc::munmap(raw, len) };
  assert_ne!(jumped, 0, "over-limit GUC allocation must unwind");

  // The failed write must have released the store borrow before jumping.
  assert!(abi.update_guc("c_ext_fixture.label", "after"));
  assert_eq!(label_len(&read_probe), 5);
}

//! Rejection of unsupported element OIDs in the `ArrayType` C ABI shims.
//!
//! `construct_array_builtin` and `deconstruct_array_builtin` derive the element
//! layout from the OID alone. Unsupported OIDs must raise `0A000` instead of
//! silently falling back to the varlena layout, which would dereference a
//! by-value or fixed-length datum as a pointer.

use core::{
  cell::Cell,
  ffi::{c_int, c_void},
  ptr::null_mut,
};

use anydb_pg_abi::{
  AbiError, PgAbiHost, has_pending_error, owned_from_pg_array, reset_pending_error,
};
use anydb_plugin_core::{SQLSTATE_FEATURE_NOT_SUPPORTED, err_sqlstate};
use anydb_spi_plugin::PluginErr;

/// OID deliberately outside every mapping the host knows.
const UNKNOWN_OID: u32 = 999_999;
/// PostgreSQL `UUIDOID`: known to `OidMap`, but not a supported array element layout.
const UUID_OID: u32 = 2950;

unsafe extern "C" {
  fn construct_array(
    elems: *mut usize,
    nelems: c_int,
    elmtype: u32,
    elmlen: i16,
    elmbyval: bool,
    elmalign: u8,
  ) -> *mut c_void;
  fn construct_array_builtin(elems: *mut usize, nelems: c_int, elmtype: u32) -> *mut c_void;
  fn deconstruct_array_builtin(
    array: *mut c_void,
    elmtype: u32,
    elemsp: *mut *mut usize,
    nullsp: *mut *mut bool,
    nelemsp: *mut c_int,
  );
  fn anydb_abi_call_init(fn_ptr: unsafe extern "C" fn()) -> c_int;
}

thread_local! {
  static CONSTRUCT_RETURNED: Cell<bool> = const { Cell::new(true) };
  static DECONSTRUCT_ARRAY: Cell<usize> = const { Cell::new(0) };
  static DECONSTRUCT_ELEMS: Cell<usize> = const { Cell::new(usize::MAX) };
  static DECONSTRUCT_NULLS: Cell<usize> = const { Cell::new(usize::MAX) };
  static DECONSTRUCT_NELEMS: Cell<i32> = const { Cell::new(-1) };
}

unsafe extern "C" fn construct_unsupported_oid() {
  // SAFETY: Runs inside the `anydb_abi_call_init` trampoline; the by-value
  // int4-shaped datum must not be dereferenced as a varlena pointer.
  unsafe {
    let mut elem: usize = 7;
    CONSTRUCT_RETURNED.with(|flag| flag.set(false));
    let _ = construct_array_builtin(&raw mut elem, 1, UNKNOWN_OID);
    CONSTRUCT_RETURNED.with(|flag| flag.set(true));
  }
}

unsafe extern "C" fn deconstruct_unsupported_oid() {
  // SAFETY: Runs inside the `anydb_abi_call_init` trampoline; `DECONSTRUCT_ARRAY`
  // is a valid `ArrayType` header carrying `UNKNOWN_OID`.
  unsafe {
    let array = DECONSTRUCT_ARRAY.with(Cell::get) as *mut c_void;
    let mut elems: *mut usize = null_mut();
    let mut nulls: *mut bool = null_mut();
    let mut nelems: c_int = 0;
    deconstruct_array_builtin(
      array,
      UNKNOWN_OID,
      &raw mut elems,
      &raw mut nulls,
      &raw mut nelems,
    );
    DECONSTRUCT_ELEMS.with(|cell| cell.set(elems as usize));
    DECONSTRUCT_NULLS.with(|cell| cell.set(nulls as usize));
    DECONSTRUCT_NELEMS.with(|cell| cell.set(nelems));
  }
}

#[test]
fn construct_array_builtin_raises_for_an_unsupported_oid() {
  let _host = PgAbiHost::new();
  CONSTRUCT_RETURNED.with(|flag| flag.set(true));
  // SAFETY: The callback only calls the exported array builder.
  let jumped = unsafe { anydb_abi_call_init(construct_unsupported_oid) };
  assert_eq!(
    jumped, 1,
    "construct_array_builtin must raise for an unsupported element OID"
  );
  assert!(
    !CONSTRUCT_RETURNED.with(Cell::get),
    "construct_array_builtin must not return normally"
  );
  assert!(has_pending_error(), "the raised diagnostic must be pending");
  reset_pending_error();
}

#[test]
fn deconstruct_array_builtin_raises_for_an_unsupported_oid() {
  let _host = PgAbiHost::new();
  let mut elem: usize = 7;
  // SAFETY: Explicit layout matches the by-value int4-shaped datum.
  let array = unsafe { construct_array(&raw mut elem, 1, UNKNOWN_OID, 4, true, b'i') };
  assert!(!array.is_null(), "array construction failed");
  DECONSTRUCT_ARRAY.with(|cell| cell.set(array as usize));
  DECONSTRUCT_ELEMS.with(|cell| cell.set(usize::MAX));
  DECONSTRUCT_NULLS.with(|cell| cell.set(usize::MAX));
  DECONSTRUCT_NELEMS.with(|cell| cell.set(-1));
  // SAFETY: The callback only calls the exported array deconstructor.
  let jumped = unsafe { anydb_abi_call_init(deconstruct_unsupported_oid) };
  assert_eq!(
    jumped, 1,
    "deconstruct_array_builtin must raise for an unsupported element OID"
  );
  assert_eq!(
    DECONSTRUCT_NELEMS.with(Cell::get),
    -1,
    "the deconstructor must not publish outputs before raising"
  );
  assert_eq!(DECONSTRUCT_ELEMS.with(Cell::get), usize::MAX);
  assert_eq!(DECONSTRUCT_NULLS.with(Cell::get), usize::MAX);
  assert!(has_pending_error(), "the raised diagnostic must be pending");
  reset_pending_error();
}

#[test]
fn unsupported_array_oid_uses_feature_not_supported_sqlstate() {
  let _host = PgAbiHost::new();
  let uuid_bytes = [0u8; 16];
  let mut elem: usize = uuid_bytes.as_ptr() as usize;
  // SAFETY: `elem` points at 16 readable bytes matching the pass-by-reference UUID layout.
  let array = unsafe { construct_array(&raw mut elem, 1, UUID_OID, 16, false, b'c') };
  assert!(!array.is_null(), "array construction failed");
  // SAFETY: `array` is a valid `ArrayType` produced above.
  let err = unsafe { owned_from_pg_array(array) }.expect_err("UUID arrays are unsupported");
  assert!(
    matches!(err, AbiError::UnsupportedType(_)),
    "unexpected diagnostic: {err}"
  );
  let plugin_err: PluginErr = err.into();
  assert_eq!(err_sqlstate(&plugin_err), SQLSTATE_FEATURE_NOT_SUPPORTED);
  assert_eq!(err_sqlstate(&plugin_err), "0A000");
}

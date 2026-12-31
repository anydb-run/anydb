//! Rejection of unsupported element OIDs in the `ArrayType` C ABI shims.
//!
//! `construct_array_builtin` and `deconstruct_array_builtin` derive the element
//! layout from the OID alone. Unsupported OIDs must raise `0A000` instead of
//! silently falling back to the varlena layout, which would dereference a
//! by-value or fixed-length datum as a pointer.

use core::{
  ffi::{c_int, c_void},
  ptr::null_mut,
};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};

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

static CONSTRUCT_RETURNED: AtomicBool = AtomicBool::new(true);
static DECONSTRUCT_ARRAY: AtomicUsize = AtomicUsize::new(0);
static DECONSTRUCT_ELEMS: AtomicUsize = AtomicUsize::new(usize::MAX);
static DECONSTRUCT_NULLS: AtomicUsize = AtomicUsize::new(usize::MAX);
static DECONSTRUCT_NELEMS: AtomicI32 = AtomicI32::new(-1);

unsafe extern "C" fn construct_unsupported_oid() {
  // SAFETY: Runs inside the `anydb_abi_call_init` trampoline; the by-value
  // int4-shaped datum must not be dereferenced as a varlena pointer.
  unsafe {
    let mut elem: usize = 7;
    CONSTRUCT_RETURNED.store(false, Ordering::SeqCst);
    let _ = construct_array_builtin(&raw mut elem, 1, UNKNOWN_OID);
    CONSTRUCT_RETURNED.store(true, Ordering::SeqCst);
  }
}

unsafe extern "C" fn deconstruct_unsupported_oid() {
  // SAFETY: Runs inside the `anydb_abi_call_init` trampoline; `DECONSTRUCT_ARRAY`
  // is a valid `ArrayType` header carrying `UNKNOWN_OID`.
  unsafe {
    let array = DECONSTRUCT_ARRAY.load(Ordering::SeqCst) as *mut c_void;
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
    DECONSTRUCT_ELEMS.store(elems as usize, Ordering::SeqCst);
    DECONSTRUCT_NULLS.store(nulls as usize, Ordering::SeqCst);
    DECONSTRUCT_NELEMS.store(nelems, Ordering::SeqCst);
  }
}

#[test]
fn construct_array_builtin_raises_for_an_unsupported_oid() {
  let _host = PgAbiHost::new();
  CONSTRUCT_RETURNED.store(true, Ordering::SeqCst);
  // SAFETY: The callback only calls the exported array builder.
  let jumped = unsafe { anydb_abi_call_init(construct_unsupported_oid) };
  assert_eq!(
    jumped, 1,
    "construct_array_builtin must raise for an unsupported element OID"
  );
  assert!(
    !CONSTRUCT_RETURNED.load(Ordering::SeqCst),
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
  DECONSTRUCT_ARRAY.store(array as usize, Ordering::SeqCst);
  DECONSTRUCT_ELEMS.store(usize::MAX, Ordering::SeqCst);
  DECONSTRUCT_NULLS.store(usize::MAX, Ordering::SeqCst);
  DECONSTRUCT_NELEMS.store(-1, Ordering::SeqCst);
  // SAFETY: The callback only calls the exported array deconstructor.
  let jumped = unsafe { anydb_abi_call_init(deconstruct_unsupported_oid) };
  assert_eq!(
    jumped, 1,
    "deconstruct_array_builtin must raise for an unsupported element OID"
  );
  assert_eq!(
    DECONSTRUCT_NELEMS.load(Ordering::SeqCst),
    -1,
    "the deconstructor must not publish outputs before raising"
  );
  assert_eq!(DECONSTRUCT_ELEMS.load(Ordering::SeqCst), usize::MAX);
  assert_eq!(DECONSTRUCT_NULLS.load(Ordering::SeqCst), usize::MAX);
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

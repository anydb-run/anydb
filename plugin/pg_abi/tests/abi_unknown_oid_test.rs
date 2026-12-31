//! C-ABI rejection of unknown PostgreSQL type OIDs.
//!
//! A tuple or array whose column OID is not in the host's `OidMap` must raise
//! instead of being coerced to `text`: the raw datum may be a by-value integer
//! or timestamp, and reading it as a `varlena*` would be undefined behaviour.

use core::ffi::{c_char, c_int, c_void};

use anydb_pg_abi::{AbiError, PgAbiHost, owned_from_pg_array};

/// OID deliberately outside every mapping the host knows.
const UNKNOWN_OID: u32 = 999_999;

unsafe extern "C" {
  fn CreateTemplateTupleDesc(natts: c_int) -> *mut c_void;
  fn TupleDescInitEntry(
    desc: *mut c_void,
    attribute_number: i16,
    attribute_name: *const c_char,
    oidtypeid: u32,
    typmod: i32,
    attdim: c_int,
  );
  fn heap_form_tuple(tupdesc: *mut c_void, values: *mut usize, isnull: *mut bool) -> *mut c_void;
  fn tuplestore_begin_heap(random_access: bool, inter_xact: bool, max_kbytes: c_int)
  -> *mut c_void;
  fn tuplestore_putvalues(
    state: *mut c_void,
    tupdesc: *mut c_void,
    values: *mut usize,
    isnull: *mut bool,
  );
  fn construct_array(
    elems: *mut usize,
    nelems: c_int,
    elmtype: u32,
    elmlen: i16,
    elmbyval: bool,
    elmalign: u8,
  ) -> *mut c_void;
  fn anydb_abi_call_init(fn_ptr: unsafe extern "C" fn()) -> c_int;
}

/// Builds a one-column descriptor whose attribute uses [`UNKNOWN_OID`].
///
/// # Safety
/// Must run inside a live host thread.
unsafe fn unknown_desc() -> *mut c_void {
  // SAFETY: Forwarded to the exported descriptor allocator with a positive count.
  unsafe {
    let desc = CreateTemplateTupleDesc(1);
    if !desc.is_null() {
      TupleDescInitEntry(desc, 1, c"bad_oid".as_ptr(), UNKNOWN_OID, -1, 0);
    }
    desc
  }
}

unsafe extern "C" fn form_unknown_tuple() {
  // SAFETY: Runs inside the `anydb_abi_call_init` trampoline owned by the test.
  unsafe {
    let desc = unknown_desc();
    if desc.is_null() {
      return;
    }
    let mut value: usize = 0;
    let mut isnull = false;
    let _ = heap_form_tuple(desc, &raw mut value, &raw mut isnull);
  }
}

unsafe extern "C" fn fill_unknown_tuplestore() {
  // SAFETY: Runs inside the `anydb_abi_call_init` trampoline owned by the test.
  unsafe {
    let desc = unknown_desc();
    if desc.is_null() {
      return;
    }
    let state = tuplestore_begin_heap(false, false, 0);
    let mut value: usize = 0;
    let mut isnull = false;
    tuplestore_putvalues(state, desc, &raw mut value, &raw mut isnull);
  }
}

#[test]
fn heap_form_tuple_raises_for_an_unknown_column_oid() {
  let _host = PgAbiHost::new();
  // SAFETY: The callback only touches the exported descriptor and tuple APIs.
  let jumped = unsafe { anydb_abi_call_init(form_unknown_tuple) };
  assert_eq!(
    jumped, 1,
    "heap_form_tuple must raise instead of coercing an unknown OID to text"
  );
}

#[test]
fn tuplestore_putvalues_raises_for_an_unknown_column_oid() {
  let _host = PgAbiHost::new();
  // SAFETY: The callback only touches the exported tuplestore APIs.
  let jumped = unsafe { anydb_abi_call_init(fill_unknown_tuplestore) };
  assert_eq!(
    jumped, 1,
    "tuplestore_putvalues must raise instead of storing a coerced NULL"
  );
}

#[test]
fn owned_from_pg_array_rejects_an_unknown_element_oid() {
  let _host = PgAbiHost::new();
  let mut elem: usize = 7;
  // SAFETY: One by-value int4-shaped element; the header alone carries the OID.
  let array = unsafe { construct_array(&raw mut elem, 1, UNKNOWN_OID, 4, true, b'i') };
  assert!(!array.is_null(), "array construction failed");
  // SAFETY: `array` is a valid `ArrayType` produced above.
  let err = unsafe { owned_from_pg_array(array) }.expect_err("unknown element OID must fail");
  assert!(
    matches!(err, AbiError::UnsupportedType(_)),
    "unexpected diagnostic: {err}"
  );
}

//! Regression coverage for `elmlen == -2` (cstring) `ArrayType` construction.
//!
//! The builder must reserve each cstring's real NUL-terminated length instead of a fixed
//! placeholder; otherwise a long cstring overflows the array payload. The test drives the
//! exported C trampolines directly, so it also proves the round trip through the FFI barrier.

use core::{
  ffi::{CStr, c_char, c_int, c_void},
  ptr::null_mut,
};
use std::ffi::CString;

use anydb_pg_abi::PgAbiHost;

/// PostgreSQL `CSTRINGOID`.
const CSTRINGOID: u32 = 2275;
/// Fixed `ArrayType` header plus one dimension pair.
const ARR_HEAD_LEN: usize = 24;
/// `elmlen` tag for inline NUL-terminated C strings.
const ELMLEN_CSTRING: i16 = -2;

unsafe extern "C" {
  fn construct_array(
    elems: *mut usize,
    nelems: c_int,
    elmtype: u32,
    elmlen: i16,
    elmbyval: bool,
    elmalign: u8,
  ) -> *mut c_void;
  fn deconstruct_array(
    array: *mut c_void,
    elmtype: u32,
    elmlen: i16,
    elmbyval: bool,
    elmalign: u8,
    elemsp: *mut *mut usize,
    nullsp: *mut *mut bool,
    nelemsp: *mut c_int,
  );
  fn GetMemoryChunkSpace(pointer: *mut c_void) -> usize;
  fn pfree(pointer: *mut c_void);
}

#[test]
fn cstring_array_reserves_real_payload_and_round_trips() {
  // Anchor every exported ABI shim in the test binary before calling the C trampolines.
  let _host = PgAbiHost::new();
  let input_li = [
    "",
    "alpha",
    "a-cstring-longer-than-the-old-sixteen-byte-placeholder",
    "omega",
  ];
  let cstring_li: Vec<CString> = input_li
    .iter()
    .map(|text| CString::new(*text).unwrap())
    .collect();
  let mut datum_li: Vec<usize> = cstring_li
    .iter()
    .map(|text| text.as_ptr() as usize)
    .collect();
  // SAFETY: Every datum points at a live NUL-terminated C string for the whole call.
  let array = unsafe {
    construct_array(
      datum_li.as_mut_ptr(),
      cstring_li.len() as c_int,
      CSTRINGOID,
      ELMLEN_CSTRING,
      false,
      b'c',
    )
  };
  assert!(!array.is_null(), "cstring array construction failed");

  let expected_payload: usize = input_li.iter().map(|text| text.len() + 1).sum();
  let expected_total = ARR_HEAD_LEN + expected_payload;
  // SAFETY: `array` was just allocated by the host arena.
  let chunk_space = unsafe { GetMemoryChunkSpace(array) };
  assert_eq!(
    chunk_space, expected_total,
    "cstring array payload must reserve each string's real length"
  );

  let mut elems = null_mut();
  let mut nulls = null_mut();
  let mut nelems: c_int = 0;
  // SAFETY: `array` is a valid PG `ArrayType` built above.
  unsafe {
    deconstruct_array(
      array,
      CSTRINGOID,
      ELMLEN_CSTRING,
      false,
      b'c',
      &raw mut elems,
      &raw mut nulls,
      &raw mut nelems,
    )
  };
  assert_eq!(nelems as usize, input_li.len());
  for (idx, expected) in input_li.iter().enumerate() {
    // SAFETY: `deconstruct_array` produced `nelems` element and null slots.
    let isnull = unsafe { *nulls.add(idx) };
    assert!(!isnull);
    // SAFETY: Each element points at a NUL-terminated string inside `array`.
    let got = unsafe { CStr::from_ptr(*elems.add(idx) as *const c_char) }
      .to_str()
      .unwrap();
    assert_eq!(got, *expected);
  }
  // SAFETY: Reclaim the array and the deconstructed output buffers exactly once.
  unsafe {
    pfree(array);
    pfree(elems.cast::<c_void>());
    pfree(nulls.cast::<c_void>());
  }
}

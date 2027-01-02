//! Regression tests for `GV6_27`, `GV6_28`, `GV7_34`, and `GV7_53` C-ABI bounds and lifetime safety.

use core::{
  ffi::{c_char, c_int, c_void},
  ptr::{copy_nonoverlapping, null_mut},
};

use anydb_pg_abi::{
  AbiError, AbiScope, FunctionCallInfoBaseData, NullableDatum, PgAbiHost, clear_db_runtime,
  has_pending_error, mem_stat, owned_from_pg_array, parse_created_type_def, reset_pending_error,
  take_pending_error,
};
use anydb_spi_type::{DatabaseId, TenantId};

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant id")
}

const TEXTOID: u32 = 25;
const INT4OID: u32 = 23;

#[repr(C)]
#[derive(Clone, Copy)]
struct RawArrayHeader {
  vl_len_: i32,
  ndim: i32,
  dataoffset: i32,
  elemtype: u32,
}

#[repr(C)]
struct RawStringInfo {
  data: *mut c_char,
  len: c_int,
  maxlen: c_int,
  cursor: c_int,
}

#[repr(C)]
struct TestV1Frame {
  base: FunctionCallInfoBaseData,
  arg_li: [NullableDatum; 2],
}

type PgV1Fn = unsafe extern "C" fn(*mut FunctionCallInfoBaseData) -> usize;

unsafe extern "C" {
  fn array_contains_nulls(array: *const c_void) -> bool;
  fn array_create_iterator(
    arr: *mut c_void,
    slice_ndim: c_int,
    attcacheoff: *mut c_void,
  ) -> *mut c_void;
  fn array_free_iterator(iterator: *mut c_void);
  fn construct_array_builtin(elems: *mut usize, nelems: c_int, elmtype: u32) -> *mut c_void;
  fn construct_md_array(
    elems: *mut usize,
    nulls: *mut bool,
    ndims: c_int,
    dims: *mut c_int,
    lbs: *mut c_int,
    elmtype: u32,
    elmlen: i16,
    elmbyval: bool,
    elmalign: u8,
  ) -> *mut c_void;
  fn cstring_to_text_with_len(s: *const c_char, n: c_int) -> *mut c_void;
  fn pq_endtypsend(buf: *mut RawStringInfo) -> *mut c_void;
  fn pg_detoast_datum(datum: *mut c_void) -> *mut c_void;
  fn pg_detoast_datum_packed(datum: *mut c_void) -> *mut c_void;
  fn uuid_in(fcinfo: *mut FunctionCallInfoBaseData) -> usize;
  fn uuid_out(fcinfo: *mut FunctionCallInfoBaseData) -> usize;
  fn numeric_cmp(fcinfo: *mut FunctionCallInfoBaseData) -> usize;
  fn palloc(size: usize) -> *mut c_void;
  fn pfree(pointer: *mut c_void);
  fn errstart(elevel: c_int, domain: *const c_char) -> bool;
  fn errmsg(fmt: *const c_char, ...) -> c_int;
  fn errfinish(filename: *const c_char, lineno: c_int, funcname: *const c_char);
  fn anydb_abi_call_v1(
    fn_ptr: PgV1Fn,
    fcinfo: *mut FunctionCallInfoBaseData,
    jumped: *mut c_int,
  ) -> usize;
}

fn make_frame(arg0: usize, arg1: usize, nargs: i16) -> TestV1Frame {
  TestV1Frame {
    base: FunctionCallInfoBaseData {
      flinfo: null_mut(),
      context: null_mut(),
      resultinfo: null_mut(),
      fncollation: 100,
      isnull: false,
      nargs,
    },
    arg_li: [
      NullableDatum {
        value: arg0,
        isnull: false,
      },
      NullableDatum {
        value: arg1,
        isnull: false,
      },
    ],
  }
}

unsafe fn make_varlena(payload: &[u8]) -> *mut c_void {
  let total = 4 + payload.len();
  // SAFETY: Allocates inside the active host arena.
  let ptr = unsafe { palloc(total).cast::<u8>() };
  let hdr = ((total as u32) << 2).to_le_bytes();
  // SAFETY: `ptr` owns `total` writable bytes.
  unsafe {
    copy_nonoverlapping(hdr.as_ptr(), ptr, 4);
    if !payload.is_empty() {
      copy_nonoverlapping(payload.as_ptr(), ptr.add(4), payload.len());
    }
  }
  ptr.cast::<c_void>()
}

#[test]
fn gv6_27_clear_db_runtime_clears_pending_error_for_db() {
  let scope = AbiScope::with_gen(tid(91), DatabaseId::new(7), 3);
  let _guard = scope.enter();

  unsafe extern "C" fn raise_in_scope(_fc: *mut FunctionCallInfoBaseData) -> usize {
    // SAFETY: Triggers ereport inside C trampoline frame.
    unsafe {
      if errstart(21, null_mut()) {
        errmsg(c"db_unmount_pending_err".as_ptr());
        errfinish(c"gv6_27.c".as_ptr(), 1, c"raise_in_scope".as_ptr());
      }
    }
    0
  }

  let mut jumped = 0;
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(raise_in_scope, null_mut(), &raw mut jumped) };
  assert_eq!(jumped, 1);
  assert!(has_pending_error());

  clear_db_runtime(tid(91), DatabaseId::new(7));
  assert!(!has_pending_error());
}

#[test]
fn gv6_28_array_bounds_iterator_free_and_v1_nargs_checks() {
  let _host = PgAbiHost::new();
  let scope = AbiScope::with_gen(tid(92), DatabaseId::new(1), 1);
  let _guard = scope.enter();

  // 1. array_free_iterator frees allocated iterator and varlena elements without linear leak.
  // SAFETY: Allocates text varlena element inside active MemoryContext.
  let elem = unsafe { make_varlena(b"hello") };
  let mut elems = [elem as usize];
  // SAFETY: Constructs valid 1-element text array.
  let arr = unsafe { construct_array_builtin(elems.as_mut_ptr(), 1, TEXTOID) };
  assert!(!arr.is_null());
  let before = mem_stat();
  for _ in 0..64 {
    // SAFETY: Valid ArrayType created above.
    let it = unsafe { array_create_iterator(arr, 0, null_mut()) };
    assert!(!it.is_null());
    // SAFETY: Frees iterator created above.
    unsafe { array_free_iterator(it) };
  }
  let after = mem_stat();
  assert_eq!(after.resident_byte_cnt, before.resident_byte_cnt);
  // SAFETY: Releases test array and input element.
  unsafe {
    pfree(arr);
    pfree(elem);
  }

  // 2. Corrupt ArrayType whose vl_len_ is smaller than bitmap/header must raise inside trampoline.
  unsafe extern "C" fn probe_corrupt_contains_nulls(_fc: *mut FunctionCallInfoBaseData) -> usize {
    let bad = RawArrayHeader {
      vl_len_: (16_i32) << 2,
      ndim: 1,
      dataoffset: 24,
      elemtype: INT4OID,
    };
    // SAFETY: Points to stack header; validate_array_header rejects before reading past 16 bytes.
    let _ = unsafe { array_contains_nulls((&raw const bad).cast::<c_void>()) };
    0
  }
  let mut jumped = 0;
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(probe_corrupt_contains_nulls, null_mut(), &raw mut jumped) };
  assert_eq!(jumped, 1);
  reset_pending_error();

  // 3. uuid_in / uuid_out with nargs = 0 must raise rather than reading out-of-bounds.
  let mut zero_arg = make_frame(0, 0, 0);
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(uuid_in, &raw mut zero_arg.base, &raw mut jumped) };
  assert_eq!(jumped, 1);
  reset_pending_error();

  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(uuid_out, &raw mut zero_arg.base, &raw mut jumped) };
  assert_eq!(jumped, 1);
  reset_pending_error();

  // 4. pq_endtypsend with len > MAX_ALLOC_SIZE must raise instead of truncating header bits.
  unsafe extern "C" fn probe_overlong_typsend(_fc: *mut FunctionCallInfoBaseData) -> usize {
    let mut dummy = 0_u8;
    let mut info = RawStringInfo {
      data: (&raw mut dummy).cast::<c_char>(),
      len: 0x4000_0000,
      maxlen: 0x4000_0000,
      cursor: 0,
    };
    // SAFETY: Raises before writing to `info.data`.
    let _ = unsafe { pq_endtypsend(&raw mut info) };
    0
  }
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(probe_overlong_typsend, null_mut(), &raw mut jumped) };
  assert_eq!(jumped, 1);
  reset_pending_error();
}

#[test]
fn gv7_34_and_gv7_53_varlena_bounds_maxdim_and_numeric_truncation() {
  let _host = PgAbiHost::new();
  let scope = AbiScope::with_gen(tid(93), DatabaseId::new(1), 1);
  let _guard = scope.enter();

  // 1. Corrupt 4-byte varlena header with total = 2 (< VARHDRSZ = 4) must be rejected.
  // Check owned_from_pg_array fails on corrupt ArrayType with short vl_len_.
  let bad_arr = RawArrayHeader {
    vl_len_: (8_i32) << 2,
    ndim: 1,
    dataoffset: 0,
    elemtype: INT4OID,
  };
  // SAFETY: Stack header checked by validate_array_header before reading past header.
  let err = unsafe { owned_from_pg_array((&raw const bad_arr).cast::<c_void>()) }
    .expect_err("truncated ArrayType must be rejected");
  assert!(matches!(err, anydb_pg_abi::AbiError::PgError(_)), "{err:?}");

  // 2. cstring_to_text_with_len(-1) must raise rather than returning empty text.
  unsafe extern "C" fn probe_neg_cstr(_fc: *mut FunctionCallInfoBaseData) -> usize {
    // SAFETY: Tests negative length rejection inside trampoline.
    let _ = unsafe { cstring_to_text_with_len(c"abc".as_ptr(), -1) };
    0
  }
  let mut jumped = 0;
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(probe_neg_cstr, null_mut(), &raw mut jumped) };
  assert_eq!(jumped, 1);
  reset_pending_error();

  // 3. construct_md_array with ndims = 7 (> MAX_ARRAY_DIM = 6) must raise.
  unsafe extern "C" fn probe_excess_md_dim(_fc: *mut FunctionCallInfoBaseData) -> usize {
    let mut dims = [1_i32; 7];
    let mut lbs = [1_i32; 7];
    let mut val = [42_usize];
    let mut nulls = [false];
    // SAFETY: Tests MAX_ARRAY_DIM rejection inside trampoline.
    let _ = unsafe {
      construct_md_array(
        val.as_mut_ptr(),
        nulls.as_mut_ptr(),
        7,
        dims.as_mut_ptr(),
        lbs.as_mut_ptr(),
        INT4OID,
        4,
        true,
        b'i',
      )
    };
    0
  }
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(probe_excess_md_dim, null_mut(), &raw mut jumped) };
  assert_eq!(jumped, 1);
  reset_pending_error();

  // 4. Truncated 3-byte long numeric header in numeric_cmp must raise instead of comparing as 0.
  // SAFETY: Allocates valid/truncated numeric varlena values in active MemoryContext.
  let trunc_num = unsafe { make_varlena(&[0x00, 0x00, 0x01]) };
  // SAFETY: Valid numeric varlena representing 0.
  let zero_num = unsafe { make_varlena(&[0x00, 0x80]) };
  let mut frame = make_frame(trunc_num as usize, zero_num as usize, 2);
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(numeric_cmp, &raw mut frame.base, &raw mut jumped) };
  assert_eq!(jumped, 1);
  reset_pending_error();
  // SAFETY: Releases test numeric varlenas.
  unsafe {
    pfree(trunc_num);
    pfree(zero_num);
  }

  // 5. pg_detoast_datum must reject compressed varlena (0x02 tag) with 0A000 and
  // corrupt 4-byte varlena (total_len < 4) preserving SQLSTATE 22000 (data_exception).
  unsafe extern "C" fn probe_compressed_detoast(_fc: *mut FunctionCallInfoBaseData) -> usize {
    let bad = 0x02_u32.to_le_bytes();
    // SAFETY: Tests compressed 4B header tag rejection inside trampoline.
    let _ = unsafe { pg_detoast_datum((&raw const bad).cast_mut().cast::<c_void>()) };
    0
  }
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(probe_compressed_detoast, null_mut(), &raw mut jumped) };
  assert_eq!(jumped, 1);
  assert!(matches!(take_pending_error(), AbiError::PgError(ref d) if d.sqlstate == "0A000"));

  unsafe extern "C" fn probe_short_hdr_detoast(_fc: *mut FunctionCallInfoBaseData) -> usize {
    let bad = (2_u32 << 2).to_le_bytes();
    // SAFETY: Tests corrupt 4B total_len < VARHDRSZ rejection inside trampoline.
    let _ = unsafe { pg_detoast_datum((&raw const bad).cast_mut().cast::<c_void>()) };
    0
  }
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(probe_short_hdr_detoast, null_mut(), &raw mut jumped) };
  assert_eq!(jumped, 1);
  assert!(matches!(take_pending_error(), AbiError::PgError(ref d) if d.sqlstate == "22000"));

  // 5b. pg_detoast_datum_packed must reject external TOAST (0x01), compressed (0x02),
  // and corrupt 4-byte varlena (total_len < 4), while returning valid 1B short packed datums.
  unsafe extern "C" fn probe_external_packed(_fc: *mut FunctionCallInfoBaseData) -> usize {
    let bad = [0x01_u8, 0, 0, 0];
    // SAFETY: Tests 1B external TOAST header tag rejection inside trampoline.
    let _ = unsafe { pg_detoast_datum_packed((&raw const bad).cast_mut().cast::<c_void>()) };
    0
  }
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(probe_external_packed, null_mut(), &raw mut jumped) };
  assert_eq!(jumped, 1);
  assert!(matches!(take_pending_error(), AbiError::PgError(ref d) if d.sqlstate == "0A000"));

  unsafe extern "C" fn probe_compressed_packed(_fc: *mut FunctionCallInfoBaseData) -> usize {
    let bad = 0x02_u32.to_le_bytes();
    // SAFETY: Tests compressed 4B header tag rejection inside trampoline.
    let _ = unsafe { pg_detoast_datum_packed((&raw const bad).cast_mut().cast::<c_void>()) };
    0
  }
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(probe_compressed_packed, null_mut(), &raw mut jumped) };
  assert_eq!(jumped, 1);
  assert!(matches!(take_pending_error(), AbiError::PgError(ref d) if d.sqlstate == "0A000"));

  unsafe extern "C" fn probe_short_hdr_packed(_fc: *mut FunctionCallInfoBaseData) -> usize {
    let bad = (2_u32 << 2).to_le_bytes();
    // SAFETY: Tests corrupt 4B total_len < VARHDRSZ rejection inside trampoline.
    let _ = unsafe { pg_detoast_datum_packed((&raw const bad).cast_mut().cast::<c_void>()) };
    0
  }
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(probe_short_hdr_packed, null_mut(), &raw mut jumped) };
  assert_eq!(jumped, 1);
  assert!(matches!(take_pending_error(), AbiError::PgError(ref d) if d.sqlstate == "22000"));

  let packed = [(4_u8 << 1) | 0x01, b'a', b'b', b'c'];
  let packed_ptr = (&raw const packed).cast_mut().cast::<c_void>();
  // SAFETY: Valid 1-byte short varlena stays packed in place.
  assert_eq!(unsafe { pg_detoast_datum_packed(packed_ptr) }, packed_ptr);

  // 6. construct_md_array must reject elmlen == -1 && !isnull && datum == 0.
  unsafe extern "C" fn probe_null_varlena_elem(_fc: *mut FunctionCallInfoBaseData) -> usize {
    let mut dims = [1_i32];
    let mut lbs = [1_i32];
    let mut val = [0_usize];
    let mut nulls = [false];
    // SAFETY: Tests fail-closed rejection of non-null varlena with null datum pointer.
    let _ = unsafe {
      construct_md_array(
        val.as_mut_ptr(),
        nulls.as_mut_ptr(),
        1,
        dims.as_mut_ptr(),
        lbs.as_mut_ptr(),
        TEXTOID,
        -1,
        false,
        b'i',
      )
    };
    0
  }
  // SAFETY: Protected by C sigsetjmp trampoline.
  unsafe { anydb_abi_call_v1(probe_null_varlena_elem, null_mut(), &raw mut jumped) };
  assert_eq!(jumped, 1);
  reset_pending_error();

  // 7. parse_created_type_def must fail closed when INPUT= or OUTPUT= omits routine name.
  let bad_in = parse_created_type_def("CREATE TYPE custom_bad (INPUT = , OUTPUT = custom_out)")
    .expect_err("missing INPUT routine name must fail");
  assert!(matches!(bad_in, AbiError::ControlParse(_)), "{bad_in:?}");
  let bad_out = parse_created_type_def("CREATE TYPE custom_bad (INPUT = custom_in, OUTPUT = )")
    .expect_err("missing OUTPUT routine name must fail");
  assert!(matches!(bad_out, AbiError::ControlParse(_)), "{bad_out:?}");
}

//! Regression tests for fail-closed validation across `ArrayType`, `btree_cmp` (`inet`/`varbit`),
//! `TupleDesc`, and `.control` discovery.

use core::{
  cell::Cell,
  ffi::{c_char, c_int, c_void},
  mem::size_of,
  ptr::{copy_nonoverlapping, null_mut},
};
use std::{
  env::temp_dir,
  fs::{create_dir_all, remove_dir_all, remove_file, write},
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_pg_abi::{
  AbiError, FunctionCallInfoBaseData, NullableDatum, PgAbiHost, has_pending_error,
  owned_from_pg_array, reset_pending_error,
};
use anydb_plugin_core::SqlArrayRef;
use anydb_spi_type::SqlType;

const INT4OID: u32 = 23;
const PGSQL_AF_INET: u8 = 2;

#[repr(C)]
#[derive(Clone, Copy)]
struct RawArrayHeader {
  vl_len_: i32,
  ndim: i32,
  dataoffset: i32,
  elemtype: u32,
}

#[repr(C)]
struct RawArray1D {
  hdr: RawArrayHeader,
  dim0: i32,
  lb0: i32,
  elem0: i32,
}

#[repr(C)]
struct RawTupleDesc {
  natts: c_int,
  tdtypeid: u32,
  tdtypmod: i32,
  tdrefcount: c_int,
  first_non_cached_offset_attr: c_int,
  first_non_guaranteed_attr: c_int,
  constr: *mut c_void,
}

#[repr(C)]
struct TestV1Frame {
  base: FunctionCallInfoBaseData,
  arg_li: [NullableDatum; 2],
}

type PgV1Fn = unsafe extern "C" fn(*mut FunctionCallInfoBaseData) -> usize;

unsafe extern "C" {
  fn construct_empty_array(elmtype: u32) -> *mut c_void;
  fn construct_array(
    elems: *mut usize,
    nelems: c_int,
    elmtype: u32,
    elmlen: i16,
    elmbyval: bool,
    elmalign: u8,
  ) -> *mut c_void;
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
  fn ArrayGetNItems(ndim: c_int, dims: *const u8) -> c_int;
  fn CreateTemplateTupleDesc(natts: c_int) -> *mut c_void;
  fn TupleDescInitEntry(
    desc: *mut c_void,
    attribute_number: i16,
    attribute_name: *const c_char,
    oidtypeid: u32,
    typmod: i32,
    attdim: c_int,
  );
  fn SPI_fnumber(tupdesc: *mut c_void, fname: *const c_char) -> c_int;
  fn SPI_gettypeid(tupdesc: *mut c_void, fnumber: c_int) -> u32;
  fn heap_form_tuple(tupdesc: *mut c_void, values: *mut usize, isnull: *mut bool) -> *mut c_void;
  fn inet_in(fcinfo: *mut FunctionCallInfoBaseData) -> usize;
  fn network_cmp(fcinfo: *mut FunctionCallInfoBaseData) -> usize;
  fn bitcmp(fcinfo: *mut FunctionCallInfoBaseData) -> usize;
  fn palloc(size: usize) -> *mut c_void;
  fn pfree(pointer: *mut c_void);
  fn anydb_abi_call_init(fn_ptr: unsafe extern "C" fn()) -> c_int;
  fn anydb_abi_call_v1(
    fn_ptr: PgV1Fn,
    fcinfo: *mut FunctionCallInfoBaseData,
    jumped: *mut c_int,
  ) -> usize;
}

thread_local! {
  static TEST_PTR: Cell<usize> = const { Cell::new(0) };
  static TEST_ARG_I32: Cell<i32> = const { Cell::new(0) };
  static DECON_ELEMS: Cell<usize> = const { Cell::new(usize::MAX) };
  static DECON_NULLS: Cell<usize> = const { Cell::new(usize::MAX) };
  static DECON_NELEMS: Cell<i32> = const { Cell::new(-1) };
}

fn make_v1_frame(arg0: usize, arg1: usize, nargs: i16) -> TestV1Frame {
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

unsafe fn read_varlena_bytes(ptr: *const c_void) -> Vec<u8> {
  let mut hdr_raw = [0u8; 4];
  // SAFETY: Caller passes a 4-byte uncompressed varlena pointer.
  unsafe { copy_nonoverlapping(ptr.cast::<u8>(), hdr_raw.as_mut_ptr(), 4) };
  let total = ((u32::from_le_bytes(hdr_raw) >> 2) & 0x3FFF_FFFF) as usize;
  let len = total.saturating_sub(4);
  let mut out = vec![0u8; len];
  if len > 0 {
    // SAFETY: Payload follows the 4-byte varlena header.
    unsafe { copy_nonoverlapping(ptr.cast::<u8>().add(4), out.as_mut_ptr(), len) };
  }
  out
}

unsafe extern "C" fn call_construct_negative_nelems() {
  let mut elem: usize = 1;
  // SAFETY: Runs inside `anydb_abi_call_init` to catch the expected `ereport`.
  let _ = unsafe { construct_array(&raw mut elem, -1, INT4OID, 4, true, b'i') };
}

unsafe extern "C" fn call_construct_md_negative_ndims() {
  let mut elem: usize = 1;
  let mut dim: c_int = 1;
  let mut lb: c_int = 1;
  // SAFETY: Runs inside `anydb_abi_call_init` to catch the expected `ereport`.
  let _ = unsafe {
    construct_md_array(
      &raw mut elem,
      null_mut(),
      -1,
      &raw mut dim,
      &raw mut lb,
      INT4OID,
      4,
      true,
      b'i',
    )
  };
}

unsafe extern "C" fn call_construct_md_negative_dim() {
  let mut elem: usize = 1;
  let mut dim: c_int = -2;
  let mut lb: c_int = 1;
  // SAFETY: Runs inside `anydb_abi_call_init` to catch the expected `ereport`.
  let _ = unsafe {
    construct_md_array(
      &raw mut elem,
      null_mut(),
      1,
      &raw mut dim,
      &raw mut lb,
      INT4OID,
      4,
      true,
      b'i',
    )
  };
}

unsafe extern "C" fn call_deconstruct_corrupt_array() {
  let arr = TEST_PTR.with(Cell::get) as *mut c_void;
  let mut elems: *mut usize = null_mut();
  let mut nulls: *mut bool = null_mut();
  let mut nelems: c_int = 0;
  // SAFETY: Runs inside `anydb_abi_call_init` to catch the expected `ereport`.
  unsafe {
    deconstruct_array(
      arr,
      INT4OID,
      4,
      true,
      b'i',
      &raw mut elems,
      &raw mut nulls,
      &raw mut nelems,
    );
  }
  DECON_ELEMS.with(|c| c.set(elems as usize));
  DECON_NULLS.with(|c| c.set(nulls as usize));
  DECON_NELEMS.with(|c| c.set(nelems));
}

unsafe extern "C" fn call_array_get_n_items_negative() {
  let dims = (-3_i32).to_ne_bytes();
  // SAFETY: Runs inside `anydb_abi_call_init` to catch the expected `ereport`.
  let _ = unsafe { ArrayGetNItems(1, dims.as_ptr()) };
}

unsafe extern "C" fn call_create_negative_tupdesc() {
  // SAFETY: Runs inside `anydb_abi_call_init` to catch the expected `ereport`.
  let _ = unsafe { CreateTemplateTupleDesc(-1) };
}

unsafe extern "C" fn call_init_entry_bad_attdim() {
  let desc = TEST_PTR.with(Cell::get) as *mut c_void;
  let attdim = TEST_ARG_I32.with(Cell::get);
  // SAFETY: Runs inside `anydb_abi_call_init` to catch the expected `ereport`.
  unsafe { TupleDescInitEntry(desc, 1, c"col".as_ptr(), INT4OID, -1, attdim) };
}

unsafe extern "C" fn call_spi_fnumber_corrupt_desc() {
  let desc = TEST_PTR.with(Cell::get) as *mut c_void;
  // SAFETY: Runs inside `anydb_abi_call_init` to catch the expected `ereport`.
  let _ = unsafe { SPI_fnumber(desc, c"col".as_ptr()) };
}

unsafe extern "C" fn call_spi_gettypeid_corrupt_desc() {
  let desc = TEST_PTR.with(Cell::get) as *mut c_void;
  // SAFETY: Runs inside `anydb_abi_call_init` to catch the expected `ereport`.
  let _ = unsafe { SPI_gettypeid(desc, 1) };
}

unsafe extern "C" fn call_heap_form_tuple_corrupt_desc() {
  let desc = TEST_PTR.with(Cell::get) as *mut c_void;
  let mut val: usize = 0;
  let mut isnull = false;
  // SAFETY: Runs inside `anydb_abi_call_init` to catch the expected `ereport`.
  let _ = unsafe { heap_form_tuple(desc, &raw mut val, &raw mut isnull) };
}

fn assert_trampoline_raises(fn_ptr: unsafe extern "C" fn(), label: &str) {
  reset_pending_error();
  // SAFETY: Invokes test helper inside the C sigsetjmp trampoline.
  let jumped = unsafe { anydb_abi_call_init(fn_ptr) };
  assert_eq!(jumped, 1, "{label} must raise instead of degrading");
  assert!(
    has_pending_error(),
    "{label} must record a pending diagnostic"
  );
  reset_pending_error();
}

#[test]
fn array_builders_and_deconstructor_fail_closed_on_negative_or_corrupt_headers() {
  let _host = PgAbiHost::new();

  // Valid empty 0-D array must still round-trip through `owned_from_pg_array`.
  // SAFETY: Constructs a valid empty PG array in the active thread arena.
  let empty = unsafe { construct_empty_array(INT4OID) };
  assert!(!empty.is_null());
  // SAFETY: `empty` is a valid `ArrayType`.
  let decoded_empty = unsafe { owned_from_pg_array(empty) }.expect("valid 0-D empty array");
  let empty_view = SqlArrayRef::from_ref(decoded_empty.as_view()).expect("valid packed array");
  assert!(empty_view.is_empty());
  assert_eq!(empty_view.elem_type(), SqlType::Int4);
  // SAFETY: Frees `empty` once.
  unsafe { pfree(empty) };

  assert_trampoline_raises(
    call_construct_negative_nelems,
    "construct_array(nelems = -1)",
  );
  assert_trampoline_raises(
    call_construct_md_negative_ndims,
    "construct_md_array(ndims = -1)",
  );
  assert_trampoline_raises(
    call_construct_md_negative_dim,
    "construct_md_array(dim = -2)",
  );
  assert_trampoline_raises(call_array_get_n_items_negative, "ArrayGetNItems(dim = -3)");

  // Corrupt `ArrayType` variants must fail closed in both `owned_from_pg_array` and `deconstruct_array`.
  let corrupt_li = [
    RawArray1D {
      hdr: RawArrayHeader {
        vl_len_: (size_of::<RawArray1D>() as i32) << 2,
        ndim: -1,
        dataoffset: 0,
        elemtype: INT4OID,
      },
      dim0: 1,
      lb0: 1,
      elem0: 42,
    },
    RawArray1D {
      hdr: RawArrayHeader {
        vl_len_: (size_of::<RawArray1D>() as i32) << 2,
        ndim: 0,
        dataoffset: 24,
        elemtype: INT4OID,
      },
      dim0: 0,
      lb0: 1,
      elem0: 0,
    },
    RawArray1D {
      hdr: RawArrayHeader {
        vl_len_: (size_of::<RawArray1D>() as i32) << 2,
        ndim: 1,
        dataoffset: 0,
        elemtype: INT4OID,
      },
      dim0: -1,
      lb0: 1,
      elem0: 42,
    },
    RawArray1D {
      hdr: RawArrayHeader {
        vl_len_: (size_of::<RawArray1D>() as i32) << 2,
        ndim: 1,
        dataoffset: -4,
        elemtype: INT4OID,
      },
      dim0: 1,
      lb0: 1,
      elem0: 42,
    },
  ];
  for (idx, arr) in corrupt_li.iter().enumerate() {
    let ptr = (&raw const *arr).cast::<c_void>();
    // SAFETY: `arr` is a stack-resident test header matching `PgArrayHeader`.
    let err = unsafe { owned_from_pg_array(ptr) }
      .expect_err(&format!("corrupt case {idx} must fail closed"));
    assert!(
      matches!(err, AbiError::PgError(_)),
      "corrupt case {idx} returned {err:?}"
    );

    TEST_PTR.with(|c| c.set(ptr as usize));
    DECON_ELEMS.with(|c| c.set(usize::MAX));
    DECON_NULLS.with(|c| c.set(usize::MAX));
    DECON_NELEMS.with(|c| c.set(-1));
    assert_trampoline_raises(
      call_deconstruct_corrupt_array,
      &format!("deconstruct_array corrupt case {idx}"),
    );
    assert_eq!(DECON_ELEMS.with(Cell::get), usize::MAX);
    assert_eq!(DECON_NULLS.with(Cell::get), usize::MAX);
    assert_eq!(DECON_NELEMS.with(Cell::get), -1);
  }

  // Non-zero `ndim` with `dim0 == 0` is not a valid 0-D empty array in `owned_from_pg_array`.
  let zero_dim_non_zero_ndim = RawArray1D {
    hdr: RawArrayHeader {
      vl_len_: (size_of::<RawArray1D>() as i32) << 2,
      ndim: 1,
      dataoffset: 0,
      elemtype: INT4OID,
    },
    dim0: 0,
    lb0: 1,
    elem0: 0,
  };
  // SAFETY: `zero_dim_non_zero_ndim` is a stack-resident test header matching `PgArrayHeader`.
  let err = unsafe { owned_from_pg_array((&raw const zero_dim_non_zero_ndim).cast::<c_void>()) }
    .expect_err("ndim=1 with dim0=0 must fail closed");
  assert!(matches!(err, AbiError::PgError(_)), "{err:?}");
}

#[test]
fn inet_and_varbit_shims_fail_closed_on_invalid_or_truncated_inputs() {
  let _host = PgAbiHost::new();

  // Valid `inet_in` round-trip.
  for (lit, expected_family, expected_bits) in [
    (c"10.0.0.1", PGSQL_AF_INET, 32u8),
    (c"10.0.0.1/24", PGSQL_AF_INET, 24u8),
    (c"::1/64", 3u8, 64u8),
  ] {
    let mut frame = make_v1_frame(lit.as_ptr() as usize, 0, 1);
    let mut jumped = 0;
    // SAFETY: `inet_in` reads one C string argument through the V1 trampoline.
    let datum = unsafe { anydb_abi_call_v1(inet_in, &raw mut frame.base, &raw mut jumped) };
    assert_eq!(jumped, 0, "valid inet {lit:?} must succeed");
    assert_ne!(datum, 0);
    // SAFETY: `datum` is a newly palloc'd 4-byte varlena.
    let raw = unsafe { read_varlena_bytes(datum as *const c_void) };
    assert_eq!(raw[0], expected_family);
    assert_eq!(raw[1], expected_bits);
    // SAFETY: Releases test varlena.
    unsafe { pfree(datum as *mut c_void) };
  }

  // Invalid `inet_in` inputs must raise `22P02` instead of clamping or returning NULL.
  for bad in [
    c"10.0.0.1/999",
    c"10.0.0.1/33",
    c"10.0.0.1/bad",
    c"10.0.0.1/",
    c"10.0.0.1/+8",
    c"::1/129",
    c"not-an-ip",
  ] {
    reset_pending_error();
    let mut frame = make_v1_frame(bad.as_ptr() as usize, 0, 1);
    let mut jumped = 0;
    // SAFETY: `inet_in` runs inside `anydb_abi_call_v1` so `raise_pg_error_owned` unwinds cleanly.
    let datum = unsafe { anydb_abi_call_v1(inet_in, &raw mut frame.base, &raw mut jumped) };
    assert_eq!(jumped, 1, "invalid inet {bad:?} must raise");
    assert_eq!(datum, 0);
    assert!(has_pending_error());
    reset_pending_error();
  }

  // Truncated / corrupt `varbit` and `inet` payloads in `bitcmp` / `network_cmp` must raise.
  // SAFETY: Allocates valid and truncated varlenas in the host arena.
  unsafe {
    let ok_varbit = make_varlena(&[8, 0, 0, 0, 0b1010_0000]);
    let short_hdr_varbit = make_varlena(&[1, 2]);
    let truncated_bits_varbit = make_varlena(&[16, 0, 0, 0, 0xFF]);

    for bad_vb in [short_hdr_varbit, truncated_bits_varbit] {
      reset_pending_error();
      let mut frame = make_v1_frame(ok_varbit as usize, bad_vb as usize, 2);
      let mut jumped = 0;
      let _ = anydb_abi_call_v1(bitcmp, &raw mut frame.base, &raw mut jumped);
      assert_eq!(jumped, 1, "truncated varbit must fail closed");
      assert!(has_pending_error());
      reset_pending_error();
    }

    let ok_inet = make_varlena(&[PGSQL_AF_INET, 24, 10, 0, 0, 1]);
    let short_inet = make_varlena(&[PGSQL_AF_INET]);
    let bad_family_inet = make_varlena(&[99, 8, 10, 0, 0, 1]);
    let truncated_v4_inet = make_varlena(&[PGSQL_AF_INET, 24, 10, 0]);
    let bad_mask_inet = make_varlena(&[PGSQL_AF_INET, 40, 10, 0, 0, 1]);

    for bad_in in [
      short_inet,
      bad_family_inet,
      truncated_v4_inet,
      bad_mask_inet,
    ] {
      reset_pending_error();
      let mut frame = make_v1_frame(ok_inet as usize, bad_in as usize, 2);
      let mut jumped = 0;
      let _ = anydb_abi_call_v1(network_cmp, &raw mut frame.base, &raw mut jumped);
      assert_eq!(jumped, 1, "corrupt inet must fail closed");
      assert!(has_pending_error());
      reset_pending_error();
    }

    pfree(ok_varbit);
    pfree(short_hdr_varbit);
    pfree(truncated_bits_varbit);
    pfree(ok_inet);
    pfree(short_inet);
    pfree(bad_family_inet);
    pfree(truncated_v4_inet);
    pfree(bad_mask_inet);
  }
}

#[test]
fn tuple_desc_shims_fail_closed_on_negative_natts_and_out_of_range_attdim() {
  let _host = PgAbiHost::new();
  assert_trampoline_raises(call_create_negative_tupdesc, "CreateTemplateTupleDesc(-1)");

  // SAFETY: Allocates a valid 1-column descriptor for testing bad `attdim`.
  let desc = unsafe { CreateTemplateTupleDesc(1) };
  assert!(!desc.is_null());
  TEST_PTR.with(|c| c.set(desc as usize));
  for bad_dim in [-1_i32, i32::from(i16::MAX) + 1] {
    TEST_ARG_I32.with(|c| c.set(bad_dim));
    assert_trampoline_raises(
      call_init_entry_bad_attdim,
      &format!("TupleDescInitEntry(attdim = {bad_dim})"),
    );
  }

  // Corrupt `PgTupleDesc` with `natts = -1` must fail closed across `TupleDescInitEntry` & SPI.
  let mut corrupt_desc = RawTupleDesc {
    natts: -1,
    tdtypeid: 2249,
    tdtypmod: -1,
    tdrefcount: 1,
    first_non_cached_offset_attr: 0,
    first_non_guaranteed_attr: 0,
    constr: null_mut(),
  };
  TEST_PTR.with(|c| c.set((&raw mut corrupt_desc) as usize));
  TEST_ARG_I32.with(|c| c.set(0));
  assert_trampoline_raises(call_init_entry_bad_attdim, "TupleDescInitEntry(natts = -1)");
  assert_trampoline_raises(call_spi_fnumber_corrupt_desc, "SPI_fnumber(natts = -1)");
  assert_trampoline_raises(call_spi_gettypeid_corrupt_desc, "SPI_gettypeid(natts = -1)");
  assert_trampoline_raises(
    call_heap_form_tuple_corrupt_desc,
    "heap_form_tuple(natts = -1)",
  );
}

struct TempDirGuard(PathBuf);

impl TempDirGuard {
  fn new(tag: &str) -> Self {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .expect("system clock")
      .as_nanos();
    let dir = temp_dir().join(format!("anydb-control-{tag}-{}-{nanos}", process::id()));
    create_dir_all(&dir).expect("create temp control dir");
    Self(dir)
  }
}

impl Drop for TempDirGuard {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.0);
  }
}

#[test]
fn control_discovery_skips_non_control_files_and_fails_closed_on_corrupt_control() {
  let root = TempDirGuard::new("discover");
  write(root.0.join("README.txt"), "not a control file\n").expect("write dummy txt");
  write(root.0.join("good--1.0.sql"), "SELECT 1;\n").expect("write dummy sql");
  write(
    root.0.join("good.control"),
    "default_version = '1.0'\nrelocatable = true\n",
  )
  .expect("write good control");

  let mut abi = PgAbiHost::new();
  abi.add_search_dir(&root.0);
  let ctrl_li = abi
    .try_available_control_li()
    .expect("non-control dummy files must be ignored");
  assert!(ctrl_li.iter().any(|c| c.name == "good"));

  // Corrupt `.control` file must fail closed instead of being silently skipped.
  let bad_path = root.0.join("bad.control");
  write(&bad_path, "malformed line without equals\n").expect("write corrupt control");
  let err = abi
    .try_available_control_li()
    .expect_err("corrupt .control file must fail closed");
  assert!(matches!(err, AbiError::ControlParse(_)), "{err:?}");
  let _ = remove_file(&bad_path);

  // Unreadable (non-UTF-8) `.control` file must fail closed via `AbiError::Io`.
  let non_utf8_path = root.0.join("nonutf8.control");
  write(&non_utf8_path, [0xFF_u8, 0xFE, 0xFD]).expect("write non-utf8 control");
  let err = abi
    .try_available_control_li()
    .expect_err("unreadable .control file must fail closed");
  assert!(matches!(err, AbiError::Io(_)), "{err:?}");
}

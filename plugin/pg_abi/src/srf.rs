//! PostgreSQL Set-Returning Function (`FuncCallContext`, `TupleDesc`, `HeapTuple`, `Tuplestore`) shims.

use core::{
  ffi::{CStr, c_char, c_int, c_void},
  ptr::{from_mut, null_mut, with_exposed_provenance_mut},
};
use std::alloc::{Layout, alloc_zeroed, dealloc};

use anydb_base::{Oid, OwnedDatum, SqlType};
use anydb_pg_err::OidMap;

use crate::{
  abi_type::{
    CallInfoFrame, FmgrInfo, FunctionCallInfoBaseData, ItemPointerData, PgDatum, PgOid, PgV1Fn,
  },
  error::{AbiError, Result},
  error_shim::{reset_pending_error, take_pending_error},
  fmgr::DEFAULT_COLLATION_OID,
  memctx::{CallArenaGuard, current_memory_context},
  varlena::{owned_to_pg_datum, pg_datum_to_owned},
};

unsafe extern "C" {
  fn anydb_abi_call_v1(
    fn_ptr: PgV1Fn,
    fcinfo: *mut FunctionCallInfoBaseData,
    jumped: *mut c_int,
  ) -> PgDatum;
}

/// PostgreSQL 19 `NodeTag::T_ReturnSetInfo`.
pub const T_RETURN_SET_INFO: c_int = 389;

/// `FormData_pg_attribute` size on 64-bit PostgreSQL 19 builds.
pub const FORM_ATTR_LEN: usize = 100;
/// `CompactAttribute` size.
pub const COMPACT_ATTR_LEN: usize = 8;
/// `TupleDescData` fixed prefix size up to `compact_attrs` (including pointer padding).
pub const TUPLE_DESC_HEAD_LEN: usize = 32;

/// Fixed prefix of PostgreSQL 19 `TupleDescData` (`access/tupdesc.h`).
///
/// The trailing `CompactAttribute[]` and `FormData_pg_attribute[]` arrays are allocated
/// contiguously in one block; use the accessor helpers below rather than constructing this type.
#[repr(C)]
pub struct PgTupleDesc {
  /// Number of attributes.
  pub natts: c_int,
  /// Composite type OID.
  pub tdtypeid: PgOid,
  /// Composite typmod.
  pub tdtypmod: i32,
  /// Reference count.
  pub tdrefcount: c_int,
  /// First attribute without a cached offset.
  pub first_non_cached_offset_attr: c_int,
  /// First nullable/missing/dropped/non-byval attribute.
  pub first_non_guaranteed_attr: c_int,
  /// Constraints pointer.
  pub constr: *mut c_void,
}

/// Mirrors PostgreSQL 19 `CompactAttribute`.
#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct CompactAttribute {
  /// Cached offset or `-1`.
  pub attcacheoff: i16,
  /// Attribute length or negative varlena tag.
  pub attlen: i16,
  /// Pass-by-value flag.
  pub attbyval: bool,
  /// Alignment requirement in bytes.
  pub attalignby: u8,
  /// Packed flags: packable, hasmissing, dropped, generated.
  pub flags: u8,
  /// Not-null constraint status.
  pub attnullability: u8,
}

/// Mirrors PostgreSQL 19 `FormData_pg_attribute` prefix as stored in a tuple descriptor.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct FormDataPgAttribute {
  /// Relation OID.
  pub attrelid: PgOid,
  /// Attribute name (`NameData`).
  pub attname: [u8; 64],
  /// Attribute type OID.
  pub atttypid: PgOid,
  /// Type length.
  pub attlen: i16,
  /// 1-based attribute number.
  pub attnum: i16,
  /// Type modifier.
  pub atttypmod: i32,
  /// Declared array dimensions.
  pub attndims: i16,
  /// Pass-by-value flag.
  pub attbyval: bool,
  /// Type alignment tag.
  pub attalign: u8,
  /// Type storage tag.
  pub attstorage: u8,
  /// Compression method.
  pub attcompression: u8,
  /// Not-null flag.
  pub attnotnull: bool,
  /// Has default.
  pub atthasdef: bool,
  /// Has missing value.
  pub atthasmissing: bool,
  /// Identity tag.
  pub attidentity: u8,
  /// Generated-column tag.
  pub attgenerated: u8,
  /// Dropped flag.
  pub attisdropped: bool,
  /// Local-definition flag.
  pub attislocal: bool,
  /// Inheritance count.
  pub attinhcount: i16,
  /// Collation OID.
  pub attcollation: PgOid,
}

impl Default for FormDataPgAttribute {
  fn default() -> Self {
    Self {
      attrelid: 0,
      attname: [0; 64],
      atttypid: 0,
      attlen: 0,
      attnum: 0,
      atttypmod: 0,
      attndims: 0,
      attbyval: false,
      attalign: 0,
      attstorage: 0,
      attcompression: 0,
      attnotnull: false,
      atthasdef: false,
      atthasmissing: false,
      attidentity: 0,
      attgenerated: 0,
      attisdropped: false,
      attislocal: true,
      attinhcount: 0,
      attcollation: 0,
    }
  }
}

/// `(typlen, typbyval, typalign, alignby, typstorage)` for a PostgreSQL type OID.
fn pg_type_layout(oid: PgOid) -> (i16, bool, u8, u8, u8) {
  match oid {
    OidMap::BOOL => (1, true, b'c', 1, b'p'),
    OidMap::INT2 => (2, true, b's', 2, b'p'),
    OidMap::INT4 | OidMap::OID | OidMap::FLOAT4 => (4, true, b'i', 4, b'p'),
    OidMap::INT8 | OidMap::FLOAT8 => (8, true, b'd', 8, b'p'),
    OidMap::NAME => (64, false, b'c', 1, b'p'),
    OidMap::TEXT | OidMap::VARCHAR | OidMap::BPCHAR | OidMap::BYTEA => (-1, false, b'i', 4, b'x'),
    _ => (-1, false, b'i', 4, b'x'),
  }
}

fn tuple_desc_layout(natts: usize) -> Option<Layout> {
  let compact = natts.checked_mul(COMPACT_ATTR_LEN)?;
  let attrs = natts.checked_mul(FORM_ATTR_LEN)?;
  let total = TUPLE_DESC_HEAD_LEN
    .checked_add(compact)?
    .checked_add(attrs)?;
  Layout::from_size_align(total, 8).ok()
}

#[inline]
fn compact_attr_ptr(desc: *mut PgTupleDesc, idx: usize) -> *mut CompactAttribute {
  // The contiguous block reserves `natts` compact slots at offset 32; the address is exposed so
  // the deliberately-offset pointer does not forge a stricter alignment from a `u8` pointer.
  with_exposed_provenance_mut(desc as usize + TUPLE_DESC_HEAD_LEN + idx * COMPACT_ATTR_LEN)
}

#[inline]
pub(crate) fn form_attr_base(desc: *mut PgTupleDesc) -> *mut FormDataPgAttribute {
  // SAFETY: `desc` points at a live tuple descriptor allocated by this module.
  let natts = usize::try_from(unsafe { (*desc).natts }).unwrap_or(0);
  // Form attributes follow the compact array in the same allocation.
  with_exposed_provenance_mut(desc as usize + TUPLE_DESC_HEAD_LEN + natts * COMPACT_ATTR_LEN)
}

#[inline]
fn form_attr_ptr(desc: *mut PgTupleDesc, idx: usize) -> *mut FormDataPgAttribute {
  // SAFETY: `idx` is checked against `natts` by callers.
  unsafe { form_attr_base(desc).add(idx) }
}

/// Frees a tuple descriptor allocated by `CreateTemplateTupleDesc`.
///
/// # Safety
/// `desc` must be null or originate from this module's allocator.
pub unsafe fn tuple_desc_free(desc: *mut PgTupleDesc) {
  if desc.is_null() {
    return;
  }
  // SAFETY: `desc` was checked non-null and points at a live descriptor block.
  let natts = usize::try_from(unsafe { (*desc).natts }).unwrap_or(0);
  if let Some(layout) = tuple_desc_layout(natts) {
    // SAFETY: Matches the `alloc_zeroed` call in `create_template_tuple_desc` with the same layout.
    unsafe { dealloc(desc.cast::<u8>(), layout) };
  }
}

/// Mirrors PostgreSQL `HeapTupleData` prefix, extended with Rust-owned decoded columns.
///
/// The first four fields match PG 19 exactly so inline `HeapTupleGetDatum(tuple)` can read
/// `t_data`; `t_data` points back at this object and the exported `HeapTupleHeaderGetDatum`
/// returns it unchanged.
#[repr(C)]
pub struct PgHeapTuple {
  /// Tuple data length (`sizeof(*t_data)` as modelled here).
  pub t_len: u32,
  /// Self item pointer.
  pub t_self: ItemPointerData,
  /// Table OID.
  pub t_table_oid: PgOid,
  /// Tuple header pointer (self-reference).
  pub t_data: *mut c_void,
  /// Decoded column values when formed via `heap_form_tuple`.
  pub col_li: Vec<OwnedDatum>,
  /// Column SQL types matching `col_li`.
  pub ty_li: Vec<SqlType>,
}

impl PgHeapTuple {
  pub(crate) fn new(col_li: Vec<OwnedDatum>, ty_li: Vec<SqlType>) -> *mut Self {
    let mut boxed = Box::new(Self {
      t_len: size_of::<Self>() as u32,
      t_self: ItemPointerData::default(),
      t_table_oid: 0,
      t_data: null_mut(),
      col_li,
      ty_li,
    });
    let ptr = from_mut(boxed.as_mut());
    // SAFETY: Self-referential header pointer stays valid for the Box's lifetime.
    unsafe { (*ptr).t_data = ptr.cast::<c_void>() };
    Box::into_raw(boxed)
  }

  /// Frees a tuple allocated by [`PgHeapTuple::new`].
  ///
  /// # Safety
  /// `tuple` must be null or come from this module.
  pub unsafe fn free(tuple: *mut Self) {
    if !tuple.is_null() {
      // SAFETY: Reclaims the Box created by `PgHeapTuple::new`.
      drop(unsafe { Box::from_raw(tuple) });
    }
  }
}

/// Mirrors PostgreSQL `FuncCallContext` (`funcapi.h`).
#[repr(C)]
pub struct PgFuncCallContext {
  /// 0-based invocation counter (`call_cntr`).
  pub call_cntr: u64,
  /// Optional max invocation hint (`max_calls`).
  pub max_calls: u64,
  /// User-defined state pointer (`user_fctx`).
  pub user_fctx: *mut c_void,
  /// Attribute input metadata (`attinmeta`).
  pub attinmeta: *mut c_void,
  /// Per-multi-call `MemoryContext` (`multi_call_memory_ctx`).
  pub multi_call_memory_ctx: *mut c_void,
  /// Tuple descriptor (`tuple_desc`).
  pub tuple_desc: *mut PgTupleDesc,
}

/// Mirrors PostgreSQL 19 `ReturnSetInfo` (`nodes/execnodes.h`).
#[repr(C)]
pub struct PgReturnSetInfo {
  /// `NodeTag` (`T_ReturnSetInfo`).
  pub node_tag: c_int,
  /// Expression context (`econtext`).
  pub econtext: *mut c_void,
  /// Expected result descriptor (`expectedDesc`).
  pub expected_desc: *mut PgTupleDesc,
  /// Allowed modes mask (`SFRM_ValuePerCall | SFRM_Materialize`).
  pub allowed_modes: c_int,
  /// Mode returned by extension (`returnMode`).
  pub return_mode: c_int,
  /// Return status flag (`isDone`).
  pub is_done: c_int,
  /// Tuplestore populated by materialized SRF (`setResult`).
  pub set_result: *mut PgTuplestore,
  /// Set descriptor produced by materialized SRF (`setDesc`).
  pub set_desc: *mut PgTupleDesc,
}

/// `SetFunctionReturnMode::SFRM_ValuePerCall`.
pub const SFRM_VALUE_PER_CALL: c_int = 0x01;
/// `SetFunctionReturnMode::SFRM_Materialize`.
pub const SFRM_MATERIALIZE: c_int = 0x02;
/// `ExprDoneCond::ExprSingleResult`.
pub const EXPR_SINGLE_RESULT: c_int = 0;
/// `ExprDoneCond::ExprMultipleResult`.
pub const EXPR_MULTIPLE_RESULT: c_int = 1;
/// `ExprDoneCond::ExprEndResult`.
pub const EXPR_END_RESULT: c_int = 2;

/// Minimal `Tuplestorestate` collecting materialized rows from extensions.
#[repr(C)]
pub struct PgTuplestore {
  /// Collected rows in insertion order.
  pub row_li: Vec<Vec<OwnedDatum>>,
  /// Associated column types if initialized with a `TupleDesc`.
  pub ty_li: Vec<SqlType>,
}

/// Releases SRF-owned heap state whether the step completed or raised.
fn srf_cleanup(flinfo: &mut FmgrInfo, rsinfo: &mut PgReturnSetInfo) {
  if !flinfo.fn_extra.is_null() {
    // SAFETY: Reclaims `PgFuncCallContext` allocated by `init_MultiFuncCall`.
    drop(unsafe { Box::from_raw(flinfo.fn_extra.cast::<PgFuncCallContext>()) });
    flinfo.fn_extra = null_mut();
  }
  if !rsinfo.set_desc.is_null() && rsinfo.set_desc != rsinfo.expected_desc {
    // SAFETY: Descriptor was allocated via `create_template_tuple_desc`.
    unsafe { tuple_desc_free(rsinfo.set_desc) };
    rsinfo.set_desc = null_mut();
  }
}

/// Drives a PostgreSQL V1 set-returning C function, collecting all yielded rows.
pub fn invoke_v1_srf(
  func: PgV1Fn,
  arg_li: &[OwnedDatum],
  arg_ty_li: &[SqlType],
  ret_ty: SqlType,
  out_col_ty_li: &[SqlType],
  strict: bool,
) -> Result<Vec<Vec<OwnedDatum>>> {
  if strict && arg_li.iter().any(OwnedDatum::is_null) {
    return Ok(Vec::new());
  }
  let _arena = CallArenaGuard::push();
  reset_pending_error();

  let mut flinfo = FmgrInfo {
    fn_addr: Some(func),
    fn_oid: 0,
    fn_nargs: i16::try_from(arg_li.len()).unwrap_or(0),
    fn_strict: strict,
    fn_retset: true,
    ..FmgrInfo::default()
  };

  let mut rsinfo = PgReturnSetInfo {
    node_tag: T_RETURN_SET_INFO,
    econtext: null_mut(),
    expected_desc: null_mut(),
    allowed_modes: SFRM_VALUE_PER_CALL | SFRM_MATERIALIZE,
    return_mode: SFRM_VALUE_PER_CALL,
    is_done: EXPR_SINGLE_RESULT,
    set_result: null_mut(),
    set_desc: null_mut(),
  };

  let Some(mut frame) = CallInfoFrame::new(&mut flinfo, arg_li.len(), DEFAULT_COLLATION_OID) else {
    return Err(AbiError::UnsupportedType(String::from(
      "SRF call exceeds FUNC_MAX_ARGS",
    )));
  };
  frame.base.resultinfo = from_mut(&mut rsinfo).cast::<c_void>();
  for (idx, val) in arg_li.iter().enumerate() {
    let expected = arg_ty_li.get(idx).copied().unwrap_or(SqlType::Text);
    let (raw, isnull) = owned_to_pg_datum(val, expected)?;
    frame.set_arg(idx, raw, isnull);
  }

  let mut row_li: Vec<Vec<OwnedDatum>> = Vec::new();
  loop {
    frame.base.isnull = false;
    rsinfo.is_done = EXPR_SINGLE_RESULT;
    let mut jumped: c_int = 0;
    // SAFETY: Calls V1 SRF step inside C `sigsetjmp` frame.
    let raw_res = unsafe { anydb_abi_call_v1(func, frame.as_fcinfo_ptr(), &raw mut jumped) };
    if jumped != 0 {
      let err = take_pending_error();
      if !rsinfo.set_result.is_null() {
        // SAFETY: Reclaims a materialized tuplestore on the error path.
        drop(unsafe { Box::from_raw(rsinfo.set_result) });
        rsinfo.set_result = null_mut();
      }
      srf_cleanup(&mut flinfo, &mut rsinfo);
      return Err(err);
    }
    if rsinfo.return_mode == SFRM_MATERIALIZE && !rsinfo.set_result.is_null() {
      // SAFETY: Reads materialized rows produced by the extension's tuplestore.
      let store = unsafe { Box::from_raw(rsinfo.set_result) };
      rsinfo.set_result = null_mut();
      row_li.extend(store.row_li);
      break;
    }
    if rsinfo.is_done == EXPR_END_RESULT {
      break;
    }
    if out_col_ty_li.len() > 1 && raw_res != 0 && !frame.base.isnull {
      // Composite row returned via `HeapTupleGetDatum`.
      let tuple_ptr = raw_res as *const PgHeapTuple;
      // SAFETY: Checks pointer produced by `heap_form_tuple` / `HeapTupleGetDatum`.
      let row = unsafe { (*tuple_ptr).col_li.clone() };
      row_li.push(row);
    } else {
      // SAFETY: Scalar column value valid inside `_arena`.
      let val = unsafe { pg_datum_to_owned(raw_res, frame.base.isnull, ret_ty) }?;
      row_li.push(vec![val]);
    }
    if flinfo.fn_extra.is_null() && rsinfo.is_done == EXPR_SINGLE_RESULT {
      break;
    }
    if rsinfo.is_done != EXPR_MULTIPLE_RESULT {
      break;
    }
  }

  srf_cleanup(&mut flinfo, &mut rsinfo);
  Ok(row_li)
}

/// Exported PostgreSQL `init_MultiFuncCall`.
///
/// # Safety
/// `fcinfo` must point to an active `FunctionCallInfoBaseData` whose `flinfo` is valid.
#[unsafe(export_name = "init_MultiFuncCall")]
pub unsafe extern "C" fn init_multi_func_call(
  fcinfo: *mut FunctionCallInfoBaseData,
) -> *mut PgFuncCallContext {
  if fcinfo.is_null() {
    return null_mut();
  }
  // SAFETY: Allocates persistent `PgFuncCallContext` in `fcinfo->flinfo->fn_extra`.
  unsafe {
    let flinfo = (*fcinfo).flinfo;
    if !flinfo.is_null() && !(*flinfo).fn_extra.is_null() {
      return (*flinfo).fn_extra.cast::<PgFuncCallContext>();
    }
    let ctx = Box::into_raw(Box::new(PgFuncCallContext {
      call_cntr: 0,
      max_calls: 0,
      user_fctx: null_mut(),
      attinmeta: null_mut(),
      multi_call_memory_ctx: current_memory_context(),
      tuple_desc: null_mut(),
    }));
    if !flinfo.is_null() {
      (*flinfo).fn_extra = ctx.cast::<c_void>();
    }
    ctx
  }
}

/// Exported PostgreSQL `per_MultiFuncCall`.
///
/// # Safety
/// `fcinfo` must point to an active `FunctionCallInfoBaseData` initialized with `init_MultiFuncCall`.
#[unsafe(export_name = "per_MultiFuncCall")]
pub unsafe extern "C" fn per_multi_func_call(
  fcinfo: *mut FunctionCallInfoBaseData,
) -> *mut PgFuncCallContext {
  if fcinfo.is_null() {
    return null_mut();
  }
  // SAFETY: Reads `fn_extra` set by `init_MultiFuncCall` and marks `ReturnSetInfo::is_done = 1`.
  unsafe {
    let flinfo = (*fcinfo).flinfo;
    if flinfo.is_null() {
      return null_mut();
    }
    if !(*fcinfo).resultinfo.is_null() {
      (*(*fcinfo).resultinfo.cast::<PgReturnSetInfo>()).is_done = EXPR_MULTIPLE_RESULT;
    }
    (*flinfo).fn_extra.cast::<PgFuncCallContext>()
  }
}

/// Exported PostgreSQL `end_MultiFuncCall`.
///
/// # Safety
/// `fcinfo` and `funcctx` must come from `init_MultiFuncCall`.
#[unsafe(export_name = "end_MultiFuncCall")]
pub unsafe extern "C" fn end_multi_func_call(
  fcinfo: *mut FunctionCallInfoBaseData,
  _funcctx: *mut PgFuncCallContext,
) {
  if !fcinfo.is_null() {
    // SAFETY: Marks `ReturnSetInfo::is_done = 2` (`ExprEndResult`).
    unsafe {
      if !(*fcinfo).resultinfo.is_null() {
        (*(*fcinfo).resultinfo.cast::<PgReturnSetInfo>()).is_done = EXPR_END_RESULT;
      }
    }
  }
}

/// Exported PostgreSQL `InitMaterializedSRF`.
///
/// # Safety
/// `fcinfo` must point to an active V1 call frame whose `resultinfo` is a `ReturnSetInfo`.
#[unsafe(export_name = "InitMaterializedSRF")]
pub unsafe extern "C" fn init_materialized_srf(
  fcinfo: *mut FunctionCallInfoBaseData,
  _flags: c_int,
) {
  if fcinfo.is_null() {
    return;
  }
  // SAFETY: Reads the caller-provided `ReturnSetInfo` and fills the materialize fields.
  unsafe {
    if (*fcinfo).resultinfo.is_null() {
      return;
    }
    let rs = &mut *(*fcinfo).resultinfo.cast::<PgReturnSetInfo>();
    rs.return_mode = SFRM_MATERIALIZE;
    if rs.set_desc.is_null() {
      rs.set_desc = if rs.expected_desc.is_null() {
        create_template_tuple_desc(0)
      } else {
        rs.expected_desc
      };
    }
    if rs.set_result.is_null() {
      rs.set_result = tuplestore_begin_heap(false, false, 0);
    }
  }
}

/// Exported PostgreSQL `CreateTemplateTupleDesc`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "CreateTemplateTupleDesc")]
pub unsafe extern "C" fn create_template_tuple_desc(natts: c_int) -> *mut PgTupleDesc {
  let n = usize::try_from(natts.max(0)).unwrap_or(0);
  let Some(layout) = tuple_desc_layout(n) else {
    return null_mut();
  };
  // SAFETY: Allocates a zeroed contiguous descriptor block with the computed layout.
  let raw = unsafe { alloc_zeroed(layout) };
  let base = with_exposed_provenance_mut::<PgTupleDesc>(raw as usize);
  if base.is_null() {
    return null_mut();
  }
  // SAFETY: `base` owns at least `TUPLE_DESC_HEAD_LEN` bytes.
  unsafe {
    (*base).natts = c_int::try_from(n).unwrap_or(0);
    (*base).tdtypeid = 2249; // RECORDOID
    (*base).tdtypmod = -1;
    (*base).tdrefcount = 1;
    (*base).first_non_cached_offset_attr = c_int::try_from(n).unwrap_or(0);
    (*base).first_non_guaranteed_attr = 0;
    (*base).constr = null_mut();
    for idx in 0..n {
      let compact = &mut *compact_attr_ptr(base, idx);
      *compact = CompactAttribute {
        attcacheoff: -1,
        attlen: -1,
        attbyval: false,
        attalignby: 4,
        flags: 0,
        attnullability: b'f',
      };
      let attr = &mut *form_attr_ptr(base, idx);
      *attr = FormDataPgAttribute::default();
    }
  }
  base
}

/// Exported PostgreSQL `TupleDescInitEntry`.
///
/// # Safety
/// `desc` must come from `CreateTemplateTupleDesc`.
#[unsafe(export_name = "TupleDescInitEntry")]
pub unsafe extern "C" fn tuple_desc_init_entry(
  desc: *mut PgTupleDesc,
  attribute_number: i16,
  attribute_name: *const c_char,
  oidtypeid: PgOid,
  typmod: i32,
  attdim: c_int,
) {
  if desc.is_null() || attribute_number <= 0 {
    return;
  }
  // SAFETY: `desc` was checked non-null and points at a live descriptor block.
  let natts = usize::try_from(unsafe { (*desc).natts }).unwrap_or(0);
  let idx = (attribute_number - 1) as usize;
  if idx >= natts {
    return;
  }
  let (typlen, typbyval, typalign, alignby, typstorage) = pg_type_layout(oidtypeid);
  // SAFETY: `idx < natts`, so both trailing arrays have a slot for it.
  unsafe {
    let attr = &mut *form_attr_ptr(desc, idx);
    *attr = FormDataPgAttribute {
      attrelid: 0,
      attname: [0; 64],
      atttypid: oidtypeid,
      attlen: typlen,
      attnum: attribute_number,
      atttypmod: typmod,
      attndims: i16::try_from(attdim).unwrap_or(0),
      attbyval: typbyval,
      attalign: typalign,
      attstorage: typstorage,
      attcompression: 0,
      attnotnull: false,
      atthasdef: false,
      atthasmissing: false,
      attidentity: 0,
      attgenerated: 0,
      attisdropped: false,
      attislocal: true,
      attinhcount: 0,
      attcollation: DEFAULT_COLLATION_OID,
    };
    if !attribute_name.is_null() {
      let bytes = CStr::from_ptr(attribute_name).to_bytes();
      let copy_len = bytes.len().min(63);
      attr.attname[..copy_len].copy_from_slice(&bytes[..copy_len]);
      attr.attname[copy_len] = 0;
    }
    let compact = &mut *compact_attr_ptr(desc, idx);
    *compact = CompactAttribute {
      attcacheoff: -1,
      attlen: typlen,
      attbyval: typbyval,
      attalignby: alignby,
      flags: 0,
      attnullability: b'f',
    };
  }
}

/// Exported PostgreSQL `BlessTupleDesc`.
///
/// # Safety
/// `tupdesc` must be a valid `PgTupleDesc` pointer or null.
#[unsafe(export_name = "BlessTupleDesc")]
pub unsafe extern "C" fn bless_tuple_desc(tupdesc: *mut PgTupleDesc) -> *mut PgTupleDesc {
  tupdesc
}

/// Exported PostgreSQL `heap_form_tuple`.
///
/// # Safety
/// `tupdesc` must match `values`/`isnull` arrays of length `tupdesc->natts`.
#[unsafe(export_name = "heap_form_tuple")]
pub unsafe extern "C" fn heap_form_tuple(
  tupdesc: *mut PgTupleDesc,
  values: *mut PgDatum,
  isnull: *mut bool,
) -> *mut PgHeapTuple {
  if tupdesc.is_null() {
    return null_mut();
  }
  // SAFETY: Reads `tupdesc` columns and materializes `OwnedDatum` entries.
  unsafe {
    let n = usize::try_from((*tupdesc).natts).unwrap_or(0);
    let base = form_attr_base(tupdesc);
    let mut col_li = Vec::with_capacity(n);
    let mut ty_li = Vec::with_capacity(n);
    for i in 0..n {
      let oid = (*base.add(i)).atttypid;
      let ty = SqlType::from_oid(Oid(oid)).unwrap_or(SqlType::Text);
      let null_flag = !isnull.is_null() && *isnull.add(i);
      let d = if values.is_null() { 0 } else { *values.add(i) };
      let val = pg_datum_to_owned(d, null_flag, ty).unwrap_or(OwnedDatum::Null);
      col_li.push(val);
      ty_li.push(ty);
    }
    PgHeapTuple::new(col_li, ty_li)
  }
}

/// Exported PostgreSQL `heap_deform_tuple`.
///
/// # Safety
/// `tuple` must be valid `PgHeapTuple`; `values` and `isnull` must hold enough slots.
#[unsafe(export_name = "heap_deform_tuple")]
pub unsafe extern "C" fn heap_deform_tuple(
  tuple: *mut PgHeapTuple,
  _tupdesc: *mut PgTupleDesc,
  values: *mut PgDatum,
  isnull: *mut bool,
) {
  if tuple.is_null() {
    return;
  }
  // SAFETY: Converts `OwnedDatum` fields back to PG datums into caller buffers.
  unsafe {
    let ht = &*tuple;
    for (i, val) in ht.col_li.iter().enumerate() {
      let ty = ht.ty_li.get(i).copied().unwrap_or(SqlType::Text);
      let (d, is_null) = owned_to_pg_datum(val, ty).unwrap_or((0, true));
      if !values.is_null() {
        *values.add(i) = d;
      }
      if !isnull.is_null() {
        *isnull.add(i) = is_null;
      }
    }
  }
}

/// Exported PostgreSQL `HeapTupleGetDatum`.
///
/// # Safety
/// `tuple` must point to a valid `PgHeapTuple`.
#[unsafe(export_name = "HeapTupleGetDatum")]
pub unsafe extern "C" fn heap_tuple_get_datum(tuple: *const PgHeapTuple) -> PgDatum {
  tuple as PgDatum
}

/// Exported PostgreSQL `heap_getattr`.
///
/// # Safety
/// `tuple` and `isnull` must be valid pointers.
#[unsafe(export_name = "heap_getattr")]
pub unsafe extern "C" fn heap_getattr(
  tuple: *mut PgHeapTuple,
  attnum: c_int,
  _tupdesc: *mut PgTupleDesc,
  isnull: *mut bool,
) -> PgDatum {
  if tuple.is_null() || attnum <= 0 {
    if !isnull.is_null() {
      // SAFETY: Valid output pointer.
      unsafe { *isnull = true };
    }
    return 0;
  }
  let idx = (attnum - 1) as usize;
  // SAFETY: Reads `col_li[idx]` and converts to PG datum.
  unsafe {
    let ht = &*tuple;
    let Some(val) = ht.col_li.get(idx) else {
      if !isnull.is_null() {
        *isnull = true;
      }
      return 0;
    };
    let ty = ht.ty_li.get(idx).copied().unwrap_or(SqlType::Text);
    let (d, flag) = owned_to_pg_datum(val, ty).unwrap_or((0, true));
    if !isnull.is_null() {
      *isnull = flag;
    }
    d
  }
}

/// Exported PostgreSQL `tuplestore_begin_heap`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "tuplestore_begin_heap")]
pub unsafe extern "C" fn tuplestore_begin_heap(
  _random_access: bool,
  _inter_xact: bool,
  _max_kbytes: c_int,
) -> *mut PgTuplestore {
  Box::into_raw(Box::new(PgTuplestore {
    row_li: Vec::new(),
    ty_li: Vec::new(),
  }))
}

/// Exported PostgreSQL `tuplestore_putvalues`.
///
/// # Safety
/// `state` and `tupdesc` must be valid pointers; `values`/`isnull` must match `tupdesc->natts`.
#[unsafe(export_name = "tuplestore_putvalues")]
pub unsafe extern "C" fn tuplestore_putvalues(
  state: *mut PgTuplestore,
  tupdesc: *mut PgTupleDesc,
  values: *mut PgDatum,
  isnull: *mut bool,
) {
  if state.is_null() || tupdesc.is_null() {
    return;
  }
  // SAFETY: Converts `values`/`isnull` according to `tupdesc` and appends the row.
  unsafe {
    let ht_ptr = heap_form_tuple(tupdesc, values, isnull);
    if !ht_ptr.is_null() {
      let ht = Box::from_raw(ht_ptr);
      let st = &mut *state;
      if st.ty_li.is_empty() {
        st.ty_li = ht.ty_li.clone();
      }
      st.row_li.push(ht.col_li.clone());
    }
  }
}

/// Exported PostgreSQL `tuplestore_puttuple`.
///
/// # Safety
/// `state` and `tuple` must be valid pointers.
#[unsafe(export_name = "tuplestore_puttuple")]
pub unsafe extern "C" fn tuplestore_puttuple(state: *mut PgTuplestore, tuple: *mut PgHeapTuple) {
  if state.is_null() || tuple.is_null() {
    return;
  }
  // SAFETY: Appends a row snapshot to the tuplestore.
  unsafe {
    let st = &mut *state;
    let ht = &*tuple;
    if st.ty_li.is_empty() {
      st.ty_li = ht.ty_li.clone();
    }
    st.row_li.push(ht.col_li.clone());
  }
}

/// Exported PostgreSQL `tuplestore_end`.
///
/// # Safety
/// `state` must come from `tuplestore_begin_heap` or be null.
#[unsafe(export_name = "tuplestore_end")]
pub unsafe extern "C" fn tuplestore_end(state: *mut PgTuplestore) {
  if !state.is_null() {
    // SAFETY: Frees boxed tuplestore created by `tuplestore_begin_heap`.
    drop(unsafe { Box::from_raw(state) });
  }
}

/// Exported PostgreSQL `get_call_result_type` for composite / scalar SRF result descriptors.
///
/// # Safety
/// Output pointers must be null or point to writable `Oid` / `TupleDesc` slots.
#[unsafe(export_name = "get_call_result_type")]
pub unsafe extern "C" fn get_call_result_type(
  fcinfo: *mut FunctionCallInfoBaseData,
  result_type_id: *mut PgOid,
  result_tuple_desc: *mut *mut PgTupleDesc,
) -> c_int {
  // PostgreSQL 19 `TypeFuncClass` ordinals.
  const TYPEFUNC_SCALAR: c_int = 0;
  const TYPEFUNC_COMPOSITE: c_int = 1;
  if !fcinfo.is_null() {
    // SAFETY: Checks `ReturnSetInfo::expected_desc` if caller provided a composite descriptor.
    unsafe {
      if !(*fcinfo).resultinfo.is_null() {
        let rs = &*(*fcinfo).resultinfo.cast::<PgReturnSetInfo>();
        if !rs.expected_desc.is_null() {
          if !result_tuple_desc.is_null() {
            *result_tuple_desc = rs.expected_desc;
          }
          if !result_type_id.is_null() {
            *result_type_id = (*rs.expected_desc).tdtypeid;
          }
          return TYPEFUNC_COMPOSITE;
        }
      }
    }
  }
  if !result_tuple_desc.is_null() {
    // SAFETY: Zeroes output pointer when scalar.
    unsafe { *result_tuple_desc = null_mut() };
  }
  TYPEFUNC_SCALAR
}

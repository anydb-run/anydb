//! PostgreSQL Set-Returning Function (`FuncCallContext`, `TupleDesc`, `HeapTuple`, `Tuplestore`) shims.

use core::{
  ffi::{CStr, c_char, c_int, c_void},
  ptr::{from_mut, null_mut},
};

use anydb_base::{Oid, OwnedDatum, SqlType};

use crate::{
  abi_types::{CallInfoFrame, FmgrInfo, FunctionCallInfoBaseData, PgDatum, PgOid, PgV1Fn},
  error::Result,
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

/// Mirrors `FormData_pg_attribute` prefix expected by PG extensions inspecting `TupleDescAttr(tupdesc, i)`.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct PgAttrDesc {
  /// Relation OID (`attrelid`).
  pub attrelid: PgOid,
  /// Attribute name (`NAMEDATALEN` 64 bytes).
  pub attname: [u8; 64],
  /// Attribute type OID (`atttypid`).
  pub atttypid: PgOid,
  /// Type length (`attlen`).
  pub attlen: i16,
  /// 1-based column number (`attnum`).
  pub attnum: i16,
  /// Alignment tag (`attalign`).
  pub attalign: u8,
  /// Not-null flag (`attnotnull`).
  pub attnotnull: bool,
  /// Dropped flag (`attisdropped`).
  pub attisdropped: bool,
  /// Type modifier (`atttypmod`).
  pub atttypmod: i32,
  /// Collation OID (`attcollation`).
  pub attcollation: PgOid,
}

impl Default for PgAttrDesc {
  fn default() -> Self {
    Self {
      attrelid: 0,
      attname: [0; 64],
      atttypid: 0,
      attlen: 0,
      attnum: 0,
      attalign: 0,
      attnotnull: false,
      attisdropped: false,
      atttypmod: 0,
      attcollation: 0,
    }
  }
}

/// Minimal PostgreSQL `TupleDescData` representation compatible with `TupleDescInitEntry` & `BlessTupleDesc`.
#[repr(C)]
pub struct PgTupleDesc {
  /// Attribute count (`natts`).
  pub natts: c_int,
  /// Composite type OID (`tdtypeid`).
  pub tdtypeid: PgOid,
  /// Composite typmod (`tdtypmod`).
  pub tdtypmod: i32,
  /// Reference count (`tdrefcount`).
  pub tdrefcount: c_int,
  /// Rust-owned backing vector of attribute descriptors (`attrs`).
  pub attr_li: Vec<PgAttrDesc>,
}

/// Internal PostgreSQL `HeapTupleData` representation carrying extracted `OwnedDatum` columns.
#[repr(C)]
pub struct PgHeapTuple {
  /// Byte length marker for PG macros.
  pub t_len: u32,
  /// Optional table OID.
  pub t_table_oid: PgOid,
  /// Rust-owned decoded column values when formed via `heap_form_tuple` / `Tuplestore`.
  pub col_li: Vec<OwnedDatum>,
  /// Column SQL types matching `col_li`.
  pub ty_li: Vec<SqlType>,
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
///
/// The field order is the on-disk ABI seen by compiled extensions, so it must
/// stay identical to the upstream header even when only a subset is used.
#[repr(C)]
pub struct PgReturnSetInfo {
  /// `NodeTag` (`T_ReturnSetInfo`).
  pub node_tag: i32,
  /// Expression context (`econtext`).
  pub econtext: *mut c_void,
  /// Expected result descriptor (`expectedDesc`).
  pub expected_desc: *mut PgTupleDesc,
  /// Allowed modes mask (`SFRM_ValuePerCall | SFRM_Materialize`).
  pub allowed_modes: i32,
  /// Mode returned by extension (`returnMode`).
  pub return_mode: i32,
  /// Return status flag (`isDone`: `0` = single, `1` = multiple, `2` = end).
  pub is_done: i32,
  /// Tuplestore populated by materialized SRF (`setResult`).
  pub set_result: *mut PgTuplestore,
  /// Set descriptor produced by materialized SRF (`setDesc`).
  pub set_desc: *mut PgTupleDesc,
}

/// `SetFunctionReturnMode::SFRM_ValuePerCall`.
pub const SFRM_VALUE_PER_CALL: i32 = 0x01;
/// `SetFunctionReturnMode::SFRM_Materialize`.
pub const SFRM_MATERIALIZE: i32 = 0x02;
/// `ExprDoneCond::ExprSingleResult`.
pub const EXPR_SINGLE_RESULT: i32 = 0;
/// `ExprDoneCond::ExprMultipleResult`.
pub const EXPR_MULTIPLE_RESULT: i32 = 1;
/// `ExprDoneCond::ExprEndResult`.
pub const EXPR_END_RESULT: i32 = 2;

/// Minimal `Tuplestorestate` collecting materialized rows from extensions.
#[repr(C)]
pub struct PgTuplestore {
  /// Collected rows in insertion order.
  pub row_li: Vec<Vec<OwnedDatum>>,
  /// Associated column types if initialized with a `TupleDesc`.
  pub ty_li: Vec<SqlType>,
}

/// Drives a PostgreSQL V1 set-returning C function (`FuncCallContext` or `ReturnSetInfo`), collecting all yielded rows.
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
    node_tag: 0,
    econtext: null_mut(),
    expected_desc: null_mut(),
    allowed_modes: SFRM_VALUE_PER_CALL | SFRM_MATERIALIZE,
    return_mode: SFRM_VALUE_PER_CALL,
    is_done: EXPR_SINGLE_RESULT,
    set_result: null_mut(),
    set_desc: null_mut(),
  };

  let mut frame = CallInfoFrame::new(&mut flinfo, arg_li.len(), DEFAULT_COLLATION_OID);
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
      return Err(take_pending_error());
    }
    if rsinfo.return_mode == SFRM_MATERIALIZE && !rsinfo.set_result.is_null() {
      // Extension switched to SFRM_Materialize with `Tuplestorestate`.
      // SAFETY: Reads materialized rows produced in `rsinfo.set_result`.
      let store = unsafe { Box::from_raw(rsinfo.set_result) };
      row_li.extend(store.row_li);
      break;
    }
    if rsinfo.is_done == EXPR_END_RESULT {
      break;
    }
    if out_col_ty_li.len() > 1 && raw_res != 0 && !frame.base.isnull {
      // Composite row returned as `HeapTupleHeader` / `HeapTupleData` pointer via `HeapTupleGetDatum`.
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
    // `ExprMultipleResult` keeps looping; if extension didn't set `is_done`, guard with `fn_extra`.
    if rsinfo.is_done != EXPR_MULTIPLE_RESULT {
      break;
    }
  }

  if !flinfo.fn_extra.is_null() {
    // SAFETY: Reclaims heap-allocated `PgFuncCallContext` stored on `flinfo.fn_extra`.
    let _ = unsafe { Box::from_raw(flinfo.fn_extra.cast::<PgFuncCallContext>()) };
  }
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
  let n = usize::try_from(natts).unwrap_or(0);
  Box::into_raw(Box::new(PgTupleDesc {
    natts,
    tdtypeid: 2249, // RECORDOID
    tdtypmod: -1,
    tdrefcount: 1,
    attr_li: vec![PgAttrDesc::default(); n],
  }))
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
  _attdim: c_int,
) {
  if desc.is_null() || attribute_number <= 0 {
    return;
  }
  let idx = (attribute_number - 1) as usize;
  // SAFETY: Updates attribute slot `idx` inside `PgTupleDesc`.
  unsafe {
    let d = &mut *desc;
    if let Some(attr) = d.attr_li.get_mut(idx) {
      attr.attnum = attribute_number;
      attr.atttypid = oidtypeid;
      attr.atttypmod = typmod;
      attr.attcollation = DEFAULT_COLLATION_OID;
      if !attribute_name.is_null() {
        let bytes = CStr::from_ptr(attribute_name).to_bytes();
        let copy_len = bytes.len().min(attr.attname.len() - 1);
        attr.attname[..copy_len].copy_from_slice(&bytes[..copy_len]);
        attr.attname[copy_len] = 0;
      }
    }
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
    let desc = &*tupdesc;
    let n = usize::try_from(desc.natts).unwrap_or(0);
    let mut col_li = Vec::with_capacity(n);
    let mut ty_li = Vec::with_capacity(n);
    for i in 0..n {
      let oid = desc.attr_li.get(i).map_or(25, |a| a.atttypid);
      let ty = SqlType::from_oid(Oid(oid)).unwrap_or(SqlType::Text);
      let null_flag = !isnull.is_null() && *isnull.add(i);
      let d = if values.is_null() { 0 } else { *values.add(i) };
      let val = pg_datum_to_owned(d, null_flag, ty).unwrap_or(OwnedDatum::Null);
      col_li.push(val);
      ty_li.push(ty);
    }
    Box::into_raw(Box::new(PgHeapTuple {
      t_len: size_of::<PgHeapTuple>() as u32,
      t_table_oid: desc.tdtypeid,
      col_li,
      ty_li,
    }))
  }
}

/// Exported PostgreSQL `heap_deform_tuple`.
///
/// # Safety
/// `tuple` must be valid `PgHeapTuple`; `values` and `isnull` must hold `tuple->col_li.len()` slots.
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

/// Exported PostgreSQL `HeapTupleGetDatum` (also serves extensions using `HeapTupleGetDatum` directly on `HeapTuple`).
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
  // SAFETY: Converts `values`/`isnull` according to `tupdesc` and appends row.
  unsafe {
    let ht_ptr = heap_form_tuple(tupdesc, values, isnull);
    if !ht_ptr.is_null() {
      let ht = Box::from_raw(ht_ptr);
      let st = &mut *state;
      if st.ty_li.is_empty() {
        st.ty_li = ht.ty_li;
      }
      st.row_li.push(ht.col_li);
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
  // SAFETY: Appends row snapshot to tuplestore.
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
    let _ = unsafe { Box::from_raw(state) };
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
  const TYPEFUNC_SCALAR: c_int = 1;
  const TYPEFUNC_COMPOSITE: c_int = 2;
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

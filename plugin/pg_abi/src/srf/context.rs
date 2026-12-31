//! `FuncCallContext` / `ReturnSetInfo` driver for PostgreSQL set-returning functions.

use core::{
  ffi::{c_int, c_void},
  ptr::{from_mut, null_mut},
};

use anydb_spi_plugin::PluginSetBuf;
use anydb_spi_type::{Datum, SqlType};

use crate::{
  abi_type::{CallInfoFrame, FmgrInfo, FunctionCallInfoBaseData, PgDatum, PgV1Fn},
  error::{AbiError, Result},
  error_shim::{reset_pending_error, take_pending_error},
  ffi::ffi_guard,
  fmgr::{DEFAULT_COLLATION_OID, fmgr_arg_type},
  memctx::{CallArenaGuard, current_memory_context},
  srf::{
    desc::{PgTupleDesc, create_template_tuple_desc, tuple_desc_free},
    tuple::{PgHeapTuple, PgTuplestore, tuplestore_begin_heap},
  },
  varlena::{datum_to_pg_datum, pg_datum_to_owned},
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

/// Runs [`srf_cleanup`] exactly once when the driver scope exits.
struct SrfCleanupGuard {
  flinfo: *mut FmgrInfo,
  rsinfo: *mut PgReturnSetInfo,
}

impl SrfCleanupGuard {
  /// Captures the stack locals owned for the rest of the driver scope.
  fn new(flinfo: &mut FmgrInfo, rsinfo: &mut PgReturnSetInfo) -> Self {
    Self {
      flinfo: from_mut(flinfo),
      rsinfo: from_mut(rsinfo),
    }
  }
}

impl Drop for SrfCleanupGuard {
  fn drop(&mut self) {
    // SAFETY: Both pointers target stack locals that outlive this guard.
    unsafe { srf_cleanup(&mut *self.flinfo, &mut *self.rsinfo) };
  }
}

/// Releases SRF-owned heap state whether the step completed or raised.
fn srf_cleanup(flinfo: &mut FmgrInfo, rsinfo: &mut PgReturnSetInfo) {
  if !flinfo.fn_extra.is_null() {
    // SAFETY: Reclaims `PgFuncCallContext` allocated by `init_MultiFuncCall`.
    unsafe { drop(Box::from_raw(flinfo.fn_extra.cast::<PgFuncCallContext>())) };
    flinfo.fn_extra = null_mut();
  }
  // SAFETY: Clears the published tuplestore before any `Drop` can run twice.
  unsafe { drop(take_tuplestore(rsinfo)) };
  if !rsinfo.set_desc.is_null() && rsinfo.set_desc != rsinfo.expected_desc {
    // SAFETY: Descriptor was allocated via `create_template_tuple_desc`.
    unsafe { tuple_desc_free(rsinfo.set_desc) };
    rsinfo.set_desc = null_mut();
  }
}

/// Removes and returns the extension's materialized tuplestore, clearing the field first.
///
/// # Safety
/// `rsinfo.set_result`, when set, must come from `tuplestore_begin_heap`.
unsafe fn take_tuplestore(rsinfo: &mut PgReturnSetInfo) -> Option<Box<PgTuplestore>> {
  if rsinfo.set_result.is_null() {
    return None;
  }
  // SAFETY: Ownership is transferred to the caller and the dangling field is cleared.
  let store = unsafe { Box::from_raw(rsinfo.set_result) };
  rsinfo.set_result = null_mut();
  Some(store)
}

/// Drives a PostgreSQL V1 set-returning C function, appending all yielded rows into `out`.
pub fn invoke_v1_srf(
  func: PgV1Fn,
  arg_li: &[Datum<'_>],
  arg_ty_li: &[SqlType],
  out_spec: (SqlType, &[SqlType]),
  strict: bool,
  out: &mut PluginSetBuf,
) -> Result<()> {
  let (ret_ty, out_col_ty_li) = out_spec;
  out.clear();
  if strict && arg_li.iter().any(|datum| datum.is_null()) {
    return Ok(());
  }
  let mut arena = CallArenaGuard::try_push()?;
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
    let expected = fmgr_arg_type(arg_ty_li, idx, arg_li.len())?;
    let (raw, isnull) = datum_to_pg_datum(val, expected)?;
    frame.set_arg(idx, raw, isnull);
  }
  let _cleanup = SrfCleanupGuard::new(&mut flinfo, &mut rsinfo);

  loop {
    frame.base.isnull = false;
    rsinfo.is_done = EXPR_SINGLE_RESULT;
    let mut jumped: c_int = 0;
    // SAFETY: Calls V1 SRF step inside C `sigsetjmp` frame.
    let raw_res = unsafe { anydb_abi_call_v1(func, frame.as_fcinfo_ptr(), &raw mut jumped) };
    if jumped != 0 {
      let err = take_pending_error();
      // SAFETY: Reclaims a materialized tuplestore on the error path.
      unsafe { drop(take_tuplestore(&mut rsinfo)) };
      return Err(err);
    }
    if rsinfo.return_mode == SFRM_MATERIALIZE {
      // SAFETY: Takes materialized rows produced by the extension's tuplestore.
      if let Some(store) = unsafe { take_tuplestore(&mut rsinfo) } {
        for row in store.row_li {
          out
            .push_row_iter(row)
            .map_err(|err| AbiError::ScriptExec(err.to_string()))?;
        }
      }
      break;
    }
    if rsinfo.is_done == EXPR_END_RESULT {
      break;
    }
    if out_col_ty_li.len() > 1 && raw_res != 0 && !frame.base.isnull {
      // Composite row returned via `HeapTupleGetDatum`; reclaim the tuple after
      // copying its decoded columns, otherwise every yielded row leaks a Box.
      let tuple_ptr = raw_res as *mut PgHeapTuple;
      // SAFETY: The tuple was produced by `heap_form_tuple` / `HeapTupleGetDatum`
      // and is owned by this host, so its columns can move out without cloning.
      let row = unsafe { PgHeapTuple::into_col_li(tuple_ptr) };
      out
        .push_row_iter(row)
        .map_err(|err| AbiError::ScriptExec(err.to_string()))?;
    } else {
      // SAFETY: Scalar column value valid inside `_arena`.
      let val = unsafe { pg_datum_to_owned(raw_res, frame.base.isnull, ret_ty) }?;
      out
        .push_row_1(val)
        .map_err(|err| AbiError::ScriptExec(err.to_string()))?;
    }
    if flinfo.fn_extra.is_null() && rsinfo.is_done == EXPR_SINGLE_RESULT {
      break;
    }
    if rsinfo.is_done != EXPR_MULTIPLE_RESULT {
      break;
    }
  }

  arena.commit();
  Ok(())
}

/// Exported PostgreSQL `init_MultiFuncCall`.
///
/// # Safety
/// `fcinfo` must point to an active `FunctionCallInfoBaseData` whose `flinfo` is valid.
#[unsafe(export_name = "init_MultiFuncCall")]
pub unsafe extern "C" fn init_multi_func_call(
  fcinfo: *mut FunctionCallInfoBaseData,
) -> *mut PgFuncCallContext {
  ffi_guard(null_mut(), || {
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
  })
}

/// Exported PostgreSQL `per_MultiFuncCall`.
///
/// # Safety
/// `fcinfo` must point to an active `FunctionCallInfoBaseData` initialized with `init_MultiFuncCall`.
#[unsafe(export_name = "per_MultiFuncCall")]
pub unsafe extern "C" fn per_multi_func_call(
  fcinfo: *mut FunctionCallInfoBaseData,
) -> *mut PgFuncCallContext {
  ffi_guard(null_mut(), || {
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
  })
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
  ffi_guard((), || {
    if !fcinfo.is_null() {
      // SAFETY: Marks `ReturnSetInfo::is_done = 2` (`ExprEndResult`).
      unsafe {
        if !(*fcinfo).resultinfo.is_null() {
          (*(*fcinfo).resultinfo.cast::<PgReturnSetInfo>()).is_done = EXPR_END_RESULT;
        }
      }
    }
  });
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
  ffi_guard((), || {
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
  });
}

//! PostgreSQL `fmgr` call trampoline (`sigsetjmp` protected V1 execution + `DirectFunctionCall*Coll`).

use core::{
  cell::{Cell, RefCell},
  ffi::{c_int, c_void},
  ptr::null_mut,
  slice,
};
use std::path::{Path, PathBuf};

use anydb_base::{OwnedDatum, SqlType};
use anydb_pg_err::SQLSTATE_UNDEFINED_FUNCTION;
use ihash::{HashMap, HashMapExt};

use crate::{
  abi_type::{
    CallInfoFrame, FUNC_MAX_ARGS, FmgrInfo, FunctionCallInfoBaseData, PgDatum, PgOid, PgV1Fn,
  },
  error::{AbiError, Result},
  error_shim::{raise_pg_error, reset_pending_error, take_pending_error},
  ffi::ffi_guard,
  memctx::CallArenaGuard,
  varlena::{owned_to_pg_datum, pg_datum_to_owned},
};

unsafe extern "C" {
  fn anydb_abi_call_v1(
    fn_ptr: PgV1Fn,
    fcinfo: *mut FunctionCallInfoBaseData,
    jumped: *mut c_int,
  ) -> PgDatum;
}

/// Default PostgreSQL `DEFAULT_COLLATION_OID`.
pub const DEFAULT_COLLATION_OID: PgOid = 100;

thread_local! {
  static OID_FN_MAP: RefCell<HashMap<PgOid, PgV1Fn>> = RefCell::new(HashMap::new());

  /// OID -> owning library path, so entries can be evicted before the module is pinned away.
  static OID_LIB_MAP: RefCell<HashMap<PgOid, PathBuf>> = RefCell::new(HashMap::new());
  /// Process-thread-wide synthetic OID counter shared by every `PgAbiHost` on this core.
  static NEXT_FN_OID: Cell<PgOid> = const { Cell::new(50_000) };
}

/// Allocates the next synthetic function OID from the thread-local counter.
///
/// Keeping it here instead of per-`PgAbiHost` prevents two hosts on the same core from handing
/// out colliding OIDs that overwrite each other's `OID_FN_MAP` entry.
pub fn alloc_fn_oid() -> PgOid {
  NEXT_FN_OID.with(|cell| {
    let oid = cell.get();
    cell.set(oid.saturating_add(1));
    oid
  })
}

/// Registers a resolved V1 function together with its owning library path.
pub fn register_oid_v1_fn_for_lib(oid: PgOid, func: PgV1Fn, lib_path: &Path) {
  OID_FN_MAP.with(|m| m.borrow_mut().insert(oid, func));
  OID_LIB_MAP.with(|m| m.borrow_mut().insert(oid, lib_path.to_path_buf()));
}

/// Evicts every synthetic OID registered by `lib_path` before its code pages can disappear.
pub fn deregister_library_fn_li(lib_path: &Path) {
  let key_li: Vec<PgOid> = OID_LIB_MAP.with(|m| {
    m.borrow()
      .iter()
      .filter(|(_, path)| path.as_path() == lib_path)
      .map(|(oid, _)| *oid)
      .collect()
  });
  OID_LIB_MAP.with(|m| {
    let mut map = m.borrow_mut();
    for oid in &key_li {
      map.remove(oid);
    }
  });
  OID_FN_MAP.with(|m| {
    let mut map = m.borrow_mut();
    for oid in key_li {
      map.remove(&oid);
    }
  });
}

/// Resolves the declared SQL type of one positional argument.
///
/// A handler whose recorded type list is shorter than the call must fail
/// explicitly instead of coercing the missing entry to `text`.
pub fn fmgr_arg_type(arg_ty_li: &[SqlType], idx: usize, arg_cnt: usize) -> Result<SqlType> {
  arg_ty_li.get(idx).copied().ok_or_else(|| {
    AbiError::UnsupportedType(format!(
      "missing SQL type for argument {idx} of {arg_cnt}-argument call"
    ))
  })
}

/// Invokes a PostgreSQL V1 scalar C function inside a protected `sigsetjmp` frame and call `MemoryContext`.
pub fn invoke_v1_scalar(
  func: PgV1Fn,
  arg_li: &[OwnedDatum],
  arg_ty_li: &[SqlType],
  ret_ty: SqlType,
  strict: bool,
) -> Result<OwnedDatum> {
  if strict && arg_li.iter().any(OwnedDatum::is_null) {
    return Ok(OwnedDatum::Null);
  }
  let _arena = CallArenaGuard::try_push()?;
  reset_pending_error();

  let mut flinfo = FmgrInfo {
    fn_addr: Some(func),
    fn_oid: 0,
    fn_nargs: i16::try_from(arg_li.len()).unwrap_or(0),
    fn_strict: strict,
    fn_retset: false,
    ..FmgrInfo::default()
  };
  let Some(mut frame) = CallInfoFrame::new(&mut flinfo, arg_li.len(), DEFAULT_COLLATION_OID) else {
    return Err(AbiError::UnsupportedType(format!(
      "function call exceeds FUNC_MAX_ARGS ({FUNC_MAX_ARGS})"
    )));
  };
  for (idx, val) in arg_li.iter().enumerate() {
    let expected = fmgr_arg_type(arg_ty_li, idx, arg_li.len())?;
    let (raw, isnull) = owned_to_pg_datum(val, expected)?;
    frame.set_arg(idx, raw, isnull);
  }

  let mut jumped: c_int = 0;
  // SAFETY: Executes C V1 symbol inside C `sigsetjmp` frame; `jumped != 0` captures `ereport(ERROR)`.
  let raw_res = unsafe { anydb_abi_call_v1(func, frame.as_fcinfo_ptr(), &raw mut jumped) };
  if jumped != 0 {
    return Err(take_pending_error());
  }
  // SAFETY: Return datum resides in temporary `_arena` which outlives `pg_datum_to_owned`.
  unsafe { pg_datum_to_owned(raw_res, frame.base.isnull, ret_ty) }
}

/// Helper invoked by `DirectFunctionCall*Coll`.
///
/// # Safety
/// `func` must accept `arg_li.len()` positional datums and never null on non-strict callers unless handled.
unsafe fn direct_call_coll(func: PgV1Fn, collation: PgOid, arg_li: &[PgDatum]) -> PgDatum {
  let mut flinfo = FmgrInfo {
    fn_addr: Some(func),
    fn_nargs: i16::try_from(arg_li.len()).unwrap_or(0),
    fn_strict: true,
    ..FmgrInfo::default()
  };
  // The frame is a plain POD stack value: no `Drop` runs if the callee `siglongjmp`s.
  let Some(mut frame) = CallInfoFrame::new(&mut flinfo, arg_li.len(), collation) else {
    // SAFETY: Raised inside the enclosing C trampoline frame.
    unsafe { raise_pg_error("XX000", "DirectFunctionCall argument overflow") };
  };
  for (i, &val) in arg_li.iter().enumerate() {
    frame.set_arg(i, val, false);
  }
  // SAFETY: Calls target PG C function inside existing `sigsetjmp` exception frame.
  let res = unsafe { func(frame.as_fcinfo_ptr()) };
  if frame.base.isnull {
    // SAFETY: PostgreSQL callers dereference the result; surface NULL as an ERROR.
    unsafe { raise_pg_error("XX000", "function returned NULL result") };
  }
  res
}

/// Exported PostgreSQL `FunctionCallInvoke`.
///
/// # Safety
/// `fcinfo` must contain valid `flinfo->fn_addr`.
#[unsafe(export_name = "FunctionCallInvoke")]
pub unsafe extern "C" fn function_call_invoke(fcinfo: *mut FunctionCallInfoBaseData) -> PgDatum {
  ffi_guard(0, || {
    if fcinfo.is_null() {
      return 0;
    }
    // SAFETY: Reads `fcinfo->flinfo->fn_addr` and invokes it.
    unsafe {
      let flinfo = (*fcinfo).flinfo;
      if flinfo.is_null() {
        raise_pg_error(
          SQLSTATE_UNDEFINED_FUNCTION,
          "FunctionCallInvoke without FmgrInfo",
        );
      }
      match (*flinfo).fn_addr {
        Some(func) => func(fcinfo),
        None => raise_pg_error(
          SQLSTATE_UNDEFINED_FUNCTION,
          "FmgrInfo has no function address",
        ),
      }
    }
  })
}

/// Exported PostgreSQL `fmgr_info`.
///
/// # Safety
/// `finfo` must point to writable `FmgrInfo`.
#[unsafe(export_name = "fmgr_info")]
pub unsafe extern "C" fn fmgr_info(function_id: PgOid, finfo: *mut FmgrInfo) {
  ffi_guard((), || {
    if finfo.is_null() {
      return;
    }
    let Some(addr) = OID_FN_MAP.with(|m| m.borrow().get(&function_id).copied()) else {
      // SAFETY: Raised inside the enclosing C trampoline frame.
      unsafe { raise_pg_error(SQLSTATE_UNDEFINED_FUNCTION, "unrecognized function OID") };
    };
    // SAFETY: Initializes fields of caller-provided `FmgrInfo`.
    unsafe {
      (*finfo).fn_addr = Some(addr);
      (*finfo).fn_oid = function_id;
      (*finfo).fn_nargs = 0;
      (*finfo).fn_strict = true;
      (*finfo).fn_retset = false;
      (*finfo).fn_stats = 0;
      (*finfo).fn_extra = null_mut();
      (*finfo).fn_mcxt = null_mut();
      (*finfo).fn_expr = null_mut();
    }
  });
}

/// Exported PostgreSQL `fmgr_info_cxt`.
///
/// # Safety
/// `finfo` must point to writable `FmgrInfo`.
#[unsafe(export_name = "fmgr_info_cxt")]
pub unsafe extern "C" fn fmgr_info_cxt(
  function_id: PgOid,
  finfo: *mut FmgrInfo,
  mcxt: *mut c_void,
) {
  ffi_guard((), || {
    // SAFETY: Delegates to `fmgr_info` then sets `fn_mcxt`.
    unsafe {
      fmgr_info(function_id, finfo);
      if !finfo.is_null() {
        (*finfo).fn_mcxt = mcxt;
      }
    }
  });
}

/// Exported PostgreSQL `DirectFunctionCall1Coll`.
///
/// # Safety
/// `func` must be a valid PostgreSQL V1 function taking 1 argument.
#[unsafe(export_name = "DirectFunctionCall1Coll")]
pub unsafe extern "C" fn direct_function_call_1_coll(
  func: PgV1Fn,
  collation: PgOid,
  arg1: PgDatum,
) -> PgDatum {
  ffi_guard(0, || {
    // SAFETY: Invokes `func` with 1 datum.
    unsafe { direct_call_coll(func, collation, &[arg1]) }
  })
}

/// Exported PostgreSQL `DirectFunctionCall2Coll`.
///
/// # Safety
/// `func` must be a valid PostgreSQL V1 function taking 2 arguments.
#[unsafe(export_name = "DirectFunctionCall2Coll")]
pub unsafe extern "C" fn direct_function_call_2_coll(
  func: PgV1Fn,
  collation: PgOid,
  arg1: PgDatum,
  arg2: PgDatum,
) -> PgDatum {
  ffi_guard(0, || {
    // SAFETY: Invokes `func` with 2 datums.
    unsafe { direct_call_coll(func, collation, &[arg1, arg2]) }
  })
}

/// Exported PostgreSQL `DirectFunctionCall3Coll`.
///
/// # Safety
/// `func` must be a valid PostgreSQL V1 function taking 3 arguments.
#[unsafe(export_name = "DirectFunctionCall3Coll")]
pub unsafe extern "C" fn direct_function_call_3_coll(
  func: PgV1Fn,
  collation: PgOid,
  arg1: PgDatum,
  arg2: PgDatum,
  arg3: PgDatum,
) -> PgDatum {
  ffi_guard(0, || {
    // SAFETY: Invokes `func` with 3 datums.
    unsafe { direct_call_coll(func, collation, &[arg1, arg2, arg3]) }
  })
}

/// Exported PostgreSQL `DirectFunctionCall4Coll`.
///
/// # Safety
/// `func` must be a valid PostgreSQL V1 function taking 4 arguments.
#[unsafe(export_name = "DirectFunctionCall4Coll")]
pub unsafe extern "C" fn direct_function_call_4_coll(
  func: PgV1Fn,
  collation: PgOid,
  arg1: PgDatum,
  arg2: PgDatum,
  arg3: PgDatum,
  arg4: PgDatum,
) -> PgDatum {
  ffi_guard(0, || {
    // SAFETY: Invokes `func` with 4 datums.
    unsafe { direct_call_coll(func, collation, &[arg1, arg2, arg3, arg4]) }
  })
}

/// Callback invoked by C trampoline for `DirectFunctionCall5Coll` / `DirectFunctionCall6Coll`.
///
/// # Safety
/// `args` must point to `nargs` readable `PgDatum` words.
#[unsafe(export_name = "anydb_abi_direct_call_n")]
pub unsafe extern "C" fn anydb_abi_direct_call_n(
  func: PgV1Fn,
  collation: PgOid,
  args: *const PgDatum,
  nargs: usize,
) -> PgDatum {
  ffi_guard(0, || {
    if args.is_null() && nargs > 0 {
      return 0;
    }
    // SAFETY: Caller passes valid `nargs` argument slice on stack.
    unsafe {
      let slice = if nargs == 0 {
        &[]
      } else {
        slice::from_raw_parts(args, nargs)
      };
      direct_call_coll(func, collation, slice)
    }
  })
}

/// Callback invoked by C trampoline for `FunctionCall5Coll` / `FunctionCall6Coll`.
///
/// # Safety
/// `flinfo` must be valid initialized `FmgrInfo`; `args` must point to `nargs` datums.
#[unsafe(export_name = "anydb_abi_flinfo_call_n")]
pub unsafe extern "C" fn anydb_abi_flinfo_call_n(
  flinfo: *mut FmgrInfo,
  collation: PgOid,
  args: *const PgDatum,
  nargs: usize,
) -> PgDatum {
  ffi_guard(0, || {
    if args.is_null() && nargs > 0 {
      return 0;
    }
    // SAFETY: Caller passes valid `nargs` argument slice on stack.
    unsafe {
      let slice = if nargs == 0 {
        &[]
      } else {
        slice::from_raw_parts(args, nargs)
      };
      call_flinfo_coll(flinfo, collation, slice)
    }
  })
}

pub(crate) unsafe fn call_flinfo_coll(
  flinfo: *mut FmgrInfo,
  collation: PgOid,
  arg_li: &[PgDatum],
) -> PgDatum {
  if flinfo.is_null() {
    // SAFETY: Raised inside the enclosing C trampoline frame.
    unsafe { raise_pg_error(SQLSTATE_UNDEFINED_FUNCTION, "null FmgrInfo") };
  }
  // SAFETY: Copies caller's `FmgrInfo` handle or calls directly with a POD stack frame.
  unsafe {
    let Some(func) = (*flinfo).fn_addr else {
      raise_pg_error(
        SQLSTATE_UNDEFINED_FUNCTION,
        "FmgrInfo has no function address",
      );
    };
    let mut local_finfo = *flinfo;
    let Some(mut frame) = CallInfoFrame::new(&mut local_finfo, arg_li.len(), collation) else {
      raise_pg_error("XX000", "FunctionCall argument overflow");
    };
    frame.base.flinfo = flinfo;
    for (i, &val) in arg_li.iter().enumerate() {
      frame.set_arg(i, val, false);
    }
    let res = func(frame.as_fcinfo_ptr());
    if frame.base.isnull {
      raise_pg_error("XX000", "function returned NULL result");
    }
    res
  }
}

/// Exported PostgreSQL `FunctionCall1Coll`.
///
/// # Safety
/// `flinfo` must be valid initialized `FmgrInfo`.
#[unsafe(export_name = "FunctionCall1Coll")]
pub unsafe extern "C" fn function_call_1_coll(
  flinfo: *mut FmgrInfo,
  collation: PgOid,
  arg1: PgDatum,
) -> PgDatum {
  ffi_guard(0, || {
    // SAFETY: Delegates to `call_flinfo_coll`.
    unsafe { call_flinfo_coll(flinfo, collation, &[arg1]) }
  })
}

/// Exported PostgreSQL `FunctionCall2Coll`.
///
/// # Safety
/// `flinfo` must be valid initialized `FmgrInfo`.
#[unsafe(export_name = "FunctionCall2Coll")]
pub unsafe extern "C" fn function_call_2_coll(
  flinfo: *mut FmgrInfo,
  collation: PgOid,
  arg1: PgDatum,
  arg2: PgDatum,
) -> PgDatum {
  ffi_guard(0, || {
    // SAFETY: Delegates to `call_flinfo_coll`.
    unsafe { call_flinfo_coll(flinfo, collation, &[arg1, arg2]) }
  })
}

/// Exported PostgreSQL `FunctionCall3Coll`.
///
/// # Safety
/// `flinfo` must be valid initialized `FmgrInfo`.
#[unsafe(export_name = "FunctionCall3Coll")]
pub unsafe extern "C" fn function_call_3_coll(
  flinfo: *mut FmgrInfo,
  collation: PgOid,
  arg1: PgDatum,
  arg2: PgDatum,
  arg3: PgDatum,
) -> PgDatum {
  ffi_guard(0, || {
    // SAFETY: Delegates to `call_flinfo_coll`.
    unsafe { call_flinfo_coll(flinfo, collation, &[arg1, arg2, arg3]) }
  })
}

/// Exported PostgreSQL `FunctionCall4Coll`.
///
/// # Safety
/// `flinfo` must be valid initialized `FmgrInfo`.
#[unsafe(export_name = "FunctionCall4Coll")]
pub unsafe extern "C" fn function_call_4_coll(
  flinfo: *mut FmgrInfo,
  collation: PgOid,
  arg1: PgDatum,
  arg2: PgDatum,
  arg3: PgDatum,
  arg4: PgDatum,
) -> PgDatum {
  ffi_guard(0, || {
    // SAFETY: Delegates to `call_flinfo_coll`.
    unsafe { call_flinfo_coll(flinfo, collation, &[arg1, arg2, arg3, arg4]) }
  })
}

/// Exported PostgreSQL `OidFunctionCall1Coll`.
///
/// # Safety
/// `function_id` must resolve to a registered V1 function.
#[unsafe(export_name = "OidFunctionCall1Coll")]
pub unsafe extern "C" fn oid_function_call_1_coll(
  function_id: PgOid,
  collation: PgOid,
  arg1: PgDatum,
) -> PgDatum {
  ffi_guard(0, || {
    let Some(func) = OID_FN_MAP.with(|m| m.borrow().get(&function_id).copied()) else {
      // SAFETY: Raised inside the enclosing C trampoline frame.
      unsafe { raise_pg_error(SQLSTATE_UNDEFINED_FUNCTION, "unrecognized function OID") };
    };
    // SAFETY: Registered V1 function takes 1 datum.
    unsafe { direct_call_coll(func, collation, &[arg1]) }
  })
}

/// Exported PostgreSQL `OidFunctionCall2Coll`.
///
/// # Safety
/// `function_id` must resolve to a registered V1 function.
#[unsafe(export_name = "OidFunctionCall2Coll")]
pub unsafe extern "C" fn oid_function_call_2_coll(
  function_id: PgOid,
  collation: PgOid,
  arg1: PgDatum,
  arg2: PgDatum,
) -> PgDatum {
  ffi_guard(0, || {
    let Some(func) = OID_FN_MAP.with(|m| m.borrow().get(&function_id).copied()) else {
      // SAFETY: Raised inside the enclosing C trampoline frame.
      unsafe { raise_pg_error(SQLSTATE_UNDEFINED_FUNCTION, "unrecognized function OID") };
    };
    // SAFETY: Registered V1 function takes 2 datums.
    unsafe { direct_call_coll(func, collation, &[arg1, arg2]) }
  })
}

/// Exported PostgreSQL `get_fn_expr_argtype`.
///
/// # Safety
/// Safe to inspect null `flinfo`.
#[unsafe(export_name = "get_fn_expr_argtype")]
pub unsafe extern "C" fn get_fn_expr_argtype(_flinfo: *mut FmgrInfo, _argnum: c_int) -> PgOid {
  ffi_guard(0, || 0)
}

/// Exported PostgreSQL `get_fn_expr_rettype`.
///
/// # Safety
/// Safe to inspect null `flinfo`.
#[unsafe(export_name = "get_fn_expr_rettype")]
pub unsafe extern "C" fn get_fn_expr_rettype(_flinfo: *mut FmgrInfo) -> PgOid {
  ffi_guard(0, || 0)
}

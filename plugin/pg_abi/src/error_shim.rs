//! PostgreSQL `ereport` / `elog` SQLSTATE capture and `sigsetjmp` / `siglongjmp` unwind bridge.

use core::{
  cell::RefCell,
  ffi::{CStr, c_char, c_int, c_void},
  mem::take,
  ptr::null,
  str::from_utf8,
};

use anydb_pg_err::{
  PG_ERR_TABLE, PgDiag, SQLSTATE_DATA_EXCEPTION, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
};

use crate::{error::AbiError, ffi::ffi_guard};

/// PostgreSQL `ERROR` severity level (`elog.h`).
pub const PG_ERROR_LEVEL: c_int = 21;

unsafe extern "C" {
  fn anydb_abi_longjmp() -> !;
}

#[derive(Default)]
struct PendingError {
  elevel: c_int,
  sqlstate: [u8; 5],
  has_sqlstate: bool,
  message: String,
  detail: Option<String>,
  hint: Option<String>,
  committed: Option<PgDiag>,
}

thread_local! {
  static ERR_STATE: RefCell<PendingError> = RefCell::new(PendingError::default());
}

/// Clears any stale pending error state before invoking a C entry point.
pub fn reset_pending_error() {
  ERR_STATE.with(|st| *st.borrow_mut() = PendingError::default());
}

/// Consumes the captured `PgDiag` after `anydb_abi_call_v1` reports an unwind (`jumped != 0`).
#[must_use]
pub fn take_pending_error() -> AbiError {
  ERR_STATE.with(|st| {
    let mut st = st.borrow_mut();
    if let Some(diag) = st.committed.take() {
      *st = PendingError::default();
      return AbiError::PgError(Box::new(diag));
    }
    let diag = build_diag(&mut st);
    *st = PendingError::default();
    AbiError::PgError(Box::new(diag))
  })
}

fn build_diag(st: &mut PendingError) -> PgDiag {
  let code_str: &'static str = if st.has_sqlstate {
    known_sqlstate(&st.sqlstate)
  } else {
    SQLSTATE_INTERNAL_ERROR
  };
  let msg = if st.message.is_empty() {
    String::from("PostgreSQL C extension error")
  } else {
    take(&mut st.message)
  };
  let mut diag = PgDiag::new(code_str, msg);
  if let Some(detail) = st.detail.take() {
    diag = diag.with_detail(detail);
  }
  if let Some(hint) = st.hint.take() {
    diag = diag.with_hint(hint);
  }
  diag
}

/// Interns a raw SQLSTATE against PostgreSQL's canonical catalogue without leaking memory.
fn known_sqlstate(raw: &[u8; 5]) -> &'static str {
  let s = from_utf8(raw).unwrap_or("XX000");
  // `00000` means "success"; a failed C call must not surface it, and unknown custom codes
  // collapse to `internal_error` instead of leaking a fresh string per error.
  PG_ERR_TABLE
    .iter()
    .find(|entry| entry.sqlstate == s && s != "00000")
    .map_or(SQLSTATE_INTERNAL_ERROR, |entry| entry.sqlstate)
}

/// Raises one Rust-side ABI failure at the C boundary.
///
/// # Safety
/// Callers must run inside an active `anydb_abi_call_v1` trampoline frame; the
/// function never returns normally.
pub(crate) fn raise_abi_error(err: AbiError) -> ! {
  let sqlstate = match &err {
    AbiError::PgError(diag) => diag.sqlstate,
    AbiError::UnsupportedType(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
    AbiError::Memory(_) => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    _ => SQLSTATE_DATA_EXCEPTION,
  };
  // SAFETY: The caller contract above guarantees an enclosing trampoline frame.
  unsafe { raise_pg_error_owned(sqlstate, err.to_string()) }
}

/// Unpacks PostgreSQL `MAKE_SQLSTATE(c1,c2,c3,c4,c5)` integer back to 5 ASCII bytes.
///
/// Returns `XX000` for a zero/out-of-range code so `errcode_for_file_access()` returning 0 no
/// longer shows up as `00000` (successful completion).
#[must_use]
pub fn unpack_sqlstate(code: c_int) -> [u8; 5] {
  if code == 0 {
    return *b"XX000";
  }
  let mut out = [b'0'; 5];
  let mut val = code.cast_unsigned();
  for slot in &mut out {
    let six = (val & 0x3F) as u8;
    *slot = six.saturating_add(b'0');
    val >>= 6;
  }
  out
}

/// Raises a hard PostgreSQL `ERROR` from Rust with a canonical SQLSTATE name.
///
/// # Safety
/// Must be called while a C `sigsetjmp` trampoline frame is active; it never returns normally.
pub unsafe fn raise_pg_error(sqlstate: &'static str, message: &str) -> ! {
  // SAFETY: Forwarded caller contract.
  unsafe { raise_error_known(sqlstate, message) }
}

/// Convenience wrapper for internal call sites that already run inside a C trampoline frame.
pub(crate) fn raise_now(sqlstate: &'static str, message: &str) -> ! {
  // SAFETY: All internal callers run inside `anydb_abi_call_v1`.
  unsafe { raise_pg_error(sqlstate, message) }
}

unsafe fn raise_error_known(sqlstate: &'static str, message: &str) -> ! {
  // SAFETY: Forwarded caller contract.
  unsafe { raise_pg_error_owned(sqlstate, message.to_owned()) }
}

/// Raises a hard PostgreSQL `ERROR`, taking ownership of the message so no `Drop` local stays
/// live across the `siglongjmp`.
///
/// # Safety
/// Must be called while a C `sigsetjmp` trampoline frame is active; it never returns normally.
pub unsafe fn raise_pg_error_owned(sqlstate: &'static str, message: String) -> ! {
  let code = PG_ERR_TABLE
    .iter()
    .find(|entry| entry.sqlstate == sqlstate)
    .map_or(SQLSTATE_INTERNAL_ERROR, |entry| entry.sqlstate);
  let diag = PgDiag::new(code, message);
  ERR_STATE.with(|st| {
    *st.borrow_mut() = PendingError {
      elevel: PG_ERROR_LEVEL,
      committed: Some(diag),
      ..PendingError::default()
    };
  });
  // SAFETY: Unwinds to the enclosing `anydb_abi_call_v1` trampoline.
  unsafe { anydb_abi_longjmp() }
}

unsafe fn cstr_to_string(msg: *const c_char) -> String {
  if msg.is_null() {
    return String::new();
  }
  // SAFETY: Caller passes a valid NUL-terminated C string formatted by PostgreSQL/trampoline.
  unsafe { CStr::from_ptr(msg) }
    .to_string_lossy()
    .into_owned()
}

/// Raises a hard PostgreSQL `ERROR` from a Rust shim running inside an `anydb_abi_call_v1` frame.
///
/// # Safety
/// Must be called while a C `sigsetjmp` trampoline frame is active; it never returns normally.
pub unsafe fn raise_error(sqlstate: &[u8; 5], message: &str) -> ! {
  // SAFETY: Forwarded caller contract.
  unsafe { raise_error_known(known_sqlstate(sqlstate), message) }
}

/// Exported PostgreSQL `errstart`.
///
/// # Safety
/// Standard C ABI entry point invoked by PostgreSQL `ereport` macros.
#[unsafe(export_name = "errstart")]
pub unsafe extern "C" fn errstart(elevel: c_int, _domain: *const c_char) -> bool {
  ffi_guard(false, || {
    if elevel >= PG_ERROR_LEVEL {
      ERR_STATE.with(|st| {
        *st.borrow_mut() = PendingError {
          elevel,
          ..PendingError::default()
        };
      });
      return true;
    }
    // Non-ERROR levels are dropped: they must neither clobber an outer pending ERROR nor
    // trigger the `siglongjmp` path in `errfinish`.
    false
  })
}

/// Exported PostgreSQL `errstart_cold`.
///
/// # Safety
/// Standard C ABI entry point invoked by PostgreSQL `ereport` macros.
#[unsafe(export_name = "errstart_cold")]
pub unsafe extern "C" fn errstart_cold(elevel: c_int, domain: *const c_char) -> bool {
  ffi_guard(false, || {
    // SAFETY: Delegates directly to `errstart`.
    unsafe { errstart(elevel, domain) }
  })
}

/// Exported PostgreSQL `errcode`.
///
/// # Safety
/// Called inside an active `ereport(...)` frame.
#[unsafe(export_name = "errcode")]
pub unsafe extern "C" fn errcode(sqlerrcode: c_int) -> c_int {
  ffi_guard(0, || {
    ERR_STATE.with(|st| {
      let mut st = st.borrow_mut();
      st.sqlstate = unpack_sqlstate(sqlerrcode);
      st.has_sqlstate = true;
    });
    0
  })
}

/// Exported PostgreSQL `errfinish`.
///
/// # Safety
/// When `elevel >= ERROR`, performs C `siglongjmp` into the enclosing `anydb_abi_call_v1` frame.
#[unsafe(export_name = "errfinish")]
pub unsafe extern "C" fn errfinish(
  _filename: *const c_char,
  _lineno: c_int,
  _funcname: *const c_char,
) {
  ffi_guard((), || {
    let should_jump = ERR_STATE.with(|st| {
      let mut st = st.borrow_mut();
      if st.elevel >= PG_ERROR_LEVEL {
        let diag = build_diag(&mut st);
        st.committed = Some(diag);
        true
      } else {
        *st = PendingError::default();
        false
      }
    });
    if should_jump {
      // SAFETY: Jumps cleanly back to C `anydb_abi_call_v1` `sigsetjmp` frame without
      // unwinding Rust frames.
      unsafe { anydb_abi_longjmp() };
    }
  });
}

/// Exported PostgreSQL `elog_start`.
///
/// # Safety
/// Standard C ABI entry point invoked by PostgreSQL `elog(...)` macros.
#[unsafe(export_name = "elog_start")]
pub unsafe extern "C" fn elog_start(
  _filename: *const c_char,
  _lineno: c_int,
  _funcname: *const c_char,
) {
  ffi_guard((), || {});
}

/// Exported PostgreSQL 19 `errsave_start`.
///
/// PostgreSQL uses `errsave` for soft `ErrorSaveContext` capture. AnyDB does not model the
/// context node yet, so every `errsave` is promoted to a hard `ERROR`; failing loudly keeps
/// callers from observing a partially decoded value.
///
/// # Safety
/// `domain` must be null or a valid C string.
#[unsafe(export_name = "errsave_start")]
pub unsafe extern "C" fn errsave_start(_context: *mut c_void, domain: *const c_char) -> bool {
  ffi_guard(false, || {
    // SAFETY: Delegates to the `ereport` state machine with the `ERROR` level.
    unsafe { errstart(PG_ERROR_LEVEL, domain) }
  })
}

/// Exported PostgreSQL 19 `errsave_finish`.
///
/// # Safety
/// Follows an active `errsave_start` frame; unwinds through the enclosing trampoline.
#[unsafe(export_name = "errsave_finish")]
pub unsafe extern "C" fn errsave_finish(
  _context: *mut c_void,
  filename: *const c_char,
  lineno: c_int,
  funcname: *const c_char,
) {
  ffi_guard((), || {
    // SAFETY: Reuses the hard-error finish path with the same diagnostic fields.
    unsafe { errfinish(filename, lineno, funcname) };
  });
}

/// Callback used by `csrc/pg_trampoline.c::errmsg` / `errmsg_internal`.
///
/// # Safety
/// `msg` must be null or NUL-terminated.
#[unsafe(export_name = "anydb_abi_set_errmsg")]
pub unsafe extern "C" fn anydb_abi_set_errmsg(msg: *const c_char) -> c_int {
  ffi_guard(0, || {
    // SAFETY: `cstr_to_string` checks null before calling `CStr::from_ptr`.
    let text = unsafe { cstr_to_string(msg) };
    ERR_STATE.with(|st| st.borrow_mut().message = text);
    0
  })
}

/// Callback used by `csrc/pg_trampoline.c::errdetail`.
///
/// # Safety
/// `msg` must be null or NUL-terminated.
#[unsafe(export_name = "anydb_abi_set_errdetail")]
pub unsafe extern "C" fn anydb_abi_set_errdetail(msg: *const c_char) -> c_int {
  ffi_guard(0, || {
    // SAFETY: `cstr_to_string` checks null before calling `CStr::from_ptr`.
    let text = unsafe { cstr_to_string(msg) };
    ERR_STATE.with(|st| st.borrow_mut().detail = Some(text));
    0
  })
}

/// Callback used by `csrc/pg_trampoline.c::errhint`.
///
/// # Safety
/// `msg` must be null or NUL-terminated.
#[unsafe(export_name = "anydb_abi_set_errhint")]
pub unsafe extern "C" fn anydb_abi_set_errhint(msg: *const c_char) -> c_int {
  ffi_guard(0, || {
    // SAFETY: `cstr_to_string` checks null before calling `CStr::from_ptr`.
    let text = unsafe { cstr_to_string(msg) };
    ERR_STATE.with(|st| st.borrow_mut().hint = Some(text));
    0
  })
}

/// Callback used by `csrc/pg_trampoline.c::elog_finish`.
///
/// # Safety
/// `msg` must be null or NUL-terminated; unwinds via `siglongjmp` when `elevel >= ERROR`.
#[unsafe(export_name = "anydb_abi_elog_finish")]
pub unsafe extern "C" fn anydb_abi_elog_finish(elevel: c_int, msg: *const c_char) {
  ffi_guard((), || {
    // SAFETY: `cstr_to_string` checks null before calling `CStr::from_ptr`.
    let text = unsafe { cstr_to_string(msg) };
    ERR_STATE.with(|st| {
      let mut st = st.borrow_mut();
      st.elevel = elevel;
      st.message = text;
    });
    // SAFETY: Reuses `errfinish` logic to either log or commit & `siglongjmp`.
    unsafe { errfinish(null(), 0, null()) };
  });
}

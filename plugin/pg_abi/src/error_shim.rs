//! PostgreSQL `ereport` / `elog` SQLSTATE capture and `sigsetjmp` / `siglongjmp` unwind bridge.

use core::{
  cell::RefCell,
  ffi::{CStr, c_char, c_int, c_void},
  mem::take,
  ptr::null,
  str::from_utf8,
};

use anydb_pg_err::{
  PgDiag, SQLSTATE_DATA_EXCEPTION, SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_DUPLICATE_OBJECT,
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE, SQLSTATE_SYNTAX_ERROR,
  SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_OBJECT,
  SQLSTATE_UNDEFINED_TABLE,
};

use crate::error::AbiError;

/// PostgreSQL `ERROR` severity level (`elog.h`).
pub const PG_ERROR_LEVEL: c_int = 21;
/// PostgreSQL `WARNING` severity level (`elog.h`).
pub const PG_WARNING_LEVEL: c_int = 19;

unsafe extern "C" {
  fn anydb_abi_longjmp();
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
    leak_or_known_sqlstate(&st.sqlstate)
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

fn leak_or_known_sqlstate(raw: &[u8; 5]) -> &'static str {
  let s = from_utf8(raw).unwrap_or("XX000");
  match s {
    "22023" => SQLSTATE_INVALID_PARAMETER_VALUE,
    "22000" => SQLSTATE_DATA_EXCEPTION,
    "22P02" => SQLSTATE_INVALID_TEXT_REPRESENTATION,
    "22003" => SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
    "22012" => SQLSTATE_DIVISION_BY_ZERO,
    "42601" => SQLSTATE_SYNTAX_ERROR,
    "42703" => SQLSTATE_UNDEFINED_COLUMN,
    "42883" => SQLSTATE_UNDEFINED_FUNCTION,
    "42P01" => SQLSTATE_UNDEFINED_TABLE,
    "42704" => SQLSTATE_UNDEFINED_OBJECT,
    "42710" => SQLSTATE_DUPLICATE_OBJECT,
    "0A000" => SQLSTATE_FEATURE_NOT_SUPPORTED,
    _ => Box::leak(String::from(s).into_boxed_str()),
  }
}

/// Unpacks PostgreSQL `MAKE_SQLSTATE(c1,c2,c3,c4,c5)` integer back to 5 ASCII bytes.
#[must_use]
pub fn unpack_sqlstate(code: c_int) -> [u8; 5] {
  let mut out = [b'0'; 5];
  let mut val = code.cast_unsigned();
  for slot in &mut out {
    let six = (val & 0x3F) as u8;
    *slot = six.saturating_add(b'0');
    val >>= 6;
  }
  out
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
  let diag = PgDiag::new(leak_or_known_sqlstate(sqlstate), message.to_owned());
  ERR_STATE.with(|st| {
    *st.borrow_mut() = PendingError {
      elevel: PG_ERROR_LEVEL,
      committed: Some(diag),
      ..PendingError::default()
    };
  });
  // SAFETY: Unwinds to the enclosing `anydb_abi_call_v1` trampoline.
  unsafe { anydb_abi_longjmp() };
  unreachable!("PostgreSQL error trampoline returned control to the shim")
}

/// Exported PostgreSQL `errstart`.
///
/// # Safety
/// Standard C ABI entry point invoked by PostgreSQL `ereport` macros.
#[unsafe(export_name = "errstart")]
pub unsafe extern "C" fn errstart(elevel: c_int, _domain: *const c_char) -> bool {
  if elevel >= PG_ERROR_LEVEL {
    ERR_STATE.with(|st| {
      *st.borrow_mut() = PendingError {
        elevel,
        ..PendingError::default()
      };
    });
    return true;
  }
  elevel >= 15
}

/// Exported PostgreSQL `errstart_cold`.
///
/// # Safety
/// Standard C ABI entry point invoked by PostgreSQL `ereport` macros.
#[unsafe(export_name = "errstart_cold")]
pub unsafe extern "C" fn errstart_cold(elevel: c_int, domain: *const c_char) -> bool {
  // SAFETY: Delegates directly to `errstart`.
  unsafe { errstart(elevel, domain) }
}

/// Exported PostgreSQL `errcode`.
///
/// # Safety
/// Called inside an active `ereport(...)` frame.
#[unsafe(export_name = "errcode")]
pub unsafe extern "C" fn errcode(sqlerrcode: c_int) -> c_int {
  ERR_STATE.with(|st| {
    let mut st = st.borrow_mut();
    st.sqlstate = unpack_sqlstate(sqlerrcode);
    st.has_sqlstate = true;
  });
  0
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
    // SAFETY: Jumps cleanly back to C `anydb_abi_call_v1` `sigsetjmp` frame without unwinding Rust frames.
    unsafe { anydb_abi_longjmp() };
  }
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
  // SAFETY: Delegates to the `ereport` state machine with the `ERROR` level.
  unsafe { errstart(PG_ERROR_LEVEL, domain) }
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
  // SAFETY: Reuses the hard-error finish path with the same diagnostic fields.
  unsafe { errfinish(filename, lineno, funcname) };
}

/// Callback used by `csrc/pg_trampoline.c::errmsg` / `errmsg_internal`.
///
/// # Safety
/// `msg` must be null or NUL-terminated.
#[unsafe(export_name = "anydb_abi_set_errmsg")]
pub unsafe extern "C" fn anydb_abi_set_errmsg(msg: *const c_char) -> c_int {
  // SAFETY: `cstr_to_string` checks null before calling `CStr::from_ptr`.
  let text = unsafe { cstr_to_string(msg) };
  ERR_STATE.with(|st| st.borrow_mut().message = text);
  0
}

/// Callback used by `csrc/pg_trampoline.c::errdetail`.
///
/// # Safety
/// `msg` must be null or NUL-terminated.
#[unsafe(export_name = "anydb_abi_set_errdetail")]
pub unsafe extern "C" fn anydb_abi_set_errdetail(msg: *const c_char) -> c_int {
  // SAFETY: `cstr_to_string` checks null before calling `CStr::from_ptr`.
  let text = unsafe { cstr_to_string(msg) };
  ERR_STATE.with(|st| st.borrow_mut().detail = Some(text));
  0
}

/// Callback used by `csrc/pg_trampoline.c::errhint`.
///
/// # Safety
/// `msg` must be null or NUL-terminated.
#[unsafe(export_name = "anydb_abi_set_errhint")]
pub unsafe extern "C" fn anydb_abi_set_errhint(msg: *const c_char) -> c_int {
  // SAFETY: `cstr_to_string` checks null before calling `CStr::from_ptr`.
  let text = unsafe { cstr_to_string(msg) };
  ERR_STATE.with(|st| st.borrow_mut().hint = Some(text));
  0
}

/// Callback used by `csrc/pg_trampoline.c::elog_finish`.
///
/// # Safety
/// `msg` must be null or NUL-terminated; unwinds via `siglongjmp` when `elevel >= ERROR`.
#[unsafe(export_name = "anydb_abi_elog_finish")]
pub unsafe extern "C" fn anydb_abi_elog_finish(elevel: c_int, msg: *const c_char) {
  // SAFETY: `cstr_to_string` checks null before calling `CStr::from_ptr`.
  let text = unsafe { cstr_to_string(msg) };
  ERR_STATE.with(|st| {
    let mut st = st.borrow_mut();
    st.elevel = elevel;
    st.message = text;
  });
  // SAFETY: Reuses `errfinish` logic to either log or commit & `siglongjmp`.
  unsafe { errfinish(null(), 0, null()) };
}

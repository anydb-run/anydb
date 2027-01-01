//! PostgreSQL Server Programming Interface (`SPI_connect`, `SPI_execute`, `SPI_getvalue`) shims.

use core::{
  cell::RefCell,
  ffi::{CStr, c_char, c_int, c_void},
  marker::PhantomData,
  mem::take,
  ptr::{copy_nonoverlapping, null_mut},
  result::Result as StdResult,
  str::from_utf8,
};

use anydb_base::write_mac;
use anydb_plugin_core::{
  PluginAbort, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_PROGRAM_LIMIT_EXCEEDED, try_jsonb_to_string,
};
use anydb_spi_plugin::{PluginErr, PluginHost, PluginSqlResult};
use anydb_spi_type::{OwnedDatum, SqlType};

pub use crate::spi_status::spi_result_code_string;
use crate::{
  abi_type::{PgDatum, PgOid},
  err_table::PgDiag,
  error::{AbiError, Result as AbiResult},
  error_shim::{raise_abi_error, raise_pg_error_owned},
  ffi::ffi_guard,
  memctx::{MemErr, palloc, pfree, try_palloc},
  oid_map::OidMap,
  spi_status::{
    SPI_ERROR_CONNECT, SPI_ERROR_UNCONNECTED, SPI_OK_CONNECT, SPI_OK_FINISH, spi_status_code,
  },
  srf::{
    desc::{
      PgTupleDesc, checked_natts, form_attr_base, try_create_template_tuple_desc,
      try_tuple_desc_init_entry, tuple_desc_free,
    },
    tuple::PgHeapTuple,
  },
  varlena::owned_to_pg_datum,
};

unsafe extern "C" {
  fn anydb_abi_set_spi_state(processed: u64, tuptable: *mut c_void, result: c_int);
  fn anydb_abi_host_enter();
  fn anydb_abi_host_leave();
}

/// Mirrors the public PostgreSQL 19 `SPITupleTable` prefix (`executor/spi.h`).
///
/// `tupdesc`, `vals`, and `numvals` are read directly by extension C code, so they must stay at
/// their exact PG offsets.  Rust-owned bookkeeping follows the public prefix.
#[repr(C)]
pub struct PgSpiTupTable {
  /// Tuple descriptor pointer (`tupdesc`).
  pub tupdesc: *mut PgTupleDesc,
  /// Row pointer array (`vals`).
  pub vals: *mut *mut PgHeapTuple,
  /// Number of valid tuples (`numvals`).
  pub numvals: u64,
  /// Column names for `SPI_fname` / `SPI_fnumber`.
  pub col_name_li: Vec<String>,
  /// Column types.
  pub col_ty_li: Vec<SqlType>,
  /// Materialized `PgHeapTuple` buffers freed in `SPI_freetuptable`.
  pub row_box_li: Vec<*mut PgHeapTuple>,
  /// C array backing `vals`.
  pub val_ptr_li: Vec<*mut PgHeapTuple>,
}

type HostExecFn = unsafe fn(*mut c_void, &str, bool, u64) -> StdResult<PluginSqlResult, PluginErr>;
type HostAbortFn = unsafe fn(*mut c_void) -> Option<PluginAbort>;
type HostSetGucFn = unsafe fn(*mut c_void, &str, &str);

struct ActiveSpiState {
  host_ptr: *mut c_void,
  vtable_exec: HostExecFn,
  vtable_abort: HostAbortFn,
  vtable_set_guc: HostSetGucFn,
  connected: bool,
  last_tuptable: *mut PgSpiTupTable,
  last_processed: u64,
  last_result: c_int,
  tuptable_li: Vec<*mut PgSpiTupTable>,
}

unsafe fn call_host_exec<H: PluginHost>(
  raw: *mut c_void,
  sql: &str,
  read_only: bool,
  max_row: u64,
) -> StdResult<PluginSqlResult, PluginErr> {
  // SAFETY: `SpiHostGuard::enter::<H>` keeps `H` alive on the calling stack.
  let host: &mut H = unsafe { &mut *raw.cast::<H>() };
  host.exec_sql(sql, read_only, max_row)
}

unsafe fn call_host_abort<H: PluginHost>(raw: *mut c_void) -> Option<PluginAbort> {
  // SAFETY: `SpiHostGuard::enter::<H>` keeps `H` alive on the calling stack.
  let host: &H = unsafe { &*raw.cast::<H>() };
  if !host.is_aborted() {
    return None;
  }
  let token = host.abort_token();
  if token.is_aborted() {
    Some(PluginAbort::from_token(token))
  } else {
    // `is_aborted()` fired while the token remains unset, indicating statement deadline expiry.
    Some(PluginAbort::timed_out())
  }
}

unsafe fn call_host_set_guc<H: PluginHost>(raw: *mut c_void, name: &str, value: &str) {
  // SAFETY: `SpiHostGuard::enter::<H>` keeps `H` alive on the calling stack.
  let host: &mut H = unsafe { &mut *raw.cast::<H>() };
  host.set_guc(name, value);
}

thread_local! {
  static SPI_CTX: RefCell<Option<ActiveSpiState>> = const { RefCell::new(None) };
}

/// Abort reason reported by the [`PluginHost`] mounted for the current C call.
///
/// `ProcessInterrupts` polls this on every `CHECK_FOR_INTERRUPTS`, so the
/// answer must come from the same host that owns the running statement. It
/// distinguishes user cancellation from expired deadlines without sampling the
/// CPU meter because the caller already polled it.
#[must_use]
pub(crate) fn active_host_abort() -> Option<PluginAbort> {
  let pair = SPI_CTX.with(|cell| {
    cell
      .borrow()
      .as_ref()
      .map(|state| (state.host_ptr, state.vtable_abort))
  });
  let (host_ptr, abort_fn) = pair?;
  if host_ptr.is_null() {
    return None;
  }
  // SAFETY: `SpiHostGuard` keeps the borrowed host alive for the whole C call.
  unsafe { abort_fn(host_ptr) }
}

/// Forwards a GUC change made inside C extension code to the active SQL host.
pub(crate) fn notify_host_guc(name: &str, value: &str) {
  let pair = SPI_CTX.with(|cell| {
    cell
      .borrow()
      .as_ref()
      .map(|state| (state.host_ptr, state.vtable_set_guc))
  });
  let Some((host_ptr, set_guc_fn)) = pair else {
    return;
  };
  if host_ptr.is_null() {
    return;
  }
  // SAFETY: `SpiHostGuard` keeps the borrowed host alive on this stack.
  unsafe { set_guc_fn(host_ptr, name, value) };
}

/// Scopes an active [`PluginHost`] onto the current thread for C `SPI_*` calls.
pub struct SpiHostGuard<'a> {
  _marker: PhantomData<&'a mut ()>,
  prev: Option<ActiveSpiState>,
}

impl<'a> SpiHostGuard<'a> {
  /// Installs `host` as the SPI SQL backend on this thread until dropped (or unwound cleanly).
  pub fn enter<H: PluginHost>(host: &'a mut H) -> Self {
    let raw_ptr = (&raw mut *host).cast::<c_void>();
    let prev = SPI_CTX.with(|cell| {
      cell.borrow_mut().replace(ActiveSpiState {
        host_ptr: raw_ptr,
        vtable_exec: call_host_exec::<H>,
        vtable_abort: call_host_abort::<H>,
        vtable_set_guc: call_host_set_guc::<H>,
        connected: false,
        last_tuptable: null_mut(),
        last_processed: 0,
        last_result: 0,
        tuptable_li: Vec::new(),
      })
    });
    // SAFETY: The C trampoline only increments its thread-local host depth so a
    // nested call keeps `InterruptPending` set.
    unsafe { anydb_abi_host_enter() };
    Self {
      _marker: PhantomData,
      prev,
    }
  }
}

impl Drop for SpiHostGuard<'_> {
  fn drop(&mut self) {
    // SAFETY: Balances the matching enter issued by `SpiHostGuard::enter`.
    unsafe { anydb_abi_host_leave() };
    let prev = self.prev.take();
    let old = SPI_CTX.with(|cell| cell.borrow_mut().take());
    if let Some(old) = old {
      for tuptable in old.tuptable_li {
        // SAFETY: All tuptables belong to this guard scope.
        unsafe { spi_freetuptable(tuptable) };
      }
    }
    SPI_CTX.with(|cell| {
      *cell.borrow_mut() = prev;
    });
    // Restoring an outer nested SPI context must not zero the globals it still owns.
    let (processed, tuptable, result) = SPI_CTX.with(|cell| {
      let borrow = cell.borrow();
      match borrow.as_ref() {
        Some(state) => (
          state.last_processed,
          state.last_tuptable.cast::<c_void>(),
          state.last_result,
        ),
        None => (0, null_mut(), 0),
      }
    });
    // SAFETY: Republished C SPI globals match the restored outer (or empty) context.
    unsafe { anydb_abi_set_spi_state(processed, tuptable, result) };
  }
}

/// Exported PostgreSQL `SPI_connect`.
///
/// # Safety
/// Called inside C extension execution frame.
#[unsafe(export_name = "SPI_connect")]
pub unsafe extern "C" fn spi_connect() -> c_int {
  ffi_guard(SPI_ERROR_CONNECT, || {
    SPI_CTX.with(|cell| {
      let mut borrow = cell.borrow_mut();
      let Some(st) = borrow.as_mut() else {
        return SPI_ERROR_CONNECT;
      };
      st.connected = true;
      SPI_OK_CONNECT
    })
  })
}

/// Exported PostgreSQL `SPI_finish`.
///
/// # Safety
/// Called after `SPI_connect`.
#[unsafe(export_name = "SPI_finish")]
pub unsafe extern "C" fn spi_finish() -> c_int {
  ffi_guard(SPI_ERROR_UNCONNECTED, || {
    let Some(tuptable_li) = SPI_CTX.with(|cell| {
      let mut borrow = cell.borrow_mut();
      let st = borrow.as_mut()?;
      st.connected = false;
      st.last_tuptable = null_mut();
      st.last_processed = 0;
      st.last_result = SPI_OK_FINISH;
      Some(take(&mut st.tuptable_li))
    }) else {
      return SPI_ERROR_UNCONNECTED;
    };
    for tuptable in tuptable_li {
      // SAFETY: Frees every result table retained until `SPI_finish`.
      unsafe { spi_freetuptable(tuptable) };
    }
    // SAFETY: Publishes the cleared SPI state after freeing all result tables.
    unsafe { anydb_abi_set_spi_state(0, null_mut(), SPI_OK_FINISH) };
    SPI_OK_FINISH
  })
}

/// Runs `SPI_execute` returning `AbiResult` so every `Drop` local (`sql`, `sql_res`, `cname`) is
/// released before [`spi_execute`] unwinds through `raise_abi_error`.
///
/// # Safety
/// `src` must be a valid NUL-terminated SQL query string when non-null.
unsafe fn spi_execute_checked(src: *const c_char, read_only: bool, count: i64) -> AbiResult<c_int> {
  if src.is_null() {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "SPI_execute: null query string",
    ))));
  }
  let exec_pair = SPI_CTX.with(|cell| {
    let borrow = cell.borrow();
    borrow
      .as_ref()
      .filter(|st| st.connected && !st.host_ptr.is_null())
      .map(|st| (st.host_ptr, st.vtable_exec))
  });
  let Some((host_ptr, exec_fn)) = exec_pair else {
    return Ok(SPI_ERROR_UNCONNECTED);
  };
  // SAFETY: Validates non-null C string before reading UTF-8 query text.
  let sql = unsafe { CStr::from_ptr(src) }
    .to_string_lossy()
    .into_owned();
  let max_row = u64::try_from(count).unwrap_or(0);
  // SAFETY: `SpiHostGuard` keeps `host_ptr` valid on current stack throughout this call.
  let sql_res = unsafe { exec_fn(host_ptr, &sql, read_only, max_row) }?;

  let ncol_i16 = i16::try_from(sql_res.col_name_li.len()).map_err(|_| {
    AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      "SPI_execute: column count exceeds i16::MAX",
    )))
  })?;
  // SAFETY: Allocates a contiguous `PgTupleDesc` matching `sql_res` schema.
  let tupdesc = unsafe { try_create_template_tuple_desc(c_int::from(ncol_i16)) }?;
  for (i, name) in sql_res.col_name_li.iter().enumerate() {
    let oid = sql_res
      .col_ty_li
      .get(i)
      .map_or(25, |t| OidMap::oid(*t).get());
    let mut cname = name.as_bytes().to_vec();
    cname.push(0);
    // SAFETY: Initializes entry `i + 1` in `tupdesc`, freeing `tupdesc` if initialization fails.
    if let Err(err) = unsafe {
      try_tuple_desc_init_entry(
        tupdesc,
        (i + 1) as i16,
        cname.as_ptr().cast::<c_char>(),
        oid,
        -1,
        0,
      )
    } {
      // SAFETY: `tupdesc` is owned locally and has not been published to `PgSpiTupTable` yet.
      unsafe { tuple_desc_free(tupdesc) };
      return Err(err);
    }
  }

  let mut row_box_li = Vec::with_capacity(sql_res.row_li.len());
  for row in sql_res.row_li {
    let ht = PgHeapTuple::new(row.value_li, sql_res.col_ty_li.clone());
    row_box_li.push(ht);
  }
  let mut val_ptr_li = row_box_li.clone();
  let vals_ptr = if val_ptr_li.is_empty() {
    null_mut()
  } else {
    val_ptr_li.as_mut_ptr()
  };

  let processed = if !row_box_li.is_empty() {
    row_box_li.len() as u64
  } else {
    sql_res.affected_row_cnt
  };
  let row_box_li_len = row_box_li.len();
  let tuptable = Box::into_raw(Box::new(PgSpiTupTable {
    tupdesc,
    vals: vals_ptr,
    numvals: row_box_li_len as u64,
    col_name_li: sql_res.col_name_li.into_iter().map(String::from).collect(),
    col_ty_li: sql_res.col_ty_li,
    row_box_li,
    val_ptr_li,
  }));

  let status = spi_status_code(&sql, row_box_li_len, processed);
  SPI_CTX.with(|cell| {
    if let Some(st) = cell.borrow_mut().as_mut() {
      st.last_tuptable = tuptable;
      st.last_processed = processed;
      st.last_result = status;
      st.tuptable_li.push(tuptable);
    }
  });
  // SAFETY: Publishes `SPI_processed`, `SPI_tuptable`, and `SPI_result` C globals.
  unsafe { anydb_abi_set_spi_state(processed, tuptable.cast::<c_void>(), status) };
  Ok(status)
}

/// Exported PostgreSQL `SPI_execute`.
///
/// # Safety
/// `src` must be a valid NUL-terminated SQL query string.
#[unsafe(export_name = "SPI_execute")]
pub unsafe extern "C" fn spi_execute(src: *const c_char, read_only: bool, count: i64) -> c_int {
  ffi_guard(SPI_ERROR_CONNECT, || {
    // SAFETY: All `Drop` locals inside `spi_execute_checked` are dropped before `raise_abi_error`.
    match unsafe { spi_execute_checked(src, read_only, count) } {
      Ok(status) => status,
      Err(err) => raise_abi_error(err),
    }
  })
}

/// Exported PostgreSQL `SPI_getvalue`.
///
/// # Safety
/// `tuple` and `tupdesc` must point to live SPI result metadata (`fnumber` is 1-based).
#[unsafe(export_name = "SPI_getvalue")]
pub unsafe extern "C" fn spi_getvalue(
  tuple: *mut PgHeapTuple,
  _tupdesc: *mut PgTupleDesc,
  fnumber: c_int,
) -> *mut c_char {
  ffi_guard(null_mut(), || {
    if tuple.is_null() || fnumber <= 0 {
      return null_mut();
    }
    // SAFETY: Reads `fnumber - 1` column from `PgHeapTuple`.
    let text_opt = unsafe {
      let ht = &*tuple;
      let idx = (fnumber - 1) as usize;
      match ht.col_li.get(idx) {
        Some(val) => match datum_to_spi_text(val) {
          Ok(text) => text,
          Err(err) => raise_abi_error(err),
        },
        None => None,
      }
    };
    let Some(text) = text_opt else {
      return null_mut();
    };
    // SAFETY: Copies into a new NUL-terminated allocation matching `SPI_getvalue` semantics.
    match unsafe { try_palloc_copy(&text) } {
      Ok(buf) => buf,
      Err(err) => {
        drop(text);
        err.raise()
      }
    }
  })
}

/// Fallible `palloc` of `text` plus a trailing NUL.
///
/// Callers drop the source `String` before turning the error into [`MemErr::raise`].
///
/// # Safety
/// Must be called from an initialized host thread.
unsafe fn try_palloc_copy(text: &str) -> Result<*mut c_char, MemErr> {
  let Some(size) = text.len().checked_add(1) else {
    return Err(MemErr::ProgramLimit("SPI value size overflow"));
  };
  let buf = try_palloc(size)?.cast::<u8>();
  // SAFETY: `buf` owns `size` writable bytes.
  unsafe {
    copy_nonoverlapping(text.as_ptr(), buf, text.len());
    *buf.add(text.len()) = 0;
  }
  Ok(buf.cast::<c_char>())
}

/// Formats one SPI column [`OwnedDatum`] into PostgreSQL text (`None` for `NULL`),
/// propagating binary JSONB decoding errors to the caller.
pub fn datum_to_spi_text(val: &OwnedDatum) -> StdResult<Option<String>, AbiError> {
  Ok(Some(match val {
    OwnedDatum::Null => return Ok(None),
    OwnedDatum::Bool(b) => String::from(if *b { "t" } else { "f" }),
    OwnedDatum::Int1(n) => n.to_string(),
    OwnedDatum::Int2(n) => n.to_string(),
    OwnedDatum::Int4(n) => n.to_string(),
    OwnedDatum::Int8(n) => n.to_string(),
    OwnedDatum::Uint4(n) | OwnedDatum::Oid(n) => n.to_string(),
    OwnedDatum::Uint8(n) => n.to_string(),
    OwnedDatum::Float4(f) => f.to_string(),
    OwnedDatum::Float8(f) => f.to_string(),
    OwnedDatum::Text(s) => s.to_string(),
    OwnedDatum::Bytea(b) => String::from_utf8_lossy(b.as_ref()).into_owned(),
    OwnedDatum::Jsonb(doc) => try_jsonb_to_string(doc.as_view())?,
    OwnedDatum::MacAddr(bytes) => {
      let mut out = String::new();
      let _ = write_mac(&mut out, bytes);
      out
    }
    OwnedDatum::MacAddr8(bytes) => {
      let mut out = String::new();
      let _ = write_mac(&mut out, bytes);
      out
    }
    OwnedDatum::Hash16(hash) => pg_bytea::encode(hash.as_slice()),
    OwnedDatum::Hash32(hash) => pg_bytea::encode(hash.as_slice()),
    OwnedDatum::Bit(bit) => {
      let mut out = String::new();
      let _ = bit.as_view().write_text(&mut out);
      out
    }
    OwnedDatum::TsVector(value) => pg_bytea::encode(value.as_bytes()),
    OwnedDatum::TsQuery(value) => pg_bytea::encode(value.as_bytes()),
    other => format!("{other:?}"),
  }))
}

/// Resolves the SQL type of one SPI column, rejecting a missing type entry.
///
/// `SPI_getbinval` must never guess a text column when the tuple descriptor is
/// malformed; the bounds violation surfaces as an internal ABI error instead.
pub fn spi_col_type(ty_li: &[SqlType], idx: usize) -> StdResult<SqlType, AbiError> {
  ty_li.get(idx).copied().ok_or_else(|| {
    AbiError::UnsupportedType(format!(
      "SPI_getbinval: no SQL type recorded for column index {idx}"
    ))
  })
}

/// Exported PostgreSQL `SPI_getbinval`.
///
/// # Safety
/// `tuple` and `isnull` must be valid pointers.
#[unsafe(export_name = "SPI_getbinval")]
pub unsafe extern "C" fn spi_getbinval(
  tuple: *mut PgHeapTuple,
  _tupdesc: *mut PgTupleDesc,
  fnumber: c_int,
  isnull: *mut bool,
) -> PgDatum {
  ffi_guard(0, || {
    if tuple.is_null() || fnumber <= 0 {
      if !isnull.is_null() {
        // SAFETY: Valid output pointer.
        unsafe { *isnull = true };
      }
      return 0;
    }
    // SAFETY: Extracts datum at `fnumber - 1` into current `MemoryContext`.
    unsafe {
      let ht = &*tuple;
      let idx = (fnumber - 1) as usize;
      let Some(val) = ht.col_li.get(idx) else {
        if !isnull.is_null() {
          *isnull = true;
        }
        return 0;
      };
      let ty = match spi_col_type(&ht.ty_li, idx) {
        Ok(ty) => ty,
        Err(err) => {
          let message = err.to_string();
          drop(err);
          raise_pg_error_owned(SQLSTATE_INTERNAL_ERROR, message)
        }
      };
      let (d, flag) = match owned_to_pg_datum(val, ty) {
        Ok(pair) => pair,
        Err(err) => raise_abi_error(err),
      };
      if !isnull.is_null() {
        *isnull = flag;
      }
      d
    }
  })
}

/// Exported PostgreSQL `SPI_fnumber`.
///
/// # Safety
/// `tupdesc` and `fname` must be valid.
#[unsafe(export_name = "SPI_fnumber")]
pub unsafe extern "C" fn spi_fnumber(tupdesc: *mut PgTupleDesc, fname: *const c_char) -> c_int {
  ffi_guard(-1, || {
    if tupdesc.is_null() || fname.is_null() {
      return -1;
    }
    // SAFETY: Matches column name case-insensitively inside `tupdesc`.
    unsafe {
      let natts = match checked_natts(tupdesc) {
        Ok(n) => n,
        Err(err) => raise_abi_error(err),
      };
      let base = match form_attr_base(tupdesc) {
        Ok(ptr) => ptr,
        Err(err) => raise_abi_error(err),
      };
      let target = CStr::from_ptr(fname).to_string_lossy();
      for idx in 0..natts {
        let attr = &*base.add(idx);
        let end = attr
          .attname
          .iter()
          .position(|&b| b == 0)
          .unwrap_or(attr.attname.len());
        let col_name = from_utf8(&attr.attname[..end]).unwrap_or("");
        if col_name.eq_ignore_ascii_case(&target) {
          return (idx + 1) as c_int;
        }
      }
      -1
    }
  })
}

/// Exported PostgreSQL `SPI_gettypeid`.
///
/// # Safety
/// `tupdesc` must point to a valid descriptor.
#[unsafe(export_name = "SPI_gettypeid")]
pub unsafe extern "C" fn spi_gettypeid(tupdesc: *mut PgTupleDesc, fnumber: c_int) -> PgOid {
  ffi_guard(0, || {
    if tupdesc.is_null() || fnumber <= 0 {
      return 0;
    }
    // SAFETY: Reads `atttypid` at `fnumber - 1`.
    unsafe {
      let natts = match checked_natts(tupdesc) {
        Ok(n) => n,
        Err(err) => raise_abi_error(err),
      };
      let idx = (fnumber - 1) as usize;
      if idx >= natts {
        return 0;
      }
      let base = match form_attr_base(tupdesc) {
        Ok(ptr) => ptr,
        Err(err) => raise_abi_error(err),
      };
      (*base.add(idx)).atttypid
    }
  })
}

/// Exported PostgreSQL `SPI_freetuptable`.
///
/// # Safety
/// `tuptable` must be null or previously returned inside `SPI_tuptable`.
#[unsafe(export_name = "SPI_freetuptable")]
pub unsafe extern "C" fn spi_freetuptable(tuptable: *mut PgSpiTupTable) {
  ffi_guard((), || {
    if tuptable.is_null() {
      return;
    }
    // SAFETY: Reclaims owned `PgSpiTupTable`, `PgTupleDesc`, and `PgHeapTuple` rows.
    unsafe {
      let mut table = Box::from_raw(tuptable);
      for row_ptr in table.row_box_li.drain(..) {
        PgHeapTuple::free(row_ptr);
      }
      tuple_desc_free(table.tupdesc);
      table.tupdesc = null_mut();
      SPI_CTX.with(|cell| {
        if let Some(st) = cell.borrow_mut().as_mut() {
          if st.last_tuptable == tuptable {
            st.last_tuptable = null_mut();
            // Clear the C-visible pointer too; PostgreSQL extensions read
            // `SPI_tuptable` directly after freeing it.
            // SAFETY: Only the published slot is rewritten, and the table is gone.
            anydb_abi_set_spi_state(st.last_processed, null_mut(), st.last_result);
          }
          st.tuptable_li.retain(|&ptr| ptr != tuptable);
        }
      });
    }
  });
}

/// Exported PostgreSQL `SPI_palloc`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "SPI_palloc")]
pub unsafe extern "C" fn spi_palloc(size: usize) -> *mut c_void {
  ffi_guard(null_mut(), || {
    // SAFETY: Delegates directly to `palloc`.
    unsafe { palloc(size) }
  })
}

/// Exported PostgreSQL `SPI_pfree`.
///
/// # Safety
/// Pointer must come from `SPI_palloc` / `palloc`.
#[unsafe(export_name = "SPI_pfree")]
pub unsafe extern "C" fn spi_pfree(pointer: *mut c_void) {
  ffi_guard((), || {
    // SAFETY: Delegates directly to `pfree`.
    unsafe { pfree(pointer) };
  });
}

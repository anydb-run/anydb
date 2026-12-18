//! PostgreSQL Server Programming Interface (`SPI_connect`, `SPI_execute`, `SPI_getvalue`) shims.

use core::{
  cell::RefCell,
  ffi::{CStr, c_char, c_int, c_void},
  marker::PhantomData,
  mem::take,
  ptr::{copy_nonoverlapping, null, null_mut},
  result::Result as StdResult,
  str::from_utf8,
};

use anydb_base::{OidMap, OwnedDatum, SQLSTATE_INTERNAL_ERROR, SqlType};
use anydb_plugin_spi::{PluginAbort, PluginErr, PluginHost, PluginSqlResult};

use crate::{
  abi_type::{PgDatum, PgOid},
  error::AbiError,
  error_shim::{raise_abi_error, raise_pg_error_owned},
  ffi::ffi_guard,
  memctx::{MemErr, palloc, pfree, try_palloc},
  srf::{
    desc::{
      PgTupleDesc, create_template_tuple_desc, form_attr_base, tuple_desc_free,
      tuple_desc_init_entry,
    },
    tuple::PgHeapTuple,
  },
  varlena::owned_to_pg_datum,
};

/// PostgreSQL SPI status codes (`executor/spi.h`).
pub const SPI_OK_CONNECT: c_int = 1;
/// `SPI_finish` success.
pub const SPI_OK_FINISH: c_int = 2;
/// `SPI_execute` utility statement success.
pub const SPI_OK_UTILITY: c_int = 4;
/// `SPI_execute` SELECT success.
pub const SPI_OK_SELECT: c_int = 5;
/// `SPI_execute` INSERT success.
pub const SPI_OK_INSERT: c_int = 7;
/// `SPI_execute` DELETE success.
pub const SPI_OK_DELETE: c_int = 8;
/// `SPI_execute` UPDATE success.
pub const SPI_OK_UPDATE: c_int = 9;
/// `SPI_execute` INSERT ... RETURNING success.
pub const SPI_OK_INSERT_RETURNING: c_int = 11;
/// `SPI_execute` DELETE ... RETURNING success.
pub const SPI_OK_DELETE_RETURNING: c_int = 12;
/// `SPI_execute` UPDATE ... RETURNING success.
pub const SPI_OK_UPDATE_RETURNING: c_int = 13;
/// `SPI_execute` MERGE success.
pub const SPI_OK_MERGE: c_int = 18;
/// `SPI_execute` MERGE ... RETURNING success.
pub const SPI_OK_MERGE_RETURNING: c_int = 19;
/// Generic SPI connection failure.
pub const SPI_ERROR_CONNECT: c_int = -1;
/// SPI failure when no host is attached.
pub const SPI_ERROR_UNCONNECTED: c_int = -4;
/// Invalid SQL argument error.
pub const SPI_ERROR_ARGUMENT: c_int = -6;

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

type HostExecFn = unsafe fn(*mut c_void, &str, bool, u64) -> Result<PluginSqlResult, PluginErr>;

struct ActiveSpiState {
  host_ptr: *mut c_void,
  vtable_exec: HostExecFn,
  connected: bool,
  last_tuptable: *mut PgSpiTupTable,
  last_processed: u64,
  last_result: c_int,
  tuptable_li: Vec<*mut PgSpiTupTable>,
}

unsafe fn call_host_exec(
  raw: *mut c_void,
  sql: &str,
  read_only: bool,
  max_row: u64,
) -> Result<PluginSqlResult, PluginErr> {
  // SAFETY: `SpiHostGuard` keeps `&mut dyn PluginHost` alive on the calling stack.
  let host: &mut &mut dyn PluginHost = unsafe { &mut *raw.cast::<&mut dyn PluginHost>() };
  (*host).exec_sql(sql, read_only, max_row)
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
  let host_ptr = SPI_CTX.with(|cell| cell.borrow().as_ref().map(|state| state.host_ptr));
  let host_ptr = host_ptr?;
  if host_ptr.is_null() {
    return None;
  }
  // SAFETY: `SpiHostGuard` keeps the borrowed host alive for the whole C call.
  let host: &mut &mut dyn PluginHost = unsafe { &mut *host_ptr.cast::<&mut dyn PluginHost>() };
  (**host).abort_reason()
}

/// Forwards a GUC change made inside C extension code to the active SQL host.
pub(crate) fn notify_host_guc(name: &str, value: &str) -> Result<(), PluginErr> {
  let host_ptr = SPI_CTX.with(|cell| cell.borrow().as_ref().map(|state| state.host_ptr));
  let Some(host_ptr) = host_ptr else {
    return Ok(());
  };
  // SAFETY: `SpiHostGuard` keeps the borrowed host alive on this stack.
  let host: &mut &mut dyn PluginHost = unsafe { &mut *host_ptr.cast::<&mut dyn PluginHost>() };
  (*host).set_guc(name, value)
}

/// Scopes an active [`PluginHost`] onto the current thread for C `SPI_*` calls.
pub struct SpiHostGuard<'a> {
  _marker: PhantomData<&'a mut ()>,
  prev: Option<ActiveSpiState>,
}

impl<'a> SpiHostGuard<'a> {
  /// Installs `host` as the SPI SQL backend on this thread until dropped (or unwound cleanly).
  pub fn enter(host_slot: &'a mut &'a mut (dyn PluginHost + 'a)) -> Self {
    let raw_ptr = (&raw mut *host_slot).cast::<c_void>();
    let prev = SPI_CTX.with(|cell| {
      cell.borrow_mut().replace(ActiveSpiState {
        host_ptr: raw_ptr,
        vtable_exec: call_host_exec,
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

/// Exported PostgreSQL `SPI_execute`.
///
/// # Safety
/// `src` must be a valid NUL-terminated SQL query string.
#[unsafe(export_name = "SPI_execute")]
pub unsafe extern "C" fn spi_execute(src: *const c_char, read_only: bool, count: i64) -> c_int {
  ffi_guard(SPI_ERROR_CONNECT, || {
    if src.is_null() {
      // SAFETY: Raised inside the enclosing C trampoline frame.
      unsafe { raise_pg_error_owned("22023", String::from("SPI_execute: null query string")) };
    }
    // SAFETY: Validates non-null C string before reading UTF-8 query text.
    let sql = unsafe { CStr::from_ptr(src) }
      .to_string_lossy()
      .into_owned();
    let exec_pair = SPI_CTX.with(|cell| {
      let borrow = cell.borrow();
      borrow
        .as_ref()
        .filter(|st| st.connected && !st.host_ptr.is_null())
        .map(|st| (st.host_ptr, st.vtable_exec))
    });
    let Some((host_ptr, exec_fn)) = exec_pair else {
      return SPI_ERROR_UNCONNECTED;
    };
    let max_row = u64::try_from(count).unwrap_or(0);
    // SAFETY: `SpiHostGuard` keeps `host_ptr` valid on current stack throughout this call.
    let res = unsafe { exec_fn(host_ptr, &sql, read_only, max_row) };
    let sql_res = match res {
      Ok(result) => result,
      Err(err) => {
        let diag = *err;
        let sqlstate = diag.sqlstate;
        let message = diag.message.to_string();
        drop(diag);
        // Drop every heap local before the `siglongjmp` unwinds this Rust frame.
        drop(sql);
        // SAFETY: A failed internal statement must abort the caller instead of continuing.
        unsafe { raise_pg_error_owned(sqlstate, message) };
      }
    };

    let ncol = sql_res.col_name_li.len();
    // SAFETY: Builds `PgTupleDesc` matching `sql_res` schema.
    let tupdesc = unsafe { create_template_tuple_desc(ncol as c_int) };
    for (i, name) in sql_res.col_name_li.iter().enumerate() {
      let oid = sql_res
        .col_ty_li
        .get(i)
        .map_or(25, |t| OidMap::oid(*t).get());
      let mut cname = name.as_bytes().to_vec();
      cname.push(0);
      // SAFETY: Initializes entry `i + 1` in `tupdesc`.
      unsafe {
        tuple_desc_init_entry(
          tupdesc,
          (i + 1) as i16,
          cname.as_ptr().cast::<c_char>(),
          oid,
          -1,
          0,
        );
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
      col_name_li: sql_res.col_name_li,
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
    status
  })
}

/// Whether the statement carries an unquoted `RETURNING` keyword.
///
/// The scanner skips single-quoted literals, double-quoted identifiers, line
/// comments, and nested block comments so their contents never count.
fn sql_has_returning(sql: &str) -> bool {
  const NEEDLE: &[u8] = b"returning";
  let bytes = sql.as_bytes();
  let mut idx = 0;
  while idx < bytes.len() {
    match bytes[idx] {
      b'\'' => idx = skip_single_quoted(bytes, idx + 1),
      b'"' => idx = skip_double_quoted(bytes, idx + 1),
      b'-' if bytes.get(idx + 1) == Some(&b'-') => {
        idx = skip_line_comment(bytes, idx + 2);
      }
      b'/' if bytes.get(idx + 1) == Some(&b'*') => {
        idx = skip_block_comment(bytes, idx + 2);
      }
      byte if byte.eq_ignore_ascii_case(&b'r') => {
        let end = idx + NEEDLE.len();
        if end <= bytes.len()
          && bytes[idx..end].eq_ignore_ascii_case(NEEDLE)
          && sql_word_boundary(bytes, idx, end)
        {
          return true;
        }
        idx += 1;
      }
      _ => idx += 1,
    }
  }
  false
}

/// Skips a `'...'` literal, honoring `''` escapes.
fn skip_single_quoted(bytes: &[u8], mut idx: usize) -> usize {
  while idx < bytes.len() {
    if bytes[idx] == b'\'' {
      if bytes.get(idx + 1) == Some(&b'\'') {
        idx += 2;
        continue;
      }
      return idx + 1;
    }
    idx += 1;
  }
  idx
}

/// Skips a `"..."` identifier, honoring `""` escapes.
fn skip_double_quoted(bytes: &[u8], mut idx: usize) -> usize {
  while idx < bytes.len() {
    if bytes[idx] == b'"' {
      if bytes.get(idx + 1) == Some(&b'"') {
        idx += 2;
        continue;
      }
      return idx + 1;
    }
    idx += 1;
  }
  idx
}

/// Skips a `-- ...` line comment, stopping before the newline.
fn skip_line_comment(bytes: &[u8], mut idx: usize) -> usize {
  while idx < bytes.len() && bytes[idx] != b'\n' {
    idx += 1;
  }
  idx
}

/// Skips a `/* ... */` comment, including nested comments.
fn skip_block_comment(bytes: &[u8], mut idx: usize) -> usize {
  let mut depth = 1usize;
  while idx < bytes.len() {
    if bytes[idx] == b'/' && bytes.get(idx + 1) == Some(&b'*') {
      depth += 1;
      idx += 2;
    } else if bytes[idx] == b'*' && bytes.get(idx + 1) == Some(&b'/') {
      depth -= 1;
      idx += 2;
      if depth == 0 {
        return idx;
      }
    } else {
      idx += 1;
    }
  }
  idx
}

/// Skips leading whitespace, `--` line comments and nested `/* ... */` block comments.
fn skip_leading_trivia(bytes: &[u8], mut idx: usize) -> usize {
  loop {
    while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
      idx += 1;
    }
    if bytes.get(idx) == Some(&b'-') && bytes.get(idx + 1) == Some(&b'-') {
      idx = skip_line_comment(bytes, idx + 2);
      continue;
    }
    if bytes.get(idx) == Some(&b'/') && bytes.get(idx + 1) == Some(&b'*') {
      idx = skip_block_comment(bytes, idx + 2);
      continue;
    }
    return idx;
  }
}

/// Whether `keyword` at `start..end` is not part of a longer identifier.
fn sql_word_boundary(bytes: &[u8], start: usize, end: usize) -> bool {
  let left_ok = start == 0 || !sql_word_byte(bytes[start - 1]);
  let right_ok = end == bytes.len() || !sql_word_byte(bytes[end]);
  left_ok && right_ok
}

/// Whether `byte` may continue an unquoted SQL identifier.
fn sql_word_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_'
}

/// Classifies the statement result following PostgreSQL's `_SPI_execute_plan` return codes.
fn spi_status_code(sql: &str, row_cnt: usize, processed: u64) -> c_int {
  let has_row = row_cnt > 0;
  let has_returning = sql_has_returning(sql);
  // Zero-alloc verb prefix check: leading comments are skipped and only the leading token is
  // lowercased.
  let start = skip_leading_trivia(sql.as_bytes(), 0);
  let verb_src = sql.get(start..).unwrap_or_default();
  let verb_len = verb_src
    .find(|ch: char| ch.is_whitespace() || ch == '(')
    .unwrap_or(verb_src.len());
  let mut verb_buf = [0u8; 8];
  let verb = verb_src.get(..verb_len).unwrap_or_default();
  if verb.len() > verb_buf.len() {
    return SPI_OK_UTILITY;
  }
  let slot = &mut verb_buf[..verb.len()];
  for (dst, src) in slot.iter_mut().zip(verb.bytes()) {
    *dst = src.to_ascii_lowercase();
  }
  match &slot[..] {
    b"insert" if has_returning => SPI_OK_INSERT_RETURNING,
    b"insert" => SPI_OK_INSERT,
    b"update" if has_returning => SPI_OK_UPDATE_RETURNING,
    b"update" => SPI_OK_UPDATE,
    b"delete" if has_returning => SPI_OK_DELETE_RETURNING,
    b"delete" => SPI_OK_DELETE,
    b"merge" if has_returning => SPI_OK_MERGE_RETURNING,
    b"merge" => SPI_OK_MERGE,
    b"with" => {
      if processed > 0 {
        SPI_OK_SELECT
      } else {
        SPI_OK_UTILITY
      }
    }
    b"select" | b"values" | b"table" => SPI_OK_SELECT,
    _ if has_row => SPI_OK_SELECT,
    _ => SPI_OK_UTILITY,
  }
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
      ht.col_li.get(idx).and_then(datum_to_spi_text)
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

fn datum_to_spi_text(val: &OwnedDatum) -> Option<String> {
  Some(match val {
    OwnedDatum::Null => return None,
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
    OwnedDatum::Bytea(b) => String::from_utf8_lossy(b.as_slice()).into_owned(),
    OwnedDatum::Jsonb(doc) => doc.to_json_string(),
    other => format!("{other:?}"),
  })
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
      let target = CStr::from_ptr(fname).to_string_lossy();
      let natts = usize::try_from((*tupdesc).natts).unwrap_or(0);
      let base = form_attr_base(tupdesc);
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
      let natts = usize::try_from((*tupdesc).natts).unwrap_or(0);
      let idx = (fnumber - 1) as usize;
      if idx >= natts {
        return 0;
      }
      (*form_attr_base(tupdesc).add(idx)).atttypid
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

/// Exported PostgreSQL `SPI_result_code_string`.
///
/// # Safety
/// Safe read-only static string return.
#[unsafe(export_name = "SPI_result_code_string")]
pub unsafe extern "C" fn spi_result_code_string(res: c_int) -> *const c_char {
  ffi_guard(null(), || match res {
    SPI_OK_CONNECT => c"SPI_OK_CONNECT".as_ptr(),
    SPI_OK_FINISH => c"SPI_OK_FINISH".as_ptr(),
    SPI_OK_SELECT => c"SPI_OK_SELECT".as_ptr(),
    SPI_OK_UTILITY => c"SPI_OK_UTILITY".as_ptr(),
    SPI_OK_INSERT => c"SPI_OK_INSERT".as_ptr(),
    SPI_OK_DELETE => c"SPI_OK_DELETE".as_ptr(),
    SPI_OK_UPDATE => c"SPI_OK_UPDATE".as_ptr(),
    SPI_OK_INSERT_RETURNING => c"SPI_OK_INSERT_RETURNING".as_ptr(),
    SPI_OK_DELETE_RETURNING => c"SPI_OK_DELETE_RETURNING".as_ptr(),
    SPI_OK_UPDATE_RETURNING => c"SPI_OK_UPDATE_RETURNING".as_ptr(),
    SPI_OK_MERGE => c"SPI_OK_MERGE".as_ptr(),
    SPI_OK_MERGE_RETURNING => c"SPI_OK_MERGE_RETURNING".as_ptr(),
    SPI_ERROR_CONNECT => c"SPI_ERROR_CONNECT".as_ptr(),
    SPI_ERROR_UNCONNECTED => c"SPI_ERROR_UNCONNECTED".as_ptr(),
    SPI_ERROR_ARGUMENT => c"SPI_ERROR_ARGUMENT".as_ptr(),
    _ => c"SPI_ERROR".as_ptr(),
  })
}

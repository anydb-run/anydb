//! PostgreSQL Server Programming Interface (`SPI_connect`, `SPI_execute`, `SPI_getvalue`) shims.

use core::{
  cell::RefCell,
  ffi::{CStr, c_char, c_int, c_void},
  marker::PhantomData,
  ptr::{copy_nonoverlapping, null, null_mut},
  str::from_utf8,
};

use anydb_base::{OwnedDatum, SqlType};
use anydb_plugin_spi::{PluginErr, PluginSqlHost, PluginSqlResult};

use crate::{
  abi_types::{PgDatum, PgOid},
  memctx::{palloc, pfree},
  srf::{PgHeapTuple, PgTupleDesc, create_template_tuple_desc, tuple_desc_init_entry},
  varlena::owned_to_pg_datum,
};

/// PostgreSQL SPI status codes (`executor/spi.h`).
pub const SPI_OK_CONNECT: c_int = 1;
/// `SPI_finish` success.
pub const SPI_OK_FINISH: c_int = 2;
/// `SPI_execute` SELECT success.
pub const SPI_OK_SELECT: c_int = 5;
/// `SPI_execute` INSERT/UPDATE/DELETE success.
pub const SPI_OK_UTILITY: c_int = 4;
/// Generic SPI connection failure.
pub const SPI_ERROR_CONNECT: c_int = -1;
/// SPI failure when no host is attached.
pub const SPI_ERROR_UNCONNECTED: c_int = -4;
/// Invalid SQL argument error.
pub const SPI_ERROR_ARGUMENT: c_int = -5;

unsafe extern "C" {
  fn anydb_abi_set_spi_state(processed: u64, tuptable: *mut c_void, result: c_int);
}

/// Mirrors PostgreSQL `SPITupleTable` prefix (`executor/spi.h`).
#[repr(C)]
pub struct PgSpiTupTable {
  /// Tuple descriptor pointer (`tupdesc`).
  pub tupdesc: *mut PgTupleDesc,
  /// Row pointer array (`vals`).
  pub vals: *mut *mut PgHeapTuple,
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
}

unsafe fn call_host_exec(
  raw: *mut c_void,
  sql: &str,
  read_only: bool,
  max_rows: u64,
) -> Result<PluginSqlResult, PluginErr> {
  // SAFETY: `SpiHostGuard` keeps `&mut dyn PluginSqlHost` alive on the calling stack.
  let host: &mut &mut dyn PluginSqlHost = unsafe { &mut *raw.cast::<&mut dyn PluginSqlHost>() };
  (*host).exec_sql(sql, read_only, max_rows)
}

thread_local! {
  static SPI_CTX: RefCell<Option<ActiveSpiState>> = const { RefCell::new(None) };
}

/// Scopes an active [`PluginSqlHost`] onto the current thread for C `SPI_*` calls.
pub struct SpiHostGuard<'a> {
  _marker: PhantomData<&'a mut ()>,
  prev: Option<ActiveSpiState>,
}

impl<'a> SpiHostGuard<'a> {
  /// Installs `host` as the SPI SQL backend on this thread until dropped (or unwound cleanly).
  pub fn enter(host_slot: &'a mut &'a mut (dyn PluginSqlHost + 'a)) -> Self {
    let raw_ptr = (&raw mut *host_slot).cast::<c_void>();
    let prev = SPI_CTX.with(|cell| {
      cell.borrow_mut().replace(ActiveSpiState {
        host_ptr: raw_ptr,
        vtable_exec: call_host_exec,
        connected: false,
        last_tuptable: null_mut(),
      })
    });
    Self {
      _marker: PhantomData,
      prev,
    }
  }
}

impl Drop for SpiHostGuard<'_> {
  fn drop(&mut self) {
    let prev = self.prev.take();
    let old = SPI_CTX.with(|cell| cell.borrow_mut().take());
    if let Some(old) = old
      && !old.last_tuptable.is_null()
    {
      // SAFETY: Reclaims tuptable allocated for this SPI call scope.
      unsafe { spi_freetuptable(old.last_tuptable) };
    }
    SPI_CTX.with(|cell| {
      *cell.borrow_mut() = prev;
    });
    // SAFETY: Clears exported C SPI globals after call exit.
    unsafe { anydb_abi_set_spi_state(0, null_mut(), 0) };
  }
}

/// Exported PostgreSQL `SPI_connect`.
///
/// # Safety
/// Called inside C extension execution frame.
#[unsafe(export_name = "SPI_connect")]
pub unsafe extern "C" fn spi_connect() -> c_int {
  SPI_CTX.with(|cell| {
    let mut borrow = cell.borrow_mut();
    let Some(st) = borrow.as_mut() else {
      return SPI_ERROR_CONNECT;
    };
    st.connected = true;
    SPI_OK_CONNECT
  })
}

/// Exported PostgreSQL `SPI_finish`.
///
/// # Safety
/// Called after `SPI_connect`.
#[unsafe(export_name = "SPI_finish")]
pub unsafe extern "C" fn spi_finish() -> c_int {
  SPI_CTX.with(|cell| {
    let mut borrow = cell.borrow_mut();
    let Some(st) = borrow.as_mut() else {
      return SPI_ERROR_UNCONNECTED;
    };
    st.connected = false;
    SPI_OK_FINISH
  })
}

/// Exported PostgreSQL `SPI_execute`.
///
/// # Safety
/// `src` must be a valid NUL-terminated SQL query string.
#[unsafe(export_name = "SPI_execute")]
pub unsafe extern "C" fn spi_execute(src: *const c_char, read_only: bool, count: i64) -> c_int {
  if src.is_null() {
    return SPI_ERROR_ARGUMENT;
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
  let max_rows = u64::try_from(count).unwrap_or(0);
  // SAFETY: `SpiHostGuard` keeps `host_ptr` valid on current stack throughout this call.
  let res = unsafe { exec_fn(host_ptr, &sql, read_only, max_rows) };
  let Ok(sql_res) = res else {
    return SPI_ERROR_ARGUMENT;
  };

  let ncol = sql_res.col_name_li.len();
  // SAFETY: Builds `PgTupleDesc` matching `sql_res` schema.
  let tupdesc = unsafe { create_template_tuple_desc(ncol as c_int) };
  for (i, name) in sql_res.col_name_li.iter().enumerate() {
    let oid = sql_res.col_ty_li.get(i).map_or(25, |t| t.oid().get());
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
    let ht = Box::into_raw(Box::new(PgHeapTuple {
      t_len: size_of::<PgHeapTuple>() as u32,
      t_table_oid: 0,
      col_li: row.value_li,
      ty_li: sql_res.col_ty_li.clone(),
    }));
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
    sql_res.affected_rows
  };
  let tuptable = Box::into_raw(Box::new(PgSpiTupTable {
    tupdesc,
    vals: vals_ptr,
    col_name_li: sql_res.col_name_li,
    col_ty_li: sql_res.col_ty_li,
    row_box_li,
    val_ptr_li,
  }));

  SPI_CTX.with(|cell| {
    if let Some(st) = cell.borrow_mut().as_mut() {
      if !st.last_tuptable.is_null() {
        // SAFETY: Reclaims prior statement's tuptable before replacing.
        unsafe { spi_freetuptable(st.last_tuptable) };
      }
      st.last_tuptable = tuptable;
    }
  });
  let status = if sql.trim_start().to_ascii_uppercase().starts_with("SELECT") {
    SPI_OK_SELECT
  } else {
    SPI_OK_UTILITY
  };
  // SAFETY: Publishes `SPI_processed`, `SPI_tuptable`, and `SPI_result` C globals.
  unsafe { anydb_abi_set_spi_state(processed, tuptable.cast::<c_void>(), status) };
  status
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
  // SAFETY: Allocates NUL-terminated string via `palloc` matching PG `SPI_getvalue` semantics.
  unsafe {
    let buf = palloc(text.len() + 1).cast::<u8>();
    if !buf.is_null() {
      copy_nonoverlapping(text.as_ptr(), buf, text.len());
      *buf.add(text.len()) = 0;
    }
    buf.cast::<c_char>()
  }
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
    OwnedDatum::Bytea(b) | OwnedDatum::Jsonb(b) => {
      String::from_utf8_lossy(b.as_slice()).into_owned()
    }
    other => format!("{other:?}"),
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
    let ty = ht.ty_li.get(idx).copied().unwrap_or(SqlType::Text);
    let (d, flag) = owned_to_pg_datum(val, ty).unwrap_or((0, true));
    if !isnull.is_null() {
      *isnull = flag;
    }
    d
  }
}

/// Exported PostgreSQL `SPI_fnumber`.
///
/// # Safety
/// `tupdesc` and `fname` must be valid.
#[unsafe(export_name = "SPI_fnumber")]
pub unsafe extern "C" fn spi_fnumber(tupdesc: *mut PgTupleDesc, fname: *const c_char) -> c_int {
  if tupdesc.is_null() || fname.is_null() {
    return -1;
  }
  // SAFETY: Matches column name case-insensitively inside `tupdesc`.
  unsafe {
    let target = CStr::from_ptr(fname).to_string_lossy();
    let td = &*tupdesc;
    for (idx, attr) in td.attr_li.iter().enumerate() {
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
}

/// Exported PostgreSQL `SPI_gettypeid`.
///
/// # Safety
/// `tupdesc` must point to a valid descriptor.
#[unsafe(export_name = "SPI_gettypeid")]
pub unsafe extern "C" fn spi_gettypeid(tupdesc: *mut PgTupleDesc, fnumber: c_int) -> PgOid {
  if tupdesc.is_null() || fnumber <= 0 {
    return 0;
  }
  // SAFETY: Reads `atttypid` at `fnumber - 1`.
  unsafe {
    let td = &*tupdesc;
    td.attr_li
      .get((fnumber - 1) as usize)
      .map_or(0, |a| a.atttypid)
  }
}

/// Exported PostgreSQL `SPI_freetuptable`.
///
/// # Safety
/// `tuptable` must be null or previously returned inside `SPI_tuptable`.
#[unsafe(export_name = "SPI_freetuptable")]
pub unsafe extern "C" fn spi_freetuptable(tuptable: *mut PgSpiTupTable) {
  if tuptable.is_null() {
    return;
  }
  // SAFETY: Reclaims owned `PgSpiTupTable`, `PgTupleDesc`, and `PgHeapTuple` rows.
  unsafe {
    let mut table = Box::from_raw(tuptable);
    for row_ptr in table.row_box_li.drain(..) {
      if !row_ptr.is_null() {
        let _ = Box::from_raw(row_ptr);
      }
    }
    if !table.tupdesc.is_null() {
      let _ = Box::from_raw(table.tupdesc);
      table.tupdesc = null_mut();
    }
    SPI_CTX.with(|cell| {
      if let Some(st) = cell.borrow_mut().as_mut()
        && st.last_tuptable == tuptable
      {
        st.last_tuptable = null_mut();
      }
    });
  }
}

/// Exported PostgreSQL `SPI_palloc`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "SPI_palloc")]
pub unsafe extern "C" fn spi_palloc(size: usize) -> *mut c_void {
  // SAFETY: Delegates directly to `palloc`.
  unsafe { palloc(size) }
}

/// Exported PostgreSQL `SPI_pfree`.
///
/// # Safety
/// Pointer must come from `SPI_palloc` / `palloc`.
#[unsafe(export_name = "SPI_pfree")]
pub unsafe extern "C" fn spi_pfree(pointer: *mut c_void) {
  // SAFETY: Delegates directly to `pfree`.
  unsafe { pfree(pointer) }
}

/// Exported PostgreSQL `SPI_result_code_string`.
///
/// # Safety
/// Safe read-only static string return.
#[unsafe(export_name = "SPI_result_code_string")]
pub unsafe extern "C" fn spi_result_code_string(res: c_int) -> *const c_char {
  let msg = match res {
    SPI_OK_CONNECT => c"SPI_OK_CONNECT".as_ptr(),
    SPI_OK_FINISH => c"SPI_OK_FINISH".as_ptr(),
    SPI_OK_SELECT => c"SPI_OK_SELECT".as_ptr(),
    SPI_OK_UTILITY => c"SPI_OK_UTILITY".as_ptr(),
    _ => c"SPI_ERROR".as_ptr(),
  };
  let _ = null::<c_char>();
  msg
}

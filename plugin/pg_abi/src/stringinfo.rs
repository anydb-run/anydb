//! PostgreSQL `StringInfo` / `StringInfoData` shims backed by `palloc` / `repalloc`.

use core::{
  ffi::{CStr, c_char, c_int, c_void},
  ptr::copy_nonoverlapping,
  slice,
};

use crate::memctx::{palloc, repalloc};

const INITIAL_CAP: c_int = 1024;

/// Mirrors PostgreSQL `StringInfoData` (`lib/stringinfo.h`).
#[repr(C)]
pub struct StringInfoData {
  /// Buffer pointer allocated via `palloc`.
  pub data: *mut c_char,
  /// Current valid byte length (excluding trailing NUL).
  pub len: c_int,
  /// Allocated capacity of `data` in bytes.
  pub maxlen: c_int,
  /// Read cursor used by binary protocol helpers.
  pub cursor: c_int,
}

/// Exported PostgreSQL `initStringInfo`.
///
/// # Safety
/// `str` must point to writable `StringInfoData`.
#[unsafe(export_name = "initStringInfo")]
pub unsafe extern "C" fn init_string_info(str_ptr: *mut StringInfoData) {
  if str_ptr.is_null() {
    return;
  }
  // SAFETY: Allocates initial buffer in current `MemoryContext` and initializes header fields.
  unsafe {
    let data = palloc(INITIAL_CAP as usize).cast::<c_char>();
    if !data.is_null() {
      *data = 0;
    }
    (*str_ptr).data = data;
    (*str_ptr).maxlen = INITIAL_CAP;
    (*str_ptr).len = 0;
    (*str_ptr).cursor = 0;
  }
}

/// Exported PostgreSQL `makeStringInfo`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "makeStringInfo")]
pub unsafe extern "C" fn make_string_info() -> *mut StringInfoData {
  // SAFETY: Allocates zeroed `StringInfoData` in current `MemoryContext` and initializes buffer.
  unsafe {
    let ptr = palloc(size_of::<StringInfoData>()).cast::<StringInfoData>();
    if !ptr.is_null() {
      init_string_info(ptr);
    }
    ptr
  }
}

/// Exported PostgreSQL `enlargeStringInfo`.
///
/// # Safety
/// `str_ptr` must be a valid initialized `StringInfoData`.
#[unsafe(export_name = "enlargeStringInfo")]
pub unsafe extern "C" fn enlarge_string_info(str_ptr: *mut StringInfoData, needed: c_int) {
  if str_ptr.is_null() || needed <= 0 {
    return;
  }
  // SAFETY: Dereferences caller-provided valid `StringInfoData`.
  unsafe {
    let info = &mut *str_ptr;
    let req = info.len.saturating_add(needed).saturating_add(1);
    if req <= info.maxlen {
      return;
    }
    let mut new_len = info.maxlen.max(64);
    while new_len < req {
      new_len = new_len.saturating_mul(2);
    }
    let grown = repalloc(info.data.cast::<c_void>(), new_len as usize).cast::<c_char>();
    if !grown.is_null() {
      info.data = grown;
      info.maxlen = new_len;
    }
  }
}

/// Exported PostgreSQL `appendBinaryStringInfo`.
///
/// # Safety
/// `str_ptr` must be valid `StringInfoData`; `data` must hold `datalen` bytes if non-empty.
#[unsafe(export_name = "appendBinaryStringInfo")]
pub unsafe extern "C" fn append_binary_string_info(
  str_ptr: *mut StringInfoData,
  data: *const c_void,
  datalen: c_int,
) {
  if str_ptr.is_null() || datalen <= 0 || data.is_null() {
    return;
  }
  let n = datalen as usize;
  // SAFETY: Enlarges buffer, appends bytes, and maintains trailing NUL byte.
  unsafe {
    enlarge_string_info(str_ptr, datalen);
    let info = &mut *str_ptr;
    if info.data.is_null() {
      return;
    }
    let dst = info.data.cast::<u8>().add(info.len as usize);
    copy_nonoverlapping(data.cast::<u8>(), dst, n);
    info.len += datalen;
    *dst.add(n) = 0;
  }
}

/// Exported PostgreSQL `appendStringInfoString`.
///
/// # Safety
/// `str_ptr` must be valid `StringInfoData` and `s` must be NUL-terminated.
#[unsafe(export_name = "appendStringInfoString")]
pub unsafe extern "C" fn append_string_info_string(str_ptr: *mut StringInfoData, s: *const c_char) {
  if str_ptr.is_null() || s.is_null() {
    return;
  }
  // SAFETY: Measures C string and delegates to `append_binary_string_info`.
  unsafe {
    let bytes = CStr::from_ptr(s).to_bytes();
    append_binary_string_info(
      str_ptr,
      bytes.as_ptr().cast::<c_void>(),
      bytes.len() as c_int,
    );
  }
}

/// Exported PostgreSQL `appendStringInfoChar`.
///
/// # Safety
/// `str_ptr` must be valid `StringInfoData`.
#[unsafe(export_name = "appendStringInfoChar")]
pub unsafe extern "C" fn append_string_info_char(str_ptr: *mut StringInfoData, ch: c_char) {
  let byte = ch as u8;
  // SAFETY: Passes single byte on stack cleanly to `append_binary_string_info`.
  unsafe {
    append_binary_string_info(str_ptr, (&raw const byte).cast::<c_void>(), 1);
  }
}

/// Exported PostgreSQL `resetStringInfo`.
///
/// # Safety
/// `str_ptr` must be valid `StringInfoData`.
#[unsafe(export_name = "resetStringInfo")]
pub unsafe extern "C" fn reset_string_info(str_ptr: *mut StringInfoData) {
  if str_ptr.is_null() {
    return;
  }
  // SAFETY: Resets cursor/len and writes NUL byte at start if buffer allocated.
  unsafe {
    let info = &mut *str_ptr;
    if !info.data.is_null() {
      *info.data = 0;
    }
    info.len = 0;
    info.cursor = 0;
  }
}

/// Callback invoked by `csrc/pg_trampoline.c::appendStringInfo` after formatting variadic arguments.
///
/// # Safety
/// `str_ptr` must point to `StringInfoData`; `buf` must hold `len` readable bytes.
#[unsafe(export_name = "anydb_abi_strinfo_append")]
pub unsafe extern "C" fn anydb_abi_strinfo_append(
  str_ptr: *mut StringInfoData,
  buf: *const c_char,
  len: c_int,
) {
  if str_ptr.is_null() || buf.is_null() || len <= 0 {
    return;
  }
  // SAFETY: Reads `len` formatted bytes and appends into `StringInfoData`.
  unsafe {
    let raw = slice::from_raw_parts(buf.cast::<u8>(), len as usize);
    append_binary_string_info(str_ptr, raw.as_ptr().cast::<c_void>(), len);
  }
}

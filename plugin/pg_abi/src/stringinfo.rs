//! PostgreSQL `StringInfo` / `StringInfoData` shims backed by `palloc` / `repalloc`.

use core::{
  ffi::{CStr, c_char, c_int, c_void},
  ptr::{copy_nonoverlapping, null_mut},
  slice,
};

use anydb_plugin_core::{SQLSTATE_OUT_OF_MEMORY, SQLSTATE_PROGRAM_LIMIT_EXCEEDED};

use crate::{
  array::MAX_ALLOC_SIZE,
  error_shim::{raise_now, raise_pg_error},
  ffi::ffi_guard,
  memctx::{palloc, repalloc},
};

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
  ffi_guard((), || {
    if str_ptr.is_null() {
      return;
    }
    // SAFETY: Allocates initial buffer in current `MemoryContext` and initializes header fields.
    unsafe {
      let data = palloc(INITIAL_CAP as usize).cast::<c_char>();
      (*str_ptr).data = data;
      (*str_ptr).maxlen = if data.is_null() { 0 } else { INITIAL_CAP };
      (*str_ptr).len = 0;
      (*str_ptr).cursor = 0;
      if !data.is_null() {
        *data = 0;
      }
    }
  });
}

/// Exported PostgreSQL `makeStringInfo`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "makeStringInfo")]
pub unsafe extern "C" fn make_string_info() -> *mut StringInfoData {
  ffi_guard(null_mut(), || {
    // SAFETY: Allocates zeroed `StringInfoData` in current `MemoryContext` and initializes buffer.
    unsafe {
      let ptr = palloc(size_of::<StringInfoData>()).cast::<StringInfoData>();
      if !ptr.is_null() {
        init_string_info(ptr);
      }
      ptr
    }
  })
}

/// Exported PostgreSQL `enlargeStringInfo`.
///
/// # Safety
/// `str_ptr` must be a valid initialized `StringInfoData`.
#[unsafe(export_name = "enlargeStringInfo")]
pub unsafe extern "C" fn enlarge_string_info(str_ptr: *mut StringInfoData, needed: c_int) {
  ffi_guard((), || {
    if str_ptr.is_null() || needed <= 0 {
      return;
    }
    // SAFETY: Dereferences caller-provided valid `StringInfoData`.
    unsafe {
      let info = &mut *str_ptr;
      let Some(req) = usize::try_from(info.len)
        .ok()
        .and_then(|len| len.checked_add(needed as usize))
        .and_then(|sum| sum.checked_add(1))
      else {
        raise_pg_error(
          SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
          "StringInfo length overflow",
        );
      };
      if req <= usize::try_from(info.maxlen).unwrap_or(0) {
        return;
      }
      if req > MAX_ALLOC_SIZE {
        raise_pg_error(
          SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
          "StringInfo buffer exceeds MaxAllocSize",
        );
      }
      let mut new_len = usize::try_from(info.maxlen.max(64)).unwrap_or(64);
      while new_len < req {
        new_len = new_len
          .checked_mul(2)
          .filter(|size| *size <= MAX_ALLOC_SIZE)
          .unwrap_or(MAX_ALLOC_SIZE);
        if new_len == MAX_ALLOC_SIZE && new_len < req {
          raise_pg_error(
            SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
            "StringInfo buffer exceeds MaxAllocSize",
          );
        }
      }
      let grown = repalloc(info.data.cast::<c_void>(), new_len).cast::<c_char>();
      if grown.is_null() {
        raise_pg_error(SQLSTATE_OUT_OF_MEMORY, "out of memory");
      }
      info.data = grown;
      info.maxlen = c_int::try_from(new_len).unwrap_or(c_int::MAX);
    }
  });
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
  ffi_guard((), || {
    if str_ptr.is_null() || datalen <= 0 || data.is_null() {
      return;
    }
    // SAFETY: Enlarges buffer, appends bytes, and maintains trailing NUL byte.
    unsafe {
      enlarge_string_info(str_ptr, datalen);
      let info = &mut *str_ptr;
      let n = datalen as usize;
      let start = usize::try_from(info.len).unwrap_or(0);
      let capacity = usize::try_from(info.maxlen).unwrap_or(0);
      let Some(end) = start.checked_add(n) else {
        raise_pg_error(
          SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
          "StringInfo length overflow",
        );
      };
      if info.data.is_null() || end >= capacity {
        raise_pg_error(
          SQLSTATE_OUT_OF_MEMORY,
          "StringInfo capacity is smaller than requested append",
        );
      }
      let dst = info.data.cast::<u8>().add(start);
      copy_nonoverlapping(data.cast::<u8>(), dst, n);
      info.len = c_int::try_from(end).unwrap_or(c_int::MAX);
      *dst.add(n) = 0;
    }
  });
}

/// Exported PostgreSQL `appendStringInfoString`.
///
/// # Safety
/// `str_ptr` must be valid `StringInfoData` and `s` must be NUL-terminated.
#[unsafe(export_name = "appendStringInfoString")]
pub unsafe extern "C" fn append_string_info_string(str_ptr: *mut StringInfoData, s: *const c_char) {
  ffi_guard((), || {
    if str_ptr.is_null() || s.is_null() {
      return;
    }
    // SAFETY: Measures C string and delegates to `append_binary_string_info`.
    unsafe {
      let bytes = CStr::from_ptr(s).to_bytes();
      let Ok(len) = c_int::try_from(bytes.len()) else {
        raise_now(
          SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
          "StringInfo string length exceeds c_int::MAX",
        );
      };
      append_binary_string_info(str_ptr, bytes.as_ptr().cast::<c_void>(), len);
    }
  });
}

/// Exported PostgreSQL `appendStringInfoChar`.
///
/// # Safety
/// `str_ptr` must be valid `StringInfoData`.
#[unsafe(export_name = "appendStringInfoChar")]
pub unsafe extern "C" fn append_string_info_char(str_ptr: *mut StringInfoData, ch: c_char) {
  ffi_guard((), || {
    let byte = ch.to_ne_bytes()[0];
    // SAFETY: Passes single byte on stack cleanly to `append_binary_string_info`.
    unsafe {
      append_binary_string_info(str_ptr, (&raw const byte).cast::<c_void>(), 1);
    }
  });
}

/// Exported PostgreSQL `resetStringInfo`.
///
/// # Safety
/// `str_ptr` must be valid `StringInfoData`.
#[unsafe(export_name = "resetStringInfo")]
pub unsafe extern "C" fn reset_string_info(str_ptr: *mut StringInfoData) {
  ffi_guard((), || {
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
  });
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
  ffi_guard((), || {
    if str_ptr.is_null() || buf.is_null() || len <= 0 {
      return;
    }
    // SAFETY: Reads `len` formatted bytes and appends into `StringInfoData`.
    unsafe {
      let raw = slice::from_raw_parts(buf.cast::<u8>(), len as usize);
      append_binary_string_info(str_ptr, raw.as_ptr().cast::<c_void>(), len);
    }
  });
}

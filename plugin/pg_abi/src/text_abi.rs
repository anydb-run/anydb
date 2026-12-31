//! Multibyte, case-folding and collation shims used by PostgreSQL text-based extensions.

use core::{
  cmp::Ordering,
  ffi::{c_char, c_int, c_void},
  ptr::null_mut,
  slice,
};

use crate::{ffi::ffi_guard, memctx::palloc};

/// PostgreSQL `pg_locale_t`; AnyDB folds with the deterministic built-in rules.
type PgLocale = *mut c_void;

fn utf8_char_len(first: u8) -> usize {
  match first {
    0x00..=0x7F => 1,
    0xC0..=0xDF => 2,
    0xE0..=0xEF => 3,
    0xF0..=0xF7 => 4,
    _ => 1,
  }
}

/// Folds one ASCII byte; UTF-8 continuation and non-ASCII bytes pass through unchanged.
fn fold_byte(byte: u8, dst: &mut [u8], out: &mut usize) {
  if let Some(slot) = dst.get_mut(*out) {
    *slot = byte.to_ascii_lowercase();
    *out += 1;
  }
}

/// Exported PostgreSQL `pg_database_locale`.
#[unsafe(export_name = "pg_database_locale")]
pub extern "C" fn pg_database_locale() -> PgLocale {
  ffi_guard(null_mut(), null_mut)
}

/// Exported PostgreSQL `pg_mblen_cstr`: byte length of the codepoint starting at `mbstr`.
///
/// # Safety
/// `mbstr` must point to at least one readable byte.
#[unsafe(export_name = "pg_mblen_cstr")]
pub unsafe extern "C" fn pg_mblen_cstr(mbstr: *const c_char) -> c_int {
  ffi_guard(0, || {
    if mbstr.is_null() {
      return 0;
    }
    // SAFETY: Caller guarantees a readable first byte.
    let first = unsafe { *mbstr.cast::<u8>() };
    utf8_char_len(first) as c_int
  })
}

/// Exported PostgreSQL `pg_mblen_range`: byte length clamped to `end`.
///
/// # Safety
/// `mbstr` must not be beyond `end`; both must be readable when the range is non-empty.
#[unsafe(export_name = "pg_mblen_range")]
pub unsafe extern "C" fn pg_mblen_range(mbstr: *const c_char, end: *const c_char) -> c_int {
  ffi_guard(0, || {
    if mbstr.is_null() || end.is_null() || mbstr >= end {
      return 0;
    }
    // SAFETY: `mbstr < end` proves the first byte is readable.
    let first = unsafe { *mbstr.cast::<u8>() };
    let avail = (end as usize).saturating_sub(mbstr as usize);
    utf8_char_len(first).min(avail) as c_int
  })
}

/// Exported PostgreSQL `t_isalnum_cstr`: ASCII alphanumeric or any non-ASCII codepoint.
///
/// # Safety
/// `ptr` must point to at least one readable byte.
#[unsafe(export_name = "t_isalnum_cstr")]
pub unsafe extern "C" fn t_isalnum_cstr(ptr: *const c_char) -> c_int {
  ffi_guard(0, || {
    if ptr.is_null() {
      return 0;
    }
    // SAFETY: Caller guarantees a readable first byte.
    let first = unsafe { *ptr.cast::<u8>() };
    c_int::from(first.is_ascii_alphanumeric() || first >= 0x80)
  })
}

/// Exported PostgreSQL `pg_strfold`: case-fold `srclen` bytes into `dst`, returning the length.
///
/// # Safety
/// `src` must reference `srclen` readable bytes; `dst` must reference `dstsize` writable bytes.
#[unsafe(export_name = "pg_strfold")]
pub unsafe extern "C" fn pg_strfold(
  dst: *mut c_char,
  dstsize: usize,
  src: *const c_char,
  srclen: usize,
  _locale: PgLocale,
) -> usize {
  ffi_guard(0, || {
    // The folded length is always returned, even when the destination is too small; callers use it
    // to resize and retry (`pg_locale.h`: "If dstsize is zero, dst may be NULL").
    if src.is_null() {
      return 0;
    }
    if dst.is_null() || dstsize == 0 || srclen >= dstsize {
      return srclen;
    }
    let cap = dstsize - 1;
    // SAFETY: Caller guarantees `srclen` readable bytes from `src`.
    let input = unsafe { slice::from_raw_parts(src.cast::<u8>(), srclen) };
    // SAFETY: Caller guarantees `dstsize` writable bytes; we write at most `cap`.
    let output = unsafe { slice::from_raw_parts_mut(dst.cast::<u8>(), cap) };
    let mut out = 0usize;
    for &byte in input.iter().take(cap) {
      fold_byte(byte, output, &mut out);
    }
    // SAFETY: `out <= cap < dstsize` and the buffer is writable.
    unsafe { *dst.cast::<u8>().add(out) = 0 };
    srclen
  })
}

/// Exported PostgreSQL `str_tolower`: allocate a lower-cased copy of `buff`.
///
/// # Safety
/// `buff` must reference `nbytes` readable bytes when `nbytes > 0`.
#[unsafe(export_name = "str_tolower")]
pub unsafe extern "C" fn str_tolower(
  buff: *const c_char,
  nbytes: usize,
  _collid: u32,
) -> *mut c_char {
  ffi_guard(null_mut(), || {
    if buff.is_null() {
      return null_mut();
    }
    // SAFETY: Caller guarantees `nbytes` readable bytes.
    let input = unsafe { slice::from_raw_parts(buff.cast::<u8>(), nbytes) };
    // SAFETY: Allocates `nbytes + 1` bytes in the active `MemoryContext`.
    let out = unsafe { palloc(nbytes.saturating_add(1)).cast::<u8>() };
    if out.is_null() {
      return null_mut();
    }
    let mut len = 0usize;
    // SAFETY: `out` owns `nbytes + 1` writable bytes.
    let output = unsafe { slice::from_raw_parts_mut(out, nbytes) };
    for &byte in input {
      fold_byte(byte, output, &mut len);
    }
    // SAFETY: `len <= nbytes`, leaving room for the terminator.
    unsafe { *out.add(len) = 0 };
    out.cast::<c_char>()
  })
}

/// Exported PostgreSQL `varstr_cmp`: byte-wise comparison following the built-in C collation.
///
/// # Safety
/// `arg1` and `arg2` must reference `len1` / `len2` readable bytes respectively.
#[unsafe(export_name = "varstr_cmp")]
pub unsafe extern "C" fn varstr_cmp(
  arg1: *const c_char,
  len1: c_int,
  arg2: *const c_char,
  len2: c_int,
  _collid: u32,
) -> c_int {
  ffi_guard(0, || {
    let left = if arg1.is_null() || len1 <= 0 {
      &[][..]
    } else {
      // SAFETY: Caller guarantees `len1` readable bytes.
      unsafe { slice::from_raw_parts(arg1.cast::<u8>(), len1 as usize) }
    };
    let right = if arg2.is_null() || len2 <= 0 {
      &[][..]
    } else {
      // SAFETY: Caller guarantees `len2` readable bytes.
      unsafe { slice::from_raw_parts(arg2.cast::<u8>(), len2 as usize) }
    };
    match left.cmp(right) {
      Ordering::Less => -1,
      Ordering::Equal => 0,
      Ordering::Greater => 1,
    }
  })
}

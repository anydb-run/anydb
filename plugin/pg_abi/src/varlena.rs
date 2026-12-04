//! PostgreSQL `varlena` header encoding/decoding, `detoast`, and `OwnedDatum` <-> `PgDatum` conversion.

use core::{
  cmp::min,
  ffi::{CStr, c_char, c_int, c_void},
  ptr::{copy_nonoverlapping, null_mut, read_unaligned},
  slice,
};

use anydb_base::{OwnedDatum, SqlType};
use hipstr::{LocalHipByt, LocalHipStr};

use crate::{
  abi_types::PgDatum,
  array::{owned_from_pg_array, pg_array_from_owned},
  error::{AbiError, Result},
  memctx::palloc,
};

/// Header size of an uncompressed 4-byte PostgreSQL `varlena`.
pub const VARHDRSZ: usize = 4;

/// Decodes byte slice payload from a PG `varlena*` (supports 4-byte and 1-byte short varlenas).
///
/// # Safety
/// `ptr` must point to a valid PostgreSQL `varlena` struct (non-null, non-external TOAST).
pub unsafe fn varlena_to_bytes<'a>(ptr: *const c_void) -> &'a [u8] {
  if ptr.is_null() {
    return &[];
  }
  // SAFETY: Reads leading tag byte of PostgreSQL `varlena` union (`varatt.h`).
  let first = unsafe { *ptr.cast::<u8>() };
  if (first & 0x01) != 0 {
    // 1-byte short varlena (`va_header` bits: len << 1 | 0x01).
    let total = (first >> 1) as usize;
    let payload_len = total.saturating_sub(1);
    // SAFETY: Payload starts 1 byte after header with `payload_len` bytes.
    return unsafe { slice::from_raw_parts(ptr.cast::<u8>().add(1), payload_len) };
  }
  // 4-byte uncompressed varlena (little-endian host order: total << 2).
  // SAFETY: Reads 4-byte `vl_len_` header safely even if pointer is unaligned.
  let raw_hdr = unsafe { read_unaligned(ptr.cast::<u32>()) };
  let total = ((raw_hdr >> 2) & 0x3FFF_FFFF) as usize;
  let payload_len = total.saturating_sub(VARHDRSZ);
  // SAFETY: Payload starts 4 bytes after header with `payload_len` bytes.
  unsafe { slice::from_raw_parts(ptr.cast::<u8>().add(VARHDRSZ), payload_len) }
}

/// Allocates a 4-byte uncompressed PostgreSQL `varlena*` containing `bytes` in the active `MemoryContext`.
#[must_use]
pub fn bytes_to_varlena(bytes: &[u8]) -> *mut c_void {
  let total = VARHDRSZ.saturating_add(bytes.len());
  // SAFETY: Allocates `total` bytes in current thread's `MemoryContext`.
  let mem = unsafe { palloc(total).cast::<u8>() };
  if mem.is_null() {
    return null_mut();
  }
  let hdr_bytes = ((total as u32) << 2).to_le_bytes();
  // SAFETY: `mem` holds at least `total >= 4` bytes; writes 4-byte LE header + payload.
  unsafe {
    copy_nonoverlapping(hdr_bytes.as_ptr(), mem, VARHDRSZ);
    if !bytes.is_empty() {
      copy_nonoverlapping(bytes.as_ptr(), mem.add(VARHDRSZ), bytes.len());
    }
  }
  mem.cast::<c_void>()
}

/// Exported PostgreSQL `pg_detoast_datum`.
///
/// # Safety
/// `datum` must be a valid `varlena*`.
#[unsafe(export_name = "pg_detoast_datum")]
pub unsafe extern "C" fn pg_detoast_datum(datum: *mut c_void) -> *mut c_void {
  if datum.is_null() {
    return null_mut();
  }
  // SAFETY: Inspects tag byte of `varlena` pointer.
  let first = unsafe { *datum.cast::<u8>() };
  if (first & 0x01) != 0 {
    // Expand 1-byte varlena into aligned 4-byte varlena for callers expecting `VARDATA`/`VARSIZE`.
    // SAFETY: Reads short varlena payload slice.
    let bytes = unsafe { varlena_to_bytes(datum.cast_const()) };
    return bytes_to_varlena(bytes);
  }
  datum
}

/// Exported PostgreSQL `pg_detoast_datum_copy`.
///
/// # Safety
/// `datum` must be a valid `varlena*`.
#[unsafe(export_name = "pg_detoast_datum_copy")]
pub unsafe extern "C" fn pg_detoast_datum_copy(datum: *mut c_void) -> *mut c_void {
  if datum.is_null() {
    return null_mut();
  }
  // SAFETY: Copies decoded payload into a fresh 4-byte aligned varlena.
  let bytes = unsafe { varlena_to_bytes(datum.cast_const()) };
  bytes_to_varlena(bytes)
}

/// Exported PostgreSQL `pg_detoast_datum_packed`.
///
/// # Safety
/// `datum` must be a valid `varlena*`.
#[unsafe(export_name = "pg_detoast_datum_packed")]
pub unsafe extern "C" fn pg_detoast_datum_packed(datum: *mut c_void) -> *mut c_void {
  datum
}

/// Exported PostgreSQL `pg_detoast_datum_slice`.
///
/// # Safety
/// `datum` must be a valid `varlena*`.
#[unsafe(export_name = "pg_detoast_datum_slice")]
pub unsafe extern "C" fn pg_detoast_datum_slice(
  datum: *mut c_void,
  first: c_int,
  count: c_int,
) -> *mut c_void {
  if datum.is_null() {
    return null_mut();
  }
  // SAFETY: Extracts full payload slice from `varlena*`.
  let full = unsafe { varlena_to_bytes(datum.cast_const()) };
  let start = usize::try_from(first).unwrap_or(0).min(full.len());
  let end = if count < 0 {
    full.len()
  } else {
    min(full.len(), start.saturating_add(count as usize))
  };
  bytes_to_varlena(&full[start..end])
}

/// Exported PostgreSQL `text_to_cstring`.
///
/// # Safety
/// `t` must be a valid PostgreSQL `text*` (`varlena*`).
#[unsafe(export_name = "text_to_cstring")]
pub unsafe extern "C" fn text_to_cstring(t: *const c_void) -> *mut c_char {
  if t.is_null() {
    return null_mut();
  }
  // SAFETY: Reads UTF-8/raw payload of `text*`.
  let bytes = unsafe { varlena_to_bytes(t) };
  // SAFETY: Allocates NUL-terminated C string in active `MemoryContext`.
  let out = unsafe { palloc(bytes.len() + 1).cast::<u8>() };
  if out.is_null() {
    return null_mut();
  }
  // SAFETY: `out` has `bytes.len() + 1` writable bytes.
  unsafe {
    if !bytes.is_empty() {
      copy_nonoverlapping(bytes.as_ptr(), out, bytes.len());
    }
    *out.add(bytes.len()) = 0;
  }
  out.cast::<c_char>()
}

/// Exported PostgreSQL `cstring_to_text_with_len`.
///
/// # Safety
/// `s` must point to `n` readable bytes when `n > 0`.
#[unsafe(export_name = "cstring_to_text_with_len")]
pub unsafe extern "C" fn cstring_to_text_with_len(s: *const c_char, n: c_int) -> *mut c_void {
  let len = usize::try_from(n).unwrap_or(0);
  if s.is_null() || len == 0 {
    return bytes_to_varlena(&[]);
  }
  // SAFETY: Caller guarantees `len` readable bytes from `s`.
  let bytes = unsafe { slice::from_raw_parts(s.cast::<u8>(), len) };
  bytes_to_varlena(bytes)
}

/// Exported PostgreSQL `cstring_to_text`.
///
/// # Safety
/// `s` must point to a valid NUL-terminated C string.
#[unsafe(export_name = "cstring_to_text")]
pub unsafe extern "C" fn cstring_to_text(s: *const c_char) -> *mut c_void {
  if s.is_null() {
    return bytes_to_varlena(&[]);
  }
  // SAFETY: `s` is non-null and NUL-terminated per C API contract.
  let cstr = unsafe { CStr::from_ptr(s) };
  bytes_to_varlena(cstr.to_bytes())
}

/// Converts a host [`OwnedDatum`] into a PostgreSQL `Datum` word in the active `MemoryContext`.
pub fn owned_to_pg_datum(val: &OwnedDatum, expected_ty: SqlType) -> Result<(PgDatum, bool)> {
  if val.is_null() {
    return Ok((0, true));
  }
  let datum = match val {
    OwnedDatum::Bool(b) => usize::from(*b),
    OwnedDatum::Int1(v) => (*v as isize) as usize,
    OwnedDatum::Int2(v) => (*v as isize) as usize,
    OwnedDatum::Int4(v) => (*v as isize) as usize,
    OwnedDatum::Int8(v) => *v as usize,
    OwnedDatum::Uint1(v) => *v as usize,
    OwnedDatum::Uint2(v) => *v as usize,
    OwnedDatum::Uint4(v) | OwnedDatum::Oid(v) => *v as usize,
    OwnedDatum::Uint8(v) => *v as usize,
    OwnedDatum::Date(d) => (*d as isize) as usize,
    OwnedDatum::Time(t) => *t as usize,
    OwnedDatum::Float4(f) => f.to_bits() as usize,
    OwnedDatum::Float8(f) => f.to_bits() as usize,
    OwnedDatum::Text(s) => {
      if expected_ty == SqlType::Cstring {
        // SAFETY: Allocates NUL-terminated string in active `MemoryContext`.
        let ptr = unsafe { palloc(s.len() + 1).cast::<u8>() };
        if !ptr.is_null() {
          // SAFETY: Copies `s` bytes plus NUL terminator.
          unsafe {
            copy_nonoverlapping(s.as_ptr(), ptr, s.len());
            *ptr.add(s.len()) = 0;
          }
        }
        ptr as usize
      } else {
        bytes_to_varlena(s.as_bytes()) as usize
      }
    }
    OwnedDatum::Bytea(b) | OwnedDatum::Jsonb(b) => bytes_to_varlena(b.as_slice()) as usize,
    OwnedDatum::Uuid(u) => {
      // SAFETY: PostgreSQL `uuid` Datum points to 16 raw bytes in memory.
      let ptr = unsafe { palloc(16).cast::<u8>() };
      if !ptr.is_null() {
        // SAFETY: `ptr` holds 16 writable bytes.
        unsafe { copy_nonoverlapping(u.as_bytes().as_ptr(), ptr, 16) };
      }
      ptr as usize
    }
    OwnedDatum::Array(arr) => pg_array_from_owned(arr) as usize,
    other => {
      return Err(AbiError::UnsupportedType(format!(
        "cannot pass {:?} to C extension ({expected_ty:?})",
        other.sql_type()
      )));
    }
  };
  Ok((datum, false))
}

/// Converts a raw PostgreSQL `Datum` returned by a C V1 function back into [`OwnedDatum`].
///
/// # Safety
/// Pointer-typed datums must reference valid `MemoryContext` memory still alive for this call.
pub unsafe fn pg_datum_to_owned(datum: PgDatum, isnull: bool, ty: SqlType) -> Result<OwnedDatum> {
  if isnull || ty == SqlType::Void {
    return Ok(OwnedDatum::Null);
  }
  Ok(match ty {
    SqlType::Bool => OwnedDatum::Bool((datum & 0xFF) != 0),
    SqlType::Int1 => OwnedDatum::Int1(datum as i8),
    SqlType::Int2 => OwnedDatum::Int2(datum as i16),
    SqlType::Int4 => OwnedDatum::Int4(datum as i32),
    SqlType::Int8 => OwnedDatum::Int8(datum as i64),
    SqlType::Oid => OwnedDatum::Oid(datum as u32),
    SqlType::Date => OwnedDatum::Date(datum as i32),
    SqlType::Time => OwnedDatum::Time(datum as i64),
    SqlType::Float4 => OwnedDatum::Float4(f32::from_bits(datum as u32)),
    SqlType::Float8 => OwnedDatum::Float8(f64::from_bits(datum as u64)),
    SqlType::Cstring => {
      let ptr = datum as *const c_char;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: Caller guarantees `cstring` datum points to NUL-terminated memory.
        let s = unsafe { CStr::from_ptr(ptr) }
          .to_string_lossy()
          .into_owned();
        OwnedDatum::Text(LocalHipStr::from(s))
      }
    }
    SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Name | SqlType::Json => {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `varlena*` valid during active call context.
        let bytes = unsafe { varlena_to_bytes(ptr) };
        let text = String::from_utf8_lossy(bytes).into_owned();
        OwnedDatum::Text(LocalHipStr::from(text))
      }
    }
    SqlType::Bytea => {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `varlena*` valid during active call context.
        let bytes = unsafe { varlena_to_bytes(ptr) };
        OwnedDatum::Bytea(LocalHipByt::from(bytes.to_vec()))
      }
    }
    SqlType::Jsonb => {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `varlena*` payload copied into `LocalHipByt`.
        let bytes = unsafe { varlena_to_bytes(ptr) };
        OwnedDatum::Jsonb(LocalHipByt::from(bytes.to_vec()))
      }
    }
    SqlType::AnyArray => {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `ptr` points to a PG `ArrayType` constructed in active `MemoryContext`.
        OwnedDatum::Array(unsafe { owned_from_pg_array(ptr) }?)
      }
    }
    other => {
      return Err(AbiError::UnsupportedType(format!(
        "cannot decode C return type {}",
        other.name()
      )));
    }
  })
}

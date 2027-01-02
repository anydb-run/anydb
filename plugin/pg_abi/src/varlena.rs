//! PostgreSQL `varlena` header encoding/decoding, `detoast`, and `OwnedDatum` <-> `PgDatum` conversion.

mod convert;

use core::{
  cmp::min,
  ffi::{CStr, c_char, c_int, c_void},
  mem::size_of,
  ptr::{copy_nonoverlapping, null_mut, read_unaligned},
  result::Result as CoreResult,
  slice,
  str::from_utf8,
};

use anydb_plugin_core::{SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE, SQLSTATE_DATA_EXCEPTION};
use byte_hex::{decode_hex_array, encode_hex_into_fixed};

pub use self::convert::{datum_to_pg_datum, owned_to_pg_datum, pg_datum_to_owned};
use crate::{
  abi_type::{FunctionCallInfoBaseData, NullableDatum, PgDatum},
  array::MAX_ALLOC_SIZE,
  err_table::PgDiag,
  error::{AbiError, Result},
  error_shim::{raise_abi_error, raise_now, raise_pg_error_owned},
  ffi::ffi_guard,
  memctx::{MemErr, palloc, try_palloc},
};

/// Header size of an uncompressed 4-byte PostgreSQL `varlena`.
pub const VARHDRSZ: usize = 4;

/// PostgreSQL `PG_EPOCH_UNIX_DAY`: days from the Unix epoch (1970-01-01) to the PG epoch (2000-01-01).
pub const PG_EPOCH_UNIX_DAY: i32 = 10_957;

/// Decodes byte slice payload from a PG `varlena*` without longjmp.
///
/// # Safety
/// `ptr` must point to a valid PostgreSQL `varlena` struct (non-null, non-external TOAST).
pub(crate) unsafe fn try_varlena_to_bytes<'a>(ptr: *const c_void) -> Result<&'a [u8]> {
  if ptr.is_null() {
    return Ok(&[]);
  }
  // SAFETY: Reads leading tag byte of PostgreSQL `varlena` union (`varatt.h`).
  let first = unsafe { *ptr.cast::<u8>() };
  if first == 0x01 {
    // 1-byte external TOAST pointer (`VARTAG_1B_E`); cannot be detoasted in-process.
    return Err(AbiError::UnsupportedType(String::from(
      "external TOAST varlena cannot be decoded by the ABI host",
    )));
  }
  if (first & 0x01) != 0 {
    // 1-byte short varlena (`va_header` bits: len << 1 | 0x01).
    let total = (first >> 1) as usize;
    let Some(payload_len) = total.checked_sub(1) else {
      return Err(AbiError::PgError(Box::new(PgDiag::new(
        SQLSTATE_DATA_EXCEPTION,
        "corrupt 1-byte varlena header: zero total length",
      ))));
    };
    // SAFETY: Payload starts 1 byte after header with `payload_len` bytes.
    return Ok(unsafe { slice::from_raw_parts(ptr.cast::<u8>().add(1), payload_len) });
  }
  if (first & 0x03) == 0x02 {
    // Compressed 4-byte varlena; the host has no pglz/lz4 decompressor.
    return Err(AbiError::UnsupportedType(String::from(
      "compressed varlena cannot be decoded by the ABI host",
    )));
  }
  // 4-byte uncompressed varlena (little-endian host order: total << 2).
  // SAFETY: Reads 4-byte `vl_len_` header safely even if pointer is unaligned.
  let raw_hdr = unsafe { read_unaligned(ptr.cast::<u32>()) };
  let total = ((raw_hdr >> 2) & 0x3FFF_FFFF) as usize;
  let Some(payload_len) = total.checked_sub(VARHDRSZ) else {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_DATA_EXCEPTION,
      "corrupt 4-byte varlena header: total length smaller than header",
    ))));
  };
  // SAFETY: Payload starts 4 bytes after header with `payload_len` bytes.
  Ok(unsafe { slice::from_raw_parts(ptr.cast::<u8>().add(VARHDRSZ), payload_len) })
}

/// Decodes byte slice payload from a PG `varlena*` (supports 4-byte and 1-byte short varlenas).
///
/// # Safety
/// `ptr` must point to a valid PostgreSQL `varlena` struct (non-null, non-external TOAST).
pub unsafe fn varlena_to_bytes<'a>(ptr: *const c_void) -> &'a [u8] {
  // SAFETY: Forwarded caller contract guarantees `ptr` is a valid `varlena*`.
  match unsafe { try_varlena_to_bytes(ptr) } {
    Ok(bytes) => bytes,
    Err(err) => raise_abi_error(err),
  }
}

/// Fallible `bytes_to_varlena` for callers that must drop heap locals before raising.
pub(crate) fn try_bytes_to_varlena(bytes: &[u8]) -> CoreResult<*mut c_void, MemErr> {
  let Some(total) = VARHDRSZ.checked_add(bytes.len()) else {
    return Err(MemErr::ProgramLimit("varlena size overflow"));
  };
  // PostgreSQL stores the length in 30 bits after the 2-bit tag.
  if total > MAX_ALLOC_SIZE {
    return Err(MemErr::ProgramLimit("varlena size exceeds 1 GiB"));
  }
  let mem = try_palloc(total)?.cast::<u8>();
  let hdr_bytes = ((total as u32) << 2).to_le_bytes();
  // SAFETY: `mem` holds at least `total >= 4` bytes; writes 4-byte LE header + payload.
  unsafe {
    copy_nonoverlapping(hdr_bytes.as_ptr(), mem, VARHDRSZ);
    if !bytes.is_empty() {
      copy_nonoverlapping(bytes.as_ptr(), mem.add(VARHDRSZ), bytes.len());
    }
  }
  Ok(mem.cast::<c_void>())
}

/// Allocates a 4-byte uncompressed PostgreSQL `varlena*` containing `bytes` in the active `MemoryContext`.
#[must_use]
pub fn bytes_to_varlena(bytes: &[u8]) -> *mut c_void {
  match try_bytes_to_varlena(bytes) {
    Ok(ptr) => ptr,
    Err(err) => err.raise(),
  }
}

/// Exported PostgreSQL `pg_detoast_datum`.
///
/// # Safety
/// `datum` must be a valid `varlena*`.
#[unsafe(export_name = "pg_detoast_datum")]
pub unsafe extern "C" fn pg_detoast_datum(datum: *mut c_void) -> *mut c_void {
  ffi_guard(null_mut(), || {
    if datum.is_null() {
      return null_mut();
    }
    // SAFETY: Inspects tag byte of `varlena` pointer.
    let first = unsafe { *datum.cast::<u8>() };
    // Validate 1-byte and 4-byte headers (reject compressed and total < 4) before returning.
    // SAFETY: Reads varlena header/payload according to C-ABI contract.
    let bytes = unsafe { varlena_to_bytes(datum.cast_const()) };
    if (first & 0x01) != 0 {
      return bytes_to_varlena(bytes);
    }
    datum
  })
}

/// Exported PostgreSQL `pg_detoast_datum_copy`.
///
/// # Safety
/// `datum` must be a valid `varlena*`.
#[unsafe(export_name = "pg_detoast_datum_copy")]
pub unsafe extern "C" fn pg_detoast_datum_copy(datum: *mut c_void) -> *mut c_void {
  ffi_guard(null_mut(), || {
    if datum.is_null() {
      return null_mut();
    }
    // SAFETY: Copies decoded payload into a fresh 4-byte aligned varlena.
    let bytes = unsafe { varlena_to_bytes(datum.cast_const()) };
    bytes_to_varlena(bytes)
  })
}

/// Exported PostgreSQL `pg_detoast_datum_packed`.
///
/// # Safety
/// `datum` must be a valid `varlena*`.
#[unsafe(export_name = "pg_detoast_datum_packed")]
pub unsafe extern "C" fn pg_detoast_datum_packed(datum: *mut c_void) -> *mut c_void {
  ffi_guard(null_mut(), || {
    if datum.is_null() {
      return null_mut();
    }
    // Validate 1-byte and 4-byte headers (reject external TOAST 0x01, compressed 0x02, and total < 4),
    // while keeping valid 1-byte short packed varlenas in place.
    // SAFETY: Caller guarantees `datum` is a valid `varlena*`.
    let _bytes = unsafe { varlena_to_bytes(datum.cast_const()) };
    datum
  })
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
  ffi_guard(null_mut(), || {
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
  })
}

/// Parses a PostgreSQL textual UUID (`xxxxxxxx-xxxx-...`, 32 bare hex digits, or `{...}`).
fn parse_uuid_text(raw: &str) -> Option<[u8; 16]> {
  let trimmed = raw.trim();
  let stripped = trimmed
    .strip_prefix('{')
    .and_then(|rest| rest.strip_suffix('}'))
    .unwrap_or(trimmed);
  let mut hex = [0u8; 32];
  let mut count = 0usize;
  for &byte in stripped.as_bytes() {
    if byte == b'-' {
      continue;
    }
    *hex.get_mut(count)? = byte;
    count += 1;
  }
  if count != hex.len() {
    return None;
  }
  decode_hex_array::<16>(&hex)
}

/// Formats 16 UUID bytes as canonical lowercase `8-4-4-4-12` text plus NUL.
fn format_uuid_bytes(bytes: &[u8; 16]) -> [u8; 37] {
  let mut hex = [0u8; 32];
  let Some(_) = encode_hex_into_fixed(bytes, &mut hex) else {
    return [0u8; 37];
  };
  let mut out = [0u8; 37];
  let mut pos = 0;
  for (idx, pair) in hex.as_chunks::<2>().0.iter().enumerate() {
    if matches!(idx, 4 | 6 | 8 | 10) {
      out[pos] = b'-';
      pos += 1;
    }
    out[pos] = pair[0];
    out[pos + 1] = pair[1];
    pos += 2;
  }
  out
}

/// Reads argument `idx` from a V1 call frame, returning `Ok(None)` when `isnull`.
///
/// # Safety
/// `fcinfo` must point to a valid `FunctionCallInfoBaseData` when non-null.
unsafe fn v1_arg(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> Result<Option<PgDatum>> {
  if fcinfo.is_null() {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_DATA_EXCEPTION,
      "null FunctionCallInfo passed to V1 function",
    ))));
  }
  // SAFETY: `fcinfo` was validated non-null above.
  let nargs = unsafe { (*fcinfo).nargs };
  if nargs < 0 || idx >= nargs as usize {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_DATA_EXCEPTION,
      format!("V1 function argument index {idx} out of bounds (nargs={nargs})"),
    ))));
  }
  // SAFETY: The flexible argument vector immediately follows the fixed `fcinfo` header.
  let args = unsafe {
    fcinfo
      .cast::<u8>()
      .add(size_of::<FunctionCallInfoBaseData>())
  };
  let offset = idx * size_of::<NullableDatum>();
  let mut slot = NullableDatum::default();
  // SAFETY: `idx < nargs` guarantees the argument slot exists; decode unaligned bytes.
  unsafe {
    copy_nonoverlapping(
      args.add(offset),
      (&raw mut slot).cast::<u8>(),
      size_of::<NullableDatum>(),
    );
  }
  if slot.isnull {
    return Ok(None);
  }
  Ok(Some(slot.value))
}

/// Exported PostgreSQL V1 `uuid_in`: parse a textual UUID into 16 raw bytes.
///
/// # Safety
/// `fcinfo` must be a valid V1 call frame carrying one `cstring` argument.
#[unsafe(export_name = "uuid_in")]
pub unsafe extern "C" fn uuid_in(fcinfo: *mut FunctionCallInfoBaseData) -> PgDatum {
  ffi_guard(0, || {
    // SAFETY: `v1_arg` validates `fcinfo` and `nargs`.
    let raw_datum = match unsafe { v1_arg(fcinfo, 0) } {
      Ok(Some(d)) => d,
      Ok(None) => return 0,
      Err(err) => raise_abi_error(err),
    };
    let str_ptr = raw_datum as *const c_char;
    if str_ptr.is_null() {
      return 0;
    }
    // Build the diagnostic inside an inner scope so the borrowed `str`/`String` locals are
    // dropped before the `siglongjmp` (which skips Rust destructors).
    let (uuid_opt, message_opt) = {
      // SAFETY: Caller guarantees a NUL-terminated C string argument.
      let raw = unsafe { CStr::from_ptr(str_ptr) };
      match from_utf8(raw.to_bytes()) {
        Ok(text) => match parse_uuid_text(text) {
          Some(uuid) => (Some(uuid), None),
          None => (
            None,
            Some((
              "22P02",
              format!("invalid input syntax for type uuid: {text:?}"),
            )),
          ),
        },
        Err(_err) => (
          None,
          Some((
            SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE,
            String::from("invalid byte sequence for encoding \"UTF8\""),
          )),
        ),
      }
    };
    let Some(uuid) = uuid_opt else {
      if let Some((sqlstate, msg)) = message_opt {
        // SAFETY: Called inside the extension trampoline, which owns the active jump frame.
        unsafe { raise_pg_error_owned(sqlstate, msg) };
      }
      return 0;
    };
    // SAFETY: Allocates 16 bytes in the active `MemoryContext`.
    let out = unsafe { palloc(16).cast::<u8>() };
    if out.is_null() {
      return 0;
    }
    // SAFETY: `out` owns 16 writable bytes.
    unsafe { copy_nonoverlapping(uuid.as_ptr(), out, 16) };
    out as PgDatum
  })
}

/// Exported PostgreSQL V1 `uuid_out`: format 16 raw UUID bytes as canonical lowercase text.
///
/// # Safety
/// `fcinfo` must be a valid V1 call frame carrying one `uuid` argument.
#[unsafe(export_name = "uuid_out")]
pub unsafe extern "C" fn uuid_out(fcinfo: *mut FunctionCallInfoBaseData) -> PgDatum {
  ffi_guard(0, || {
    // SAFETY: `v1_arg` validates `fcinfo` and `nargs`.
    let raw_datum = match unsafe { v1_arg(fcinfo, 0) } {
      Ok(Some(d)) => d,
      Ok(None) => return 0,
      Err(err) => raise_abi_error(err),
    };
    let uuid = raw_datum as *const c_void;
    if uuid.is_null() {
      return 0;
    }
    let mut bytes = [0u8; 16];
    // SAFETY: Caller guarantees 16 readable bytes.
    unsafe { copy_nonoverlapping(uuid.cast::<u8>(), bytes.as_mut_ptr(), 16) };
    let text = format_uuid_bytes(&bytes);
    // SAFETY: Allocates 37 bytes in the active `MemoryContext`.
    let out = unsafe { palloc(text.len()).cast::<u8>() };
    if out.is_null() {
      return 0;
    }
    // SAFETY: `out` owns `text.len()` writable bytes and `text` ends with NUL.
    unsafe { copy_nonoverlapping(text.as_ptr(), out, text.len()) };
    out as PgDatum
  })
}

/// Exported PostgreSQL `text_to_cstring`.
///
/// # Safety
/// `t` must be a valid PostgreSQL `text*` (`varlena*`).
#[unsafe(export_name = "text_to_cstring")]
pub unsafe extern "C" fn text_to_cstring(t: *const c_void) -> *mut c_char {
  ffi_guard(null_mut(), || {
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
  })
}

/// Exported PostgreSQL `cstring_to_text_with_len`.
///
/// # Safety
/// `s` must point to `n` readable bytes when `n > 0`.
#[unsafe(export_name = "cstring_to_text_with_len")]
pub unsafe extern "C" fn cstring_to_text_with_len(s: *const c_char, n: c_int) -> *mut c_void {
  ffi_guard(null_mut(), || {
    let Ok(len) = usize::try_from(n) else {
      raise_now(
        SQLSTATE_DATA_EXCEPTION,
        "negative length in cstring_to_text_with_len",
      );
    };
    if s.is_null() || len == 0 {
      return bytes_to_varlena(&[]);
    }
    // SAFETY: Caller guarantees `len` readable bytes from `s`.
    let bytes = unsafe { slice::from_raw_parts(s.cast::<u8>(), len) };
    bytes_to_varlena(bytes)
  })
}

/// Exported PostgreSQL `cstring_to_text`.
///
/// # Safety
/// `s` must point to a valid NUL-terminated C string.
#[unsafe(export_name = "cstring_to_text")]
pub unsafe extern "C" fn cstring_to_text(s: *const c_char) -> *mut c_void {
  ffi_guard(null_mut(), || {
    if s.is_null() {
      return bytes_to_varlena(&[]);
    }
    // SAFETY: `s` is non-null and NUL-terminated per C API contract.
    let cstr = unsafe { CStr::from_ptr(s) };
    bytes_to_varlena(cstr.to_bytes())
  })
}

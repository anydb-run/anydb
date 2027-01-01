//! PostgreSQL `varlena` header encoding/decoding, `detoast`, and `OwnedDatum` <-> `PgDatum` conversion.

use core::{
  cmp::min,
  ffi::{CStr, c_char, c_int, c_void},
  mem::size_of,
  ptr::{copy_nonoverlapping, null_mut, read_unaligned, write_unaligned},
  result::Result as CoreResult,
  slice,
};

use anydb_plugin_core::{SQLSTATE_FEATURE_NOT_SUPPORTED, try_jsonb_from_vec};
use anydb_spi_type::{
  Datum, Hash16, Hash32, OwnedBit, OwnedDatum, OwnedTsQuery, OwnedTsVector, SqlType, UuidBytes,
};
use byte_hex::{decode_hex_array, encode_hex_into_fixed};

use crate::{
  abi_type::{FunctionCallInfoBaseData, NullableDatum, PgDatum},
  array::{MAX_ALLOC_SIZE, owned_from_pg_array, pg_array_from_view},
  error::{AbiError, Result},
  error_shim::{raise_now, raise_pg_error_owned},
  ffi::ffi_guard,
  memctx::{MemErr, palloc, try_palloc, try_palloc0},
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
    let payload_len = total.saturating_sub(1);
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
  let payload_len = total.saturating_sub(VARHDRSZ);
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
    Err(err) => {
      let message = err.to_string();
      raise_now(SQLSTATE_FEATURE_NOT_SUPPORTED, &message)
    }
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
    if (first & 0x01) != 0 {
      // Expand 1-byte varlena into aligned 4-byte varlena for callers expecting `VARDATA`/`VARSIZE`.
      // SAFETY: Reads short varlena payload slice.
      let bytes = unsafe { varlena_to_bytes(datum.cast_const()) };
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
  ffi_guard(null_mut(), || datum)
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

/// Reads argument `idx` from a V1 `pg_uuid_t` call frame.
///
/// # Safety
/// `fcinfo` must point to a valid `FunctionCallInfoBaseData` with at least `idx + 1` arguments.
unsafe fn v1_arg(fcinfo: *mut FunctionCallInfoBaseData, idx: usize) -> PgDatum {
  // SAFETY: The flexible argument vector immediately follows the fixed `fcinfo` header.
  let args = unsafe {
    fcinfo
      .cast::<u8>()
      .add(size_of::<FunctionCallInfoBaseData>())
  };
  let offset = idx * size_of::<NullableDatum>();
  let mut raw = [0u8; size_of::<PgDatum>()];
  // SAFETY: Caller guarantees the requested argument slot exists; decode unaligned bytes.
  unsafe { copy_nonoverlapping(args.add(offset), raw.as_mut_ptr(), raw.len()) };
  PgDatum::from_ne_bytes(raw)
}

/// Exported PostgreSQL V1 `uuid_in`: parse a textual UUID into 16 raw bytes.
///
/// # Safety
/// `fcinfo` must be a valid V1 call frame carrying one `cstring` argument.
#[unsafe(export_name = "uuid_in")]
pub unsafe extern "C" fn uuid_in(fcinfo: *mut FunctionCallInfoBaseData) -> PgDatum {
  ffi_guard(0, || {
    // SAFETY: `fcinfo` must carry one `cstring` argument.
    let str_ptr = unsafe { v1_arg(fcinfo, 0) } as *const c_char;
    if str_ptr.is_null() {
      return 0;
    }
    // Build the diagnostic inside an inner scope so the borrowed `Cow`/`String` locals are
    // dropped before the `siglongjmp` (which skips Rust destructors).
    let (uuid_opt, message_opt) = {
      // SAFETY: Caller guarantees a NUL-terminated C string argument.
      let raw = unsafe { CStr::from_ptr(str_ptr) }.to_string_lossy();
      match parse_uuid_text(&raw) {
        Some(uuid) => (Some(uuid), None),
        None => (
          None,
          Some(format!("invalid input syntax for type uuid: {raw:?}")),
        ),
      }
    };
    let Some(uuid) = uuid_opt else {
      // SAFETY: Called inside the extension trampoline, which owns the active jump frame.
      unsafe {
        raise_pg_error_owned(
          "22P02",
          message_opt.unwrap_or_else(|| String::from("invalid uuid")),
        )
      };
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
    // SAFETY: `fcinfo` must carry one `uuid` argument.
    let uuid = unsafe { v1_arg(fcinfo, 0) } as *const c_void;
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
    let len = usize::try_from(n).unwrap_or(0);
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

/// Parses `(x,y)` point text into a 16-byte PostgreSQL `Point` value.
fn point_text_to_datum(text: &str) -> Result<PgDatum> {
  let inner = text
    .trim()
    .strip_prefix('(')
    .and_then(|rest| rest.strip_suffix(')'))
    .ok_or_else(|| AbiError::UnsupportedType(format!("invalid point literal: {text}")))?;
  let (x_raw, y_raw) = inner
    .split_once(',')
    .ok_or_else(|| AbiError::UnsupportedType(format!("invalid point literal: {text}")))?;
  let x = x_raw
    .trim()
    .parse::<f64>()
    .map_err(|_| AbiError::UnsupportedType(format!("invalid point literal: {text}")))?;
  let y = y_raw
    .trim()
    .parse::<f64>()
    .map_err(|_| AbiError::UnsupportedType(format!("invalid point literal: {text}")))?;
  let ptr = try_palloc(16)?.cast::<u8>();
  // SAFETY: `ptr` owns 16 writable bytes for the two coordinates.
  unsafe {
    write_unaligned(ptr.cast::<f64>(), x);
    write_unaligned(ptr.add(8).cast::<f64>(), y);
  }
  Ok(ptr as usize)
}

/// Converts a host [`OwnedDatum`] into a PostgreSQL `Datum` word in the active `MemoryContext`.
pub fn owned_to_pg_datum(val: &OwnedDatum, expected_ty: SqlType) -> Result<(PgDatum, bool)> {
  datum_to_pg_datum(&val.as_datum(), expected_ty)
}

/// Converts a borrowed [`Datum`] into a PostgreSQL `Datum` word in the active `MemoryContext`.
pub fn datum_to_pg_datum(val: &Datum<'_>, expected_ty: SqlType) -> Result<(PgDatum, bool)> {
  if val.is_null() {
    return Ok((0, true));
  }
  let datum = match val {
    Datum::Bool(b) => usize::from(*b),
    Datum::Int1(v) => (*v as isize) as usize,
    Datum::Int2(v) => (*v as isize) as usize,
    Datum::Int4(v) => (*v as isize) as usize,
    Datum::Int8(v) => *v as usize,
    Datum::Uint1(v) => *v as usize,
    Datum::Uint2(v) => *v as usize,
    Datum::Uint4(v) | Datum::Oid(v) => *v as usize,
    Datum::Uint8(v) => *v as usize,
    // `Datum::Date` counts days since the Unix epoch; PG `DateADT` counts since 2000.
    Datum::Date(d) => (*d - PG_EPOCH_UNIX_DAY) as isize as usize,
    Datum::Time(t) => *t as usize,
    Datum::Float4(f) => f.to_bits() as usize,
    Datum::Float8(f) => f.to_bits() as usize,
    Datum::Text(s) => {
      if expected_ty == SqlType::Cstring {
        let ptr = try_palloc(s.len() + 1)?.cast::<u8>();
        // SAFETY: Copies `s` bytes plus NUL terminator into the fresh allocation.
        unsafe {
          copy_nonoverlapping(s.as_ptr(), ptr, s.len());
          *ptr.add(s.len()) = 0;
        }
        ptr as usize
      } else if expected_ty == SqlType::Point {
        point_text_to_datum(s)?
      } else if expected_ty == SqlType::Name {
        // `name` is a fixed 64-byte NUL-terminated `NameData`, not a varlena.
        let ptr = try_palloc0(64)?.cast::<u8>();
        let bytes = s.as_bytes();
        let copy_len = bytes.len().min(63);
        // SAFETY: `ptr` owns 64 zeroed writable bytes.
        unsafe { copy_nonoverlapping(bytes.as_ptr(), ptr, copy_len) };
        ptr as usize
      } else {
        try_bytes_to_varlena(s.as_bytes())? as usize
      }
    }
    Datum::Bytea(b) if expected_ty == SqlType::Uuid && b.len() == 16 => {
      let ptr = try_palloc(16)?.cast::<u8>();
      // SAFETY: `ptr` owns 16 writable bytes.
      unsafe { copy_nonoverlapping(b.as_ptr(), ptr, 16) };
      ptr as usize
    }
    Datum::Bytea(b) => try_bytes_to_varlena(b)? as usize,
    Datum::Jsonb(doc) => try_bytes_to_varlena(doc.as_bytes())? as usize,
    Datum::Uuid(u) => {
      let ptr = try_palloc(16)?.cast::<u8>();
      // SAFETY: `ptr` holds 16 writable bytes.
      unsafe { copy_nonoverlapping(u.as_bytes().as_ptr(), ptr, 16) };
      ptr as usize
    }
    Datum::Hash16(h) => {
      let ptr = try_palloc(16)?.cast::<u8>();
      // SAFETY: `ptr` holds 16 writable bytes.
      unsafe { copy_nonoverlapping(h.as_bytes().as_ptr(), ptr, 16) };
      ptr as usize
    }
    Datum::Hash32(h) => {
      let ptr = try_palloc(32)?.cast::<u8>();
      // SAFETY: `ptr` holds 32 writable bytes.
      unsafe { copy_nonoverlapping(h.as_ptr(), ptr, 32) };
      ptr as usize
    }
    Datum::Array(arr) => pg_array_from_view(*arr)? as usize,
    Datum::MacAddr(bytes) => {
      let ptr = try_palloc(bytes.len())?.cast::<u8>();
      // SAFETY: `ptr` owns `bytes.len()` writable bytes.
      unsafe { copy_nonoverlapping(bytes.as_ptr(), ptr, bytes.len()) };
      ptr as usize
    }
    Datum::MacAddr8(bytes) => {
      let ptr = try_palloc(bytes.len())?.cast::<u8>();
      // SAFETY: `ptr` owns `bytes.len()` writable bytes.
      unsafe { copy_nonoverlapping(bytes.as_ptr(), ptr, bytes.len()) };
      ptr as usize
    }
    Datum::Bit(view) => try_bytes_to_varlena(view.as_bytes())? as usize,
    Datum::TsVector(view) => try_bytes_to_varlena(view.as_bytes())? as usize,
    Datum::TsQuery(view) => try_bytes_to_varlena(view.as_bytes())? as usize,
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
    // PG `DateADT` counts days since 2000; `OwnedDatum::Date` counts since 1970.
    SqlType::Date => OwnedDatum::Date((datum as i32).saturating_add(PG_EPOCH_UNIX_DAY)),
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
        OwnedDatum::Text(s.into())
      }
    }
    SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Json => {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `varlena*` valid during active call context.
        let bytes = unsafe { try_varlena_to_bytes(ptr) }?;
        let text = String::from_utf8_lossy(bytes).into_owned();
        OwnedDatum::Text(text.into())
      }
    }
    SqlType::Name => {
      let ptr = datum as *const c_char;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // `NameData` is a 64-byte NUL-terminated buffer; scan no further than 64 bytes.
        // SAFETY: PostgreSQL `name` datum addresses a 64-byte `NameData` buffer.
        let raw = unsafe { slice::from_raw_parts(ptr.cast::<u8>(), 64) };
        let end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
        let text = String::from_utf8_lossy(&raw[..end]).into_owned();
        OwnedDatum::Text(text.into())
      }
    }
    SqlType::Bytea => {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `varlena*` valid during active call context.
        let bytes = unsafe { try_varlena_to_bytes(ptr) }?;
        OwnedDatum::Bytea(bytes.to_vec().into())
      }
    }
    SqlType::Jsonb => {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `varlena*` payload copied out of PostgreSQL memory.
        let bytes = unsafe { try_varlena_to_bytes(ptr) }?;
        let doc = try_jsonb_from_vec(bytes.to_vec())
          .map_err(|err| AbiError::UnsupportedType(err.to_string()))?;
        OwnedDatum::Jsonb(doc)
      }
    }
    SqlType::Uuid => {
      let ptr = datum as *const u8;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        let mut bytes = [0u8; 16];
        // SAFETY: PostgreSQL `uuid` datum points to 16 readable bytes.
        unsafe { copy_nonoverlapping(ptr, bytes.as_mut_ptr(), 16) };
        OwnedDatum::Uuid(UuidBytes::new(bytes))
      }
    }
    SqlType::Hash16 => {
      let ptr = datum as *const u8;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        let mut bytes = [0u8; 16];
        // SAFETY: PostgreSQL `hash16` datum points to 16 readable bytes.
        unsafe { copy_nonoverlapping(ptr, bytes.as_mut_ptr(), 16) };
        OwnedDatum::Hash16(Hash16::new(bytes))
      }
    }
    SqlType::Hash32 => {
      let ptr = datum as *const u8;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        let mut bytes = [0u8; 32];
        // SAFETY: PostgreSQL `hash32` datum points to 32 readable bytes.
        unsafe { copy_nonoverlapping(ptr, bytes.as_mut_ptr(), 32) };
        OwnedDatum::Hash32(Box::new(Hash32::new(bytes)))
      }
    }
    SqlType::Point => {
      let ptr = datum as *const u8;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: PostgreSQL `point` datum points to two native `f64` coordinates.
        let x = unsafe { read_unaligned(ptr.cast::<f64>()) };
        // SAFETY: The second coordinate starts eight bytes after the first.
        let y = unsafe { read_unaligned(ptr.add(8).cast::<f64>()) };
        OwnedDatum::Text(format!("({x},{y})").into())
      }
    }
    other
      if matches!(other, SqlType::AnyArray | SqlType::AnyCompatibleArray) || other.is_array() =>
    {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `ptr` points to a PG `ArrayType` constructed in active `MemoryContext`.
        OwnedDatum::Array(unsafe { owned_from_pg_array(ptr) }?)
      }
    }
    SqlType::MacAddr => {
      let ptr = datum as *const u8;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        let mut bytes = [0u8; 6];
        // SAFETY: PostgreSQL `macaddr` datum points to 6 readable bytes.
        unsafe { copy_nonoverlapping(ptr, bytes.as_mut_ptr(), 6) };
        OwnedDatum::MacAddr(bytes)
      }
    }
    SqlType::MacAddr8 => {
      let ptr = datum as *const u8;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        let mut bytes = [0u8; 8];
        // SAFETY: PostgreSQL `macaddr8` datum points to 8 readable bytes.
        unsafe { copy_nonoverlapping(ptr, bytes.as_mut_ptr(), 8) };
        OwnedDatum::MacAddr8(bytes)
      }
    }
    SqlType::Bit | SqlType::VarBit => {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `varlena*` valid during active call context.
        let bytes = unsafe { try_varlena_to_bytes(ptr) }?;
        let value = OwnedBit::from_wire(bytes.to_vec().into())
          .map_err(|err| AbiError::UnsupportedType(err.to_string()))?;
        OwnedDatum::Bit(value)
      }
    }
    SqlType::TsVector => {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `varlena*` valid during active call context.
        let bytes = unsafe { try_varlena_to_bytes(ptr) }?;
        let value = OwnedTsVector::from_wire(bytes.to_vec().into())
          .map_err(|err| AbiError::UnsupportedType(err.to_string()))?;
        OwnedDatum::TsVector(value)
      }
    }
    SqlType::TsQuery => {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `varlena*` valid during active call context.
        let bytes = unsafe { try_varlena_to_bytes(ptr) }?;
        let value = OwnedTsQuery::from_wire(bytes.to_vec().into())
          .map_err(|err| AbiError::UnsupportedType(err.to_string()))?;
        OwnedDatum::TsQuery(value)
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

//! Conversion between host [`Datum`] / [`OwnedDatum`] and PostgreSQL C-ABI [`PgDatum`] words.

use core::{
  ffi::{CStr, c_char, c_void},
  ptr::{copy_nonoverlapping, read_unaligned, write_unaligned},
  slice,
  str::from_utf8,
};

use anydb_plugin_core::{
  SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE, SQLSTATE_DATA_EXCEPTION, SQLSTATE_NUMERIC_OUT_OF_RANGE,
  try_jsonb_from_vec,
};
use anydb_spi_type::{
  Datum, Hash16, Hash32, OwnedBit, OwnedDatum, OwnedTsQuery, OwnedTsVector, SqlType, UuidBytes,
};

use super::{PG_EPOCH_UNIX_DAY, try_bytes_to_varlena, try_varlena_to_bytes};
use crate::{
  abi_type::PgDatum,
  array::{owned_from_pg_array, pg_array_from_view},
  err_table::PgDiag,
  error::{AbiError, Result},
  memctx::{try_palloc, try_palloc0},
};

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
    Datum::Date(d) => {
      let pg_day = d.checked_sub(PG_EPOCH_UNIX_DAY).ok_or_else(|| {
        AbiError::PgError(Box::new(PgDiag::new(
          SQLSTATE_NUMERIC_OUT_OF_RANGE,
          "date out of range for PostgreSQL DateADT",
        )))
      })?;
      pg_day as isize as usize
    }
    Datum::Time(t) => *t as usize,
    Datum::Float4(f) => f.to_bits() as usize,
    Datum::Float8(f) => f.to_bits() as usize,
    Datum::Text(s) => {
      if expected_ty == SqlType::Cstring {
        if s.as_bytes().contains(&0) {
          return Err(AbiError::PgError(Box::new(PgDiag::new(
            SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE,
            "cstring value cannot contain NUL byte",
          ))));
        }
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
        let mut copy_len = s.len().min(63);
        while copy_len > 0 && !s.is_char_boundary(copy_len) {
          copy_len -= 1;
        }
        // SAFETY: `ptr` owns 64 zeroed writable bytes and `copy_len <= 63`.
        unsafe { copy_nonoverlapping(s.as_ptr(), ptr, copy_len) };
        ptr as usize
      } else {
        try_bytes_to_varlena(s.as_bytes())? as usize
      }
    }
    Datum::Bytea(b) if expected_ty == SqlType::Uuid => {
      if b.len() != 16 {
        return Err(AbiError::PgError(Box::new(PgDiag::new(
          SQLSTATE_DATA_EXCEPTION,
          format!("invalid uuid bytea length: expected 16, got {}", b.len()),
        ))));
      }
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
    SqlType::Date => {
      let unix_day = (datum as i32)
        .checked_add(PG_EPOCH_UNIX_DAY)
        .ok_or_else(|| {
          AbiError::PgError(Box::new(PgDiag::new(
            SQLSTATE_NUMERIC_OUT_OF_RANGE,
            "date out of range",
          )))
        })?;
      OwnedDatum::Date(unix_day)
    }
    SqlType::Time => OwnedDatum::Time(datum as i64),
    SqlType::Float4 => OwnedDatum::Float4(f32::from_bits(datum as u32)),
    SqlType::Float8 => OwnedDatum::Float8(f64::from_bits(datum as u64)),
    SqlType::Cstring => {
      let ptr = datum as *const c_char;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: Caller guarantees `cstring` datum points to NUL-terminated memory.
        let bytes = unsafe { CStr::from_ptr(ptr) }.to_bytes();
        let text = from_utf8(bytes).map_err(|_| {
          AbiError::PgError(Box::new(PgDiag::new(
            SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE,
            "invalid byte sequence for encoding \"UTF8\"",
          )))
        })?;
        OwnedDatum::Text(text.into())
      }
    }
    SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Json => {
      let ptr = datum as *const c_void;
      if ptr.is_null() {
        OwnedDatum::Null
      } else {
        // SAFETY: `varlena*` valid during active call context.
        let bytes = unsafe { try_varlena_to_bytes(ptr) }?;
        let text = from_utf8(bytes).map_err(|_| {
          AbiError::PgError(Box::new(PgDiag::new(
            SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE,
            "invalid byte sequence for encoding \"UTF8\"",
          )))
        })?;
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
        let text = from_utf8(&raw[..end]).map_err(|_| {
          AbiError::PgError(Box::new(PgDiag::new(
            SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE,
            "invalid byte sequence for encoding \"UTF8\"",
          )))
        })?;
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

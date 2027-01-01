//! PostgreSQL 19 `ArrayType` marshaling (`construct_array`, `deconstruct_array`, `array_iterate`).
//!
//! The module root owns the on-disk layout, the element layout table and the
//! `SqlArray` conversions shared by the build and scan halves.

use core::{
  ffi::{c_int, c_void},
  ptr::{null_mut, read_unaligned},
};

use anydb_plugin_core::{SQLSTATE_DATA_EXCEPTION, SqlArray, SqlArrayRef};
use anydb_spi_type::{ArrayRef, OwnedArray, OwnedDatum, SqlType};

use crate::{
  abi_type::{PgDatum, PgOid},
  err_table::PgDiag,
  error::{AbiError, Result},
  oid_map::{Oid, OidMap},
  varlena::{owned_to_pg_datum, pg_datum_to_owned},
};

pub(crate) mod build;
pub(crate) mod scan;

/// PostgreSQL `MaxAllocSize`: the largest single `palloc` request (`1 GiB - 1`).
pub const MAX_ALLOC_SIZE: usize = 0x3fff_ffff;

/// Mirrors PostgreSQL `ArrayType` fixed header (`utils/array.h`).
/// Followed in memory by `dims[ndim]` (`c_int`), `lbound[ndim]` (`c_int`), optional null bitmap,
/// and aligned payload elements.
#[repr(C)]
pub struct PgArrayHeader {
  /// 4-byte `varlena` length tag (`total_len << 2`).
  pub vl_len_: i32,
  /// Number of dimensions (`0` for empty array).
  pub ndim: i32,
  /// Byte offset from start of `ArrayType` to payload (after the null bitmap).
  pub dataoffset: i32,
  /// Element type OID (`INT4OID = 23`, `TEXTOID = 25`, ...).
  pub elemtype: PgOid,
}

/// Size of the fixed `ArrayType` header.
pub const ARR_HDR_LEN: usize = size_of::<PgArrayHeader>();

/// Aligns `val` up to `align`, returning `None` instead of overflowing.
#[inline]
pub(super) fn align_up(val: usize, align: usize) -> Option<usize> {
  if align <= 1 {
    return Some(val);
  }
  val.checked_add(align - 1).map(|sum| sum & !(align - 1))
}

/// Returns `(typlen, typbyval, typalign)` for PostgreSQL built-in element types.
///
/// OIDs outside the supported built-in set return `UnsupportedType` instead of
/// guessing a varlena layout, because a by-value or fixed-length datum would
/// otherwise be dereferenced as a pointer.
pub(super) fn builtin_elem_layout(elmtype: PgOid) -> Result<(i16, bool, u8)> {
  Ok(match elmtype {
    OidMap::BOOL => (1, true, b'c'),
    OidMap::INT2 => (2, true, b's'),
    OidMap::INT4 | OidMap::OID | OidMap::FLOAT4 => (4, true, b'i'),
    OidMap::INT8 | OidMap::FLOAT8 => (8, true, b'd'),
    OidMap::TEXT | OidMap::VARCHAR | OidMap::BPCHAR | OidMap::BYTEA => (-1, false, b'i'),
    // `name` is a fixed 64-byte `NameData`, not a varlena.
    OidMap::NAME => (64, false, b'c'),
    _ => {
      return Err(AbiError::UnsupportedType(format!(
        "unsupported PG ArrayType element OID {elmtype}"
      )));
    }
  })
}

/// Converts a PostgreSQL `typalign` tag into a byte alignment.
pub(super) fn pg_align_byte(ty: u8) -> usize {
  match ty {
    b'd' => 8,
    b'i' => 4,
    b's' => 2,
    _ => 1,
  }
}

/// Allocates a PostgreSQL `ArrayType*` from a borrowed [`ArrayRef`] in the active `MemoryContext`.
pub fn pg_array_from_view(arr: ArrayRef<'_>) -> Result<*mut c_void> {
  let Some(r) = SqlArrayRef::from_ref(arr) else {
    return Err(AbiError::UnsupportedType(String::from(
      "invalid packed array header",
    )));
  };
  let elem_oid = OidMap::oid(r.elem_type()).0;
  let elem_ty = OidMap::from_oid(Oid(elem_oid))
    .ok_or_else(|| AbiError::UnsupportedType(format!("unknown array element OID {elem_oid}")))?;
  let (elmlen, elmbyval, elmalign) = builtin_elem_layout(elem_oid)?;
  let len = r.len();
  if len == 0 {
    // SAFETY: Constructs empty PG `ArrayType` in current `MemoryContext`.
    return Ok(unsafe { build::construct_empty_array(elem_oid) });
  }
  let mut datum_li = Vec::with_capacity(len);
  let mut null_li = Vec::with_capacity(len);
  for idx in 0..len {
    if r.is_null(idx) {
      datum_li.push(0usize);
      null_li.push(true);
    } else if let Some(raw) = r.raw_elem_slice(idx) {
      let owned = match elem_ty {
        SqlType::Bool => OwnedDatum::Bool(
          raw.first().copied().ok_or_else(|| {
            AbiError::UnsupportedType(String::from("empty bool array element payload"))
          })?
            != 0,
        ),
        SqlType::Int2 if raw.len() >= 2 => OwnedDatum::Int2(i16::from_le_bytes([raw[0], raw[1]])),
        SqlType::Int4 if raw.len() >= 4 => {
          OwnedDatum::Int4(i32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]))
        }
        SqlType::Oid if raw.len() >= 4 => {
          OwnedDatum::Oid(u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]))
        }
        SqlType::Int8 if raw.len() >= 8 => OwnedDatum::Int8(i64::from_le_bytes([
          raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
        ])),
        SqlType::Float4 if raw.len() >= 4 => {
          OwnedDatum::Float4(f32::from_bits(u32::from_le_bytes([
            raw[0], raw[1], raw[2], raw[3],
          ])))
        }
        SqlType::Float8 if raw.len() >= 8 => {
          OwnedDatum::Float8(f64::from_bits(u64::from_le_bytes([
            raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
          ])))
        }
        SqlType::Bytea => OwnedDatum::Bytea(raw.to_vec().into()),
        SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Name => {
          OwnedDatum::Text(String::from_utf8_lossy(raw).into_owned().into())
        }
        other => {
          return Err(AbiError::UnsupportedType(format!(
            "unsupported array element SQL type {}",
            other.name()
          )));
        }
      };
      let (d, isnull) = owned_to_pg_datum(&owned, elem_ty)?;
      datum_li.push(d);
      null_li.push(isnull);
    } else {
      datum_li.push(0);
      null_li.push(true);
    }
  }
  let nelems = c_int::try_from(len)
    .map_err(|_| AbiError::Memory(String::from("array length exceeds c_int::MAX")))?;
  // SAFETY: Passes valid temporary arrays of datums and null flags to the internal builder.
  unsafe {
    build::construct_array_inner(&build::ArraySpec {
      elems: datum_li.as_ptr(),
      nulls: null_li.as_ptr(),
      nelems,
      elmtype: elem_oid,
      elmlen,
      elmbyval,
      elmalign,
    })
  }
}

/// Converts a PostgreSQL `ArrayType*` pointer into [`OwnedArray`].
///
/// # Safety
/// `ptr` must point to a valid PG `ArrayType`.
pub unsafe fn owned_from_pg_array(ptr: *const c_void) -> Result<OwnedArray> {
  if ptr.is_null() {
    return SqlArray::try_empty(SqlType::Text)
      .map_err(|e| AbiError::UnsupportedType(e.to_string()));
  }
  // SAFETY: Reads fixed PG `ArrayType` header.
  let hdr = unsafe { read_unaligned(ptr.cast::<PgArrayHeader>()) };
  let elem_oid = hdr.elemtype;
  let elem_ty = OidMap::from_oid(Oid(elem_oid))
    .ok_or_else(|| AbiError::UnsupportedType(format!("unknown array element OID {elem_oid}")))?;
  if hdr.ndim < 0 {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_DATA_EXCEPTION,
      format!("corrupt PG ArrayType: negative ndim {}", hdr.ndim),
    ))));
  }
  let (elmlen, elmbyval, elmalign) = builtin_elem_layout(elem_oid)?;
  if hdr.ndim == 0 {
    if hdr.dataoffset != 0 {
      return Err(AbiError::PgError(Box::new(PgDiag::new(
        SQLSTATE_DATA_EXCEPTION,
        format!(
          "corrupt PG ArrayType: zero-dimensional array has non-zero dataoffset {}",
          hdr.dataoffset
        ),
      ))));
    }
    return SqlArray::try_empty(elem_ty).map_err(|e| AbiError::UnsupportedType(e.to_string()));
  }
  let mut elems_ptr: *mut PgDatum = null_mut();
  let mut nulls_ptr: *mut bool = null_mut();
  let mut nelems: c_int = 0;
  let req = scan::DeconstructArrayReq {
    array: ptr.cast_mut(),
    elmtype: elem_oid,
    elmlen,
    elmbyval,
    elmalign,
    elemsp: &raw mut elems_ptr,
    nullsp: &raw mut nulls_ptr,
    nelemsp: &raw mut nelems,
  };
  // SAFETY: Extracts flat element arrays using `deconstruct_array_impl`.
  unsafe { scan::deconstruct_array_impl(&req) }?;
  let Ok(count) = usize::try_from(nelems) else {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_DATA_EXCEPTION,
      format!("corrupt PG ArrayType: negative element count {nelems}"),
    ))));
  };
  if count == 0 {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_DATA_EXCEPTION,
      String::from("corrupt PG ArrayType: non-zero ndim produced zero elements"),
    ))));
  }
  if elems_ptr.is_null() {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_DATA_EXCEPTION,
      String::from("corrupt PG ArrayType: null element buffer for non-empty array"),
    ))));
  }
  let mut owned_li = Vec::with_capacity(count);
  for i in 0..count {
    // SAFETY: Reads extracted `i`-th datum and null bit within `0..count`.
    let d = unsafe { *elems_ptr.add(i) };
    // SAFETY: `nulls_ptr` is non-null whenever `nelems > 0`.
    let isnull = !nulls_ptr.is_null() && unsafe { *nulls_ptr.add(i) };
    // SAFETY: `d` remains valid inside the active call memory context.
    let val = unsafe { pg_datum_to_owned(d, isnull, elem_ty) }?;
    owned_li.push(val);
  }
  SqlArray::from_owned_slice(elem_ty, &owned_li)
    .map_err(|e| AbiError::UnsupportedType(e.to_string()))
}

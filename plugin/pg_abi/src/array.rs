//! PostgreSQL 19 `ArrayType` marshaling (`construct_array`, `deconstruct_array`, `array_iterate`).
//!
//! The module root owns the on-disk layout, the element layout table and the
//! `SqlArray` conversions shared by the build and scan halves.

use core::{
  ffi::{c_int, c_void},
  ptr::{null_mut, read_unaligned},
  str::from_utf8,
};

use anydb_plugin_core::{
  SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE, SQLSTATE_DATA_EXCEPTION, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SqlArray, SqlArrayRef,
};
use anydb_spi_type::{ArrayRef, OwnedArray, OwnedDatum, SqlType};

use crate::{
  abi_type::{MAXIMUM_ALIGNOF, PgDatum, PgOid},
  err_table::PgDiag,
  error::{AbiError, Result},
  oid_map::{Oid, OidMap},
  varlena::{owned_to_pg_datum, pg_datum_to_owned},
};

pub(crate) mod build;
pub(crate) mod scan;

/// PostgreSQL `MaxAllocSize`: the largest single `palloc` request (`1 GiB - 1`).
pub const MAX_ALLOC_SIZE: usize = 0x3fff_ffff;
/// PostgreSQL `MAXDIM`: maximum allowed array dimensionality.
pub const MAX_ARRAY_DIM: usize = 6;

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

/// Validated `ArrayType` header and layout bounds checked against `vl_len_`.
pub(crate) struct ValidatedArrayHeader {
  pub(crate) total_len: usize,
  pub(crate) ndim: usize,
  pub(crate) nelems: usize,
  pub(crate) nelems_c_int: c_int,
  pub(crate) bitmap_offset: usize,
  pub(crate) dataoffset: usize,
  pub(crate) has_null: bool,
  pub(crate) elemtype: PgOid,
}

fn array_data_err(msg: impl Into<String>) -> AbiError {
  AbiError::PgError(Box::new(PgDiag::new(SQLSTATE_DATA_EXCEPTION, msg)))
}

fn array_limit_err(msg: impl Into<String>) -> AbiError {
  AbiError::PgError(Box::new(PgDiag::new(SQLSTATE_PROGRAM_LIMIT_EXCEEDED, msg)))
}

/// Validates a PostgreSQL `ArrayType` header, dimension counts, null bitmap bounds,
/// and `dataoffset` against the `vl_len_` total byte length.
///
/// # Safety
/// `array` must be non-null and point to at least `ARR_HDR_LEN` readable bytes (and at
/// least `total_len` bytes when the `vl_len_` header is well-formed).
pub(crate) unsafe fn validate_array_header(array: *const c_void) -> Result<ValidatedArrayHeader> {
  // SAFETY: Caller guarantees `array` holds at least `ARR_HDR_LEN` readable bytes.
  let hdr = unsafe { read_unaligned(array.cast::<PgArrayHeader>()) };
  let vl_raw = hdr.vl_len_.cast_unsigned();
  if (vl_raw & 0x03) != 0 {
    return Err(array_data_err(
      "corrupt ArrayType header: compressed or short varlena header is invalid",
    ));
  }
  let total_len = ((vl_raw >> 2) & 0x3FFF_FFFF) as usize;
  if !(ARR_HDR_LEN..=MAX_ALLOC_SIZE).contains(&total_len) {
    return Err(array_data_err(format!(
      "corrupt ArrayType header: invalid total length {total_len}"
    )));
  }
  if hdr.ndim < 0 {
    return Err(array_data_err(format!(
      "corrupt ArrayType header: negative ndim {}",
      hdr.ndim
    )));
  }
  let ndim = hdr.ndim as usize;
  if ndim > MAX_ARRAY_DIM {
    return Err(array_limit_err(format!(
      "number of array dimensions ({ndim}) exceeds maximum allowed ({MAX_ARRAY_DIM})"
    )));
  }
  if ndim == 0 {
    if hdr.dataoffset != 0 {
      return Err(array_data_err(format!(
        "corrupt ArrayType header: zero-dimensional array has non-zero dataoffset {}",
        hdr.dataoffset
      )));
    }
    return Ok(ValidatedArrayHeader {
      total_len,
      ndim: 0,
      nelems: 0,
      nelems_c_int: 0,
      bitmap_offset: ARR_HDR_LEN,
      dataoffset: ARR_HDR_LEN,
      has_null: false,
      elemtype: hdr.elemtype,
    });
  }
  let Some(ndim_bytes) = ndim.checked_mul(8) else {
    return Err(array_limit_err("array dimension table overflow"));
  };
  let Some(bitmap_offset) = ARR_HDR_LEN.checked_add(ndim_bytes) else {
    return Err(array_limit_err("array bitmap offset overflow"));
  };
  if bitmap_offset > total_len {
    return Err(array_data_err(format!(
      "corrupt ArrayType header: dimension table ({bitmap_offset} bytes) exceeds total length {total_len}"
    )));
  }
  let base = array.cast::<u8>();
  let mut nelems = 1usize;
  for d in 0..ndim {
    let offset = ARR_HDR_LEN + d * 4;
    // SAFETY: `offset + 4 <= bitmap_offset <= total_len`.
    let dim_val = unsafe { read_unaligned(base.add(offset).cast::<i32>()) };
    let Ok(dim_usize) = usize::try_from(dim_val) else {
      return Err(array_data_err(format!(
        "corrupt ArrayType header: negative dimension {dim_val}"
      )));
    };
    let Some(next) = nelems.checked_mul(dim_usize) else {
      return Err(array_limit_err("array element count overflow"));
    };
    nelems = next;
  }
  let Ok(nelems_c_int) = c_int::try_from(nelems) else {
    return Err(array_limit_err("array element count exceeds c_int::MAX"));
  };
  if hdr.dataoffset < 0 {
    return Err(array_data_err(format!(
      "corrupt ArrayType header: negative dataoffset {}",
      hdr.dataoffset
    )));
  }
  let has_null = hdr.dataoffset != 0;
  let dataoffset = if has_null {
    let data_off = hdr.dataoffset as usize;
    if data_off < bitmap_offset {
      return Err(array_data_err(format!(
        "corrupt ArrayType header: dataoffset {data_off} precedes bitmap offset {bitmap_offset}"
      )));
    }
    let bitmap_len = nelems.div_ceil(8);
    let Some(bitmap_end) = bitmap_offset.checked_add(bitmap_len) else {
      return Err(array_limit_err("array null bitmap overflow"));
    };
    if bitmap_end > data_off {
      return Err(array_data_err(format!(
        "corrupt ArrayType header: null bitmap end {bitmap_end} exceeds dataoffset {data_off}"
      )));
    }
    data_off
  } else {
    let Some(aligned) = align_up(bitmap_offset, MAXIMUM_ALIGNOF) else {
      return Err(array_limit_err("array payload offset overflow"));
    };
    aligned
  };
  if dataoffset > total_len {
    return Err(array_data_err(format!(
      "corrupt ArrayType header: dataoffset {dataoffset} exceeds total length {total_len}"
    )));
  }
  Ok(ValidatedArrayHeader {
    total_len,
    ndim,
    nelems,
    nelems_c_int,
    bitmap_offset,
    dataoffset,
    has_null,
    elemtype: hdr.elemtype,
  })
}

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
          let text = from_utf8(raw).map_err(|_| {
            AbiError::PgError(Box::new(PgDiag::new(
              SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE,
              "invalid byte sequence for encoding \"UTF8\"",
            )))
          })?;
          OwnedDatum::Text(text.to_owned().into())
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
  // SAFETY: Caller contract guarantees `ptr` points to a readable PG `ArrayType`.
  let hdr = unsafe { validate_array_header(ptr) }?;
  let elem_oid = hdr.elemtype;
  let elem_ty = OidMap::from_oid(Oid(elem_oid))
    .ok_or_else(|| AbiError::UnsupportedType(format!("unknown array element OID {elem_oid}")))?;
  let (elmlen, elmbyval, elmalign) = builtin_elem_layout(elem_oid)?;
  if hdr.ndim == 0 {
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

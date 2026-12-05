//! PostgreSQL 19 `ArrayType` marshaling (`construct_array`, `deconstruct_array`, `array_iterate`).

use core::{
  ffi::{CStr, c_char, c_int, c_void},
  ptr::{copy_nonoverlapping, null, null_mut, read_unaligned, write_bytes, write_unaligned},
  slice,
};

use anydb_base::{Oid, OwnedDatum, SqlArray, SqlType};
use anydb_pg_err::OidMap;

use crate::{
  abi_type::{PgDatum, PgOid, maxalign},
  error::{AbiError, Result},
  memctx::{palloc, palloc0},
  varlena::{VARHDRSZ, bytes_to_varlena, owned_to_pg_datum, pg_datum_to_owned, varlena_to_bytes},
};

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

#[inline]
const fn align_up(val: usize, align: usize) -> usize {
  if align <= 1 {
    return val;
  }
  (val + align - 1) & !(align - 1)
}

/// Returns `(typlen, typbyval, typalign)` for PostgreSQL built-in element types.
fn builtin_elem_layout(elmtype: PgOid) -> Option<(i16, bool, u8)> {
  Some(match elmtype {
    OidMap::BOOL => (1, true, b'c'),
    OidMap::INT2 => (2, true, b's'),
    OidMap::INT4 | OidMap::OID | OidMap::FLOAT4 => (4, true, b'i'),
    OidMap::INT8 | OidMap::FLOAT8 => (8, true, b'd'),
    OidMap::TEXT | OidMap::VARCHAR | OidMap::BPCHAR | OidMap::BYTEA => (-1, false, b'i'),
    // `name` is a fixed 64-byte `NameData`, not a varlena.
    OidMap::NAME => (64, false, b'c'),
    _ => return None,
  })
}

fn pg_align_byte(ty: u8) -> usize {
  match ty {
    b'd' => 8,
    b'i' => 4,
    b's' => 2,
    _ => 1,
  }
}

/// Allocates a PostgreSQL `ArrayType*` representing `arr` in the active `MemoryContext`.
pub fn pg_array_from_owned(arr: &SqlArray) -> Result<*mut c_void> {
  let r = arr.as_ref();
  let elem_oid = OidMap::oid(r.elem_type()).0;
  let elem_ty = OidMap::from_oid(Oid(elem_oid))
    .ok_or_else(|| AbiError::UnsupportedType(format!("unknown array element OID {elem_oid}")))?;
  let Some((elmlen, elmbyval, elmalign)) = builtin_elem_layout(elem_oid) else {
    return Err(AbiError::UnsupportedType(format!(
      "unsupported PG ArrayType element OID {elem_oid}"
    )));
  };
  let len = r.len();
  if len == 0 {
    // SAFETY: Constructs empty PG `ArrayType` in current `MemoryContext`.
    return Ok(unsafe { construct_empty_array(elem_oid) });
  }
  let mut datum_li = Vec::with_capacity(len);
  let mut null_li = Vec::with_capacity(len);
  for idx in 0..len {
    if r.is_null(idx) {
      datum_li.push(0usize);
      null_li.push(true);
    } else if let Some(raw) = r.raw_elem_slice(idx) {
      let owned = match elem_ty {
        SqlType::Bool => OwnedDatum::Bool(raw.first().copied().unwrap_or(0) != 0),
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
        SqlType::Name => OwnedDatum::Text(String::from_utf8_lossy(raw).into_owned().into()),
        _ => OwnedDatum::Text(String::from_utf8_lossy(raw).into_owned().into()),
      };
      let (d, isnull) = owned_to_pg_datum(&owned, elem_ty)?;
      datum_li.push(d);
      null_li.push(isnull);
    } else {
      datum_li.push(0);
      null_li.push(true);
    }
  }
  // SAFETY: Passes valid temporary arrays of datums and null flags to the internal builder.
  let arr = unsafe {
    construct_array_inner(&ArraySpec {
      elems: datum_li.as_ptr(),
      nulls: null_li.as_ptr(),
      nelems: len as c_int,
      elmtype: elem_oid,
      elmlen,
      elmbyval,
      elmalign,
    })
  };
  if arr.is_null() {
    return Err(AbiError::UnsupportedType(String::from(
      "array allocation exceeded PostgreSQL MaxAllocSize",
    )));
  }
  Ok(arr)
}

/// Converts a PostgreSQL `ArrayType*` pointer into [`SqlArray`].
///
/// # Safety
/// `ptr` must point to a valid PG `ArrayType`.
pub unsafe fn owned_from_pg_array(ptr: *const c_void) -> Result<SqlArray> {
  if ptr.is_null() {
    return Ok(SqlArray::empty(SqlType::Text));
  }
  // SAFETY: Reads fixed PG `ArrayType` header.
  let hdr = unsafe { read_unaligned(ptr.cast::<PgArrayHeader>()) };
  let elem_oid = hdr.elemtype;
  let elem_ty = OidMap::from_oid(Oid(elem_oid)).unwrap_or(SqlType::Text);
  if hdr.ndim <= 0 {
    return Ok(SqlArray::empty(elem_ty));
  }
  let (elmlen, elmbyval, elmalign) = builtin_elem_layout(elem_oid).ok_or_else(|| {
    AbiError::UnsupportedType(format!("unsupported PG ArrayType element OID {elem_oid}"))
  })?;
  let mut elems_ptr: *mut PgDatum = null_mut();
  let mut nulls_ptr: *mut bool = null_mut();
  let mut nelems: c_int = 0;
  let req = DeconstructArrayReq {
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
  unsafe { deconstruct_array_impl(&req) };
  let count = usize::try_from(nelems).unwrap_or(0);
  if count == 0 || elems_ptr.is_null() {
    return Ok(SqlArray::empty(elem_ty));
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

/// Exported PostgreSQL `construct_empty_array`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "construct_empty_array")]
pub unsafe extern "C" fn construct_empty_array(elmtype: PgOid) -> *mut c_void {
  // SAFETY: Allocates zero-dimensional PG `ArrayType` header.
  let ptr = unsafe { palloc0(ARR_HDR_LEN).cast::<PgArrayHeader>() };
  if ptr.is_null() {
    return null_mut();
  }
  // SAFETY: `ptr` holds `ARR_HDR_LEN` writable bytes.
  unsafe {
    write_unaligned(
      ptr,
      PgArrayHeader {
        vl_len_: ((ARR_HDR_LEN as i32) << 2),
        ndim: 0,
        dataoffset: 0,
        elemtype: elmtype,
      },
    );
  }
  ptr.cast::<c_void>()
}

/// C ABI argument struct for the `construct_array` trampoline.
#[repr(C)]
pub struct CConstructArrayReq {
  elems: *mut PgDatum,
  nelems: c_int,
  elmtype: PgOid,
  elmlen: i16,
  elmbyval: bool,
  elmalign: u8,
}

/// C ABI argument struct for the `construct_md_array` trampoline.
#[repr(C)]
pub struct CConstructMdArrayReq {
  elems: *mut PgDatum,
  nulls: *mut bool,
  ndims: c_int,
  dims: *mut c_int,
  lbs: *mut c_int,
  elmtype: PgOid,
  elmlen: i16,
  elmbyval: bool,
  elmalign: u8,
}

/// Packed C ABI argument struct for `deconstruct_array`.
#[repr(C)]
pub struct DeconstructArrayReq {
  array: *mut c_void,
  elmtype: PgOid,
  elmlen: i16,
  elmbyval: bool,
  elmalign: u8,
  elemsp: *mut *mut PgDatum,
  nullsp: *mut *mut bool,
  nelemsp: *mut c_int,
}

/// Inputs for a one-dimensional `ArrayType` construction.
#[derive(Clone, Copy)]
struct ArraySpec {
  elems: *const PgDatum,
  nulls: *const bool,
  nelems: c_int,
  elmtype: PgOid,
  elmlen: i16,
  elmbyval: bool,
  elmalign: u8,
}

/// Builds a one-dimensional `ArrayType` from caller-supplied datums and an optional null bitmap.
///
/// # Safety
/// `spec.elems` must reference `spec.nelems` datums; `spec.nulls` may be null or reference the
/// same number of flags.
unsafe fn construct_array_inner(spec: &ArraySpec) -> *mut c_void {
  let ArraySpec {
    elems,
    nulls,
    nelems,
    elmtype,
    elmlen,
    elmbyval,
    elmalign,
  } = *spec;
  let n = usize::try_from(nelems).unwrap_or(0);
  if n == 0 {
    // SAFETY: Returns empty 0-D array for zero elements.
    return unsafe { construct_empty_array(elmtype) };
  }
  let align = pg_align_byte(elmalign);
  let mut has_null = false;
  if !nulls.is_null() {
    for i in 0..n {
      // SAFETY: Caller guarantees `nulls` has `n` entries.
      if unsafe { *nulls.add(i) } {
        has_null = true;
        break;
      }
    }
  }
  let dims_offset = ARR_HDR_LEN;
  let bitmap_offset = dims_offset + 8;
  let bitmap_bytes = if has_null { n.div_ceil(8) } else { 0 };
  // Array payload always starts on a MAXALIGN boundary (`utils/array.h`).
  let data_start = maxalign(bitmap_offset + bitmap_bytes);

  let mut payload_len = 0usize;
  for i in 0..n {
    // SAFETY: Caller guarantees `nulls` (if present) and `elems` hold `n` items.
    let isnull = !nulls.is_null() && unsafe { *nulls.add(i) };
    if isnull {
      continue;
    }
    payload_len = align_up(payload_len, align);
    if elmlen > 0 {
      payload_len = payload_len.saturating_add(elmlen as usize);
    } else if elmlen == -1 {
      // SAFETY: Reads `varlena*` length from `elems[i]`.
      let raw = unsafe { varlena_to_bytes((*elems.add(i)) as *const c_void) };
      payload_len = payload_len.saturating_add(VARHDRSZ + raw.len());
    } else {
      payload_len = payload_len.saturating_add(16);
    }
  }

  let Some(total) = data_start.checked_add(payload_len) else {
    return null_mut();
  };
  if total > MAX_ALLOC_SIZE {
    return null_mut();
  }
  // SAFETY: Allocates full `ArrayType` buffer in current `MemoryContext`.
  let base = unsafe { palloc0(total).cast::<u8>() };
  if base.is_null() {
    return null_mut();
  }
  let hdr = PgArrayHeader {
    vl_len_: ((total as i32) << 2),
    ndim: 1,
    dataoffset: if has_null { data_start as i32 } else { 0 },
    elemtype: elmtype,
  };
  // SAFETY: Writes header, dim[0], lbound[0], null bitmap, and payload within `total` bytes.
  unsafe {
    write_unaligned(base.cast::<PgArrayHeader>(), hdr);
    write_unaligned(base.add(dims_offset).cast::<i32>(), nelems);
    write_unaligned(base.add(dims_offset + 4).cast::<i32>(), 1);
    if has_null {
      let bmap = slice::from_raw_parts_mut(base.add(bitmap_offset), bitmap_bytes);
      bmap.fill(0);
      for i in 0..n {
        if !*nulls.add(i) {
          bmap[i >> 3] |= 1 << (i & 7);
        }
      }
    }
    let mut cursor = data_start;
    for i in 0..n {
      let isnull = !nulls.is_null() && *nulls.add(i);
      if isnull {
        continue;
      }
      cursor = align_up(cursor, align);
      let d = *elems.add(i);
      if elmlen > 0 {
        let sz = elmlen as usize;
        if elmbyval {
          let bytes = d.to_le_bytes();
          copy_nonoverlapping(bytes.as_ptr(), base.add(cursor), sz.min(size_of::<usize>()));
        } else if d != 0 {
          copy_nonoverlapping(d as *const u8, base.add(cursor), sz);
        }
        cursor += sz;
      } else if elmlen == -1 {
        let raw = varlena_to_bytes(d as *const c_void);
        let vlen = VARHDRSZ + raw.len();
        let vhdr = ((vlen as u32) << 2).to_le_bytes();
        copy_nonoverlapping(vhdr.as_ptr(), base.add(cursor), VARHDRSZ);
        if !raw.is_empty() {
          copy_nonoverlapping(raw.as_ptr(), base.add(cursor + VARHDRSZ), raw.len());
        }
        cursor += vlen;
      } else if elmlen == -2 {
        // cstring element stored inline.
        let cstr = CStr::from_ptr(d as *const c_char);
        let bytes = cstr.to_bytes_with_nul();
        copy_nonoverlapping(bytes.as_ptr(), base.add(cursor), bytes.len());
        cursor += bytes.len();
      }
    }
  }
  base.cast::<c_void>()
}

/// Builds a multi-dimensional `ArrayType` from caller-supplied dimensions and datums.
///
/// # Safety
/// `dims`/`lbs` must reference `ndims` values; `elems`/`nulls` must hold the product of `dims`.
unsafe fn construct_md_array_inner(req: &CConstructMdArrayReq) -> *mut c_void {
  let ndims = usize::try_from(req.ndims).unwrap_or(0);
  if ndims == 0 {
    // SAFETY: Empty-array construction only touches the current MemoryContext.
    return unsafe { construct_empty_array(req.elmtype) };
  }
  let mut nelem_cnt = 1usize;
  for idx in 0..ndims {
    // SAFETY: `req.dims` references `ndims` readable values.
    let dim = unsafe { *req.dims.add(idx) };
    let Ok(dim) = usize::try_from(dim) else {
      return null_mut();
    };
    nelem_cnt = nelem_cnt.saturating_mul(dim);
  }
  if ndims == 1 {
    // SAFETY: `req.elems`/`req.nulls` hold the product of `dims`.
    return unsafe {
      construct_array_inner(&ArraySpec {
        elems: req.elems,
        nulls: req.nulls,
        nelems: c_int::try_from(nelem_cnt).unwrap_or(c_int::MAX),
        elmtype: req.elmtype,
        elmlen: req.elmlen,
        elmbyval: req.elmbyval,
        elmalign: req.elmalign,
      })
    };
  }
  // Multi-dimensional layout: header, dims[ndims], lbs[ndims], bitmap, MAXALIGN payload.
  let align = pg_align_byte(req.elmalign);
  let mut has_null = false;
  if !req.nulls.is_null() {
    for i in 0..nelem_cnt {
      // SAFETY: The null bitmap references `nelem_cnt` flags.
      if unsafe { *req.nulls.add(i) } {
        has_null = true;
        break;
      }
    }
  }
  let dims_offset = ARR_HDR_LEN;
  let lbs_offset = dims_offset + ndims * 4;
  let bitmap_offset = lbs_offset + ndims * 4;
  let bitmap_bytes = if has_null { nelem_cnt.div_ceil(8) } else { 0 };
  let data_start = maxalign(bitmap_offset + bitmap_bytes);
  let mut payload_len = 0usize;
  for i in 0..nelem_cnt {
    // SAFETY: The null bitmap references `nelem_cnt` flags when present.
    let isnull = !req.nulls.is_null() && unsafe { *req.nulls.add(i) };
    if isnull {
      continue;
    }
    payload_len = align_up(payload_len, align);
    payload_len = if req.elmlen > 0 {
      payload_len.saturating_add(req.elmlen as usize)
    } else if req.elmlen == -1 {
      // SAFETY: `elems[i]` is a valid varlena pointer.
      let raw = unsafe { varlena_to_bytes(*req.elems.add(i) as *const c_void) };
      payload_len.saturating_add(VARHDRSZ + raw.len())
    } else {
      payload_len.saturating_add(16)
    };
  }
  let Some(total) = data_start.checked_add(payload_len) else {
    return null_mut();
  };
  if total > MAX_ALLOC_SIZE {
    return null_mut();
  }
  // SAFETY: Allocates the array payload in the current MemoryContext.
  let base = unsafe { palloc0(total).cast::<u8>() };
  if base.is_null() {
    return null_mut();
  }
  // SAFETY: Writes the header/dims/lbs/bitmap/payload inside `total` bytes.
  unsafe {
    write_unaligned(
      base.cast::<PgArrayHeader>(),
      PgArrayHeader {
        vl_len_: ((total as i32) << 2),
        ndim: req.ndims,
        dataoffset: if has_null { data_start as i32 } else { 0 },
        elemtype: req.elmtype,
      },
    );
    copy_nonoverlapping(req.dims.cast::<u8>(), base.add(dims_offset), ndims * 4);
    copy_nonoverlapping(req.lbs.cast::<u8>(), base.add(lbs_offset), ndims * 4);
    if has_null {
      let bmap = slice::from_raw_parts_mut(base.add(bitmap_offset), bitmap_bytes);
      bmap.fill(0);
      for i in 0..nelem_cnt {
        if !*req.nulls.add(i) {
          bmap[i >> 3] |= 1 << (i & 7);
        }
      }
    }
    let mut cursor = data_start;
    for i in 0..nelem_cnt {
      let isnull = !req.nulls.is_null() && *req.nulls.add(i);
      if isnull {
        continue;
      }
      cursor = align_up(cursor, align);
      let d = *req.elems.add(i);
      if req.elmlen > 0 {
        let sz = req.elmlen as usize;
        if req.elmbyval {
          let bytes = d.to_le_bytes();
          copy_nonoverlapping(bytes.as_ptr(), base.add(cursor), sz.min(size_of::<usize>()));
        } else if d != 0 {
          copy_nonoverlapping(d as *const u8, base.add(cursor), sz);
        }
        cursor += sz;
      } else if req.elmlen == -1 {
        let raw = varlena_to_bytes(d as *const c_void);
        let vlen = VARHDRSZ + raw.len();
        let vhdr = ((vlen as u32) << 2).to_le_bytes();
        copy_nonoverlapping(vhdr.as_ptr(), base.add(cursor), VARHDRSZ);
        if !raw.is_empty() {
          copy_nonoverlapping(raw.as_ptr(), base.add(cursor + VARHDRSZ), raw.len());
        }
        cursor += vlen;
      }
    }
  }
  base.cast::<c_void>()
}

unsafe fn deconstruct_array_impl(req: &DeconstructArrayReq) {
  if req.array.is_null() {
    if !req.nelemsp.is_null() {
      // SAFETY: Valid output pointer.
      unsafe { *req.nelemsp = 0 };
    }
    return;
  }
  // SAFETY: Reads PG `ArrayType` header.
  let hdr = unsafe { read_unaligned(req.array.cast::<PgArrayHeader>()) };
  if hdr.ndim <= 0 {
    if !req.nelemsp.is_null() {
      // SAFETY: Valid output pointer.
      unsafe { *req.nelemsp = 0 };
    }
    if !req.elemsp.is_null() {
      // SAFETY: Valid output pointer.
      unsafe { *req.elemsp = null_mut() };
    }
    if !req.nullsp.is_null() {
      // SAFETY: Valid output pointer.
      unsafe { *req.nullsp = null_mut() };
    }
    return;
  }
  let ndim = hdr.ndim as usize;
  let base = req.array.cast::<u8>();
  let mut nelems = 1usize;
  for d in 0..ndim {
    // SAFETY: Reads dimension `d` count immediately following `PgArrayHeader`.
    let dim_val = unsafe { read_unaligned(base.add(ARR_HDR_LEN + d * 4).cast::<i32>()) };
    nelems = nelems.saturating_mul(usize::try_from(dim_val).unwrap_or(0));
  }
  let has_null = hdr.dataoffset != 0;
  let align = pg_align_byte(req.elmalign);
  let bitmap_offset = ARR_HDR_LEN + ndim * 8;
  let mut cursor = if has_null {
    hdr.dataoffset as usize
  } else {
    maxalign(bitmap_offset)
  };
  // SAFETY: Allocates output arrays in active `MemoryContext`.
  let out_elems = unsafe { palloc0(nelems.max(1) * size_of::<PgDatum>()).cast::<PgDatum>() };
  let out_nulls = if req.nullsp.is_null() {
    null_mut()
  } else {
    // SAFETY: Allocates output null flags in active `MemoryContext`.
    unsafe { palloc0(nelems.max(1) * size_of::<bool>()).cast::<bool>() }
  };
  if out_elems.is_null() || (!req.nullsp.is_null() && out_nulls.is_null()) {
    // Do not publish half-initialized outputs on allocation failure.
    if !req.elemsp.is_null() {
      // SAFETY: Caller supplied a writable output pointer.
      unsafe { *req.elemsp = null_mut() };
    }
    if !req.nullsp.is_null() {
      // SAFETY: Caller supplied a writable output pointer.
      unsafe { *req.nullsp = null_mut() };
    }
    if !req.nelemsp.is_null() {
      // SAFETY: Caller supplied a writable output pointer.
      unsafe { *req.nelemsp = 0 };
    }
    return;
  }
  if !req.elemsp.is_null() {
    // SAFETY: Writes output pointer.
    unsafe { *req.elemsp = out_elems };
  }
  if !req.nullsp.is_null() {
    // SAFETY: Writes output pointer.
    unsafe { *req.nullsp = out_nulls };
  }
  if !req.nelemsp.is_null() {
    // SAFETY: Writes output count only after successful allocation.
    unsafe { *req.nelemsp = nelems as c_int };
  }

  for i in 0..nelems {
    let isnull = if has_null {
      // SAFETY: Reads null bit within null bitmap range.
      let b = unsafe { *base.add(bitmap_offset + (i >> 3)) };
      ((b >> (i & 7)) & 1) == 0
    } else {
      false
    };
    if !req.nullsp.is_null() {
      // SAFETY: Writes `i`-th null flag.
      unsafe { *out_nulls.add(i) = isnull };
    }
    if isnull {
      continue;
    }
    cursor = align_up(cursor, align);
    // SAFETY: Advances through aligned elements within allocated `ArrayType`.
    unsafe {
      if req.elmlen > 0 {
        let sz = req.elmlen as usize;
        if req.elmbyval {
          let mut word_bytes = [0u8; size_of::<usize>()];
          copy_nonoverlapping(
            base.add(cursor),
            word_bytes.as_mut_ptr(),
            sz.min(size_of::<usize>()),
          );
          *out_elems.add(i) = usize::from_le_bytes(word_bytes);
        } else {
          *out_elems.add(i) = base.add(cursor) as PgDatum;
        }
        cursor += sz;
      } else if req.elmlen == -1 {
        let raw_ptr = base.add(cursor).cast::<c_void>();
        let first = *base.add(cursor);
        let physical_len = if (first & 0x01) != 0 {
          (first >> 1) as usize
        } else {
          let hdr_raw = read_unaligned(base.add(cursor).cast::<u32>());
          (((hdr_raw >> 2) & 0x3FFF_FFFF) as usize).max(VARHDRSZ)
        };
        let raw = varlena_to_bytes(raw_ptr);
        *out_elems.add(i) = bytes_to_varlena(raw) as PgDatum;
        cursor += physical_len;
      } else if req.elmlen == -2 {
        let ptr = base.add(cursor).cast::<c_char>();
        *out_elems.add(i) = ptr as PgDatum;
        let len = CStr::from_ptr(ptr).to_bytes_with_nul().len();
        cursor += len;
      } else {
        write_bytes(out_elems.add(i), 0, 1);
        cursor += 16;
      }
    }
  }
}

/// Callback invoked by C trampoline `construct_array`.
///
/// # Safety
/// `req` must point to a valid [`CConstructArrayReq`].
#[unsafe(export_name = "anydb_abi_construct_array")]
pub unsafe extern "C" fn anydb_abi_construct_array(req: *const CConstructArrayReq) -> *mut c_void {
  if req.is_null() {
    return null_mut();
  }
  // SAFETY: Validated non-null `CConstructArrayReq`.
  let r = unsafe { &*req };
  // SAFETY: The C request carries `nelems` datums and no null bitmap.
  unsafe {
    construct_array_inner(&ArraySpec {
      elems: r.elems,
      nulls: null(),
      nelems: r.nelems,
      elmtype: r.elmtype,
      elmlen: r.elmlen,
      elmbyval: r.elmbyval,
      elmalign: r.elmalign,
    })
  }
}

/// Callback invoked by C trampoline `construct_md_array`.
///
/// # Safety
/// `req` must point to a valid [`CConstructMdArrayReq`].
#[unsafe(export_name = "anydb_abi_construct_md_array")]
pub unsafe extern "C" fn anydb_abi_construct_md_array(
  req: *const CConstructMdArrayReq,
) -> *mut c_void {
  if req.is_null() {
    return null_mut();
  }
  // SAFETY: Validated non-null `CConstructMdArrayReq`.
  unsafe { construct_md_array_inner(&*req) }
}

/// Callback invoked by C trampoline `deconstruct_array`.
///
/// # Safety
/// `req` must point to a valid [`DeconstructArrayReq`].
#[unsafe(export_name = "anydb_abi_deconstruct_array")]
pub unsafe extern "C" fn anydb_abi_deconstruct_array(req: *const DeconstructArrayReq) {
  if req.is_null() {
    return;
  }
  // SAFETY: Validated non-null `DeconstructArrayReq`.
  unsafe { deconstruct_array_impl(&*req) };
}

/// Exported PostgreSQL `construct_array_builtin` (`utils/array.h`, 3 arguments).
///
/// # Safety
/// `elems` must reference `nelems` datums.
#[unsafe(export_name = "construct_array_builtin")]
pub unsafe extern "C" fn construct_array_builtin(
  elems: *mut PgDatum,
  nelems: c_int,
  elmtype: PgOid,
) -> *mut c_void {
  let (elmlen, elmbyval, elmalign) = builtin_elem_layout(elmtype).unwrap_or((-1, false, b'i'));
  // SAFETY: Constructs PG array from caller-supplied elements and no null bitmap.
  unsafe {
    construct_array_inner(&ArraySpec {
      elems,
      nulls: null(),
      nelems,
      elmtype,
      elmlen,
      elmbyval,
      elmalign,
    })
  }
}

/// Exported PostgreSQL `deconstruct_array_builtin`.
///
/// # Safety
/// Same requirements as `deconstruct_array`.
#[unsafe(export_name = "deconstruct_array_builtin")]
pub unsafe extern "C" fn deconstruct_array_builtin(
  array: *mut c_void,
  elmtype: PgOid,
  elemsp: *mut *mut PgDatum,
  nullsp: *mut *mut bool,
  nelemsp: *mut c_int,
) {
  let (elmlen, elmbyval, elmalign) = builtin_elem_layout(elmtype).unwrap_or((-1, false, b'i'));
  let req = DeconstructArrayReq {
    array,
    elmtype,
    elmlen,
    elmbyval,
    elmalign,
    elemsp,
    nullsp,
    nelemsp,
  };
  // SAFETY: Deconstructs PG array into caller output pointers.
  unsafe { deconstruct_array_impl(&req) };
}

/// Minimal state for PostgreSQL `array_create_iterator` / `array_iterate` / `array_free_iterator`.
#[repr(C)]
pub struct PgArrayIterator {
  elems: *mut PgDatum,
  nulls: *mut bool,
  nelems: c_int,
  next_idx: c_int,
}

/// Exported PostgreSQL `array_create_iterator`.
///
/// # Safety
/// `arr` must be a valid PG `ArrayType`.
#[unsafe(export_name = "array_create_iterator")]
pub unsafe extern "C" fn array_create_iterator(
  arr: *mut c_void,
  _slice_ndim: c_int,
  _attcacheoff: *mut c_void,
) -> *mut PgArrayIterator {
  if arr.is_null() {
    return null_mut();
  }
  // SAFETY: Reads element OID from header and deconstructs elements into iterator.
  unsafe {
    let hdr = read_unaligned(arr.cast::<PgArrayHeader>());
    let mut elems = null_mut();
    let mut nulls = null_mut();
    let mut nelems = 0;
    deconstruct_array_builtin(
      arr,
      hdr.elemtype,
      &raw mut elems,
      &raw mut nulls,
      &raw mut nelems,
    );
    let it = palloc(size_of::<PgArrayIterator>()).cast::<PgArrayIterator>();
    if !it.is_null() {
      (*it).elems = elems;
      (*it).nulls = nulls;
      (*it).nelems = nelems;
      (*it).next_idx = 0;
    }
    it
  }
}

/// Exported PostgreSQL `array_iterate`.
///
/// # Safety
/// `iterator` must originate from `array_create_iterator`.
#[unsafe(export_name = "array_iterate")]
pub unsafe extern "C" fn array_iterate(
  iterator: *mut PgArrayIterator,
  value: *mut PgDatum,
  isnull: *mut bool,
) -> bool {
  if iterator.is_null() {
    return false;
  }
  // SAFETY: Advances index across `0..nelems`.
  unsafe {
    let it = &mut *iterator;
    if it.next_idx >= it.nelems {
      return false;
    }
    let idx = it.next_idx as usize;
    it.next_idx += 1;
    if !value.is_null() {
      *value = *it.elems.add(idx);
    }
    if !isnull.is_null() {
      *isnull = !it.nulls.is_null() && *it.nulls.add(idx);
    }
    true
  }
}

/// Exported PostgreSQL `array_free_iterator`.
///
/// # Safety
/// `iterator` must originate from `array_create_iterator` or be null.
#[unsafe(export_name = "array_free_iterator")]
pub unsafe extern "C" fn array_free_iterator(_iterator: *mut PgArrayIterator) {}

//! `ArrayType` construction: one-dimensional and multi-dimensional builders plus their C entries.

use core::{
  ffi::{CStr, c_char, c_int, c_void},
  ptr::{copy_nonoverlapping, null, null_mut, write_unaligned},
  slice,
};

use anydb_plugin_core::{SQLSTATE_DATA_EXCEPTION, SQLSTATE_PROGRAM_LIMIT_EXCEEDED};

use crate::{
  abi_type::{MAXIMUM_ALIGNOF, PgDatum, PgOid},
  array::{
    ARR_HDR_LEN, MAX_ALLOC_SIZE, MAX_ARRAY_DIM, PgArrayHeader, align_up, builtin_elem_layout,
    pg_align_byte,
  },
  err_table::PgDiag,
  error::{AbiError, Result},
  error_shim::raise_abi_error,
  ffi::ffi_guard,
  memctx::{palloc0, try_palloc0},
  varlena::{VARHDRSZ, try_varlena_to_bytes},
};

fn array_data_err(msg: impl Into<String>) -> AbiError {
  AbiError::PgError(Box::new(PgDiag::new(SQLSTATE_DATA_EXCEPTION, msg)))
}

/// Inputs for a one-dimensional `ArrayType` construction.
#[derive(Clone, Copy)]
pub(super) struct ArraySpec {
  pub(super) elems: *const PgDatum,
  pub(super) nulls: *const bool,
  pub(super) nelems: c_int,
  pub(super) elmtype: PgOid,
  pub(super) elmlen: i16,
  pub(super) elmbyval: bool,
  pub(super) elmalign: u8,
}

/// Returns the exact payload span of one non-null element.
///
/// `elmlen == -2` elements are NUL-terminated C strings, so the span depends
/// on the actual string length instead of a fixed placeholder.
///
/// # Safety
/// A varlena datum must point to a valid `varlena`; a cstring datum must point
/// to a NUL-terminated C string.
unsafe fn element_span(elmlen: i16, datum: PgDatum) -> Result<usize> {
  match elmlen {
    len if len > 0 => usize::try_from(len)
      .map_err(|_| array_data_err(format!("invalid array element length {len}"))),
    -1 => {
      if datum == 0 {
        return Err(array_data_err(
          "non-null varlena array element has null datum pointer",
        ));
      }
      // SAFETY: Caller guarantees a live `varlena` pointer for `-1` elements.
      let raw = unsafe { try_varlena_to_bytes(datum as *const c_void) }?;
      VARHDRSZ
        .checked_add(raw.len())
        .ok_or_else(|| AbiError::Memory(String::from("varlena element size overflow")))
    }
    -2 => {
      if datum == 0 {
        // A null datum has no string; treat it as the empty cstring.
        return Ok(1);
      }
      // SAFETY: Caller guarantees a NUL-terminated `cstring` for `-2` elements.
      let cstr = unsafe { CStr::from_ptr(datum as *const c_char) };
      Ok(cstr.to_bytes_with_nul().len())
    }
    other => Err(array_data_err(format!(
      "invalid array element length {other}"
    ))),
  }
}

/// Copies one non-null element payload into `base + cursor`.
///
/// # Safety
/// `base` must own enough writable bytes for the element span; `datum` follows
/// the same contract as [`element_span`].
unsafe fn write_element(
  base: *mut u8,
  cursor: usize,
  elmlen: i16,
  elmbyval: bool,
  datum: PgDatum,
) -> Result<usize> {
  if elmlen > 0 {
    let size = usize::try_from(elmlen)
      .map_err(|_| array_data_err(format!("invalid array element length {elmlen}")))?;
    if elmbyval {
      let bytes = datum.to_le_bytes();
      // SAFETY: `base` has at least `size` writable bytes at `cursor`.
      unsafe {
        copy_nonoverlapping(
          bytes.as_ptr(),
          base.add(cursor),
          size.min(size_of::<usize>()),
        );
      }
    } else if datum != 0 {
      // SAFETY: Caller guarantees `datum` points at `size` readable bytes.
      unsafe { copy_nonoverlapping(datum as *const u8, base.add(cursor), size) };
    }
    cursor
      .checked_add(size)
      .ok_or_else(|| AbiError::Memory(String::from("array element cursor overflow")))
  } else if elmlen == -1 {
    if datum == 0 {
      return Err(array_data_err(
        "non-null varlena array element has null datum pointer",
      ));
    }
    // SAFETY: Caller guarantees a live varlena pointer.
    let raw = unsafe { try_varlena_to_bytes(datum as *const c_void) }?;
    let vlen = VARHDRSZ
      .checked_add(raw.len())
      .ok_or_else(|| AbiError::Memory(String::from("varlena element size overflow")))?;
    let header = ((vlen as u32) << 2).to_le_bytes();
    // SAFETY: `base` has at least `vlen` writable bytes at `cursor`.
    unsafe {
      copy_nonoverlapping(header.as_ptr(), base.add(cursor), VARHDRSZ);
      if !raw.is_empty() {
        copy_nonoverlapping(raw.as_ptr(), base.add(cursor + VARHDRSZ), raw.len());
      }
    }
    cursor
      .checked_add(vlen)
      .ok_or_else(|| AbiError::Memory(String::from("array element cursor overflow")))
  } else if elmlen == -2 {
    if datum == 0 {
      // A null datum has no string; write the empty cstring terminator.
      // SAFETY: The payload length pass reserved one byte for the empty cstring.
      unsafe { *base.add(cursor) = 0 };
      return cursor
        .checked_add(1)
        .ok_or_else(|| AbiError::Memory(String::from("array element cursor overflow")));
    }
    // SAFETY: Caller guarantees a NUL-terminated C string.
    let bytes = unsafe { CStr::from_ptr(datum as *const c_char) }.to_bytes_with_nul();
    // SAFETY: The payload length pass reserved exactly `bytes.len()` bytes.
    unsafe { copy_nonoverlapping(bytes.as_ptr(), base.add(cursor), bytes.len()) };
    cursor
      .checked_add(bytes.len())
      .ok_or_else(|| AbiError::Memory(String::from("array element cursor overflow")))
  } else {
    Err(array_data_err(format!(
      "invalid array element length {elmlen}"
    )))
  }
}

/// Returns whether any of the first `n` elements is null.
///
/// # Safety
/// `nulls` must reference `n` flags when non-null.
unsafe fn any_null(nulls: *const bool, n: usize) -> bool {
  if nulls.is_null() {
    return false;
  }
  for i in 0..n {
    // SAFETY: Caller guarantees `nulls` has `n` entries.
    if unsafe { *nulls.add(i) } {
      return true;
    }
  }
  false
}

/// Builds a one-dimensional `ArrayType` from caller-supplied datums and an optional null bitmap.
///
/// # Safety
/// `spec.elems` must reference `spec.nelems` datums; `spec.nulls` may be null or reference the
/// same number of flags.
pub(super) unsafe fn construct_array_inner(spec: &ArraySpec) -> Result<*mut c_void> {
  let ArraySpec {
    elems,
    nulls,
    nelems,
    elmtype,
    elmlen,
    elmbyval,
    elmalign,
  } = *spec;
  let Ok(n) = usize::try_from(nelems) else {
    return Err(array_data_err(format!(
      "invalid negative array element count: {nelems}"
    )));
  };
  if n == 0 {
    // SAFETY: Returns empty 0-D array for zero elements.
    let empty = unsafe { construct_empty_array(elmtype) };
    if empty.is_null() {
      return Err(AbiError::Memory(String::from(
        "out of memory constructing empty array",
      )));
    }
    return Ok(empty);
  }
  if elems.is_null() {
    return Err(array_data_err(String::from(
      "null elements pointer for non-empty array",
    )));
  }
  let align = pg_align_byte(elmalign);
  // SAFETY: Caller guarantees `nulls` has `n` entries when non-null.
  let has_null = unsafe { any_null(nulls, n) };
  let dims_offset = ARR_HDR_LEN;
  let bitmap_offset = dims_offset
    .checked_add(8)
    .ok_or_else(|| AbiError::Memory(String::from("array bitmap offset overflow")))?;
  let bitmap_bytes = if has_null { n.div_ceil(8) } else { 0 };
  let bitmap_end = bitmap_offset
    .checked_add(bitmap_bytes)
    .ok_or_else(|| AbiError::Memory(String::from("array bitmap size overflow")))?;
  // Array payload always starts on a MAXALIGN boundary (`utils/array.h`).
  let data_start = align_up(bitmap_end, MAXIMUM_ALIGNOF)
    .ok_or_else(|| AbiError::Memory(String::from("array data start overflow")))?;

  let mut payload_len = 0usize;
  for i in 0..n {
    // SAFETY: Caller guarantees `nulls` (if present) and `elems` hold `n` items.
    let isnull = !nulls.is_null() && unsafe { *nulls.add(i) };
    if isnull {
      continue;
    }
    let aligned = align_up(payload_len, align)
      .ok_or_else(|| AbiError::Memory(String::from("array payload alignment overflow")))?;
    // SAFETY: `elems` holds `n` datums.
    let span = unsafe { element_span(elmlen, *elems.add(i)) }?;
    payload_len = aligned
      .checked_add(span)
      .ok_or_else(|| AbiError::Memory(String::from("array payload size overflow")))?;
  }

  let total = data_start
    .checked_add(payload_len)
    .ok_or_else(|| AbiError::Memory(String::from("array total size overflow")))?;
  if total > MAX_ALLOC_SIZE {
    return Err(AbiError::Memory(String::from(
      "array allocation exceeds PostgreSQL MaxAllocSize",
    )));
  }
  let base = try_palloc0(total)
    .map_err(|err| AbiError::Memory(err.to_string()))?
    .cast::<u8>();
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
      let aligned = align_up(cursor, align)
        .ok_or_else(|| AbiError::Memory(String::from("array cursor alignment overflow")))?;
      cursor = write_element(base, aligned, elmlen, elmbyval, *elems.add(i))?;
    }
  }
  Ok(base.cast::<c_void>())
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

/// Builds a multi-dimensional `ArrayType` from caller-supplied dimensions and datums.
///
/// # Safety
/// `dims`/`lbs` must reference `ndims` values; `elems`/`nulls` must hold the product of `dims`.
unsafe fn construct_md_array_inner(req: &CConstructMdArrayReq) -> Result<*mut c_void> {
  let Ok(ndims) = usize::try_from(req.ndims) else {
    return Err(array_data_err(format!(
      "invalid negative array dimension count: {}",
      req.ndims
    )));
  };
  if ndims > MAX_ARRAY_DIM {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      format!("number of array dimensions ({ndims}) exceeds maximum allowed ({MAX_ARRAY_DIM})"),
    ))));
  }
  if ndims == 0 {
    // SAFETY: Empty-array construction only touches the current MemoryContext.
    let empty = unsafe { construct_empty_array(req.elmtype) };
    if empty.is_null() {
      return Err(AbiError::Memory(String::from(
        "out of memory constructing empty array",
      )));
    }
    return Ok(empty);
  }
  if req.dims.is_null() || req.lbs.is_null() {
    return Err(array_data_err(String::from(
      "null dimension or lower-bound pointer for multi-dimensional array",
    )));
  }
  let mut nelem_cnt = 1usize;
  for idx in 0..ndims {
    // SAFETY: `req.dims` references `ndims` readable values.
    let dim = unsafe { *req.dims.add(idx) };
    let Ok(dim) = usize::try_from(dim) else {
      return Err(array_data_err(format!(
        "invalid negative array dimension: {dim}"
      )));
    };
    let Some(next) = nelem_cnt.checked_mul(dim) else {
      return Err(AbiError::Memory(String::from(
        "array element count overflow",
      )));
    };
    nelem_cnt = next;
  }
  if nelem_cnt == 0 {
    // SAFETY: Empty-array construction only touches the current MemoryContext.
    let empty = unsafe { construct_empty_array(req.elmtype) };
    if empty.is_null() {
      return Err(AbiError::Memory(String::from(
        "out of memory constructing empty array",
      )));
    }
    return Ok(empty);
  }
  if req.elems.is_null() {
    return Err(array_data_err(String::from(
      "null elements pointer for non-empty multi-dimensional array",
    )));
  }
  if ndims == 1 {
    let nelems = c_int::try_from(nelem_cnt)
      .map_err(|_| AbiError::Memory(String::from("array element count exceeds c_int::MAX")))?;
    // SAFETY: `req.elems`/`req.nulls` hold the product of `dims`.
    return unsafe {
      construct_array_inner(&ArraySpec {
        elems: req.elems,
        nulls: req.nulls,
        nelems,
        elmtype: req.elmtype,
        elmlen: req.elmlen,
        elmbyval: req.elmbyval,
        elmalign: req.elmalign,
      })
    };
  }
  // Multi-dimensional layout: header, dims[ndims], lbs[ndims], bitmap, MAXALIGN payload.
  let align = pg_align_byte(req.elmalign);
  // SAFETY: The null bitmap references `nelem_cnt` flags when present.
  let has_null = unsafe { any_null(req.nulls, nelem_cnt) };
  let ndim_bytes = ndims
    .checked_mul(4)
    .ok_or_else(|| AbiError::Memory(String::from("array dimension table overflow")))?;
  let dims_offset = ARR_HDR_LEN;
  let lbs_offset = dims_offset
    .checked_add(ndim_bytes)
    .ok_or_else(|| AbiError::Memory(String::from("array lower-bound offset overflow")))?;
  let bitmap_offset = lbs_offset
    .checked_add(ndim_bytes)
    .ok_or_else(|| AbiError::Memory(String::from("array bitmap offset overflow")))?;
  let bitmap_bytes = if has_null { nelem_cnt.div_ceil(8) } else { 0 };
  let bitmap_end = bitmap_offset
    .checked_add(bitmap_bytes)
    .ok_or_else(|| AbiError::Memory(String::from("array bitmap size overflow")))?;
  let data_start = align_up(bitmap_end, MAXIMUM_ALIGNOF)
    .ok_or_else(|| AbiError::Memory(String::from("array data start overflow")))?;
  let mut payload_len = 0usize;
  for i in 0..nelem_cnt {
    // SAFETY: The null bitmap references `nelem_cnt` flags when present.
    let isnull = !req.nulls.is_null() && unsafe { *req.nulls.add(i) };
    if isnull {
      continue;
    }
    let aligned = align_up(payload_len, align)
      .ok_or_else(|| AbiError::Memory(String::from("array payload alignment overflow")))?;
    // SAFETY: `elems` holds `nelem_cnt` datums.
    let span = unsafe { element_span(req.elmlen, *req.elems.add(i)) }?;
    payload_len = aligned
      .checked_add(span)
      .ok_or_else(|| AbiError::Memory(String::from("array payload size overflow")))?;
  }
  let total = data_start
    .checked_add(payload_len)
    .ok_or_else(|| AbiError::Memory(String::from("array total size overflow")))?;
  if total > MAX_ALLOC_SIZE {
    return Err(AbiError::Memory(String::from(
      "array allocation exceeds PostgreSQL MaxAllocSize",
    )));
  }
  let base = try_palloc0(total)
    .map_err(|err| AbiError::Memory(err.to_string()))?
    .cast::<u8>();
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
    copy_nonoverlapping(req.dims.cast::<u8>(), base.add(dims_offset), ndim_bytes);
    copy_nonoverlapping(req.lbs.cast::<u8>(), base.add(lbs_offset), ndim_bytes);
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
      let aligned = align_up(cursor, align)
        .ok_or_else(|| AbiError::Memory(String::from("array cursor alignment overflow")))?;
      cursor = write_element(base, aligned, req.elmlen, req.elmbyval, *req.elems.add(i))?;
    }
  }
  Ok(base.cast::<c_void>())
}

/// Exported PostgreSQL `construct_empty_array`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "construct_empty_array")]
pub unsafe extern "C" fn construct_empty_array(elmtype: PgOid) -> *mut c_void {
  ffi_guard(null_mut(), || {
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
  })
}

/// Callback invoked by C trampoline `construct_array`.
///
/// # Safety
/// `req` must point to a valid [`CConstructArrayReq`].
#[unsafe(export_name = "anydb_abi_construct_array")]
pub unsafe extern "C" fn anydb_abi_construct_array(req: *const CConstructArrayReq) -> *mut c_void {
  ffi_guard(null_mut(), || {
    if req.is_null() {
      return null_mut();
    }
    // SAFETY: Validated non-null `CConstructArrayReq`.
    let r = unsafe { &*req };
    // SAFETY: The C request carries `nelems` datums and no null bitmap.
    match unsafe {
      construct_array_inner(&ArraySpec {
        elems: r.elems,
        nulls: null(),
        nelems: r.nelems,
        elmtype: r.elmtype,
        elmlen: r.elmlen,
        elmbyval: r.elmbyval,
        elmalign: r.elmalign,
      })
    } {
      Ok(arr) => arr,
      Err(err) => raise_abi_error(err),
    }
  })
}

/// Callback invoked by C trampoline `construct_md_array`.
///
/// # Safety
/// `req` must point to a valid [`CConstructMdArrayReq`].
#[unsafe(export_name = "anydb_abi_construct_md_array")]
pub unsafe extern "C" fn anydb_abi_construct_md_array(
  req: *const CConstructMdArrayReq,
) -> *mut c_void {
  ffi_guard(null_mut(), || {
    if req.is_null() {
      return null_mut();
    }
    // SAFETY: Validated non-null `CConstructMdArrayReq`.
    match unsafe { construct_md_array_inner(&*req) } {
      Ok(arr) => arr,
      Err(err) => raise_abi_error(err),
    }
  })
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
  ffi_guard(null_mut(), || {
    let (elmlen, elmbyval, elmalign) = match builtin_elem_layout(elmtype) {
      Ok(layout) => layout,
      // Raise inside the trampoline instead of writing caller datums with a guessed layout.
      Err(err) => raise_abi_error(err),
    };
    // SAFETY: Constructs PG array from caller-supplied elements and no null bitmap.
    match unsafe {
      construct_array_inner(&ArraySpec {
        elems,
        nulls: null(),
        nelems,
        elmtype,
        elmlen,
        elmbyval,
        elmalign,
      })
    } {
      Ok(arr) => arr,
      Err(err) => raise_abi_error(err),
    }
  })
}

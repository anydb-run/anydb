//! `ArrayType` scanning: element extraction, array iterators and their C entries.

use core::{
  ffi::{CStr, c_char, c_int, c_void},
  mem::size_of,
  ptr::{copy_nonoverlapping, null_mut, read_unaligned, write_bytes},
};

use crate::{
  abi_type::{MAXIMUM_ALIGNOF, PgDatum, PgOid},
  array::{
    ARR_HDR_LEN, MAX_ALLOC_SIZE, PgArrayHeader, align_up, builtin_elem_layout, pg_align_byte,
  },
  error_shim::raise_abi_error,
  ffi::ffi_guard,
  memctx::{palloc, palloc0},
  varlena::{VARHDRSZ, bytes_to_varlena, varlena_to_bytes},
};

/// Packed C ABI argument struct for `deconstruct_array`.
#[repr(C)]
pub(crate) struct DeconstructArrayReq {
  pub(super) array: *mut c_void,
  pub(super) elmtype: PgOid,
  pub(super) elmlen: i16,
  pub(super) elmbyval: bool,
  pub(super) elmalign: u8,
  pub(super) elemsp: *mut *mut PgDatum,
  pub(super) nullsp: *mut *mut bool,
  pub(super) nelemsp: *mut c_int,
}

/// Publishes empty outputs for an unreadable / zero-dimensional array.
///
/// # Safety
/// Every output slot is null or writable when non-null.
unsafe fn publish_empty(req: &DeconstructArrayReq) {
  // SAFETY: Caller supplied writable output pointers.
  unsafe {
    if !req.nelemsp.is_null() {
      *req.nelemsp = 0;
    }
    if !req.elemsp.is_null() {
      *req.elemsp = null_mut();
    }
    if !req.nullsp.is_null() {
      *req.nullsp = null_mut();
    }
  }
}

pub(super) unsafe fn deconstruct_array_impl(req: &DeconstructArrayReq) {
  if req.array.is_null() {
    // SAFETY: Valid output pointers per the C ABI contract.
    unsafe { publish_empty(req) };
    return;
  }
  // SAFETY: Reads PG `ArrayType` header.
  let hdr = unsafe { read_unaligned(req.array.cast::<PgArrayHeader>()) };
  if hdr.ndim <= 0 {
    // SAFETY: Valid output pointers per the C ABI contract.
    unsafe { publish_empty(req) };
    return;
  }
  let ndim = usize::try_from(hdr.ndim).unwrap_or(0);
  let base = req.array.cast::<u8>();
  let mut nelems = 1usize;
  for d in 0..ndim {
    let Some(offset) = d
      .checked_mul(4)
      .and_then(|bytes| ARR_HDR_LEN.checked_add(bytes))
    else {
      // SAFETY: Valid output pointers per the C ABI contract.
      unsafe { publish_empty(req) };
      return;
    };
    // SAFETY: Reads dimension `d` count immediately following `PgArrayHeader`.
    let dim_val = unsafe { read_unaligned(base.add(offset).cast::<i32>()) };
    let Some(next) = nelems.checked_mul(usize::try_from(dim_val).unwrap_or(0)) else {
      // SAFETY: Valid output pointers per the C ABI contract.
      unsafe { publish_empty(req) };
      return;
    };
    nelems = next;
  }
  let align = pg_align_byte(req.elmalign);
  let Some(ndim_bytes) = ndim.checked_mul(8) else {
    // SAFETY: Valid output pointers per the C ABI contract.
    unsafe { publish_empty(req) };
    return;
  };
  let Some(bitmap_offset) = ARR_HDR_LEN.checked_add(ndim_bytes) else {
    // SAFETY: Valid output pointers per the C ABI contract.
    unsafe { publish_empty(req) };
    return;
  };
  // A negative or too-small `dataoffset` cannot describe our null bitmap layout.
  if hdr.dataoffset < 0 || (hdr.dataoffset != 0 && (hdr.dataoffset as usize) < bitmap_offset) {
    // SAFETY: Valid output pointers per the C ABI contract.
    unsafe { publish_empty(req) };
    return;
  }
  let has_null = hdr.dataoffset != 0;
  let mut cursor = if has_null {
    hdr.dataoffset as usize
  } else {
    let Some(aligned) = align_up(bitmap_offset, MAXIMUM_ALIGNOF) else {
      // SAFETY: Valid output pointers per the C ABI contract.
      unsafe { publish_empty(req) };
      return;
    };
    aligned
  };
  let Some(elems_size) = nelems.max(1).checked_mul(size_of::<PgDatum>()) else {
    // SAFETY: Valid output pointers per the C ABI contract.
    unsafe { publish_empty(req) };
    return;
  };
  let Some(nulls_size) = nelems.max(1).checked_mul(size_of::<bool>()) else {
    // SAFETY: Valid output pointers per the C ABI contract.
    unsafe { publish_empty(req) };
    return;
  };
  if elems_size > MAX_ALLOC_SIZE || (!req.nullsp.is_null() && nulls_size > MAX_ALLOC_SIZE) {
    // SAFETY: Valid output pointers per the C ABI contract.
    unsafe { publish_empty(req) };
    return;
  }
  // SAFETY: Allocates output arrays in active `MemoryContext`.
  let out_elems = unsafe { palloc0(elems_size).cast::<PgDatum>() };
  let out_nulls = if req.nullsp.is_null() {
    null_mut()
  } else {
    // SAFETY: Allocates output null flags in active `MemoryContext`.
    unsafe { palloc0(nulls_size).cast::<bool>() }
  };
  if out_elems.is_null() || (!req.nullsp.is_null() && out_nulls.is_null()) {
    // Do not publish half-initialized outputs on allocation failure.
    // SAFETY: Caller supplied writable output pointers.
    unsafe { publish_empty(req) };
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
    unsafe { *req.nelemsp = c_int::try_from(nelems).unwrap_or(c_int::MAX) };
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
    let Some(aligned) = align_up(cursor, align) else {
      return;
    };
    cursor = aligned;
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

/// Callback invoked by C trampoline `deconstruct_array`.
///
/// # Safety
/// `req` must point to a valid [`DeconstructArrayReq`].
#[unsafe(export_name = "anydb_abi_deconstruct_array")]
pub unsafe extern "C" fn anydb_abi_deconstruct_array(req: *const DeconstructArrayReq) {
  ffi_guard((), || {
    if req.is_null() {
      return;
    }
    // SAFETY: Validated non-null `DeconstructArrayReq`.
    unsafe { deconstruct_array_impl(&*req) };
  })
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
  ffi_guard((), || {
    let (elmlen, elmbyval, elmalign) = match builtin_elem_layout(elmtype) {
      Ok(layout) => layout,
      // Raise inside the trampoline instead of dereferencing a non-pointer datum as varlena.
      Err(err) => raise_abi_error(err),
    };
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
  })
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
  ffi_guard(null_mut(), || {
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
  })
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
  ffi_guard(false, || {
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
  })
}

/// Exported PostgreSQL `array_free_iterator`.
///
/// # Safety
/// `iterator` must originate from `array_create_iterator` or be null.
#[unsafe(export_name = "array_free_iterator")]
pub unsafe extern "C" fn array_free_iterator(_iterator: *mut PgArrayIterator) {
  ffi_guard((), || {});
}

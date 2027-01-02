//! `ArrayType` scanning: element extraction, array iterators and their C entries.

use core::{
  ffi::{c_int, c_void},
  mem::size_of,
  ptr::{copy_nonoverlapping, null_mut, read_unaligned},
  slice,
};

use anydb_plugin_core::SQLSTATE_DATA_EXCEPTION;

use crate::{
  abi_type::{PgDatum, PgOid},
  array::{
    MAX_ALLOC_SIZE, PgArrayHeader, align_up, builtin_elem_layout, pg_align_byte,
    validate_array_header,
  },
  err_table::PgDiag,
  error::{AbiError, Result},
  error_shim::raise_abi_error,
  ffi::ffi_guard,
  memctx::{palloc, pfree, try_palloc0},
  varlena::{VARHDRSZ, try_bytes_to_varlena, try_varlena_to_bytes},
};

fn array_data_err(msg: impl Into<String>) -> AbiError {
  AbiError::PgError(Box::new(PgDiag::new(SQLSTATE_DATA_EXCEPTION, msg)))
}

/// Releases half-populated output buffers on failure before returning an error.
///
/// # Safety
/// Non-null pointers must have been allocated by `try_palloc0` in the active context.
unsafe fn free_outputs(out_elems: *mut PgDatum, out_nulls: *mut bool) {
  // SAFETY: Reclaims temporary output allocations on the error path.
  unsafe {
    if !out_elems.is_null() {
      pfree(out_elems.cast::<c_void>());
    }
    if !out_nulls.is_null() {
      pfree(out_nulls.cast::<c_void>());
    }
  }
}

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

pub(super) unsafe fn deconstruct_array_impl(req: &DeconstructArrayReq) -> Result<()> {
  if req.array.is_null() {
    // SAFETY: Valid output pointers per the C ABI contract.
    unsafe { publish_empty(req) };
    return Ok(());
  }
  if req.elmlen <= 0 && req.elmlen != -1 && req.elmlen != -2 {
    return Err(array_data_err(format!(
      "invalid array element length {}",
      req.elmlen
    )));
  }
  // SAFETY: Validates header, dimension table, null bitmap, and dataoffset against `vl_len_`.
  let hdr = unsafe { validate_array_header(req.array) }?;
  if hdr.nelems == 0 {
    // SAFETY: Valid output pointers per the C ABI contract.
    unsafe { publish_empty(req) };
    return Ok(());
  }
  let base = req.array.cast::<u8>();
  let align = pg_align_byte(req.elmalign);
  let mut cursor = hdr.dataoffset;
  let Some(elems_size) = hdr.nelems.checked_mul(size_of::<PgDatum>()) else {
    return Err(AbiError::Memory(String::from(
      "array datum buffer overflow",
    )));
  };
  let Some(nulls_size) = hdr.nelems.checked_mul(size_of::<bool>()) else {
    return Err(AbiError::Memory(String::from(
      "array null-map buffer overflow",
    )));
  };
  if elems_size > MAX_ALLOC_SIZE || (!req.nullsp.is_null() && nulls_size > MAX_ALLOC_SIZE) {
    return Err(AbiError::Memory(String::from(
      "array deconstruction exceeds PostgreSQL MaxAllocSize",
    )));
  }
  let out_elems = try_palloc0(elems_size)
    .map_err(|err| AbiError::Memory(err.to_string()))?
    .cast::<PgDatum>();
  let out_nulls = if req.nullsp.is_null() {
    null_mut()
  } else {
    match try_palloc0(nulls_size) {
      Ok(ptr) => ptr.cast::<bool>(),
      Err(err) => {
        // SAFETY: Releases `out_elems` allocated above before returning error.
        unsafe { free_outputs(out_elems, null_mut()) };
        return Err(AbiError::Memory(err.to_string()));
      }
    }
  };

  for i in 0..hdr.nelems {
    let isnull = if hdr.has_null {
      // SAFETY: `validate_array_header` verified bitmap fits within `dataoffset <= total_len`.
      let b = unsafe { *base.add(hdr.bitmap_offset + (i >> 3)) };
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
      // SAFETY: Releases temporary output arrays on alignment overflow.
      unsafe { free_outputs(out_elems, out_nulls) };
      return Err(AbiError::Memory(String::from(
        "array payload alignment overflow",
      )));
    };
    cursor = aligned;
    if cursor > hdr.total_len {
      // SAFETY: Releases temporary output arrays on out-of-bounds cursor.
      unsafe { free_outputs(out_elems, out_nulls) };
      return Err(array_data_err(
        "corrupt ArrayType: element alignment exceeds total length",
      ));
    }
    // SAFETY: Every read below is bounded against `hdr.total_len` before dereferencing.
    let step = unsafe {
      if req.elmlen > 0 {
        let sz = req.elmlen as usize;
        let Some(next) = cursor.checked_add(sz) else {
          free_outputs(out_elems, out_nulls);
          return Err(AbiError::Memory(String::from(
            "array payload cursor overflow",
          )));
        };
        if next > hdr.total_len {
          free_outputs(out_elems, out_nulls);
          return Err(array_data_err(
            "corrupt ArrayType: fixed-size element exceeds total length",
          ));
        }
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
        Some(next)
      } else if req.elmlen == -1 {
        if cursor >= hdr.total_len {
          free_outputs(out_elems, out_nulls);
          return Err(array_data_err(
            "corrupt ArrayType: varlena element starts past total length",
          ));
        }
        let raw_ptr = base.add(cursor).cast::<c_void>();
        let first = *base.add(cursor);
        let physical_len = if first == 0x01 {
          free_outputs(out_elems, out_nulls);
          return Err(AbiError::UnsupportedType(String::from(
            "external TOAST varlena cannot be decoded by the ABI host",
          )));
        } else if (first & 0x01) != 0 {
          let len = usize::from(first >> 1);
          if len < 1 {
            free_outputs(out_elems, out_nulls);
            return Err(array_data_err(
              "corrupt ArrayType: zero-length 1-byte varlena element",
            ));
          }
          len
        } else if (first & 0x03) == 0x02 {
          free_outputs(out_elems, out_nulls);
          return Err(AbiError::UnsupportedType(String::from(
            "compressed varlena cannot be decoded by the ABI host",
          )));
        } else {
          if cursor
            .checked_add(VARHDRSZ)
            .is_none_or(|end| end > hdr.total_len)
          {
            free_outputs(out_elems, out_nulls);
            return Err(array_data_err(
              "corrupt ArrayType: truncated 4-byte varlena header",
            ));
          }
          let hdr_raw = read_unaligned(base.add(cursor).cast::<u32>());
          let len = ((hdr_raw >> 2) & 0x3FFF_FFFF) as usize;
          if len < VARHDRSZ {
            free_outputs(out_elems, out_nulls);
            return Err(array_data_err(
              "corrupt ArrayType: 4-byte varlena length smaller than header",
            ));
          }
          len
        };
        let Some(next) = cursor.checked_add(physical_len) else {
          free_outputs(out_elems, out_nulls);
          return Err(AbiError::Memory(String::from(
            "array payload cursor overflow",
          )));
        };
        if next > hdr.total_len {
          free_outputs(out_elems, out_nulls);
          return Err(array_data_err(
            "corrupt ArrayType: varlena element exceeds total length",
          ));
        }
        let raw = match try_varlena_to_bytes(raw_ptr) {
          Ok(raw) => raw,
          Err(err) => {
            free_outputs(out_elems, out_nulls);
            return Err(err);
          }
        };
        let copied = match try_bytes_to_varlena(raw) {
          Ok(ptr) => ptr,
          Err(err) => {
            free_outputs(out_elems, out_nulls);
            return Err(AbiError::Memory(err.to_string()));
          }
        };
        *out_elems.add(i) = copied as PgDatum;
        Some(next)
      } else if req.elmlen == -2 {
        let rest = slice::from_raw_parts(base.add(cursor), hdr.total_len - cursor);
        let Some(nul_pos) = rest.iter().position(|&b| b == 0) else {
          free_outputs(out_elems, out_nulls);
          return Err(array_data_err(
            "corrupt ArrayType: unterminated cstring element",
          ));
        };
        *out_elems.add(i) = base.add(cursor) as PgDatum;
        cursor.checked_add(nul_pos + 1)
      } else {
        None
      }
    };
    let Some(next_cursor) = step else {
      // SAFETY: Releases temporary output arrays on cursor overflow or invalid layout.
      unsafe { free_outputs(out_elems, out_nulls) };
      return Err(AbiError::Memory(String::from(
        "array payload cursor overflow",
      )));
    };
    cursor = next_cursor;
  }

  // Publish caller output slots only after every element decoded without error.
  if !req.elemsp.is_null() {
    // SAFETY: Caller supplied writable output pointer.
    unsafe { *req.elemsp = out_elems };
  }
  if !req.nullsp.is_null() {
    // SAFETY: Caller supplied writable output pointer.
    unsafe { *req.nullsp = out_nulls };
  }
  if !req.nelemsp.is_null() {
    // SAFETY: Caller supplied writable output pointer.
    unsafe { *req.nelemsp = hdr.nelems_c_int };
  }
  Ok(())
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
    if let Err(err) = unsafe { deconstruct_array_impl(&*req) } {
      raise_abi_error(err);
    }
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
    if let Err(err) = unsafe { deconstruct_array_impl(&req) } {
      raise_abi_error(err);
    }
  })
}

/// Minimal state for PostgreSQL `array_create_iterator` / `array_iterate` / `array_free_iterator`.
#[repr(C)]
pub struct PgArrayIterator {
  elems: *mut PgDatum,
  nulls: *mut bool,
  nelems: c_int,
  next_idx: c_int,
  elmlen: i16,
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
      let elmlen = match builtin_elem_layout(hdr.elemtype) {
        Ok((elmlen, ..)) => elmlen,
        Err(err) => raise_abi_error(err),
      };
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
      if it.is_null() {
        free_varlena_elems(elems, nulls, nelems, elmlen);
        free_outputs(elems, nulls);
        return null_mut();
      }
      (*it).elems = elems;
      (*it).nulls = nulls;
      (*it).nelems = nelems;
      (*it).next_idx = 0;
      (*it).elmlen = elmlen;
      it
    }
  })
}

/// Frees copied varlena elements allocated by `deconstruct_array_impl` for `elmlen == -1`.
///
/// # Safety
/// `elems` and `nulls` must come from `deconstruct_array_impl` with `nelems` entries.
unsafe fn free_varlena_elems(elems: *mut PgDatum, nulls: *mut bool, nelems: c_int, elmlen: i16) {
  if elmlen != -1 || elems.is_null() || nelems <= 0 {
    return;
  }
  for idx in 0..nelems as usize {
    // SAFETY: `nulls` and `elems` hold `nelems` initialized entries when non-null.
    unsafe {
      let isnull = !nulls.is_null() && *nulls.add(idx);
      if !isnull {
        let ptr = *elems.add(idx) as *mut c_void;
        if !ptr.is_null() {
          pfree(ptr);
        }
      }
    }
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
  ffi_guard(false, || {
    if iterator.is_null() {
      return false;
    }
    // SAFETY: Advances index across `0..nelems`.
    unsafe {
      let it = &mut *iterator;
      if it.next_idx < 0 || it.next_idx >= it.nelems || it.elems.is_null() {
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
pub unsafe extern "C" fn array_free_iterator(iterator: *mut PgArrayIterator) {
  ffi_guard((), || {
    if iterator.is_null() {
      return;
    }
    // SAFETY: `iterator` was allocated by `array_create_iterator` in the active `MemoryContext`.
    unsafe {
      let it = &*iterator;
      free_varlena_elems(it.elems, it.nulls, it.nelems, it.elmlen);
      free_outputs(it.elems, it.nulls);
      pfree(iterator.cast::<c_void>());
    }
  });
}

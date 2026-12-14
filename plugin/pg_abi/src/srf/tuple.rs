//! Materialized PostgreSQL rows (`HeapTupleData`) and tuplestore entries.

use core::{
  ffi::{c_int, c_void},
  ptr::{from_mut, null_mut},
};

use anydb_base::{Oid, OwnedDatum, SqlType};
use anydb_pg_err::OidMap;

use crate::{
  abi_type::{ItemPointerData, PgDatum, PgOid},
  error::{AbiError, Result},
  error_shim::raise_abi_error,
  ffi::ffi_guard,
  srf::desc::{PgTupleDesc, form_attr_base},
  varlena::{owned_to_pg_datum, pg_datum_to_owned},
};

/// Mirrors PostgreSQL `HeapTupleData` prefix, extended with Rust-owned decoded columns.
///
/// The first four fields match PG 19 exactly so inline `HeapTupleGetDatum(tuple)` can read
/// `t_data`; `t_data` points back at this object and the exported `HeapTupleHeaderGetDatum`
/// returns it unchanged.
#[repr(C)]
pub struct PgHeapTuple {
  /// Tuple data length (`sizeof(*t_data)` as modelled here).
  pub t_len: u32,
  /// Self item pointer.
  pub t_self: ItemPointerData,
  /// Table OID.
  pub t_table_oid: PgOid,
  /// Tuple header pointer (self-reference).
  pub t_data: *mut c_void,
  /// Decoded column values when formed via `heap_form_tuple`.
  pub col_li: Vec<OwnedDatum>,
  /// Column SQL types matching `col_li`.
  pub ty_li: Vec<SqlType>,
}

impl PgHeapTuple {
  pub(crate) fn new(col_li: Vec<OwnedDatum>, ty_li: Vec<SqlType>) -> *mut Self {
    let mut boxed = Box::new(Self {
      t_len: size_of::<Self>() as u32,
      t_self: ItemPointerData::default(),
      t_table_oid: 0,
      t_data: null_mut(),
      col_li,
      ty_li,
    });
    let ptr = from_mut(boxed.as_mut());
    // SAFETY: Self-referential header pointer stays valid for the Box's lifetime.
    unsafe { (*ptr).t_data = ptr.cast::<c_void>() };
    Box::into_raw(boxed)
  }

  /// Frees a tuple allocated by [`PgHeapTuple::new`].
  ///
  /// # Safety
  /// `tuple` must be null or come from this module.
  pub(crate) unsafe fn free(tuple: *mut Self) {
    if !tuple.is_null() {
      // SAFETY: Reclaims the Box created by `PgHeapTuple::new`.
      unsafe { drop(Box::from_raw(tuple)) };
    }
  }

  /// Moves the decoded columns out of a tuple allocated by [`PgHeapTuple::new`].
  ///
  /// # Safety
  /// `tuple` must come from this module and must not be used afterwards.
  pub(crate) unsafe fn into_col_li(tuple: *mut Self) -> Vec<OwnedDatum> {
    // SAFETY: Reclaims the Box created by `PgHeapTuple::new`.
    let owned = unsafe { *Box::from_raw(tuple) };
    owned.col_li
  }
}

/// Materializes one tuple, failing on an unknown column OID or a datum that
/// cannot cross the C-ABI boundary.
///
/// # Safety
/// `tupdesc` must match `values`/`isnull` arrays of length `tupdesc->natts`.
unsafe fn form_tuple_checked(
  tupdesc: *mut PgTupleDesc,
  values: *mut PgDatum,
  isnull: *mut bool,
) -> Result<*mut PgHeapTuple> {
  if tupdesc.is_null() {
    return Ok(null_mut());
  }
  // SAFETY: Reads `tupdesc` columns and materializes `OwnedDatum` entries.
  unsafe {
    let n = usize::try_from((*tupdesc).natts).unwrap_or(0);
    let base = form_attr_base(tupdesc);
    let mut col_li = Vec::with_capacity(n);
    let mut ty_li = Vec::with_capacity(n);
    for i in 0..n {
      let oid = (*base.add(i)).atttypid;
      let ty = OidMap::from_oid(Oid(oid))
        .ok_or_else(|| AbiError::UnsupportedType(format!("unknown PostgreSQL type OID {oid}")))?;
      let null_flag = !isnull.is_null() && *isnull.add(i);
      let d = if values.is_null() { 0 } else { *values.add(i) };
      col_li.push(pg_datum_to_owned(d, null_flag, ty)?);
      ty_li.push(ty);
    }
    Ok(PgHeapTuple::new(col_li, ty_li))
  }
}

/// Exported PostgreSQL `heap_form_tuple`.
///
/// # Safety
/// `tupdesc` must match `values`/`isnull` arrays of length `tupdesc->natts`.
#[unsafe(export_name = "heap_form_tuple")]
pub unsafe extern "C" fn heap_form_tuple(
  tupdesc: *mut PgTupleDesc,
  values: *mut PgDatum,
  isnull: *mut bool,
) -> *mut PgHeapTuple {
  ffi_guard(null_mut(), || {
    // SAFETY: Forwarded caller contract.
    match unsafe { form_tuple_checked(tupdesc, values, isnull) } {
      Ok(tuple) => tuple,
      Err(err) => raise_abi_error(err),
    }
  })
}

/// Exported PostgreSQL `heap_deform_tuple`.
///
/// # Safety
/// `tuple` must be valid `PgHeapTuple`; `values` and `isnull` must hold enough slots.
#[unsafe(export_name = "heap_deform_tuple")]
pub unsafe extern "C" fn heap_deform_tuple(
  tuple: *mut PgHeapTuple,
  _tupdesc: *mut PgTupleDesc,
  values: *mut PgDatum,
  isnull: *mut bool,
) {
  ffi_guard((), || {
    if tuple.is_null() {
      return;
    }
    // SAFETY: Converts `OwnedDatum` fields back to PG datums into caller buffers.
    unsafe {
      let ht = &*tuple;
      for (i, val) in ht.col_li.iter().enumerate() {
        let Some(ty) = ht.ty_li.get(i).copied() else {
          raise_abi_error(AbiError::UnsupportedType(format!(
            "tuple column {i} has no recorded SQL type"
          )));
        };
        let (d, is_null) = match owned_to_pg_datum(val, ty) {
          Ok(pair) => pair,
          Err(err) => raise_abi_error(err),
        };
        if !values.is_null() {
          *values.add(i) = d;
        }
        if !isnull.is_null() {
          *isnull.add(i) = is_null;
        }
      }
    }
  });
}

/// Exported PostgreSQL `HeapTupleGetDatum`.
///
/// # Safety
/// `tuple` must point to a valid `PgHeapTuple`.
#[unsafe(export_name = "HeapTupleGetDatum")]
pub unsafe extern "C" fn heap_tuple_get_datum(tuple: *const PgHeapTuple) -> PgDatum {
  ffi_guard(0, || tuple as PgDatum)
}

/// Exported PostgreSQL `heap_getattr`.
///
/// # Safety
/// `tuple` and `isnull` must be valid pointers.
#[unsafe(export_name = "heap_getattr")]
pub unsafe extern "C" fn heap_getattr(
  tuple: *mut PgHeapTuple,
  attnum: c_int,
  _tupdesc: *mut PgTupleDesc,
  isnull: *mut bool,
) -> PgDatum {
  ffi_guard(0, || {
    if tuple.is_null() || attnum <= 0 {
      if !isnull.is_null() {
        // SAFETY: Valid output pointer.
        unsafe { *isnull = true };
      }
      return 0;
    }
    let idx = (attnum - 1) as usize;
    // SAFETY: Reads `col_li[idx]` and converts to PG datum.
    unsafe {
      let ht = &*tuple;
      let Some(val) = ht.col_li.get(idx) else {
        if !isnull.is_null() {
          *isnull = true;
        }
        return 0;
      };
      let Some(ty) = ht.ty_li.get(idx).copied() else {
        raise_abi_error(AbiError::UnsupportedType(format!(
          "tuple column {idx} has no recorded SQL type"
        )));
      };
      let (d, flag) = match owned_to_pg_datum(val, ty) {
        Ok(pair) => pair,
        Err(err) => raise_abi_error(err),
      };
      if !isnull.is_null() {
        *isnull = flag;
      }
      d
    }
  })
}

/// Minimal `Tuplestorestate` collecting materialized rows from extensions.
#[repr(C)]
pub struct PgTuplestore {
  /// Collected rows in insertion order.
  pub row_li: Vec<Vec<OwnedDatum>>,
  /// Associated column types if initialized with a `TupleDesc`.
  pub ty_li: Vec<SqlType>,
}

/// Exported PostgreSQL `tuplestore_begin_heap`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "tuplestore_begin_heap")]
pub unsafe extern "C" fn tuplestore_begin_heap(
  _random_access: bool,
  _inter_xact: bool,
  _max_kbytes: c_int,
) -> *mut PgTuplestore {
  ffi_guard(null_mut(), || {
    Box::into_raw(Box::new(PgTuplestore {
      row_li: Vec::new(),
      ty_li: Vec::new(),
    }))
  })
}

/// Exported PostgreSQL `tuplestore_putvalues`.
///
/// # Safety
/// `state` and `tupdesc` must be valid pointers; `values`/`isnull` must match `tupdesc->natts`.
#[unsafe(export_name = "tuplestore_putvalues")]
pub unsafe extern "C" fn tuplestore_putvalues(
  state: *mut PgTuplestore,
  tupdesc: *mut PgTupleDesc,
  values: *mut PgDatum,
  isnull: *mut bool,
) {
  ffi_guard((), || {
    if state.is_null() || tupdesc.is_null() {
      return;
    }
    // SAFETY: Converts `values`/`isnull` according to `tupdesc` and appends the row.
    unsafe {
      let ht_ptr = match form_tuple_checked(tupdesc, values, isnull) {
        Ok(tuple) => tuple,
        Err(err) => raise_abi_error(err),
      };
      if !ht_ptr.is_null() {
        // Move the decoded columns out of the box instead of cloning them
        // before the box is released.
        let PgHeapTuple { col_li, ty_li, .. } = *Box::from_raw(ht_ptr);
        let st = &mut *state;
        if st.ty_li.is_empty() {
          st.ty_li = ty_li;
        }
        st.row_li.push(col_li);
      }
    }
  });
}

/// Exported PostgreSQL `tuplestore_puttuple`.
///
/// # Safety
/// `state` and `tuple` must be valid pointers.
#[unsafe(export_name = "tuplestore_puttuple")]
pub unsafe extern "C" fn tuplestore_puttuple(state: *mut PgTuplestore, tuple: *mut PgHeapTuple) {
  ffi_guard((), || {
    if state.is_null() || tuple.is_null() {
      return;
    }
    // SAFETY: Appends a row snapshot to the tuplestore.
    unsafe {
      let st = &mut *state;
      let ht = &*tuple;
      if st.ty_li.is_empty() {
        st.ty_li = ht.ty_li.clone();
      }
      st.row_li.push(ht.col_li.clone());
    }
  });
}

/// Exported PostgreSQL `tuplestore_end`.
///
/// # Safety
/// `state` must come from `tuplestore_begin_heap` or be null.
#[unsafe(export_name = "tuplestore_end")]
pub unsafe extern "C" fn tuplestore_end(state: *mut PgTuplestore) {
  ffi_guard((), || {
    if !state.is_null() {
      // SAFETY: Frees boxed tuplestore created by `tuplestore_begin_heap`.
      unsafe { drop(Box::from_raw(state)) };
    }
  });
}

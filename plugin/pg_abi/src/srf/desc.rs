//! PostgreSQL 19 `TupleDescData` layout, allocation and the exported descriptor entries.

use core::{
  alloc::Layout,
  ffi::{CStr, c_char, c_int, c_void},
  ptr::{null_mut, with_exposed_provenance_mut},
};
use std::alloc::{alloc_zeroed, dealloc};

use anydb_plugin_core::{
  SQLSTATE_DATA_EXCEPTION, SQLSTATE_OUT_OF_MEMORY, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
};

use crate::{
  abi_type::{FunctionCallInfoBaseData, PgOid},
  err_table::PgDiag,
  error::{AbiError, Result},
  error_shim::raise_abi_error,
  ffi::ffi_guard,
  fmgr::DEFAULT_COLLATION_OID,
  oid_map::OidMap,
  srf::context::PgReturnSetInfo,
};

/// `FormData_pg_attribute` size on 64-bit PostgreSQL 19 builds.
pub const FORM_ATTR_LEN: usize = 100;
/// `CompactAttribute` size.
pub const COMPACT_ATTR_LEN: usize = 8;
/// `TupleDescData` fixed prefix size up to `compact_attrs` (including pointer padding).
pub const TUPLE_DESC_HEAD_LEN: usize = 32;

/// Fixed prefix of PostgreSQL 19 `TupleDescData` (`access/tupdesc.h`).
///
/// The trailing `CompactAttribute[]` and `FormData_pg_attribute[]` arrays are allocated
/// contiguously in one block; use the accessor helpers below rather than constructing this type.
#[repr(C)]
pub struct PgTupleDesc {
  /// Number of attributes.
  pub natts: c_int,
  /// Composite type OID.
  pub tdtypeid: PgOid,
  /// Composite typmod.
  pub tdtypmod: i32,
  /// Reference count.
  pub tdrefcount: c_int,
  /// First attribute without a cached offset.
  pub first_non_cached_offset_attr: c_int,
  /// First nullable/missing/dropped/non-byval attribute.
  pub first_non_guaranteed_attr: c_int,
  /// Constraints pointer.
  pub constr: *mut c_void,
}

/// Mirrors PostgreSQL 19 `CompactAttribute`.
#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct CompactAttribute {
  /// Cached offset or `-1`.
  pub attcacheoff: i16,
  /// Attribute length or negative varlena tag.
  pub attlen: i16,
  /// Pass-by-value flag.
  pub attbyval: bool,
  /// Alignment requirement in bytes.
  pub attalignby: u8,
  /// Packed flags: packable, hasmissing, dropped, generated.
  pub flags: u8,
  /// Not-null constraint status.
  pub attnullability: u8,
}

/// Mirrors PostgreSQL 19 `FormData_pg_attribute` prefix as stored in a tuple descriptor.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct FormDataPgAttribute {
  /// Relation OID.
  pub attrelid: PgOid,
  /// Attribute name (`NameData`).
  pub attname: [u8; 64],
  /// Attribute type OID.
  pub atttypid: PgOid,
  /// Type length.
  pub attlen: i16,
  /// 1-based attribute number.
  pub attnum: i16,
  /// Type modifier.
  pub atttypmod: i32,
  /// Declared array dimensions.
  pub attndims: i16,
  /// Pass-by-value flag.
  pub attbyval: bool,
  /// Type alignment tag.
  pub attalign: u8,
  /// Type storage tag.
  pub attstorage: u8,
  /// Compression method.
  pub attcompression: u8,
  /// Not-null flag.
  pub attnotnull: bool,
  /// Has default.
  pub atthasdef: bool,
  /// Has missing value.
  pub atthasmissing: bool,
  /// Identity tag.
  pub attidentity: u8,
  /// Generated-column tag.
  pub attgenerated: u8,
  /// Dropped flag.
  pub attisdropped: bool,
  /// Local-definition flag.
  pub attislocal: bool,
  /// Inheritance count.
  pub attinhcount: i16,
  /// Collation OID.
  pub attcollation: PgOid,
}

impl Default for FormDataPgAttribute {
  fn default() -> Self {
    Self {
      attrelid: 0,
      attname: [0; 64],
      atttypid: 0,
      attlen: 0,
      attnum: 0,
      atttypmod: 0,
      attndims: 0,
      attbyval: false,
      attalign: 0,
      attstorage: 0,
      attcompression: 0,
      attnotnull: false,
      atthasdef: false,
      atthasmissing: false,
      attidentity: 0,
      attgenerated: 0,
      attisdropped: false,
      attislocal: true,
      attinhcount: 0,
      attcollation: 0,
    }
  }
}

/// `(typlen, typbyval, typalign, alignby, typstorage)` for a PostgreSQL type OID.
fn pg_type_layout(oid: PgOid) -> (i16, bool, u8, u8, u8) {
  match oid {
    OidMap::BOOL => (1, true, b'c', 1, b'p'),
    OidMap::INT2 => (2, true, b's', 2, b'p'),
    OidMap::INT4 | OidMap::OID | OidMap::FLOAT4 => (4, true, b'i', 4, b'p'),
    OidMap::INT8 | OidMap::FLOAT8 => (8, true, b'd', 8, b'p'),
    OidMap::NAME => (64, false, b'c', 1, b'p'),
    OidMap::TEXT | OidMap::VARCHAR | OidMap::BPCHAR | OidMap::BYTEA => (-1, false, b'i', 4, b'x'),
    _ => (-1, false, b'i', 4, b'x'),
  }
}

fn tuple_desc_layout(natts: usize) -> Option<Layout> {
  let compact = natts.checked_mul(COMPACT_ATTR_LEN)?;
  let attrs = natts.checked_mul(FORM_ATTR_LEN)?;
  let total = TUPLE_DESC_HEAD_LEN
    .checked_add(compact)?
    .checked_add(attrs)?;
  Layout::from_size_align(total, 8).ok()
}

#[inline]
fn compact_attr_ptr(desc: *mut PgTupleDesc, idx: usize) -> *mut CompactAttribute {
  // The contiguous block reserves `natts` compact slots at offset 32; the address is exposed so
  // the deliberately-offset pointer does not forge a stricter alignment from a `u8` pointer.
  with_exposed_provenance_mut(desc as usize + TUPLE_DESC_HEAD_LEN + idx * COMPACT_ATTR_LEN)
}

/// Validates and returns `(*desc).natts` as `usize`, failing closed on negative counts.
///
/// # Safety
/// `desc` must point at a live `PgTupleDesc`.
#[inline]
pub(crate) unsafe fn checked_natts(desc: *const PgTupleDesc) -> Result<usize> {
  // SAFETY: Caller guarantees `desc` points at a live tuple descriptor.
  let natts = unsafe { (*desc).natts };
  usize::try_from(natts).map_err(|_| {
    AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_DATA_EXCEPTION,
      format!("corrupt TupleDesc: negative natts {natts}"),
    )))
  })
}

#[inline]
pub(crate) unsafe fn form_attr_base(desc: *mut PgTupleDesc) -> Result<*mut FormDataPgAttribute> {
  // SAFETY: `desc` points at a live tuple descriptor allocated by this module.
  let natts = unsafe { checked_natts(desc) }?;
  // Form attributes follow the compact array in the same allocation.
  Ok(with_exposed_provenance_mut(
    desc as usize + TUPLE_DESC_HEAD_LEN + natts * COMPACT_ATTR_LEN,
  ))
}

#[inline]
fn form_attr_ptr(desc: *mut PgTupleDesc, natts: usize, idx: usize) -> *mut FormDataPgAttribute {
  with_exposed_provenance_mut::<FormDataPgAttribute>(
    desc as usize + TUPLE_DESC_HEAD_LEN + natts * COMPACT_ATTR_LEN,
  )
  // SAFETY: `idx` is checked against `natts` by callers.
  .wrapping_add(idx)
}

/// Frees a tuple descriptor allocated by `CreateTemplateTupleDesc`.
///
/// # Safety
/// `desc` must be null or originate from this module's allocator.
pub(crate) unsafe fn tuple_desc_free(desc: *mut PgTupleDesc) {
  if desc.is_null() {
    return;
  }
  // SAFETY: `desc` was checked non-null and points at a live descriptor block.
  let Ok(natts) = usize::try_from(unsafe { (*desc).natts }) else {
    return;
  };
  if let Some(layout) = tuple_desc_layout(natts) {
    // SAFETY: Matches the `alloc_zeroed` call in `create_template_tuple_desc` with the same layout.
    unsafe { dealloc(desc.cast::<u8>(), layout) };
  }
}

/// Fallible `CreateTemplateTupleDesc` returning `Result` so callers with live `Drop` locals can
/// clean up before unwinding across the C trampoline.
///
/// # Safety
/// Must be called from an initialized host thread.
pub(crate) unsafe fn try_create_template_tuple_desc(natts: c_int) -> Result<*mut PgTupleDesc> {
  let Ok(n) = usize::try_from(natts) else {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_DATA_EXCEPTION,
      "CreateTemplateTupleDesc: negative attribute count",
    ))));
  };
  let Some(layout) = tuple_desc_layout(n) else {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      "CreateTemplateTupleDesc: attribute count overflow",
    ))));
  };
  // SAFETY: Allocates a zeroed contiguous descriptor block with the computed layout.
  let raw = unsafe { alloc_zeroed(layout) };
  let base = with_exposed_provenance_mut::<PgTupleDesc>(raw as usize);
  if base.is_null() {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_OUT_OF_MEMORY,
      "out of memory",
    ))));
  }
  // SAFETY: `base` owns at least `TUPLE_DESC_HEAD_LEN` bytes.
  unsafe {
    (*base).natts = natts;
    (*base).tdtypeid = 2249; // RECORDOID
    (*base).tdtypmod = -1;
    (*base).tdrefcount = 1;
    (*base).first_non_cached_offset_attr = natts;
    (*base).first_non_guaranteed_attr = 0;
    (*base).constr = null_mut();
    for idx in 0..n {
      let compact = &mut *compact_attr_ptr(base, idx);
      *compact = CompactAttribute {
        attcacheoff: -1,
        attlen: -1,
        attbyval: false,
        attalignby: 4,
        flags: 0,
        attnullability: b'f',
      };
      let attr = &mut *form_attr_ptr(base, n, idx);
      *attr = FormDataPgAttribute::default();
    }
  }
  Ok(base)
}

/// Exported PostgreSQL `CreateTemplateTupleDesc`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "CreateTemplateTupleDesc")]
pub unsafe extern "C" fn create_template_tuple_desc(natts: c_int) -> *mut PgTupleDesc {
  ffi_guard(null_mut(), || {
    // SAFETY: Forwarded caller contract; no `Drop` locals remain if `raise_abi_error` unwinds.
    match unsafe { try_create_template_tuple_desc(natts) } {
      Ok(base) => base,
      Err(err) => raise_abi_error(err),
    }
  })
}

/// Fallible `TupleDescInitEntry` returning `Result` so callers with live `Drop` locals can clean
/// up before unwinding across the C trampoline.
///
/// # Safety
/// `desc` must come from `CreateTemplateTupleDesc` and `attribute_name` must be null or valid C string.
pub(crate) unsafe fn try_tuple_desc_init_entry(
  desc: *mut PgTupleDesc,
  attribute_number: i16,
  attribute_name: *const c_char,
  oidtypeid: PgOid,
  typmod: i32,
  attdim: c_int,
) -> Result<()> {
  if desc.is_null() || attribute_number <= 0 {
    return Ok(());
  }
  // SAFETY: `desc` was checked non-null and points at a live descriptor block.
  let natts = unsafe { checked_natts(desc) }?;
  let idx = (attribute_number - 1) as usize;
  if idx >= natts {
    return Ok(());
  }
  if attdim < 0 {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_DATA_EXCEPTION,
      "TupleDescInitEntry: negative attdim",
    ))));
  }
  let Ok(attndims) = i16::try_from(attdim) else {
    return Err(AbiError::PgError(Box::new(PgDiag::new(
      SQLSTATE_DATA_EXCEPTION,
      "TupleDescInitEntry: attdim out of range",
    ))));
  };
  let (typlen, typbyval, typalign, alignby, typstorage) = pg_type_layout(oidtypeid);
  // SAFETY: `idx < natts`, so both trailing arrays have a slot for it.
  unsafe {
    let attr = &mut *form_attr_ptr(desc, natts, idx);
    *attr = FormDataPgAttribute {
      attrelid: 0,
      attname: [0; 64],
      atttypid: oidtypeid,
      attlen: typlen,
      attnum: attribute_number,
      atttypmod: typmod,
      attndims,
      attbyval: typbyval,
      attalign: typalign,
      attstorage: typstorage,
      attcompression: 0,
      attnotnull: false,
      atthasdef: false,
      atthasmissing: false,
      attidentity: 0,
      attgenerated: 0,
      attisdropped: false,
      attislocal: true,
      attinhcount: 0,
      attcollation: DEFAULT_COLLATION_OID,
    };
    if !attribute_name.is_null() {
      let bytes = CStr::from_ptr(attribute_name).to_bytes();
      let copy_len = bytes.len().min(63);
      attr.attname[..copy_len].copy_from_slice(&bytes[..copy_len]);
      attr.attname[copy_len] = 0;
    }
    let compact = &mut *compact_attr_ptr(desc, idx);
    *compact = CompactAttribute {
      attcacheoff: -1,
      attlen: typlen,
      attbyval: typbyval,
      attalignby: alignby,
      flags: 0,
      attnullability: b'f',
    };
  }
  Ok(())
}

/// Exported PostgreSQL `TupleDescInitEntry`.
///
/// # Safety
/// `desc` must come from `CreateTemplateTupleDesc`.
#[unsafe(export_name = "TupleDescInitEntry")]
pub unsafe extern "C" fn tuple_desc_init_entry(
  desc: *mut PgTupleDesc,
  attribute_number: i16,
  attribute_name: *const c_char,
  oidtypeid: PgOid,
  typmod: i32,
  attdim: c_int,
) {
  ffi_guard((), || {
    // SAFETY: Forwarded caller contract; no `Drop` locals remain if `raise_abi_error` unwinds.
    if let Err(err) = unsafe {
      try_tuple_desc_init_entry(
        desc,
        attribute_number,
        attribute_name,
        oidtypeid,
        typmod,
        attdim,
      )
    } {
      raise_abi_error(err);
    }
  });
}

/// Exported PostgreSQL `BlessTupleDesc`.
///
/// # Safety
/// `tupdesc` must be a valid `PgTupleDesc` pointer or null.
#[unsafe(export_name = "BlessTupleDesc")]
pub unsafe extern "C" fn bless_tuple_desc(tupdesc: *mut PgTupleDesc) -> *mut PgTupleDesc {
  ffi_guard(null_mut(), || tupdesc)
}

/// Exported PostgreSQL `get_call_result_type` for composite / scalar SRF result descriptors.
///
/// # Safety
/// Output pointers must be null or point to writable `Oid` / `TupleDesc` slots.
#[unsafe(export_name = "get_call_result_type")]
pub unsafe extern "C" fn get_call_result_type(
  fcinfo: *mut FunctionCallInfoBaseData,
  result_type_id: *mut PgOid,
  result_tuple_desc: *mut *mut PgTupleDesc,
) -> c_int {
  // PostgreSQL 19 `TypeFuncClass` ordinals.
  const TYPEFUNC_SCALAR: c_int = 0;
  const TYPEFUNC_COMPOSITE: c_int = 1;
  ffi_guard(TYPEFUNC_SCALAR, || {
    if !fcinfo.is_null() {
      // SAFETY: Checks `ReturnSetInfo::expected_desc` if caller provided a composite descriptor.
      unsafe {
        if !(*fcinfo).resultinfo.is_null() {
          let rs = &*(*fcinfo).resultinfo.cast::<PgReturnSetInfo>();
          if !rs.expected_desc.is_null() {
            if !result_tuple_desc.is_null() {
              *result_tuple_desc = rs.expected_desc;
            }
            if !result_type_id.is_null() {
              *result_type_id = (*rs.expected_desc).tdtypeid;
            }
            return TYPEFUNC_COMPOSITE;
          }
        }
      }
    }
    if !result_tuple_desc.is_null() {
      // SAFETY: Zeroes output pointer when scalar.
      unsafe { *result_tuple_desc = null_mut() };
    }
    TYPEFUNC_SCALAR
  })
}

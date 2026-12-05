//! Binary layout definitions matching PostgreSQL 19 `fmgr.h` and `postgres.h`.

use core::{
  ffi::{c_char, c_int, c_uchar, c_void},
  mem::zeroed,
  ptr::{from_mut, null_mut},
};

/// PostgreSQL object identifier (`Oid`).
pub type PgOid = u32;

/// PostgreSQL pointer-sized `Datum` (`uintptr_t`).
pub type PgDatum = usize;

/// PostgreSQL 19 numeric version (`PG_VERSION_NUM`).
pub const PG_VERSION_NUM: c_int = 190_000;

/// PostgreSQL `FUNC_MAX_ARGS`.
pub const FUNC_MAX_ARGS: usize = 100;

/// PostgreSQL `INDEX_MAX_KEYS`.
pub const INDEX_MAX_KEYS: c_int = 32;

/// PostgreSQL `NAMEDATALEN`.
pub const NAMEDATALEN: c_int = 64;

/// PostgreSQL `MAXIMUM_ALIGNOF` on 64-bit platforms.
pub const MAXIMUM_ALIGNOF: usize = 8;

/// PostgreSQL `MAXALIGN` rounding.
#[inline]
pub const fn maxalign(len: usize) -> usize {
  (len + MAXIMUM_ALIGNOF - 1) & !(MAXIMUM_ALIGNOF - 1)
}

/// PostgreSQL C V1 function entry point signature (`PGFunction`).
pub type PgV1Fn = unsafe extern "C" fn(*mut FunctionCallInfoBaseData) -> PgDatum;

/// PostgreSQL `PG_MODULE_MAGIC` query signature (`Pg_magic_func`).
pub type PgMagicFn = unsafe extern "C" fn() -> *const PgMagicStruct;

/// PostgreSQL `PG_FUNCTION_INFO_V1` metadata query signature (`pg_finfo_<fn>`).
pub type PgFinfoFn = unsafe extern "C" fn() -> *const PgFinfoRecord;

/// PostgreSQL module initializer / destructor signature (`_PG_init`, `_PG_fini`).
pub type PgInitFn = unsafe extern "C" fn();

/// Mirrors PostgreSQL `ItemPointerData` (`storage/itemptr.h`).
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct ItemPointerData {
  /// Block identifier (`BlockIdData`, four bytes).
  pub ip_blkid: [u8; 4],
  /// Offset within the block.
  pub ip_posid: u16,
}

/// Mirrors PostgreSQL `NullableDatum` (`fmgr.h`).
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct NullableDatum {
  /// Raw datum bits or pointer value.
  pub value: PgDatum,
  /// Nullness flag.
  pub isnull: bool,
}

/// Mirrors PostgreSQL `FmgrInfo` (`fmgr.h`).
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct FmgrInfo {
  /// Pointer to the C V1 function entry point.
  pub fn_addr: Option<PgV1Fn>,
  /// Catalog OID of the invoked function.
  pub fn_oid: PgOid,
  /// Argument count (`0..=FUNC_MAX_ARGS`).
  pub fn_nargs: i16,
  /// `true` for `STRICT` functions.
  pub fn_strict: bool,
  /// `true` for set-returning functions.
  pub fn_retset: bool,
  /// Statistics level tag.
  pub fn_stats: c_uchar,
  /// Persistent handler cache pointer.
  pub fn_extra: *mut c_void,
  /// Memory context owning `fn_extra`.
  pub fn_mcxt: *mut c_void,
  /// Parse-tree node pointer (`fn_expr`).
  pub fn_expr: *mut c_void,
}

impl Default for FmgrInfo {
  fn default() -> Self {
    Self {
      fn_addr: None,
      fn_oid: 0,
      fn_nargs: 0,
      fn_strict: true,
      fn_retset: false,
      fn_stats: 0,
      fn_extra: null_mut(),
      fn_mcxt: null_mut(),
      fn_expr: null_mut(),
    }
  }
}

/// Header portion of PostgreSQL `FunctionCallInfoBaseData` (`fmgr.h`).
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct FunctionCallInfoBaseData {
  /// Lookup info for this invocation.
  pub flinfo: *mut FmgrInfo,
  /// Call context pointer (`TriggerData`, etc.).
  pub context: *mut c_void,
  /// Optional result-info pointer (`ReturnSetInfo`).
  pub resultinfo: *mut c_void,
  /// Collation OID (`InvalidOid = 0` or `DEFAULT_COLLATION_OID = 100`).
  pub fncollation: PgOid,
  /// Output null flag mutated by `PG_RETURN_NULL()`.
  pub isnull: bool,
  /// Actual argument count passed to the function.
  pub nargs: i16,
}

/// Full stack frame containing `FunctionCallInfoBaseData` followed seamlessly by `args[FUNC_MAX_ARGS]`.
///
/// The frame is intentionally a plain `Copy`-like POD aggregate with no `Drop` implementation, so a
/// C `siglongjmp` cannot skip Rust destructors while the callee unwinds.
#[repr(C)]
pub struct CallInfoFrame {
  /// PostgreSQL `FunctionCallInfoBaseData` header.
  pub base: FunctionCallInfoBaseData,
  /// Inline flexible argument array matching C `NullableDatum args[]`.
  pub arg_li: [NullableDatum; FUNC_MAX_ARGS],
}

impl CallInfoFrame {
  /// Initializes a zeroed call frame bound to `flinfo` with `nargs` arguments.
  ///
  /// Returns `None` when `nargs` exceeds `FUNC_MAX_ARGS`, so callers never hand a C callee an
  /// argument count larger than the embedded array.
  pub fn new(flinfo: &mut FmgrInfo, nargs: usize, collation: PgOid) -> Option<Self> {
    if nargs > FUNC_MAX_ARGS {
      return None;
    }
    // SAFETY: All-zero representation is valid for FunctionCallInfoBaseData + NullableDatum array.
    let mut frame: Self = unsafe { zeroed() };
    frame.base.flinfo = from_mut(flinfo);
    frame.base.fncollation = collation;
    frame.base.isnull = false;
    frame.base.nargs = i16::try_from(nargs).unwrap_or(i16::MAX);
    Some(frame)
  }

  /// Pointer handed as `FunctionCallInfo` to V1 C functions.
  #[inline]
  pub fn as_fcinfo_ptr(&mut self) -> *mut FunctionCallInfoBaseData {
    from_mut(&mut self.base)
  }

  /// Stores one argument datum.
  #[inline]
  pub fn set_arg(&mut self, idx: usize, value: PgDatum, isnull: bool) {
    if let Some(slot) = self.arg_li.get_mut(idx) {
      slot.value = value;
      slot.isnull = isnull;
    }
  }
}

/// Mirrors PostgreSQL 19 `Pg_abi_values` (`fmgr.h`).
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct PgAbiValues {
  /// Major PG version (`PG_VERSION_NUM / 100`, e.g. `1900`).
  pub version: c_int,
  /// `FUNC_MAX_ARGS` (100).
  pub funcmaxargs: c_int,
  /// `INDEX_MAX_KEYS` (32).
  pub indexmaxkeys: c_int,
  /// `NAMEDATALEN` (64).
  pub namedatalen: c_int,
  /// `FLOAT8PASSBYVAL` (1 on 64-bit).
  pub float8byval: c_int,
  /// Extra ABI suffix tag (`FMGR_ABI_EXTRA`).
  pub abi_extra: [u8; 32],
}

/// Mirrors PostgreSQL 19 `Pg_magic_struct` (`fmgr.h`).
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct PgMagicStruct {
  /// `sizeof(Pg_magic_struct)`.
  pub len: c_int,
  /// ABI compatibility fields.
  pub abi_fields: PgAbiValues,
  /// Optional extension module name.
  pub name: *const c_char,
  /// Optional extension version string.
  pub version: *const c_char,
}

/// Mirrors PostgreSQL `Pg_finfo_record` (`fmgr.h`).
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct PgFinfoRecord {
  /// Call convention version (`1` for `PG_FUNCTION_INFO_V1`).
  pub api_version: c_int,
}

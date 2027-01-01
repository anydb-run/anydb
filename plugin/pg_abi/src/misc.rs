//! Assorted PostgreSQL 19 backend shims required by upstream `contrib` extensions:
//! overflow-checked allocation, array helpers, bit utilities, reloptions, binary send/recv,
//! sorting and cooperative interrupt delivery.

use core::{
  ffi::{c_char, c_int, c_uint, c_void},
  mem::size_of,
  ptr::{copy_nonoverlapping, null_mut, read_unaligned, write_unaligned},
  slice,
};

use anydb_plugin_core::{
  SQLSTATE_DATA_EXCEPTION, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_STATEMENT_TOO_COMPLEX,
};
use crc32c_simd::CRC32_IEEE_TABLE;

use crate::{
  array::PgArrayHeader,
  error_shim::{raise_error, raise_now},
  ffi::ffi_guard,
  memctx::{palloc, palloc0, repalloc},
  spi_shim::active_host_abort,
  stringinfo::{StringInfoData, append_binary_string_info, init_string_info},
};

/// Maximum C call-chain stack growth before `check_stack_depth` aborts.
const STACK_DEPTH_LIMIT: usize = 512 * 1024;

unsafe extern "C" {
  /// Outermost C trampoline frame address recorded for the active call chain.
  fn anydb_abi_stack_base() -> usize;
}

/// Mirrors the head of PostgreSQL `local_relopts` (`access/reloptions.h`).
#[repr(C)]
struct LocalRelopts {
  options: *mut c_void,
  validators: *mut c_void,
  relopt_struct_size: usize,
}

const fn ones_table() -> [u8; 256] {
  let mut table = [0u8; 256];
  let mut idx = 0usize;
  while idx < 256 {
    table[idx] = (idx as u8).count_ones() as u8;
    idx += 1;
  }
  table
}

/// PostgreSQL traditional CRC-32 lookup table (normal form, Ethernet polynomial).
#[unsafe(export_name = "pg_crc32_table")]
pub static PG_CRC32_TABLE: [u32; 256] = CRC32_IEEE_TABLE;

/// PostgreSQL byte popcount lookup table.
#[unsafe(export_name = "pg_number_of_ones")]
pub static PG_NUMBER_OF_ONES: [u8; 256] = ones_table();

/// Exported PostgreSQL `palloc_mul`: `palloc(s1 * s2)` with overflow detection.
///
/// # Safety
/// Must be called with an initialized thread-local `MemoryContext`.
#[unsafe(export_name = "palloc_mul")]
pub unsafe extern "C" fn palloc_mul(s1: usize, s2: usize) -> *mut c_void {
  ffi_guard(null_mut(), || {
    let Some(total) = s1.checked_mul(s2) else {
      raise_now(SQLSTATE_PROGRAM_LIMIT_EXCEEDED, "palloc size overflow");
    };
    // SAFETY: Delegates to the thread-local `MemoryContext` arena.
    unsafe { palloc(total) }
  })
}

/// Exported PostgreSQL `palloc0_mul`: zeroed `palloc(s1 * s2)` with overflow detection.
///
/// # Safety
/// Must be called with an initialized thread-local `MemoryContext`.
#[unsafe(export_name = "palloc0_mul")]
pub unsafe extern "C" fn palloc0_mul(s1: usize, s2: usize) -> *mut c_void {
  ffi_guard(null_mut(), || {
    let Some(total) = s1.checked_mul(s2) else {
      raise_now(SQLSTATE_PROGRAM_LIMIT_EXCEEDED, "palloc0 size overflow");
    };
    // SAFETY: Delegates to the thread-local `MemoryContext` arena.
    unsafe { palloc0(total) }
  })
}

/// Exported PostgreSQL `repalloc_mul`: `repalloc(ptr, s1 * s2)` with overflow detection.
///
/// # Safety
/// `ptr` must be null or a live allocation owned by the active `MemoryContext`.
#[unsafe(export_name = "repalloc_mul")]
pub unsafe extern "C" fn repalloc_mul(ptr: *mut c_void, s1: usize, s2: usize) -> *mut c_void {
  ffi_guard(null_mut(), || {
    let Some(total) = s1.checked_mul(s2) else {
      raise_now(SQLSTATE_PROGRAM_LIMIT_EXCEEDED, "repalloc size overflow");
    };
    // SAFETY: Caller guarantees `ptr` is a live allocation from this arena.
    unsafe { repalloc(ptr, total) }
  })
}

/// Exported PostgreSQL `ArrayGetNItems`: product of `ndim` dimension lengths.
///
/// # Safety
/// `dims` must reference `ndim` readable `c_int` values when `ndim > 0`.
#[unsafe(export_name = "ArrayGetNItems")]
pub unsafe extern "C" fn array_get_n_items(ndim: c_int, dims: *const u8) -> c_int {
  ffi_guard(0, || {
    if ndim < 0 {
      raise_now(
        SQLSTATE_DATA_EXCEPTION,
        "invalid negative array dimension count",
      );
    }
    if ndim == 0 {
      return 0;
    }
    if dims.is_null() {
      raise_now(SQLSTATE_DATA_EXCEPTION, "null array dimensions pointer");
    }
    let base = dims;
    let mut total = 1i64;
    for idx in 0..ndim as usize {
      let mut raw = [0u8; 4];
      // SAFETY: Caller guarantees `ndim` readable dimension values; unaligned decoding avoids
      // an alignment assertion on the packed `ArrayType` layout.
      unsafe { copy_nonoverlapping(base.add(idx * 4), raw.as_mut_ptr(), 4) };
      let dim = i32::from_ne_bytes(raw);
      if dim < 0 {
        raise_now(SQLSTATE_DATA_EXCEPTION, "invalid negative array dimension");
      }
      let Some(next) = total.checked_mul(i64::from(dim)) else {
        raise_now(
          SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
          "array size exceeds maximum",
        );
      };
      total = next;
    }
    let Ok(count) = c_int::try_from(total) else {
      raise_now(
        SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
        "array size exceeds maximum",
      );
    };
    count
  })
}

/// Exported PostgreSQL `array_contains_nulls`.
///
/// # Safety
/// `array` must be null or point to a valid PostgreSQL `ArrayType`.
#[unsafe(export_name = "array_contains_nulls")]
pub unsafe extern "C" fn array_contains_nulls(array: *const c_void) -> bool {
  ffi_guard(false, || {
    if array.is_null() {
      return false;
    }
    // SAFETY: Caller guarantees a valid `ArrayType` header.
    let header = unsafe { read_unaligned(array.cast::<PgArrayHeader>()) };
    if header.ndim < 0 {
      raise_now(
        SQLSTATE_DATA_EXCEPTION,
        "corrupt ArrayType header: negative ndim",
      );
    }
    if header.dataoffset < 0 {
      raise_now(
        SQLSTATE_DATA_EXCEPTION,
        "corrupt ArrayType header: negative dataoffset",
      );
    }
    if header.ndim == 0 || header.dataoffset == 0 {
      return false;
    }
    // SAFETY: Dimension vector follows the fixed header inside the same allocation.
    let dims = unsafe { array.cast::<u8>().add(size_of::<PgArrayHeader>()) };
    // SAFETY: `dims` points at `ndim` readable dimension values.
    let count = unsafe { array_get_n_items(header.ndim, dims) };
    if count <= 0 {
      return false;
    }
    // The null bitmap starts after `sizeof(ArrayType) + 2 * sizeof(int) * ndim`, not at
    // `dataoffset` (which points at the payload after the bitmap).  Bit 1 means NOT NULL and
    // bit 0 means NULL, matching PostgreSQL's tuple bitmap convention.
    let bitmap_offset =
      size_of::<PgArrayHeader>() + 2 * size_of::<c_int>() * (header.ndim as usize);
    let bitmap_len = (count as usize).div_ceil(8);
    // SAFETY: `bitmap_offset` and `bitmap_len` stay inside a valid `ArrayType` allocation.
    let bitmap =
      unsafe { slice::from_raw_parts(array.cast::<u8>().add(bitmap_offset), bitmap_len) };
    (0..count as usize).any(|idx| (bitmap[idx >> 3] & (1 << (idx & 7))) == 0)
  })
}

/// PostgreSQL `pg_popcount_optimized` signature.
#[cfg(pg_popcount_fnptr)]
type PopcountFn = unsafe extern "C" fn(*const c_char, c_int) -> u64;

/// PostgreSQL `pg_popcount_masked_optimized` signature.
#[cfg(pg_popcount_fnptr)]
type PopcountMaskedFn = unsafe extern "C" fn(*const c_char, c_int, u8) -> u64;

/// Counts set bits in `bytes` bytes.
///
/// # Safety
/// `buf` must reference `bytes` readable bytes when `bytes > 0`.
unsafe extern "C" fn popcount_bytes(buf: *const c_char, bytes: c_int) -> u64 {
  ffi_guard(0, || {
    if buf.is_null() || bytes <= 0 {
      return 0;
    }
    // SAFETY: Caller guarantees `bytes` readable bytes.
    let input = unsafe { slice::from_raw_parts(buf.cast::<u8>(), bytes as usize) };
    input.iter().map(|byte| u64::from(byte.count_ones())).sum()
  })
}

/// Counts set bits after masking every byte with `mask`.
///
/// # Safety
/// `buf` must reference `bytes` readable bytes when `bytes > 0`.
unsafe extern "C" fn popcount_masked_bytes(buf: *const c_char, bytes: c_int, mask: u8) -> u64 {
  ffi_guard(0, || {
    if buf.is_null() || bytes <= 0 || mask == 0 {
      return 0;
    }
    // SAFETY: Caller guarantees `bytes` readable bytes.
    let input = unsafe { slice::from_raw_parts(buf.cast::<u8>(), bytes as usize) };
    input
      .iter()
      .map(|byte| u64::from((byte & mask).count_ones()))
      .sum()
  })
}

// A PG build with runtime CPU detection declares these names as function pointer variables
// (data relocations), while a portable build declares plain functions. The build script mirrors
// the discovered `pg_config.h` choice so the exported symbol kind always matches the `.so`.
#[cfg(pg_popcount_fnptr)]
#[unsafe(export_name = "pg_popcount_optimized")]
pub static PG_POPCOUNT_OPTIMIZED: PopcountFn = popcount_bytes;

#[cfg(pg_popcount_fnptr)]
#[unsafe(export_name = "pg_popcount_masked_optimized")]
pub static PG_POPCOUNT_MASKED_OPTIMIZED: PopcountMaskedFn = popcount_masked_bytes;

/// Exported PostgreSQL `pg_popcount_optimized`: count set bits in `bytes` bytes.
///
/// # Safety
/// `buf` must reference `bytes` readable bytes when `bytes > 0`.
#[cfg(not(pg_popcount_fnptr))]
#[unsafe(export_name = "pg_popcount_optimized")]
pub unsafe extern "C" fn pg_popcount_optimized(buf: *const c_char, bytes: c_int) -> u64 {
  ffi_guard(0, || {
    // SAFETY: Forwarded caller contract.
    unsafe { popcount_bytes(buf, bytes) }
  })
}

/// Exported PostgreSQL `pg_popcount_masked_optimized`.
///
/// # Safety
/// `buf` must reference `bytes` readable bytes when `bytes > 0`.
#[cfg(not(pg_popcount_fnptr))]
#[unsafe(export_name = "pg_popcount_masked_optimized")]
pub unsafe extern "C" fn pg_popcount_masked_optimized(
  buf: *const c_char,
  bytes: c_int,
  mask: u8,
) -> u64 {
  ffi_guard(0, || {
    // SAFETY: Forwarded caller contract.
    unsafe { popcount_masked_bytes(buf, bytes, mask) }
  })
}

/// Exported PostgreSQL `pg_qsort`.
///
/// # Safety
/// Standard C `qsort` contract on `base`, `nel`, `elsize` and `compar`.
#[unsafe(export_name = "pg_qsort")]
pub unsafe extern "C" fn pg_qsort(
  base: *mut c_void,
  nel: usize,
  elsize: usize,
  compar: Option<unsafe extern "C" fn(*const c_void, *const c_void) -> c_int>,
) {
  ffi_guard((), || {
    // SAFETY: Delegates directly to libc with the caller-provided contract.
    unsafe { libc::qsort(base, nel, elsize, compar) };
  });
}

/// Exported PostgreSQL `check_stack_depth`: rejects runaway C recursion.
///
/// The outermost C trampoline records the stack base of the active call chain,
/// so the check measures the real C nesting depth instead of the Rust caller
/// depth.
#[unsafe(export_name = "check_stack_depth")]
pub extern "C" fn check_stack_depth() {
  ffi_guard((), || {
    // SAFETY: The C trampoline owns the thread-local base for the active chain.
    let base = unsafe { anydb_abi_stack_base() };
    if base == 0 {
      return;
    }
    let marker = 0u8;
    let frame = (&raw const marker).addr();
    if base.abs_diff(frame) > STACK_DEPTH_LIMIT {
      // SAFETY: Raised inside the enclosing C trampoline frame.
      raise_now(SQLSTATE_STATEMENT_TOO_COMPLEX, "stack depth limit exceeded");
    }
  });
}

/// Exported PostgreSQL `ProcessInterrupts`.
///
/// The C trampoline keeps `InterruptPending` set while a `PluginHost` is
/// mounted, so extension polling loops reach this function. It raises the
/// diagnostic of the abort reason reported by the mounted host, distinguishing
/// user cancellation from statement, transaction or lock timeout.
#[unsafe(export_name = "ProcessInterrupts")]
pub extern "C" fn process_interrupts() {
  ffi_guard((), || {
    if let Some(reason) = active_host_abort() {
      // SAFETY: Raised inside the enclosing C trampoline frame.
      raise_now(reason.sqlstate(), reason.message());
    }
  });
}

/// Exported PostgreSQL `generic_restriction_selectivity`: returns the caller default.
///
/// `ltree` calls it from its restriction estimator; AnyDB carries no per-type
/// statistics here, so the estimator's own default is the only accurate value.
///
/// # Safety
/// All pointer arguments are accepted for ABI compatibility and are not dereferenced.
#[unsafe(export_name = "generic_restriction_selectivity")]
pub unsafe extern "C" fn generic_restriction_selectivity(
  _root: *mut c_void,
  _oproid: u32,
  _collation: u32,
  _args: *mut c_void,
  _var_relid: c_int,
  default_selectivity: f64,
) -> f64 {
  ffi_guard(default_selectivity, || default_selectivity)
}

/// Exported PostgreSQL `has_fn_opclass_options`.
///
/// AnyDB indexes carry no per-opclass GIST options, so `ltree`'s
/// `PG_HAS_OPCLASS_OPTIONS()` macro must observe `false` and fall back to its
/// compiled-in signature length.
///
/// # Safety
/// `_flinfo` is accepted for ABI compatibility and is not dereferenced.
#[unsafe(export_name = "has_fn_opclass_options")]
pub unsafe extern "C" fn has_fn_opclass_options(_flinfo: *mut c_void) -> bool {
  ffi_guard(false, || false)
}

/// Exported PostgreSQL `get_fn_opclass_options`.
///
/// Paired with [`has_fn_opclass_options`]: it always reports no option block.
///
/// # Safety
/// `_flinfo` is accepted for ABI compatibility and is not dereferenced.
#[unsafe(export_name = "get_fn_opclass_options")]
pub unsafe extern "C" fn get_fn_opclass_options(_flinfo: *mut c_void) -> *mut c_void {
  ffi_guard(null_mut(), null_mut)
}

/// Exported PostgreSQL `init_local_reloptions`.
///
/// `ltree` registers its GIST signature length through this entry point; the
/// returned `local_relopts` header is zeroed and sized so later option
/// registration stays ABI-safe even though AnyDB stores no reloptions.
///
/// # Safety
/// `relopts` must point to a writable `local_relopts`.
#[unsafe(export_name = "init_local_reloptions")]
pub unsafe extern "C" fn init_local_reloptions(relopts: *mut c_void, relopt_struct_size: usize) {
  ffi_guard((), || {
    if relopts.is_null() {
      return;
    }
    // SAFETY: Caller provides a writable `local_relopts`; only the documented fields are touched.
    let opts = unsafe { &mut *relopts.cast::<LocalRelopts>() };
    opts.options = null_mut();
    opts.validators = null_mut();
    opts.relopt_struct_size = relopt_struct_size;
  });
}

/// Exported PostgreSQL `add_local_int_reloption`.
///
/// `ltree` declares `siglen` here. AnyDB does not persist reloptions, so the
/// option is accepted without recording it; callers fall back to the declared
/// default at use sites.
///
/// # Safety
/// All arguments are accepted for ABI compatibility; `relopts` is not dereferenced.
#[unsafe(export_name = "add_local_int_reloption")]
pub unsafe extern "C" fn add_local_int_reloption(
  _relopts: *mut c_void,
  _name: *const c_char,
  _desc: *const c_char,
  _default_val: c_int,
  _min_val: c_int,
  _max_val: c_int,
  _offset: c_int,
) {
  ffi_guard((), || {});
}

/// Exported PostgreSQL `register_reloptions_validator`.
///
/// The companion of [`add_local_int_reloption`]: no option value exists to
/// validate, so the validator is accepted and never invoked.
///
/// # Safety
/// Both pointer arguments are accepted for ABI compatibility and are not
/// dereferenced.
#[unsafe(export_name = "register_reloptions_validator")]
pub unsafe extern "C" fn register_reloptions_validator(
  _relopts: *mut c_void,
  _validator: *mut c_void,
) {
  ffi_guard((), || {});
}

/// Exported PostgreSQL `pq_begintypsend`: reserve the bytea varlena length word.
///
/// # Safety
/// `buf` must point to a writable `StringInfoData`.
#[unsafe(export_name = "pq_begintypsend")]
pub unsafe extern "C" fn pq_begintypsend(buf: *mut StringInfoData) {
  ffi_guard((), || {
    if buf.is_null() {
      return;
    }
    // SAFETY: Caller provides a writable `StringInfoData`.
    unsafe { init_string_info(buf) };
    let zeros = [0u8; 4];
    // SAFETY: Reserves four writable header bytes through the StringInfo buffer.
    unsafe { append_binary_string_info(buf, zeros.as_ptr().cast::<c_void>(), 4) };
  });
}

/// Exported PostgreSQL `pq_endtypsend`: stamp the bytea varlena header and return the buffer.
///
/// # Safety
/// `buf` must point to a valid `StringInfoData` populated by `pq_begintypsend`.
#[unsafe(export_name = "pq_endtypsend")]
pub unsafe extern "C" fn pq_endtypsend(buf: *mut StringInfoData) -> *mut c_void {
  ffi_guard(null_mut(), || {
    if buf.is_null() {
      return null_mut();
    }
    // SAFETY: Caller provides a valid `StringInfoData`.
    let info = unsafe { &mut *buf };
    if info.data.is_null() || info.len < 4 {
      return null_mut();
    }
    // SAFETY: Writes the 4-byte varlena header into the palloc'd data buffer.
    unsafe { write_unaligned(info.data.cast::<u32>(), (info.len as u32) << 2) };
    info.data.cast::<c_void>()
  })
}

/// Exported PostgreSQL `pq_sendtext`: append raw bytes to a `StringInfo`.
///
/// # Safety
/// `buf` must be valid; `text` must reference `slen` readable bytes when `slen > 0`.
#[unsafe(export_name = "pq_sendtext")]
pub unsafe extern "C" fn pq_sendtext(buf: *mut StringInfoData, text: *const c_char, slen: c_int) {
  ffi_guard((), || {
    if buf.is_null() || text.is_null() || slen <= 0 {
      return;
    }
    // SAFETY: Caller guarantees `slen` readable bytes.
    unsafe { append_binary_string_info(buf, text.cast::<c_void>(), slen) };
  });
}

/// Exported PostgreSQL `pq_getmsgint`: read a big-endian integer of `b` bytes.
///
/// # Safety
/// `msg` must point to a valid `StringInfoData`.
#[unsafe(export_name = "pq_getmsgint")]
pub unsafe extern "C" fn pq_getmsgint(msg: *mut StringInfoData, b: c_int) -> c_uint {
  ffi_guard(0, || {
    if msg.is_null() || !(1..=4).contains(&b) {
      // SAFETY: Raised inside the enclosing C trampoline frame.
      unsafe { raise_error(b"08P01", "invalid pq_getmsgint width") };
    }
    // SAFETY: Caller provides a valid `StringInfoData`.
    let info = unsafe { &mut *msg };
    let width = b as usize;
    let cursor = usize::try_from(info.cursor.max(0)).unwrap_or(0);
    if info.data.is_null() || cursor.saturating_add(width) > info.len.max(0) as usize {
      // SAFETY: Raised inside the enclosing C trampoline frame.
      unsafe { raise_error(b"08P01", "insufficient data left in message") };
    }
    let mut value = 0u32;
    for offset in 0..width {
      // SAFETY: The bounds check above proves `cursor + width` bytes are readable.
      let byte = unsafe { *info.data.cast::<u8>().add(cursor + offset) };
      value = (value << 8) | u32::from(byte);
    }
    info.cursor = (cursor + width) as c_int;
    value
  })
}

/// Exported PostgreSQL `pq_getmsgtext`: copy a length-counted text field into `palloc` memory.
///
/// # Safety
/// `msg` must be valid and `nbytes` must be null or writable.
#[unsafe(export_name = "pq_getmsgtext")]
pub unsafe extern "C" fn pq_getmsgtext(
  msg: *mut StringInfoData,
  rawbytes: c_int,
  nbytes: *mut c_int,
) -> *mut c_char {
  ffi_guard(null_mut(), || {
    if msg.is_null() || rawbytes < 0 {
      // SAFETY: Raised inside the enclosing C trampoline frame.
      unsafe { raise_error(b"08P01", "invalid pq_getmsgtext length") };
    }
    // SAFETY: Caller provides a valid `StringInfoData`.
    let info = unsafe { &mut *msg };
    let cursor = usize::try_from(info.cursor.max(0)).unwrap_or(0);
    let count = rawbytes as usize;
    if info.data.is_null() || cursor.saturating_add(count) > info.len.max(0) as usize {
      // SAFETY: Raised inside the enclosing C trampoline frame.
      unsafe { raise_error(b"08P01", "insufficient data left in message") };
    }
    // SAFETY: Allocates `count + 1` bytes in the active `MemoryContext`.
    let out = unsafe { palloc(count.saturating_add(1)).cast::<u8>() };
    if out.is_null() {
      return null_mut();
    }
    // SAFETY: Bounds check above proves `count` readable source bytes; `out` owns `count + 1`.
    unsafe {
      copy_nonoverlapping(info.data.cast::<u8>().add(cursor), out, count);
      *out.add(count) = 0;
    }
    info.cursor = (cursor + count) as c_int;
    if !nbytes.is_null() {
      // SAFETY: Caller guarantees `nbytes` is writable when non-null.
      unsafe { *nbytes = rawbytes };
    }
    out.cast::<c_char>()
  })
}

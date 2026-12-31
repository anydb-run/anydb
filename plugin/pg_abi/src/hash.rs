//! PostgreSQL `common/hashfn.h` entry points (`hash_bytes`, `hash_bytes_extended`).
//!
//! AnyDB never shares PostgreSQL hash index files, so a deterministic non-cryptographic hash is
//! sufficient: equal byte strings always hash equal and the seeded variants stay stable across
//! processes. The project mandates `ihash` for all non-cryptographic hashing.

use core::{
  ffi::{c_int, c_uint},
  slice,
};

use ihash::seed::hash64;

use crate::ffi::ffi_guard;

/// Exported PostgreSQL `hash_bytes`: 32-bit hash of a byte string.
///
/// # Safety
/// `k` must reference `keylen` readable bytes when `keylen > 0`.
#[unsafe(export_name = "hash_bytes")]
pub unsafe extern "C" fn hash_bytes(k: *const u8, keylen: c_int) -> c_uint {
  ffi_guard(0, || {
    let bytes = if k.is_null() || keylen <= 0 {
      &[][..]
    } else {
      // SAFETY: Caller guarantees `keylen` readable bytes.
      unsafe { slice::from_raw_parts(k, keylen as usize) }
    };
    ihash::hash32(bytes)
  })
}

/// Exported PostgreSQL `hash_bytes_extended`: seeded 64-bit hash of a byte string.
///
/// # Safety
/// `k` must reference `keylen` readable bytes when `keylen > 0`.
#[unsafe(export_name = "hash_bytes_extended")]
pub unsafe extern "C" fn hash_bytes_extended(k: *const u8, keylen: c_int, seed: u64) -> u64 {
  ffi_guard(0, || {
    let bytes = if k.is_null() || keylen <= 0 {
      &[][..]
    } else {
      // SAFETY: Caller guarantees `keylen` readable bytes.
      unsafe { slice::from_raw_parts(k, keylen as usize) }
    };
    hash64(bytes, seed)
  })
}

/// Exported PostgreSQL `hash_bytes_uint32`.
#[unsafe(export_name = "hash_bytes_uint32")]
pub extern "C" fn hash_bytes_uint32(k: c_uint) -> c_uint {
  ffi_guard(0, || ihash::hash32(&k.to_ne_bytes()))
}

/// Exported PostgreSQL `hash_bytes_uint32_extended`.
#[unsafe(export_name = "hash_bytes_uint32_extended")]
pub extern "C" fn hash_bytes_uint32_extended(k: c_uint, seed: u64) -> u64 {
  ffi_guard(0, || hash64(&k.to_ne_bytes(), seed))
}

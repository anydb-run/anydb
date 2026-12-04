//! PostgreSQL `common/hashfn.h` entry points (`hash_bytes`, `hash_bytes_extended`).
//!
//! AnyDB never shares PostgreSQL hash index files, so a stable 64-bit FNV-1a mixing
//! function is sufficient: equal byte strings always hash equal and the seed variants stay
//! deterministic across processes. Callers only require the documented contract that the
//! extended variant mixes in `seed` and produces a 64-bit value.

use core::{
  ffi::{c_int, c_uint},
  slice,
};

/// FNV-1a 64-bit offset basis.
const FNV_OFFSET: u64 = 0xCBF2_9CE4_8422_2325;
/// FNV-1a 64-bit prime.
const FNV_PRIME: u64 = 0x0000_0100_0000_01B3;

fn fnv1a(bytes: &[u8], seed: u64) -> u64 {
  let mut hash = FNV_OFFSET ^ seed;
  for &byte in bytes {
    hash ^= u64::from(byte);
    hash = hash.wrapping_mul(FNV_PRIME);
  }
  hash ^ (hash >> 32)
}

/// Exported PostgreSQL `hash_bytes`: 32-bit hash of a byte string.
///
/// # Safety
/// `k` must reference `keylen` readable bytes when `keylen > 0`.
#[unsafe(export_name = "hash_bytes")]
pub unsafe extern "C" fn hash_bytes(k: *const u8, keylen: c_int) -> c_uint {
  if k.is_null() || keylen <= 0 {
    return fnv1a(&[], 0) as c_uint;
  }
  // SAFETY: Caller guarantees `keylen` readable bytes.
  let bytes = unsafe { slice::from_raw_parts(k, keylen as usize) };
  fnv1a(bytes, 0) as c_uint
}

/// Exported PostgreSQL `hash_bytes_extended`: seeded 64-bit hash of a byte string.
///
/// # Safety
/// `k` must reference `keylen` readable bytes when `keylen > 0`.
#[unsafe(export_name = "hash_bytes_extended")]
pub unsafe extern "C" fn hash_bytes_extended(k: *const u8, keylen: c_int, seed: u64) -> u64 {
  if k.is_null() || keylen <= 0 {
    return fnv1a(&[], seed);
  }
  // SAFETY: Caller guarantees `keylen` readable bytes.
  let bytes = unsafe { slice::from_raw_parts(k, keylen as usize) };
  fnv1a(bytes, seed)
}

/// Exported PostgreSQL `hash_bytes_uint32`.
#[unsafe(export_name = "hash_bytes_uint32")]
pub extern "C" fn hash_bytes_uint32(k: c_uint) -> c_uint {
  fnv1a(&k.to_ne_bytes(), 0) as c_uint
}

/// Exported PostgreSQL `hash_bytes_uint32_extended`.
#[unsafe(export_name = "hash_bytes_uint32_extended")]
pub extern "C" fn hash_bytes_uint32_extended(k: c_uint, seed: u64) -> u64 {
  fnv1a(&k.to_ne_bytes(), seed)
}

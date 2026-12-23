//! PostgreSQL `common/cryptohash.h` shim providing MD5 and SHA-1 for `uuid-ossp`.
//!
//! Only the incremental contract used by `uuid_generate_v3` (MD5) and
//! `uuid_generate_v5` (SHA-1) is required. Both digests reuse the shared
//! accumulators in `anydb_plugin_core::crypto` instead of carrying private copies.

use core::{
  ffi::{c_char, c_int, c_void},
  ptr::{copy_nonoverlapping, null, null_mut},
  slice,
};

use anydb_plugin_core::crypto::{Md5, Sha1};

use crate::ffi::ffi_guard;

/// PostgreSQL `PG_MD5` enum value.
const PG_MD5: c_int = 0;
/// PostgreSQL `PG_SHA1` enum value.
const PG_SHA1: c_int = 1;

enum Digest {
  Md5(Md5),
  Sha1(Sha1),
}

/// Opaque PostgreSQL `pg_cryptohash_ctx` backing both digest variants.
struct HashCtx {
  kind: c_int,
  digest: Digest,
}

impl HashCtx {
  fn new(kind: c_int) -> Option<Self> {
    let digest = match kind {
      PG_MD5 => Digest::Md5(Md5::new()),
      PG_SHA1 => Digest::Sha1(Sha1::new()),
      _ => return None,
    };
    Some(Self { kind, digest })
  }

  fn reset(&mut self) {
    if let Some(fresh) = Self::new(self.kind) {
      *self = fresh;
    }
  }

  fn update(&mut self, data: &[u8]) {
    match &mut self.digest {
      Digest::Md5(hasher) => hasher.update(data),
      Digest::Sha1(hasher) => hasher.update(data),
    }
  }

  fn finish(&mut self) -> [u8; 64] {
    let mut out = [0_u8; 64];
    match &self.digest {
      Digest::Md5(hasher) => out[..16].copy_from_slice(&hasher.clone().finalize()),
      Digest::Sha1(hasher) => out[..20].copy_from_slice(&hasher.clone().finalize()),
    }
    out
  }
}

/// Exported PostgreSQL `pg_cryptohash_create`.
#[unsafe(export_name = "pg_cryptohash_create")]
pub extern "C" fn pg_cryptohash_create(kind: c_int) -> *mut c_void {
  ffi_guard(null_mut(), || {
    HashCtx::new(kind).map_or(null_mut(), |ctx| {
      Box::into_raw(Box::new(ctx)).cast::<c_void>()
    })
  })
}

/// Exported PostgreSQL `pg_cryptohash_init`.
///
/// # Safety
/// `ctx` must be null or a live handle returned by `pg_cryptohash_create`.
#[unsafe(export_name = "pg_cryptohash_init")]
pub unsafe extern "C" fn pg_cryptohash_init(ctx: *mut c_void) -> c_int {
  ffi_guard(-1, || {
    if ctx.is_null() {
      return -1;
    }
    // SAFETY: Caller guarantees a live handle from `pg_cryptohash_create`.
    unsafe { &mut *ctx.cast::<HashCtx>() }.reset();
    0
  })
}

/// Exported PostgreSQL `pg_cryptohash_update`.
///
/// # Safety
/// `ctx` must be a live handle; `data` must reference `len` readable bytes.
#[unsafe(export_name = "pg_cryptohash_update")]
pub unsafe extern "C" fn pg_cryptohash_update(
  ctx: *mut c_void,
  data: *const u8,
  len: usize,
) -> c_int {
  ffi_guard(-1, || {
    if ctx.is_null() || (data.is_null() && len > 0) {
      return -1;
    }
    // SAFETY: Caller guarantees a live handle and `len` readable bytes.
    let input = unsafe {
      if len == 0 || data.is_null() {
        &[][..]
      } else {
        slice::from_raw_parts(data, len)
      }
    };
    // SAFETY: Caller guarantees a live handle from `pg_cryptohash_create`.
    unsafe { &mut *ctx.cast::<HashCtx>() }.update(input);
    0
  })
}

/// Exported PostgreSQL `pg_cryptohash_final`.
///
/// # Safety
/// `ctx` must be a live handle; `dest` must reference `len` writable bytes.
#[unsafe(export_name = "pg_cryptohash_final")]
pub unsafe extern "C" fn pg_cryptohash_final(ctx: *mut c_void, dest: *mut u8, len: usize) -> c_int {
  ffi_guard(-1, || {
    if ctx.is_null() || dest.is_null() {
      return -1;
    }
    // SAFETY: Caller guarantees a live handle from `pg_cryptohash_create`.
    let handle = unsafe { &mut *ctx.cast::<HashCtx>() };
    // PostgreSQL checks the destination size before finalizing; short buffers return -1 without
    // writing and oversize buffers receive exactly `digest_size` bytes (no trailing zero padding).
    let digest_size = if handle.kind == PG_SHA1 { 20 } else { 16 };
    if len < digest_size {
      return -1;
    }
    let digest = handle.finish();
    // SAFETY: `dest` references `len >= digest_size` writable bytes.
    unsafe { copy_nonoverlapping(digest.as_ptr(), dest, digest_size) };
    0
  })
}

/// Exported PostgreSQL `pg_cryptohash_free`.
///
/// # Safety
/// `ctx` must be null or a handle created by `pg_cryptohash_create` and not yet freed.
#[unsafe(export_name = "pg_cryptohash_free")]
pub unsafe extern "C" fn pg_cryptohash_free(ctx: *mut c_void) {
  ffi_guard((), || {
    if ctx.is_null() {
      return;
    }
    // SAFETY: Reclaims the `Box` created by `pg_cryptohash_create`.
    unsafe { drop(Box::from_raw(ctx.cast::<HashCtx>())) };
  });
}

/// Exported PostgreSQL `pg_cryptohash_error`.
///
/// # Safety
/// `ctx` is accepted for ABI compatibility and never dereferenced.
#[unsafe(export_name = "pg_cryptohash_error")]
pub unsafe extern "C" fn pg_cryptohash_error(_ctx: *mut c_void) -> *const c_char {
  ffi_guard(null(), || c"cryptohash failure".as_ptr())
}

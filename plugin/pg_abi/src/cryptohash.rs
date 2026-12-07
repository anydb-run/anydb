//! PostgreSQL `common/cryptohash.h` shim providing MD5 and SHA-1 for `uuid-ossp`.
//!
//! Only the incremental contract used by `uuid_generate_v3` (MD5) and
//! `uuid_generate_v5` (SHA-1) is required, so both digests are implemented in place
//! instead of pulling another cryptographic crate into the ABI host.

use core::{
  ffi::{c_char, c_int, c_void},
  ptr::{copy_nonoverlapping, null, null_mut},
  slice,
};

use crate::ffi::ffi_guard;

/// PostgreSQL `PG_MD5` enum value.
const PG_MD5: c_int = 0;
/// PostgreSQL `PG_SHA1` enum value.
const PG_SHA1: c_int = 1;

const MD5_S: [u32; 64] = [
  7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14,
  20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15, 21, 6,
  10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
];

const MD5_K: [u32; 64] = [
  0xD76A_A478,
  0xE8C7_B756,
  0x2420_70DB,
  0xC1BD_CEEE,
  0xF57C_0FAF,
  0x4787_C62A,
  0xA830_4613,
  0xFD46_9501,
  0x6980_98D8,
  0x8B44_F7AF,
  0xFFFF_5BB1,
  0x895C_D7BE,
  0x6B90_1122,
  0xFD98_7193,
  0xA679_438E,
  0x49B4_0821,
  0xF61E_2562,
  0xC040_B340,
  0x265E_5A51,
  0xE9B6_C7AA,
  0xD62F_105D,
  0x0244_1453,
  0xD8A1_E681,
  0xE7D3_FBC8,
  0x21E1_CDE6,
  0xC337_07D6,
  0xF4D5_0D87,
  0x455A_14ED,
  0xA9E3_E905,
  0xFCEF_A3F8,
  0x676F_02D9,
  0x8D2A_4C8A,
  0xFFFA_3942,
  0x8771_F681,
  0x6D9D_6122,
  0xFDE5_380C,
  0xA4BE_EA44,
  0x4BDE_CFA9,
  0xF6BB_4B60,
  0xBEBF_BC70,
  0x289B_7EC6,
  0xEAA1_27FA,
  0xD4EF_3085,
  0x0488_1D05,
  0xD9D4_D039,
  0xE6DB_99E5,
  0x1FA2_7CF8,
  0xC4AC_5665,
  0xF429_2244,
  0x432A_FF97,
  0xAB94_23A7,
  0xFC93_A039,
  0x655B_59C3,
  0x8F0C_CC92,
  0xFFEF_F47D,
  0x8584_5DD1,
  0x6FA8_7E4F,
  0xFE2C_E6E0,
  0xA301_4314,
  0x4E08_11A1,
  0xF753_7E82,
  0xBD3A_F235,
  0x2AD7_D2BB,
  0xEB86_D391,
];

enum Digest {
  Md5 {
    state: [u32; 4],
    buf: [u8; 64],
    len: usize,
    total: u64,
  },
  Sha1 {
    state: [u32; 5],
    buf: [u8; 64],
    len: usize,
    total: u64,
  },
}

/// Opaque PostgreSQL `pg_cryptohash_ctx` backing both digest variants.
struct HashCtx {
  kind: c_int,
  digest: Digest,
}

impl HashCtx {
  fn new(kind: c_int) -> Option<Self> {
    let digest = match kind {
      PG_MD5 => Digest::Md5 {
        state: [0x6745_2301, 0xEFCD_AB89, 0x98BA_DCFE, 0x1032_5476],
        buf: [0u8; 64],
        len: 0,
        total: 0,
      },
      PG_SHA1 => Digest::Sha1 {
        state: [
          0x6745_2301,
          0xEFCD_AB89,
          0x98BA_DCFE,
          0x1032_5476,
          0xC3D2_E1F0,
        ],
        buf: [0u8; 64],
        len: 0,
        total: 0,
      },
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
      Digest::Md5 {
        state,
        buf,
        len,
        total,
      } => update_md5(state, buf, len, total, data),
      Digest::Sha1 {
        state,
        buf,
        len,
        total,
      } => update_sha1(state, buf, len, total, data),
    }
  }

  fn finish(&mut self) -> [u8; 64] {
    match &mut self.digest {
      Digest::Md5 {
        state,
        buf,
        len,
        total,
      } => finish_md5(state, buf, len, total),
      Digest::Sha1 {
        state,
        buf,
        len,
        total,
      } => finish_sha1(state, buf, len, total),
    }
  }
}

fn update_md5(
  state: &mut [u32; 4],
  buf: &mut [u8; 64],
  len: &mut usize,
  total: &mut u64,
  data: &[u8],
) {
  *total = total.saturating_add(data.len() as u64);
  let mut offset = 0usize;
  while offset < data.len() {
    let take = (64 - *len).min(data.len() - offset);
    buf[*len..*len + take].copy_from_slice(&data[offset..offset + take]);
    *len += take;
    offset += take;
    if *len == 64 {
      md5_process(state, buf);
      *len = 0;
    }
  }
}

fn update_sha1(
  state: &mut [u32; 5],
  buf: &mut [u8; 64],
  len: &mut usize,
  total: &mut u64,
  data: &[u8],
) {
  *total = total.saturating_add(data.len() as u64);
  let mut offset = 0usize;
  while offset < data.len() {
    let take = (64 - *len).min(data.len() - offset);
    buf[*len..*len + take].copy_from_slice(&data[offset..offset + take]);
    *len += take;
    offset += take;
    if *len == 64 {
      sha1_process(state, buf);
      *len = 0;
    }
  }
}

fn finish_md5(state: &mut [u32; 4], buf: &mut [u8; 64], len: &mut usize, total: &u64) -> [u8; 64] {
  let bit_len = total.wrapping_mul(8);
  buf[*len] = 0x80;
  *len += 1;
  if *len > 56 {
    buf[*len..].fill(0);
    md5_process(state, buf);
    *len = 0;
  }
  buf[*len..56].fill(0);
  buf[56..64].copy_from_slice(&bit_len.to_le_bytes());
  md5_process(state, buf);
  let mut out = [0u8; 64];
  for (idx, word) in state.iter().enumerate() {
    out[idx * 4..idx * 4 + 4].copy_from_slice(&word.to_le_bytes());
  }
  out
}

fn finish_sha1(state: &mut [u32; 5], buf: &mut [u8; 64], len: &mut usize, total: &u64) -> [u8; 64] {
  let bit_len = total.wrapping_mul(8);
  buf[*len] = 0x80;
  *len += 1;
  if *len > 56 {
    buf[*len..].fill(0);
    sha1_process(state, buf);
    *len = 0;
  }
  buf[*len..56].fill(0);
  buf[56..64].copy_from_slice(&bit_len.to_be_bytes());
  sha1_process(state, buf);
  let mut out = [0u8; 64];
  for (idx, word) in state.iter().enumerate() {
    out[idx * 4..idx * 4 + 4].copy_from_slice(&word.to_be_bytes());
  }
  out
}

fn md5_process(state: &mut [u32; 4], block: &[u8; 64]) {
  let mut words = [0u32; 16];
  for (idx, word) in words.iter_mut().enumerate() {
    let base = idx * 4;
    *word = u32::from_le_bytes([
      block[base],
      block[base + 1],
      block[base + 2],
      block[base + 3],
    ]);
  }
  let [mut a, mut b, mut c, mut d] = *state;
  for idx in 0..64 {
    let (f, g) = match idx {
      0..=15 => ((b & c) | (!b & d), idx),
      16..=31 => ((d & b) | (!d & c), (5 * idx + 1) % 16),
      32..=47 => (b ^ c ^ d, (3 * idx + 5) % 16),
      _ => (c ^ (b | !d), (7 * idx) % 16),
    };
    let next = a
      .wrapping_add(f)
      .wrapping_add(MD5_K[idx])
      .wrapping_add(words[g])
      .rotate_left(MD5_S[idx])
      .wrapping_add(b);
    a = d;
    d = c;
    c = b;
    b = next;
  }
  state[0] = state[0].wrapping_add(a);
  state[1] = state[1].wrapping_add(b);
  state[2] = state[2].wrapping_add(c);
  state[3] = state[3].wrapping_add(d);
}

fn sha1_process(state: &mut [u32; 5], block: &[u8; 64]) {
  let mut words = [0u32; 80];
  for (idx, word) in words.iter_mut().take(16).enumerate() {
    let base = idx * 4;
    *word = u32::from_be_bytes([
      block[base],
      block[base + 1],
      block[base + 2],
      block[base + 3],
    ]);
  }
  for idx in 16..80 {
    words[idx] =
      (words[idx - 3] ^ words[idx - 8] ^ words[idx - 14] ^ words[idx - 16]).rotate_left(1);
  }
  let [mut a, mut b, mut c, mut d, mut e] = *state;
  for (idx, word) in words.iter().enumerate() {
    let (f, k) = match idx {
      0..=19 => ((b & c) | (!b & d), 0x5A82_7999),
      20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
      40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
      _ => (b ^ c ^ d, 0xCA62_C1D6),
    };
    let next = a
      .rotate_left(5)
      .wrapping_add(f)
      .wrapping_add(e)
      .wrapping_add(k)
      .wrapping_add(*word);
    e = d;
    d = c;
    c = b.rotate_left(30);
    b = a;
    a = next;
  }
  state[0] = state[0].wrapping_add(a);
  state[1] = state[1].wrapping_add(b);
  state[2] = state[2].wrapping_add(c);
  state[3] = state[3].wrapping_add(d);
  state[4] = state[4].wrapping_add(e);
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

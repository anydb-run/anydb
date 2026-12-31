//! Hashing, fingerprint mapping, and exact-involution Alternate Range (AR) addressing.

/// Number of fingerprint slots packed into each bucket.
pub(crate) const SLOT_PER_BUCKET: usize = 4;

/// Minimum bucket count where aligned power-of-two AR chunking activates.
const AR_MIN_BUCKET: usize = 16_384;

const MUL_IDX: u64 = 0x9e37_79b9_7f4a_7c15;
const MUL_FP: u64 = 0xbf58_476d_1ce4_e5b9;
const MUL_ALT: u64 = 0x517c_c1b7_2722_0a95;

/// Maps a 64-bit hash to a non-zero 8-bit fingerprint (`0` is reserved for empty slots).
#[inline(always)]
pub(crate) const fn fp8(hash: u64) -> u8 {
  let raw = (hash.wrapping_mul(MUL_FP) >> 56) as u8;
  if raw == 0 { 1 } else { raw }
}

/// Maps a 64-bit hash to a non-zero 16-bit fingerprint (`0` is reserved for empty slots).
#[inline(always)]
pub(crate) const fn fp16(hash: u64) -> u16 {
  let raw = (hash.wrapping_mul(MUL_FP) >> 48) as u16;
  if raw == 0 { 1 } else { raw }
}

/// Maps `word` into `0..range` without integer division.
#[inline(always)]
pub(crate) const fn fast_range(word: u64, range: usize) -> usize {
  (((word as u128).wrapping_mul(range as u128)) >> 64) as usize
}

/// Computes the primary bucket index in `0..bucket_n`.
#[inline(always)]
pub(crate) const fn primary_bucket(hash: u64, bucket_n: usize) -> usize {
  fast_range(hash.wrapping_mul(MUL_IDX), bucket_n)
}

#[inline(always)]
const fn fp_mix(fp: u16) -> u64 {
  let x = (fp as u64).wrapping_mul(MUL_ALT);
  x ^ (x >> 32)
}

/// Computes the symmetric alternate bucket index (`alt(alt(b, fp), fp) == b` and `alt != b`).
///
/// When `ar_mask != 0`, `bucket_n` is a multiple of the power-of-two chunk size `ar_mask + 1`,
/// keeping both candidate buckets inside the same aligned chunk for cache locality.
/// When `ar_mask == 0`, `bucket_n` is even and the odd-offset reflection guarantees no fixed points.
#[inline(always)]
pub(crate) const fn alt_bucket(bucket: usize, fp: u16, bucket_n: usize, ar_mask: usize) -> usize {
  let mix = fp_mix(fp);
  if ar_mask != 0 {
    let raw = (mix as usize) & ar_mask;
    let offset = if raw == 0 { 1 } else { raw };
    bucket ^ offset
  } else {
    let d = fast_range(mix, bucket_n) | 1;
    if bucket <= d {
      d - bucket
    } else {
      bucket_n + d - bucket
    }
  }
}

/// Selects `(bucket_n, ar_mask)` targeting ~92% load factor before chunk rounding.
pub(crate) fn layout(item_n: usize) -> (usize, usize) {
  if item_n == 0 {
    return (0, 0);
  }
  let min_bucket_n = item_n.saturating_mul(25).div_ceil(92).max(2);
  if min_bucket_n < AR_MIN_BUCKET {
    let bucket_n = if min_bucket_n & 1 == 1 {
      min_bucket_n.saturating_add(1)
    } else {
      min_bucket_n
    };
    return (bucket_n, 0);
  }
  // 4096 buckets is 16 KiB for Vf8 and 32 KiB for Vf16, keeping AR chunks L1-resident.
  let range_len: usize = if min_bucket_n >= 131_072 { 4096 } else { 2048 };
  let mask = range_len - 1;
  let bucket_n = min_bucket_n.saturating_add(mask) & !mask;
  (bucket_n, mask)
}

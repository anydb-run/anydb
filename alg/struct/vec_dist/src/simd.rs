//! Safe portable SIMD vector distance kernels powered by `fearless_simd`.

use fearless_simd::{Level, Simd, SimdBase, SimdFloat, dispatch, f32x4};

use crate::error::Error;

/// Returns the active `fearless_simd` dispatch level.
#[inline(always)]
pub(crate) fn simd_level() -> Level {
  #[cfg(feature = "std")]
  {
    Level::new()
  }
  #[cfg(not(feature = "std"))]
  {
    Level::baseline()
  }
}

#[inline(always)]
fn check_same_len(a: &[f32], b: &[f32]) -> Result<(), Error> {
  if a.len() == b.len() {
    Ok(())
  } else {
    Err(Error::DimensionMismatch {
      left: a.len(),
      right: b.len(),
    })
  }
}

#[inline(always)]
fn check_le_pair(a: &[u8], b: &[u8]) -> Result<usize, Error> {
  if !a.len().is_multiple_of(4) || !b.len().is_multiple_of(4) {
    return Err(Error::InvalidByteLength);
  }
  let left = a.len() / 4;
  let right = b.len() / 4;
  if left != right {
    return Err(Error::DimensionMismatch { left, right });
  }
  Ok(left)
}

#[inline(always)]
fn load_f32x4_le<S: Simd>(simd: S, raw: &[u8; 16]) -> f32x4<S> {
  f32x4::from_slice(
    simd,
    &[
      f32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]),
      f32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]),
      f32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]),
      f32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]),
    ],
  )
}

#[inline(always)]
fn reduce_sum<S: Simd>(v: f32x4<S>) -> f32 {
  let mut arr = [0.0f32; 4];
  v.store_array(&mut arr);
  (arr[0] + arr[1]) + (arr[2] + arr[3])
}

#[inline(always)]
fn l1_impl<S: Simd>(simd: S, a: &[f32], b: &[f32]) -> f32 {
  let (a4, a_rem) = a.as_chunks::<4>();
  let (b4, b_rem) = b.as_chunks::<4>();
  let mut acc = f32x4::splat(simd, 0.0);
  for (ca, cb) in a4.iter().zip(b4.iter()) {
    let diff = f32x4::load_array_ref(simd, ca) - f32x4::load_array_ref(simd, cb);
    acc += diff.abs();
  }
  let mut sum = reduce_sum(acc);
  for (&x, &y) in a_rem.iter().zip(b_rem.iter()) {
    sum += (x - y).abs();
  }
  sum
}

#[inline(always)]
fn l2_sq_impl<S: Simd>(simd: S, a: &[f32], b: &[f32]) -> f32 {
  let (a4, a_rem) = a.as_chunks::<4>();
  let (b4, b_rem) = b.as_chunks::<4>();
  let mut acc = f32x4::splat(simd, 0.0);
  for (ca, cb) in a4.iter().zip(b4.iter()) {
    let diff = f32x4::load_array_ref(simd, ca) - f32x4::load_array_ref(simd, cb);
    acc = diff.mul_add(diff, acc);
  }
  let mut sum = reduce_sum(acc);
  for (&x, &y) in a_rem.iter().zip(b_rem.iter()) {
    let d = x - y;
    sum += d * d;
  }
  sum
}

#[inline(always)]
fn dot_impl<S: Simd>(simd: S, a: &[f32], b: &[f32]) -> f32 {
  let (a4, a_rem) = a.as_chunks::<4>();
  let (b4, b_rem) = b.as_chunks::<4>();
  let mut acc = f32x4::splat(simd, 0.0);
  for (ca, cb) in a4.iter().zip(b4.iter()) {
    let va = f32x4::load_array_ref(simd, ca);
    let vb = f32x4::load_array_ref(simd, cb);
    acc = va.mul_add(vb, acc);
  }
  let mut sum = reduce_sum(acc);
  for (&x, &y) in a_rem.iter().zip(b_rem.iter()) {
    sum += x * y;
  }
  sum
}

#[inline(always)]
fn sqrt_f64(x: f64) -> f64 {
  #[cfg(feature = "std")]
  {
    x.sqrt()
  }
  #[cfg(not(feature = "std"))]
  {
    if x <= 0.0 {
      return if x < 0.0 { f64::NAN } else { 0.0 };
    }
    let mut g = f64::from_bits((x.to_bits() >> 1) + 0x1FF8_0000_0000_0000);
    for _ in 0..6 {
      g = 0.5 * (g + x / g);
    }
    g
  }
}

#[inline(always)]
fn cosine_impl<S: Simd>(simd: S, a: &[f32], b: &[f32]) -> f64 {
  let (a4, a_rem) = a.as_chunks::<4>();
  let (b4, b_rem) = b.as_chunks::<4>();
  let mut prod = f32x4::splat(simd, 0.0);
  let mut na = f32x4::splat(simd, 0.0);
  let mut nb = f32x4::splat(simd, 0.0);
  for (ca, cb) in a4.iter().zip(b4.iter()) {
    let va = f32x4::load_array_ref(simd, ca);
    let vb = f32x4::load_array_ref(simd, cb);
    prod = va.mul_add(vb, prod);
    na = va.mul_add(va, na);
    nb = vb.mul_add(vb, nb);
  }
  let mut p = reduce_sum(prod);
  let mut la = reduce_sum(na);
  let mut lb = reduce_sum(nb);
  for (&x, &y) in a_rem.iter().zip(b_rem.iter()) {
    p += x * y;
    la += x * x;
    lb += y * y;
  }
  let sim = (p as f64) / sqrt_f64((la as f64) * (lb as f64));
  if sim.is_nan() {
    f64::NAN
  } else {
    1.0 - sim.clamp(-1.0, 1.0)
  }
}

#[inline(always)]
fn l1_le_impl<S: Simd>(simd: S, a: &[u8], b: &[u8]) -> f32 {
  let (a16, a_rem) = a.as_chunks::<16>();
  let (b16, b_rem) = b.as_chunks::<16>();
  let mut acc = f32x4::splat(simd, 0.0);
  for (ca, cb) in a16.iter().zip(b16.iter()) {
    let diff = load_f32x4_le(simd, ca) - load_f32x4_le(simd, cb);
    acc += diff.abs();
  }
  let mut sum = reduce_sum(acc);
  let (at, _) = a_rem.as_chunks::<4>();
  let (bt, _) = b_rem.as_chunks::<4>();
  for (ca, cb) in at.iter().zip(bt.iter()) {
    sum += (f32::from_le_bytes(*ca) - f32::from_le_bytes(*cb)).abs();
  }
  sum
}

#[inline(always)]
fn l2_sq_le_impl<S: Simd>(simd: S, a: &[u8], b: &[u8]) -> f32 {
  let (a16, a_rem) = a.as_chunks::<16>();
  let (b16, b_rem) = b.as_chunks::<16>();
  let mut acc = f32x4::splat(simd, 0.0);
  for (ca, cb) in a16.iter().zip(b16.iter()) {
    let diff = load_f32x4_le(simd, ca) - load_f32x4_le(simd, cb);
    acc = diff.mul_add(diff, acc);
  }
  let mut sum = reduce_sum(acc);
  let (at, _) = a_rem.as_chunks::<4>();
  let (bt, _) = b_rem.as_chunks::<4>();
  for (ca, cb) in at.iter().zip(bt.iter()) {
    let d = f32::from_le_bytes(*ca) - f32::from_le_bytes(*cb);
    sum += d * d;
  }
  sum
}

#[inline(always)]
fn dot_le_impl<S: Simd>(simd: S, a: &[u8], b: &[u8]) -> f32 {
  let (a16, a_rem) = a.as_chunks::<16>();
  let (b16, b_rem) = b.as_chunks::<16>();
  let mut acc = f32x4::splat(simd, 0.0);
  for (ca, cb) in a16.iter().zip(b16.iter()) {
    let va = load_f32x4_le(simd, ca);
    let vb = load_f32x4_le(simd, cb);
    acc = va.mul_add(vb, acc);
  }
  let mut sum = reduce_sum(acc);
  let (at, _) = a_rem.as_chunks::<4>();
  let (bt, _) = b_rem.as_chunks::<4>();
  for (ca, cb) in at.iter().zip(bt.iter()) {
    sum += f32::from_le_bytes(*ca) * f32::from_le_bytes(*cb);
  }
  sum
}

#[inline(always)]
fn cosine_le_impl<S: Simd>(simd: S, a: &[u8], b: &[u8]) -> f64 {
  let (a16, a_rem) = a.as_chunks::<16>();
  let (b16, b_rem) = b.as_chunks::<16>();
  let mut prod = f32x4::splat(simd, 0.0);
  let mut na = f32x4::splat(simd, 0.0);
  let mut nb = f32x4::splat(simd, 0.0);
  for (ca, cb) in a16.iter().zip(b16.iter()) {
    let va = load_f32x4_le(simd, ca);
    let vb = load_f32x4_le(simd, cb);
    prod = va.mul_add(vb, prod);
    na = va.mul_add(va, na);
    nb = vb.mul_add(vb, nb);
  }
  let mut p = reduce_sum(prod);
  let mut la = reduce_sum(na);
  let mut lb = reduce_sum(nb);
  let (at, _) = a_rem.as_chunks::<4>();
  let (bt, _) = b_rem.as_chunks::<4>();
  for (ca, cb) in at.iter().zip(bt.iter()) {
    let x = f32::from_le_bytes(*ca);
    let y = f32::from_le_bytes(*cb);
    p += x * y;
    la += x * x;
    lb += y * y;
  }
  let sim = (p as f64) / sqrt_f64((la as f64) * (lb as f64));
  if sim.is_nan() {
    f64::NAN
  } else {
    1.0 - sim.clamp(-1.0, 1.0)
  }
}

/// Computes Manhattan (L1) distance between two `f32` slices.
#[inline]
pub fn l1_f32(a: &[f32], b: &[f32]) -> Result<f32, Error> {
  check_same_len(a, b)?;
  let level = simd_level();
  Ok(dispatch!(level, simd => l1_impl(simd, a, b)))
}

/// Computes squared Euclidean (L2^2) distance between two `f32` slices.
#[inline]
pub fn l2_sq_f32(a: &[f32], b: &[f32]) -> Result<f32, Error> {
  check_same_len(a, b)?;
  let level = simd_level();
  Ok(dispatch!(level, simd => l2_sq_impl(simd, a, b)))
}

/// Computes Euclidean (L2) distance between two `f32` slices.
#[inline]
pub fn l2_f32(a: &[f32], b: &[f32]) -> Result<f64, Error> {
  Ok(sqrt_f64(l2_sq_f32(a, b)? as f64))
}

/// Computes dot product between two `f32` slices.
#[inline]
pub fn dot_f32(a: &[f32], b: &[f32]) -> Result<f32, Error> {
  check_same_len(a, b)?;
  let level = simd_level();
  Ok(dispatch!(level, simd => dot_impl(simd, a, b)))
}

/// Computes cosine distance `1 - cos(a, b)`, returning `NaN` if either norm is zero.
#[inline]
pub fn cosine_f32(a: &[f32], b: &[f32]) -> Result<f64, Error> {
  check_same_len(a, b)?;
  let level = simd_level();
  Ok(dispatch!(level, simd => cosine_impl(simd, a, b)))
}

/// Computes the L2 norm of an `f32` slice accumulated in `f64`.
#[inline]
pub fn l2_norm_f32(a: &[f32]) -> f64 {
  let mut norm = 0.0f64;
  for &v in a {
    let f = f64::from(v);
    norm += f * f;
  }
  sqrt_f64(norm)
}

/// Zero-copy L1 distance over little-endian packed `f32` bytes.
#[inline]
pub fn l1_f32_le(a: &[u8], b: &[u8]) -> Result<f32, Error> {
  check_le_pair(a, b)?;
  let level = simd_level();
  Ok(dispatch!(level, simd => l1_le_impl(simd, a, b)))
}

/// Zero-copy squared L2 distance over little-endian packed `f32` bytes.
#[inline]
pub fn l2_sq_f32_le(a: &[u8], b: &[u8]) -> Result<f32, Error> {
  check_le_pair(a, b)?;
  let level = simd_level();
  Ok(dispatch!(level, simd => l2_sq_le_impl(simd, a, b)))
}

/// Zero-copy dot product over little-endian packed `f32` bytes.
#[inline]
pub fn dot_f32_le(a: &[u8], b: &[u8]) -> Result<f32, Error> {
  check_le_pair(a, b)?;
  let level = simd_level();
  Ok(dispatch!(level, simd => dot_le_impl(simd, a, b)))
}

/// Zero-copy cosine distance over little-endian packed `f32` bytes.
#[inline]
pub fn cosine_f32_le(a: &[u8], b: &[u8]) -> Result<f64, Error> {
  check_le_pair(a, b)?;
  let level = simd_level();
  Ok(dispatch!(level, simd => cosine_le_impl(simd, a, b)))
}

/// Zero-copy L2 norm over little-endian packed `f32` bytes accumulated in `f64`.
#[inline]
pub fn l2_norm_f32_le(a: &[u8]) -> Result<f64, Error> {
  if !a.len().is_multiple_of(4) {
    return Err(Error::InvalidByteLength);
  }
  let (chunk_li, _) = a.as_chunks::<4>();
  let mut norm = 0.0f64;
  for c in chunk_li {
    let f = f64::from(f32::from_le_bytes(*c));
    norm += f * f;
  }
  Ok(sqrt_f64(norm))
}

/// Scalar reference L2 squared distance for parity checks and benchmarks.
#[doc(hidden)]
#[inline]
pub fn l2_sq_f32_scalar(a: &[f32], b: &[f32]) -> f32 {
  let mut sum = 0.0f32;
  for (&x, &y) in a.iter().zip(b.iter()) {
    let d = x - y;
    sum += d * d;
  }
  sum
}

/// Scalar reference dot product for parity checks and benchmarks.
#[doc(hidden)]
#[inline]
pub fn dot_f32_scalar(a: &[f32], b: &[f32]) -> f32 {
  let mut sum = 0.0f32;
  for (&x, &y) in a.iter().zip(b.iter()) {
    sum += x * y;
  }
  sum
}

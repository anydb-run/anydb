//! Matrix-free Fast Walsh-Hadamard Transform and 1-bit RaBitQ-style binary quantization.

use alloc::{vec, vec::Vec};

use crypto_base::{SPLITMIX_GAMMA, splitmix64};
use fearless_simd::{Simd, SimdBase, dispatch, f32x4};

use crate::{
  error::Error,
  simd::{dot_f32, simd_level},
};

#[inline(always)]
fn fwht_stage_ge4<S: Simd>(simd: S, data: &mut [f32], half: usize) {
  let step = half * 2;
  for chunk in data.chunks_exact_mut(step) {
    let (left, right) = chunk.split_at_mut(half);
    let (l4, _) = left.as_chunks_mut::<4>();
    let (r4, _) = right.as_chunks_mut::<4>();
    for (cl, cr) in l4.iter_mut().zip(r4.iter_mut()) {
      let vl = f32x4::load_array_ref(simd, cl);
      let vr = f32x4::load_array_ref(simd, cr);
      (vl + vr).store_array(cl);
      (vl - vr).store_array(cr);
    }
  }
}

#[inline(always)]
fn fwht_stages_ge4<S: Simd>(simd: S, data: &mut [f32], mut half: usize) {
  let n = data.len();
  while half < n {
    fwht_stage_ge4(simd, data, half);
    half *= 2;
  }
}

/// Applies the normalized orthogonal Fast Walsh-Hadamard Transform in place.
///
/// `data.len()` must be a non-zero power of two (caller pads shorter vectors
/// with zeros). Because the normalized transform is symmetric and involutive,
/// applying it twice recovers the original vector up to floating-point rounding.
pub fn fwht_in_place(data: &mut [f32]) -> Result<(), Error> {
  let n = data.len();
  if n == 0 {
    return Err(Error::EmptyVector);
  }
  if !n.is_power_of_two() {
    return Err(Error::DimensionMismatch {
      left: n.next_power_of_two(),
      right: n,
    });
  }
  if n == 1 {
    return Ok(());
  }
  let mut half = 1usize;
  while half < 4 && half < n {
    let step = half * 2;
    for chunk in data.chunks_exact_mut(step) {
      let (left, right) = chunk.split_at_mut(half);
      for (u_slot, v_slot) in left.iter_mut().zip(right.iter_mut()) {
        let u = *u_slot;
        let v = *v_slot;
        *u_slot = u + v;
        *v_slot = u - v;
      }
    }
    half *= 2;
  }

  if half < n {
    let level = simd_level();
    dispatch!(level, simd => fwht_stages_ge4(simd, data, half));
  }

  let inv_sqrt = 1.0f32 / libm_sqrt_f32(n as f32);
  for x in data {
    *x *= inv_sqrt;
  }
  Ok(())
}

#[inline]
fn libm_sqrt_f32(x: f32) -> f32 {
  // Exact IEEE-754 square root available in `no_std` via `f32::sqrt` in std or Newton step.
  #[cfg(feature = "std")]
  {
    x.sqrt()
  }
  #[cfg(not(feature = "std"))]
  {
    if x <= 0.0 {
      return 0.0;
    }
    let mut g = f32::from_bits((x.to_bits() >> 1) + 0x1FBD_1DF5);
    for _ in 0..4 {
      g = 0.5 * (g + x / g);
    }
    g
  }
}

#[inline]
fn sign_bit(seed: u64, idx: usize) -> f32 {
  // Preserve the original stream where the pure mixer took `seed + idx * gamma`
  // without an extra gamma pre-add.
  let base = seed.wrapping_sub(SPLITMIX_GAMMA);
  let z = splitmix64(base.wrapping_add((idx as u64).wrapping_mul(SPLITMIX_GAMMA)));
  if (z & 1) == 0 { 1.0 } else { -1.0 }
}

/// Compact 1-bit RaBitQ-style quantized vector code.
#[derive(Debug, Clone, PartialEq)]
pub struct BinaryCode {
  /// Packed sign bits in rotated coordinates (`ceil(padded_dim / 64)` words).
  pub bit_li: Vec<u64>,
  /// Euclidean norm of the original centered vector.
  pub norm: f32,
  /// Cosine factor `<o_bar, o>` calibrating unbiased inner-product estimation.
  pub cos_factor: f32,
}

/// Matrix-free random orthogonal rotator and 1-bit binary quantizer.
#[derive(Debug, Clone)]
pub struct BinaryQuantizer {
  dim: usize,
  padded_dim: usize,
  seed: u64,
  sign_li: Vec<f32>,
}

impl BinaryQuantizer {
  /// Creates a deterministic quantizer for vectors of length `dim`.
  pub fn new(dim: usize, seed: u64) -> Result<Self, Error> {
    if dim == 0 {
      return Err(Error::EmptyVector);
    }
    let padded_dim = dim.next_power_of_two();
    let sign_li = (0..padded_dim).map(|i| sign_bit(seed, i)).collect();
    Ok(Self {
      dim,
      padded_dim,
      seed,
      sign_li,
    })
  }

  /// Original vector dimension.
  #[inline]
  pub fn dim(&self) -> usize {
    self.dim
  }

  /// Seed defining the deterministic sign flips.
  #[inline]
  pub fn seed(&self) -> u64 {
    self.seed
  }

  /// Applies random sign flips followed by normalized FWHT into a padded buffer.
  pub fn rotate(&self, vec_in: &[f32]) -> Result<Vec<f32>, Error> {
    if vec_in.len() != self.dim {
      return Err(Error::DimensionMismatch {
        left: self.dim,
        right: vec_in.len(),
      });
    }
    let mut buf = vec![0.0f32; self.padded_dim];
    for ((dst, &val), &sgn) in buf.iter_mut().zip(vec_in.iter()).zip(self.sign_li.iter()) {
      *dst = val * sgn;
    }
    fwht_in_place(&mut buf)?;
    Ok(buf)
  }

  /// Encodes a vector into a compact 1-bit [`BinaryCode`] with unbiased scale factor.
  pub fn encode(&self, vec_in: &[f32]) -> Result<BinaryCode, Error> {
    let rot = self.rotate(vec_in)?;
    let norm_sq = dot_f32(&rot, &rot)?;
    let norm = libm_sqrt_f32(norm_sq);
    let words = self.padded_dim.div_ceil(64);
    let mut bit_li = vec![0u64; words];
    let inv_sqrt_d = 1.0f32 / libm_sqrt_f32(self.padded_dim as f32);
    let mut abs_sum = 0.0f32;

    for (i, &val) in rot.iter().enumerate() {
      if val >= 0.0 {
        bit_li[i >> 6] |= 1u64 << (i & 63);
      }
      abs_sum += val.abs();
    }

    let cos_factor = if norm > 0.0 {
      (abs_sum * inv_sqrt_d) / norm
    } else {
      0.0
    };

    Ok(BinaryCode {
      bit_li,
      norm,
      cos_factor,
    })
  }

  /// Estimates the inner product between a rotated query vector and a [`BinaryCode`].
  #[inline]
  pub fn estimate_dot_rotated(&self, rot_query: &[f32], code: &BinaryCode) -> Result<f32, Error> {
    if rot_query.len() != self.padded_dim {
      return Err(Error::DimensionMismatch {
        left: self.padded_dim,
        right: rot_query.len(),
      });
    }
    let expected_words = self.padded_dim.div_ceil(64);
    if code.bit_li.len() != expected_words {
      return Err(Error::DimensionMismatch {
        left: expected_words,
        right: code.bit_li.len(),
      });
    }
    if code.norm == 0.0 || code.cos_factor == 0.0 {
      return Ok(0.0);
    }
    let mut acc = 0.0f32;
    for (i, &q) in rot_query.iter().enumerate() {
      let bit = (code.bit_li[i >> 6] >> (i & 63)) & 1;
      acc += if bit == 1 { q } else { -q };
    }
    let inv_sqrt_d = 1.0f32 / libm_sqrt_f32(self.padded_dim as f32);
    let raw_proj = acc * inv_sqrt_d;
    Ok((raw_proj / code.cos_factor) * code.norm)
  }

  /// Estimates squared Euclidean distance between a rotated query and a [`BinaryCode`].
  #[inline]
  pub fn estimate_l2_sq_rotated(
    &self,
    rot_query: &[f32],
    query_norm_sq: f32,
    code: &BinaryCode,
  ) -> Result<f32, Error> {
    let dot = self.estimate_dot_rotated(rot_query, code)?;
    let dist = query_norm_sq + code.norm * code.norm - 2.0 * dot;
    Ok(if dist < 0.0 { 0.0 } else { dist })
  }
}

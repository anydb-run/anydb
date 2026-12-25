//! Distance kernels, 64-byte aligned buffers and heap ordering for the HNSW graph.

use core::{
  cmp::Ordering,
  mem::{align_of, size_of_val},
  slice,
};
use std::rc::Rc;

#[cfg(not(target_endian = "little"))]
use vec_dist::l2_norm_f32;
use vec_dist::{cosine_f32, cosine_f32_le, dot_f32, dot_f32_le, l2_sq_f32, l2_sq_f32_le};

use crate::error::{Error, Result};

/// 64-byte aligned block of 16 `f32` elements for cache-line SIMD alignment.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy)]
struct Align64Block([f32; 16]);

/// Single-allocation 64-byte aligned `f32` vector buffer.
#[derive(Debug, Clone)]
pub(crate) struct AlignedVector {
  block_li: Box<[Align64Block]>,
  len: usize,
}

impl AlignedVector {
  /// Copies `value` into a single 64-byte aligned heap allocation.
  pub(crate) fn from_slice(value: &[f32]) -> Self {
    let block_cnt = value.len().div_ceil(16);
    let mut block_li = Vec::with_capacity(block_cnt);
    let (chunks, tail) = value.as_chunks::<16>();
    for chunk in chunks {
      block_li.push(Align64Block(*chunk));
    }
    if !tail.is_empty() {
      let mut last = [0.0_f32; 16];
      last[..tail.len()].copy_from_slice(tail);
      block_li.push(Align64Block(last));
    }
    Self {
      block_li: block_li.into_boxed_slice(),
      len: value.len(),
    }
  }

  /// Borrows the stored `f32` elements as a 64-byte aligned slice.
  #[inline]
  pub(crate) fn as_slice(&self) -> &[f32] {
    // SAFETY: `block_li` stores `block_cnt * 16 >= self.len` contiguous
    // initialized `f32` values in memory.
    unsafe { slice::from_raw_parts(self.block_li.as_ptr().cast::<f32>(), self.len) }
  }

  /// Number of `f32` elements.
  #[inline]
  pub(crate) const fn len(&self) -> usize {
    self.len
  }
}

/// Cached vector payload supporting zero-copy KV byte ownership and 64-byte aligned slices.
#[derive(Debug, Clone)]
pub(crate) enum CachedVector {
  /// Raw little-endian `f32` payload moved directly from KV without copying.
  Bytes(Rc<Vec<u8>>),
  /// 64-byte aligned buffer produced when caching caller-provided `&[f32]`.
  Aligned(Rc<AlignedVector>),
}

impl CachedVector {
  /// Wraps a validated raw KV payload without copying its heap buffer.
  #[inline]
  pub(crate) fn from_kv_bytes(raw: Vec<u8>) -> Self {
    Self::Bytes(Rc::new(raw))
  }

  /// Wraps a caller-provided slice into a 64-byte aligned cache entry.
  #[inline]
  pub(crate) fn from_slice(value: &[f32]) -> Self {
    Self::Aligned(Rc::new(AlignedVector::from_slice(value)))
  }

  /// Number of `f32` elements.
  #[inline]
  pub(crate) fn dim(&self) -> usize {
    match self {
      Self::Bytes(raw) => raw.len() / 4,
      Self::Aligned(vec) => vec.len(),
    }
  }
}

/// Borrowed query vector supporting both `&[f32]` and zero-copy [`CachedVector`].
#[derive(Clone, Copy)]
pub(crate) enum QueryVec<'a> {
  Slice(&'a [f32]),
  Cached(&'a CachedVector),
}

/// Borrows `raw` as `&[f32]` with zero copy when host endianness and alignment allow.
#[inline]
pub(crate) fn borrow_le_f32(raw: &[u8]) -> Option<&[f32]> {
  #[cfg(target_endian = "little")]
  {
    if raw.len().is_multiple_of(4) && raw.as_ptr().align_offset(align_of::<f32>()) == 0 {
      // SAFETY: `raw` is 4-byte aligned with a byte length divisible by 4,
      // and native `f32` shares the little-endian wire layout on this target.
      let (head, floats, tail) = unsafe { raw.align_to::<f32>() };
      if head.is_empty() && tail.is_empty() {
        return Some(floats);
      }
    }
    None
  }
  #[cfg(not(target_endian = "little"))]
  {
    let _ = raw;
    None
  }
}

/// Distance kernel used by a vector index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorMetric {
  /// Squared Euclidean distance.
  L2,
  /// Cosine distance `1 - cos(a, b)`.
  Cosine,
  /// Negative inner product, sorted ascending.
  InnerProduct,
}

impl VectorMetric {
  /// Stable wire code of one metric.
  #[inline]
  pub(crate) const fn code(self) -> u8 {
    match self {
      Self::L2 => 0,
      Self::Cosine => 1,
      Self::InnerProduct => 2,
    }
  }

  /// Decodes a persisted metric code.
  pub(crate) const fn from_code(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::L2),
      1 => Some(Self::Cosine),
      2 => Some(Self::InnerProduct),
      _ => None,
    }
  }

  /// Distance between two already validated equal-dimension vectors.
  pub(crate) fn distance(self, left: &[f32], right: &[f32]) -> Result<f64> {
    match self {
      Self::L2 => Ok(f64::from(
        l2_sq_f32(left, right).map_err(|_| Error::InvalidVector)?,
      )),
      Self::InnerProduct => Ok(-f64::from(
        dot_f32(left, right).map_err(|_| Error::InvalidVector)?,
      )),
      Self::Cosine => cosine_f32(left, right).map_err(|_| Error::InvalidVector),
    }
  }

  /// Zero-copy SIMD distance between `left` and a validated little-endian `f32` byte slice.
  pub fn distance_bytes(self, left: &[f32], right_le: &[u8]) -> Result<f64> {
    validate_vector(left)?;
    validate_vector_bytes(right_le)?;
    self.distance_bytes_checked(left, right_le)
  }

  /// Zero-copy SIMD distance between `left` and a pre-validated little-endian `f32` buffer.
  pub(crate) fn distance_bytes_checked(self, left: &[f32], right_le: &[u8]) -> Result<f64> {
    if let Some(right) = borrow_le_f32(right_le) {
      return self.distance(left, right);
    }
    #[cfg(target_endian = "little")]
    {
      // SAFETY: `left` is valid initialized memory of `left.len() * 4` bytes,
      // and native `f32` matches little-endian byte order on this target.
      let left_le = unsafe { slice::from_raw_parts(left.as_ptr().cast::<u8>(), size_of_val(left)) };
      self.distance_le_pair(left_le, right_le)
    }
    #[cfg(not(target_endian = "little"))]
    {
      self.distance_le_scalar(left, right_le)
    }
  }

  /// Zero-copy SIMD distance between `left` and a pre-validated little-endian `f32` buffer.
  pub(crate) fn distance_bytes_unchecked(self, left: &[f32], right_le: &[u8]) -> f64 {
    checked_or_nan(self.distance_bytes_checked(left, right_le))
  }

  /// Zero-copy distance between a query slice and a cached vector.
  #[inline]
  pub(crate) fn distance_cached(self, left: &[f32], right: &CachedVector) -> f64 {
    match right {
      CachedVector::Aligned(vec) => checked_or_nan(self.distance(left, vec.as_slice())),
      CachedVector::Bytes(raw) => self.distance_bytes_unchecked(left, raw),
    }
  }

  /// Zero-copy distance between a [`QueryVec`] and a cached vector.
  #[inline]
  pub(crate) fn distance_query(self, left: QueryVec<'_>, right: &CachedVector) -> f64 {
    match left {
      QueryVec::Slice(slice) => self.distance_cached(slice, right),
      QueryVec::Cached(cached) => self.distance_cached_pair(cached, right),
    }
  }

  /// Zero-copy distance between two cached vectors.
  #[inline]
  pub(crate) fn distance_cached_pair(self, left: &CachedVector, right: &CachedVector) -> f64 {
    match (left, right) {
      (CachedVector::Aligned(a), _) => self.distance_cached(a.as_slice(), right),
      (_, CachedVector::Aligned(b)) => self.distance_cached(b.as_slice(), left),
      (CachedVector::Bytes(a), CachedVector::Bytes(b)) => {
        if let Some(fa) = borrow_le_f32(a) {
          self.distance_bytes_unchecked(fa, b)
        } else if let Some(fb) = borrow_le_f32(b) {
          self.distance_bytes_unchecked(fb, a)
        } else {
          checked_or_nan(self.distance_le_pair(a, b))
        }
      }
    }
  }

  /// SIMD distance between two unaligned little-endian packed `f32` byte buffers.
  fn distance_le_pair(self, left_le: &[u8], right_le: &[u8]) -> Result<f64> {
    match self {
      Self::L2 => Ok(f64::from(
        l2_sq_f32_le(left_le, right_le).map_err(|_| Error::InvalidVector)?,
      )),
      Self::InnerProduct => Ok(-f64::from(
        dot_f32_le(left_le, right_le).map_err(|_| Error::InvalidVector)?,
      )),
      Self::Cosine => cosine_f32_le(left_le, right_le).map_err(|_| Error::InvalidVector),
    }
  }

  #[cfg(not(target_endian = "little"))]
  fn distance_le_scalar(self, left: &[f32], right_le: &[u8]) -> Result<f64> {
    if !right_le.len().is_multiple_of(4) || left.len() * 4 != right_le.len() {
      return Err(Error::InvalidVector);
    }
    let (chunks, _) = right_le.as_chunks::<4>();
    match self {
      Self::L2 => {
        let mut sum = 0.0_f32;
        for (&a, chunk) in left.iter().zip(chunks) {
          let d = a - f32::from_le_bytes(*chunk);
          sum += d * d;
        }
        Ok(f64::from(sum))
      }
      Self::InnerProduct => {
        let mut sum = 0.0_f32;
        for (&a, chunk) in left.iter().zip(chunks) {
          sum += a * f32::from_le_bytes(*chunk);
        }
        Ok(-f64::from(sum))
      }
      Self::Cosine => {
        let mut dot = 0.0_f32;
        let mut rn = 0.0_f64;
        for (&a, chunk) in left.iter().zip(chunks) {
          let b = f32::from_le_bytes(*chunk);
          dot += a * b;
          rn += f64::from(b) * f64::from(b);
        }
        let denom = l2_norm_f32(left) * rn.sqrt();
        if denom == 0.0 {
          Ok(f64::NAN)
        } else {
          Ok(1.0 - f64::from(dot) / denom)
        }
      }
    }
  }
}

/// Bridges internal `f64`-returning graph query helpers until `search`/`merge`
/// propagate `Result<f64>`.
#[inline]
fn checked_or_nan(res: Result<f64>) -> f64 {
  match res {
    Ok(dist) => dist,
    Err(err) => {
      debug_assert!(false, "validated vector metric failed: {err:?}");
      f64::NAN
    }
  }
}

/// Validates a vector before it enters the graph or a query.
pub(crate) fn validate_vector(vector: &[f32]) -> Result<()> {
  if vector.is_empty() {
    return Err(Error::InvalidVector);
  }
  if vector.iter().any(|value| !value.is_finite()) {
    return Err(Error::InvalidVector);
  }
  Ok(())
}

/// Validates a raw little-endian `f32` vector payload without heap allocation.
pub(crate) fn validate_vector_bytes(raw: &[u8]) -> Result<()> {
  if raw.is_empty() {
    return Err(Error::CorruptEntry("empty vector payload"));
  }
  if !raw.len().is_multiple_of(4) {
    return Err(Error::CorruptEntry("unaligned vector byte length"));
  }
  let (chunks, _) = raw.as_chunks::<4>();
  for chunk in chunks {
    if !f32::from_le_bytes(*chunk).is_finite() {
      return Err(Error::InvalidVector);
    }
  }
  Ok(())
}

/// Ordering key that maps `NaN` to the worst (largest) distance.
#[inline]
pub(crate) fn ord_distance(dist: f64) -> f64 {
  if dist.is_nan() { f64::INFINITY } else { dist }
}

/// One heap entry ordered by distance, then identifier.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Candidate {
  pub(crate) dist: f64,
  pub(crate) id: u64,
}

impl Eq for Candidate {}

impl Ord for Candidate {
  fn cmp(&self, other: &Self) -> Ordering {
    ord_distance(self.dist)
      .total_cmp(&ord_distance(other.dist))
      .then_with(|| self.id.cmp(&other.id))
  }
}

impl PartialOrd for Candidate {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

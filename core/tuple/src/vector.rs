//! `VectorFloat32`: TiKV's dense `float4` vector and its distance kernels.
//!
//! The wire layout is a little-endian `u32` dimension followed by that many
//! little-endian `f32` elements. An empty vector is four zero bytes. `NaN` and
//! infinity are rejected on every constructor and decoder; the kernels follow
//! TiKV's accumulation precision exactly so distances match the coprocessor.

use core::slice;

use crate::error::{Error, Result};

/// Width of one `f32` element.
const F32_LEN: usize = 4;
/// Width of the dimension header.
const DIM_LEN: usize = 4;

/// A borrowed, validated vector payload without its dimension header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct VectorFloat32Ref<'a> {
  raw: &'a [u8],
}

/// An owning, validated vector payload without its dimension header.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VectorFloat32 {
  raw: Vec<u8>,
}

impl<'a> VectorFloat32Ref<'a> {
  /// The canonical empty vector payload.
  pub const EMPTY: Self = Self { raw: &[] };

  /// Validates a raw little-endian payload.
  pub fn new(raw: &'a [u8]) -> Result<Self> {
    if !raw.len().is_multiple_of(F32_LEN) {
      return Err(Error::VectorLength(raw.len()));
    }
    let vector = Self { raw };
    for index in 0..vector.dim() {
      let value = vector.index(index);
      if !value.is_finite() {
        return Err(Error::VectorNotFinite(index));
      }
    }
    Ok(vector)
  }

  /// Borrows a native `f32` slice without copying.
  ///
  /// # Errors
  ///
  /// Returns [`Error::LittleEndianOnly`] on a big-endian host, where the native
  /// representation is not the TiKV wire layout.
  pub fn from_f32(value: &'a [f32]) -> Result<Self> {
    #[cfg(target_endian = "little")]
    {
      // SAFETY: `f32` has alignment 4 and no padding, so a slice of `value.len()`
      // elements is exactly `value.len() * 4` readable bytes.
      let raw =
        unsafe { slice::from_raw_parts(value.as_ptr().cast::<u8>(), value.len() * F32_LEN) };
      Self::new(raw)
    }
    #[cfg(not(target_endian = "little"))]
    {
      let _ = value;
      Err(Error::LittleEndianOnly)
    }
  }

  /// Number of elements.
  #[inline]
  pub const fn dim(&self) -> usize {
    self.raw.len() / F32_LEN
  }

  /// Whether the vector has no element.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.raw.is_empty()
  }

  /// Raw little-endian payload.
  #[inline]
  pub const fn as_raw(&self) -> &'a [u8] {
    self.raw
  }

  /// Copies the payload into its owning form.
  #[inline]
  pub fn to_owned(&self) -> VectorFloat32 {
    VectorFloat32 {
      raw: self.raw.to_vec(),
    }
  }

  /// Wire length including the dimension header.
  #[inline]
  pub const fn encoded_len(&self) -> usize {
    DIM_LEN + self.raw.len()
  }

  /// Reads element `index`.
  #[inline]
  fn index(&self, index: usize) -> f32 {
    let start = index * F32_LEN;
    f32::from_le_bytes([
      self.raw[start],
      self.raw[start + 1],
      self.raw[start + 2],
      self.raw[start + 3],
    ])
  }

  /// Reads a vector from `data`, consuming its wire payload.
  ///
  /// An empty input maps to [`Self::EMPTY`], matching TiKV's legacy empty
  /// vector representation.
  pub fn decode(data: &mut &'a [u8]) -> Result<Self> {
    if data.is_empty() {
      return Ok(Self::EMPTY);
    }
    let dim_raw = data
      .get(..DIM_LEN)
      .ok_or(Error::UnexpectedEof("vector dimension"))?;
    let mut dim_buf = [0_u8; DIM_LEN];
    dim_buf.copy_from_slice(dim_raw);
    let dim = u32::from_le_bytes(dim_buf) as usize;
    let size = dim.checked_mul(F32_LEN).ok_or(Error::VectorLength(dim))?;
    let end = DIM_LEN.checked_add(size).ok_or(Error::VectorLength(dim))?;
    let raw = data
      .get(DIM_LEN..end)
      .ok_or(Error::UnexpectedEof("vector payload"))?;
    *data = &data[end..];
    Self::new(raw)
  }

  /// Writes the wire payload: `u32_le(dim)` followed by the elements.
  pub fn encode(&self, out: &mut Vec<u8>) {
    out.extend_from_slice(&(self.dim() as u32).to_le_bytes());
    out.extend_from_slice(self.raw);
  }

  /// Ensures both vectors have the same dimension.
  fn check_dim(&self, other: Self) -> Result<()> {
    if self.dim() == other.dim() {
      Ok(())
    } else {
      Err(Error::VectorDimMismatch {
        left: self.dim(),
        right: other.dim(),
      })
    }
  }

  /// Manhattan distance, accumulated in `f32` like TiKV.
  pub fn l1_distance(&self, other: Self) -> Result<f64> {
    self.check_dim(other)?;
    let mut distance = 0.0_f32;
    for index in 0..self.dim() {
      distance += (self.index(index) - other.index(index)).abs();
    }
    Ok(distance as f64)
  }

  /// Squared Euclidean distance, accumulated in `f32` like TiKV.
  pub fn l2_squared_distance(&self, other: Self) -> Result<f64> {
    self.check_dim(other)?;
    let mut distance = 0.0_f32;
    for index in 0..self.dim() {
      let diff = self.index(index) - other.index(index);
      distance += diff * diff;
    }
    Ok(distance as f64)
  }

  /// Euclidean distance.
  pub fn l2_distance(&self, other: Self) -> Result<f64> {
    Ok(self.l2_squared_distance(other)?.sqrt())
  }

  /// Dot product, accumulated in `f32` like TiKV.
  pub fn inner_product(&self, other: Self) -> Result<f64> {
    self.check_dim(other)?;
    let mut product = 0.0_f32;
    for index in 0..self.dim() {
      product += self.index(index) * other.index(index);
    }
    Ok(product as f64)
  }

  /// Negative dot product used for maximum-inner-product search.
  pub fn negative_inner_product(&self, other: Self) -> Result<f64> {
    Ok(-self.inner_product(other)?)
  }

  /// Cosine distance `1 - cos(a, b)`, accumulated in `f32` like TiKV.
  ///
  /// A zero vector makes the similarity undefined, so the result is
  /// [`f64::NAN`]; the expression layer decides how PostgreSQL sees it.
  pub fn cosine_distance(&self, other: Self) -> Result<f64> {
    self.check_dim(other)?;
    let mut product = 0.0_f32;
    let mut norm_left = 0.0_f32;
    let mut norm_right = 0.0_f32;
    for index in 0..self.dim() {
      let left = self.index(index);
      let right = other.index(index);
      product += left * right;
      norm_left += left * left;
      norm_right += right * right;
    }
    let similarity = (product as f64) / ((norm_left as f64) * (norm_right as f64)).sqrt();
    if similarity.is_nan() {
      return Ok(f64::NAN);
    }
    Ok(1.0 - similarity.clamp(-1.0, 1.0))
  }

  /// L2 norm, accumulated in `f64` to match pgvector and TiKV.
  pub fn l2_norm(&self) -> f64 {
    let mut norm = 0.0_f64;
    for index in 0..self.dim() {
      let value = self.index(index) as f64;
      norm += value * value;
    }
    norm.sqrt()
  }
}

impl VectorFloat32 {
  /// Validates and copies a raw little-endian payload.
  pub fn new(raw: &[u8]) -> Result<Self> {
    Ok(Self {
      raw: VectorFloat32Ref::new(raw)?.raw.to_vec(),
    })
  }

  /// Validates and encodes a native `f32` slice in little-endian order.
  pub fn from_f32(value: &[f32]) -> Result<Self> {
    let mut raw = Vec::with_capacity(value.len() * F32_LEN);
    for element in value {
      if !element.is_finite() {
        return Err(Error::VectorNotFinite(raw.len() / F32_LEN));
      }
      raw.extend_from_slice(&element.to_le_bytes());
    }
    Ok(Self { raw })
  }

  /// Borrows the payload.
  #[inline]
  pub fn as_ref(&self) -> VectorFloat32Ref<'_> {
    VectorFloat32Ref { raw: &self.raw }
  }

  /// Number of elements.
  #[inline]
  pub fn dim(&self) -> usize {
    self.as_ref().dim()
  }

  /// Wire length including the dimension header.
  #[inline]
  pub fn encoded_len(&self) -> usize {
    self.as_ref().encoded_len()
  }

  /// Reads an owning vector from `data`, consuming its wire payload.
  pub fn decode(data: &mut &[u8]) -> Result<Self> {
    Ok(VectorFloat32Ref::decode(data)?.to_owned())
  }

  /// Writes the wire payload.
  pub fn encode(&self, out: &mut Vec<u8>) {
    self.as_ref().encode(out);
  }
}

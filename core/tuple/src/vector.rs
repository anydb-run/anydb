//! `VectorFloat32`: TiKV's dense `float4` vector and its distance kernels.
//!
//! The wire layout is a little-endian `u32` dimension followed by that many
//! little-endian `f32` elements. An empty vector is four zero bytes. `NaN` and
//! infinity are rejected on every constructor and decoder; the kernels follow
//! TiKV's accumulation precision exactly so distances match the coprocessor.

use core::slice;

use crate::{
  error::{Error, Result},
  key_codec::TupleBuf,
};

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
  const EMPTY: Self = Self { raw: &[] };

  /// Validates a raw little-endian payload.
  ///
  /// The element count must also fit the wire `u32` dimension header, so
  /// [`Self::encode`] never truncates it.
  ///
  /// # Errors
  ///
  /// Returns [`Error::VectorLength`] when the payload length is not a multiple
  /// of four, [`Error::VectorDimTooLarge`] when the element count overflows the
  /// wire header, and [`Error::VectorNotFinite`] for a `NaN` or infinite
  /// element.
  pub fn new(raw: &'a [u8]) -> Result<Self> {
    if !raw.len().is_multiple_of(F32_LEN) {
      return Err(Error::VectorLength(raw.len()));
    }
    let dim = raw.len() / F32_LEN;
    if u32::try_from(dim).is_err() {
      return Err(Error::VectorDimTooLarge(dim));
    }
    let (chunk_li, _) = raw.as_chunks::<F32_LEN>();
    for (index, chunk) in chunk_li.iter().enumerate() {
      if !f32::from_le_bytes(*chunk).is_finite() {
        return Err(Error::VectorNotFinite(index));
      }
    }
    Ok(Self { raw })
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
  fn to_owned(self) -> VectorFloat32 {
    VectorFloat32 {
      raw: self.raw.to_vec(),
    }
  }

  /// Wire length including the dimension header.
  #[inline]
  pub(crate) const fn encoded_len(&self) -> usize {
    DIM_LEN + self.raw.len()
  }

  /// Little-endian element chunks, with no bounds checks in the kernels.
  #[inline]
  fn chunk_li(&self) -> &'a [[u8; F32_LEN]] {
    self.raw.as_chunks::<F32_LEN>().0
  }

  /// Reads a vector from `data`, consuming its wire payload.
  ///
  /// An empty input maps to `Self::EMPTY`, matching TiKV's legacy empty
  /// vector representation. The cursor advances only after the payload has
  /// been fully validated.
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
    let vector = Self::new(raw)?;
    *data = &data[end..];
    Ok(vector)
  }

  /// Writes the wire payload: `u32_le(dim)` followed by the elements.
  pub fn encode<B: TupleBuf>(&self, out: &mut B) {
    out.reserve(self.encoded_len());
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
    for (left, right) in self.chunk_li().iter().zip(other.chunk_li()) {
      distance += (f32::from_le_bytes(*left) - f32::from_le_bytes(*right)).abs();
    }
    Ok(distance as f64)
  }

  /// Squared Euclidean distance, accumulated in `f32` like TiKV.
  ///
  /// # Errors
  ///
  /// Returns [`Error::VectorDimMismatch`] when the dimensions differ.
  pub fn l2_squared_distance(&self, other: Self) -> Result<f64> {
    self.check_dim(other)?;
    let mut distance = 0.0_f32;
    for (left, right) in self.chunk_li().iter().zip(other.chunk_li()) {
      let diff = f32::from_le_bytes(*left) - f32::from_le_bytes(*right);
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
    for (left, right) in self.chunk_li().iter().zip(other.chunk_li()) {
      product += f32::from_le_bytes(*left) * f32::from_le_bytes(*right);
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
    for (left, right) in self.chunk_li().iter().zip(other.chunk_li()) {
      let left = f32::from_le_bytes(*left);
      let right = f32::from_le_bytes(*right);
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
    for chunk in self.chunk_li() {
      let value = f64::from(f32::from_le_bytes(*chunk));
      norm += value * value;
    }
    norm.sqrt()
  }
}

impl VectorFloat32 {
  /// Validates and encodes a native `f32` slice in little-endian order.
  pub fn from_f32(value: &[f32]) -> Result<Self> {
    #[cfg(target_endian = "little")]
    {
      Ok(VectorFloat32Ref::from_f32(value)?.to_owned())
    }
    #[cfg(not(target_endian = "little"))]
    {
      if u32::try_from(value.len()).is_err() {
        return Err(Error::VectorDimTooLarge(value.len()));
      }
      // Validate before allocating so a bad element cannot leak a half-built
      // buffer.
      for (index, element) in value.iter().enumerate() {
        if !element.is_finite() {
          return Err(Error::VectorNotFinite(index));
        }
      }
      let mut raw = Vec::with_capacity(value.len() * F32_LEN);
      for element in value {
        raw.extend_from_slice(&element.to_le_bytes());
      }
      Ok(Self { raw })
    }
  }

  /// Reads an owned vector from `data`, consuming its wire payload.
  ///
  /// An empty input maps to the canonical empty vector, matching
  /// [`VectorFloat32Ref::decode`].
  ///
  /// # Errors
  ///
  /// Returns the same errors as [`VectorFloat32Ref::decode`], and the cursor
  /// advances only after the payload has been fully validated.
  pub fn decode(data: &mut &[u8]) -> Result<Self> {
    Ok(VectorFloat32Ref::decode(data)?.to_owned())
  }

  /// Borrows the payload.
  #[inline]
  pub(crate) fn as_ref(&self) -> VectorFloat32Ref<'_> {
    VectorFloat32Ref { raw: &self.raw }
  }

  /// Wire length including the dimension header.
  #[inline]
  pub fn encoded_len(&self) -> usize {
    self.as_ref().encoded_len()
  }

  /// Writes the wire payload.
  pub fn encode<B: TupleBuf>(&self, out: &mut B) {
    self.as_ref().encode(out);
  }
}

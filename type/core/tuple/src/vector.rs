//! `VectorFloat32`: dense `float4` vector wire codec and distance kernels.
//!
//! The wire layout is a little-endian `u32` dimension followed by that many
//! little-endian `f32` elements. An empty vector is four zero bytes. `NaN` and
//! infinity are rejected on every constructor and decoder; the distance kernels
//! delegate to `vec_dist` SIMD kernels with pgvector-compatible accumulation
//! widths and reduction semantics.

use core::hash::{Hash, Hasher};

use ordkey::{
  BytesFrame, decode_f32_arr, encode_bytes, encode_bytes_prefix, encode_bytes_term, encode_f32_arr,
  encoded_bytes_len, encoded_bytes_prefix_len,
};
use vec_dist::{
  Error as DistError, cosine_f32_le, dot_f32_le, l1_f32_le, l2_norm_f32_le, l2_sq_f32_le,
};

use crate::{
  error::{Error, Result},
  key_codec::{TupleBuf, TupleKeySink},
};

/// Width of one `f32` element.
const F32_LEN: usize = 4;
/// Width of the dimension header.
const DIM_LEN: usize = 4;
/// Stack batch size in `f32` elements for zero-allocation key framing.
const ORDER_BATCH_ELEM: usize = 64;
/// Canonical `-0.0` bit pattern, rejected in vector order keys.
const NEG_ZERO_BITS: u32 = (-0.0_f32).to_bits();

/// SQL considers both signs of zero equal, unlike IEEE total ordering.
#[inline]
fn order_key(raw: [u8; F32_LEN]) -> [u8; F32_LEN] {
  let value = f32::from_le_bytes(raw);
  encode_f32_arr(if value == 0.0 { 0.0 } else { value })
}

/// Decodes one validated order-frame element and rejects non-finite or `-0.0`.
#[inline]
fn decode_order_elem(chunk: [u8; F32_LEN], index: usize, exact: usize) -> Result<f32> {
  let value = decode_f32_arr(chunk);
  if !value.is_finite() {
    return Err(Error::VectorNotFinite(index));
  }
  if value.to_bits() == NEG_ZERO_BITS {
    return Err(Error::InvalidLength {
      kind: "vector key payload",
      actual: exact,
    });
  }
  Ok(value)
}

/// Byte cursor over the validated body of an `ordkey` `BytesFrame`.
struct FrameBytes<'a> {
  rest: &'a [u8],
}

impl FrameBytes<'_> {
  #[inline]
  fn next_byte(&mut self) -> Option<u8> {
    let (&byte, tail) = self.rest.split_first()?;
    if byte == 0x00 {
      let (_, after_esc) = tail.split_first()?;
      self.rest = after_esc;
    } else {
      self.rest = tail;
    }
    Some(byte)
  }

  #[inline]
  fn next_f32_chunk(&mut self) -> Option<[u8; F32_LEN]> {
    Some([
      self.next_byte()?,
      self.next_byte()?,
      self.next_byte()?,
      self.next_byte()?,
    ])
  }
}

/// Validates a single-section order-preserving vector key and optionally
/// materializes its canonical little-endian `f32` bytes into `out`.
fn scan_order_key(data: &[u8], mut out: Option<&mut Vec<u8>>) -> Result<usize> {
  let frame = BytesFrame::parse(data).map_err(|_| Error::UnexpectedEof("memcomparable bytes"))?;
  let exact = frame.decoded_len();
  if !exact.is_multiple_of(F32_LEN) {
    return Err(Error::VectorLength(exact));
  }
  let dim = exact / F32_LEN;
  if u32::try_from(dim).is_err() {
    return Err(Error::VectorDimTooLarge(dim));
  }
  let consumed = frame.consumed();
  if let Some(buf) = out.as_deref_mut() {
    buf.reserve(exact);
  }
  if let Some(plain) = frame.as_plain_bytes() {
    for (index, chunk) in plain.as_chunks::<F32_LEN>().0.iter().enumerate() {
      let value = decode_order_elem(*chunk, index, exact)?;
      if let Some(buf) = out.as_deref_mut() {
        buf.extend_from_slice(&value.to_le_bytes());
      }
    }
    return Ok(consumed);
  }
  let body_end = consumed
    .checked_sub(2)
    .ok_or(Error::UnexpectedEof("memcomparable bytes"))?;
  let body = data
    .get(..body_end)
    .ok_or(Error::UnexpectedEof("memcomparable bytes"))?;
  let mut bytes = FrameBytes { rest: body };
  for index in 0..dim {
    let chunk = bytes
      .next_f32_chunk()
      .ok_or(Error::UnexpectedEof("memcomparable bytes"))?;
    let value = decode_order_elem(chunk, index, exact)?;
    if let Some(buf) = out.as_deref_mut() {
      buf.extend_from_slice(&value.to_le_bytes());
    }
  }
  if !bytes.rest.is_empty() {
    return Err(Error::InvalidLength {
      kind: "vector key payload",
      actual: exact,
    });
  }
  Ok(consumed)
}

/// Decodes a single-section order-preserving vector key into an owned vector.
pub(crate) fn decode_order_key(data: &[u8]) -> Result<(VectorFloat32Val<'_>, usize)> {
  let mut raw = Vec::new();
  let consumed = scan_order_key(data, Some(&mut raw))?;
  Ok((VectorFloat32Val::Owned(VectorFloat32 { raw }), consumed))
}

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

/// A borrowed or owned validated `float4` vector payload.
#[derive(Debug, Clone)]
pub enum VectorFloat32Val<'a> {
  /// Borrowed zero-copy vector view.
  Borrowed(VectorFloat32Ref<'a>),
  /// Owned vector payload decoded from an order-preserving key.
  Owned(VectorFloat32),
}

impl<'a> VectorFloat32Val<'a> {
  /// Borrows the vector payload as a [`VectorFloat32Ref`].
  #[inline]
  pub fn as_ref(&self) -> VectorFloat32Ref<'_> {
    match self {
      Self::Borrowed(vector) => *vector,
      Self::Owned(vector) => vector.as_ref(),
    }
  }

  /// Raw little-endian payload.
  #[inline]
  pub fn as_raw(&self) -> &[u8] {
    match self {
      Self::Borrowed(vector) => vector.as_raw(),
      Self::Owned(vector) => vector.as_raw(),
    }
  }
}

impl<'a> From<VectorFloat32Ref<'a>> for VectorFloat32Val<'a> {
  #[inline]
  fn from(value: VectorFloat32Ref<'a>) -> Self {
    Self::Borrowed(value)
  }
}

impl From<VectorFloat32> for VectorFloat32Val<'_> {
  #[inline]
  fn from(value: VectorFloat32) -> Self {
    Self::Owned(value)
  }
}

impl PartialEq for VectorFloat32Val<'_> {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.as_raw() == other.as_raw()
  }
}

impl Eq for VectorFloat32Val<'_> {}

impl Hash for VectorFloat32Val<'_> {
  #[inline]
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.as_raw().hash(state);
  }
}

/// Maps a `vec_dist` byte-kernel error to [`Error`].
#[inline]
fn map_dist_err(left: &[u8], err: DistError) -> Error {
  match err {
    DistError::DimensionMismatch { left, right } => Error::VectorDimMismatch { left, right },
    DistError::InvalidByteLength | DistError::EmptyVector => Error::VectorLength(left.len()),
  }
}

impl<'a> VectorFloat32Ref<'a> {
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
  pub(crate) fn new(raw: &'a [u8]) -> Result<Self> {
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
  /// representation does not match the little-endian wire layout.
  pub fn from_f32(value: &'a [f32]) -> Result<Self> {
    #[cfg(target_endian = "little")]
    {
      use zerocopy::IntoBytes;
      Self::new(value.as_bytes())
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
  /// Every payload starts with a four-byte little-endian dimension header, so
  /// a shorter input is truncated instead of being accepted as an empty
  /// vector. The cursor advances only after the payload has been fully
  /// validated.
  pub fn decode(data: &mut &'a [u8]) -> Result<Self> {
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
  pub(crate) fn encode<B: TupleBuf>(&self, out: &mut B) {
    out.reserve(self.encoded_len());
    out.extend_from_slice(&(self.dim() as u32).to_le_bytes());
    out.extend_from_slice(self.raw);
  }

  /// Writes an order-preserving memcomparable key payload.
  ///
  /// Each element maps to a big-endian sortable `u32` after `-0.0` collapses to
  /// `+0.0`, matching the SQL comparator. The transformed bytes then go through
  /// the same memcomparable framing as byte keys, so lexicographic key order
  /// follows element order and a shorter matching prefix sorts first.
  pub(crate) fn encode_order<B: TupleBuf>(&self, out: &mut B) {
    let elem_li = self.chunk_li();
    let mut stack_buf = [0_u8; ORDER_BATCH_ELEM * F32_LEN];
    if elem_li.len() <= ORDER_BATCH_ELEM {
      for (dst, chunk) in stack_buf
        .as_chunks_mut::<F32_LEN>()
        .0
        .iter_mut()
        .zip(elem_li)
      {
        dst.copy_from_slice(&order_key(*chunk));
      }
      let used = elem_li.len() * F32_LEN;
      let order_bytes = &stack_buf[..used];
      out.reserve(encoded_bytes_len(order_bytes));
      encode_bytes(order_bytes, &mut TupleKeySink(out));
    } else {
      let mut order_len = 2_usize;
      for group in elem_li.chunks(ORDER_BATCH_ELEM) {
        for (dst, chunk) in stack_buf.as_chunks_mut::<F32_LEN>().0.iter_mut().zip(group) {
          dst.copy_from_slice(&order_key(*chunk));
        }
        let used = group.len() * F32_LEN;
        order_len += encoded_bytes_prefix_len(&stack_buf[..used]);
      }
      out.reserve(order_len);
      for group in elem_li.chunks(ORDER_BATCH_ELEM) {
        for (dst, chunk) in stack_buf.as_chunks_mut::<F32_LEN>().0.iter_mut().zip(group) {
          dst.copy_from_slice(&order_key(*chunk));
        }
        let used = group.len() * F32_LEN;
        encode_bytes_prefix(&stack_buf[..used], &mut TupleKeySink(out));
      }
      encode_bytes_term(&mut TupleKeySink(out));
    }
  }

  /// Validates an order-preserving key payload without allocating.
  pub(crate) fn order_key_len(data: &[u8]) -> Result<usize> {
    scan_order_key(data, None)
  }

  /// Manhattan distance on the packed little-endian payload.
  pub fn l1_distance(&self, other: Self) -> Result<f64> {
    l1_f32_le(self.raw, other.raw)
      .map(f64::from)
      .map_err(|err| map_dist_err(self.raw, err))
  }

  /// Squared Euclidean distance on the packed little-endian payload.
  pub(crate) fn l2_squared_distance(&self, other: Self) -> Result<f64> {
    l2_sq_f32_le(self.raw, other.raw)
      .map(f64::from)
      .map_err(|err| map_dist_err(self.raw, err))
  }

  /// Euclidean distance.
  pub fn l2_distance(&self, other: Self) -> Result<f64> {
    Ok(self.l2_squared_distance(other)?.sqrt())
  }

  /// Dot product, matching `vec_dist` four-lane SIMD reduction.
  pub fn inner_product(&self, other: Self) -> Result<f64> {
    dot_f32_le(self.raw, other.raw)
      .map(f64::from)
      .map_err(|err| map_dist_err(self.raw, err))
  }

  /// Negative dot product used for maximum-inner-product search.
  pub fn negative_inner_product(&self, other: Self) -> Result<f64> {
    Ok(-self.inner_product(other)?)
  }

  /// Cosine distance `1 - cos(a, b)`, matching single-pass `vec_dist` SIMD.
  ///
  /// A zero vector makes the similarity undefined, so the result is
  /// [`f64::NAN`]; the expression layer decides how PostgreSQL sees it.
  pub fn cosine_distance(&self, other: Self) -> Result<f64> {
    cosine_f32_le(self.raw, other.raw).map_err(|err| map_dist_err(self.raw, err))
  }

  /// L2 norm accumulated in f64.
  pub fn l2_norm(&self) -> Result<f64> {
    l2_norm_f32_le(self.raw).map_err(|err| map_dist_err(self.raw, err))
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

  /// Borrows the payload.
  #[inline]
  pub fn as_ref(&self) -> VectorFloat32Ref<'_> {
    VectorFloat32Ref { raw: &self.raw }
  }

  /// Raw little-endian payload.
  #[inline]
  pub fn as_raw(&self) -> &[u8] {
    &self.raw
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

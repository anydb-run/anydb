//! Append-only byte sink trait and typed composite key encoder.

use alloc::vec::Vec;

use crate::{
  bytes::{encode_bytes, encode_bytes_desc},
  prim::{
    encode_bool, encode_bool_desc, encode_f32, encode_f32_desc, encode_f64, encode_f64_desc,
    encode_i8, encode_i8_desc, encode_i16, encode_i16_desc, encode_i32, encode_i32_desc,
    encode_i64, encode_i64_desc, encode_i128, encode_i128_desc, encode_u8, encode_u8_desc,
    encode_u16, encode_u16_desc, encode_u32, encode_u32_desc, encode_u64, encode_u64_desc,
    encode_u128, encode_u128_desc,
  },
};

/// Minimal append-only byte destination used by all encoders in `ordkey`.
pub trait KeySink {
  /// Ensures space for at least `additional` bytes without reallocating on each write.
  fn reserve(&mut self, additional: usize);

  /// Appends a single byte.
  fn push(&mut self, byte: u8);

  /// Appends a contiguous byte slice.
  fn extend_from_slice(&mut self, raw: &[u8]);
}

impl KeySink for Vec<u8> {
  #[inline]
  fn reserve(&mut self, additional: usize) {
    Vec::reserve(self, additional);
  }

  #[inline]
  fn push(&mut self, byte: u8) {
    Vec::push(self, byte);
  }

  #[inline]
  fn extend_from_slice(&mut self, raw: &[u8]) {
    Vec::extend_from_slice(self, raw);
  }
}

/// Chainable tuple encoder emitting prefix-free, strictly order-preserving bytes.
#[derive(Debug, Default)]
pub struct KeyEncoder<S = Vec<u8>> {
  sink: S,
}

impl KeyEncoder<Vec<u8>> {
  /// Creates an encoder backed by a new empty `Vec<u8>`.
  #[inline]
  pub fn new() -> Self {
    Self { sink: Vec::new() }
  }

  /// Creates an encoder backed by a `Vec<u8>` with pre-allocated capacity.
  #[inline]
  pub fn with_capacity(cap: usize) -> Self {
    Self {
      sink: Vec::with_capacity(cap),
    }
  }
}

impl<S: KeySink> KeyEncoder<S> {
  /// Wraps an existing [`KeySink`] implementation.
  #[inline]
  pub fn from_sink(sink: S) -> Self {
    Self { sink }
  }

  /// Returns the underlying sink.
  #[inline]
  pub fn finish(self) -> S {
    self.sink
  }

  /// Appends an ascending `bool`.
  #[inline]
  pub fn bool(mut self, val: bool) -> Self {
    encode_bool(val, &mut self.sink);
    self
  }

  /// Appends a descending `bool`.
  #[inline]
  pub fn bool_desc(mut self, val: bool) -> Self {
    encode_bool_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending `u8`.
  #[inline]
  pub fn u8(mut self, val: u8) -> Self {
    encode_u8(val, &mut self.sink);
    self
  }

  /// Appends a descending `u8`.
  #[inline]
  pub fn u8_desc(mut self, val: u8) -> Self {
    encode_u8_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending `u16`.
  #[inline]
  pub fn u16(mut self, val: u16) -> Self {
    encode_u16(val, &mut self.sink);
    self
  }

  /// Appends a descending `u16`.
  #[inline]
  pub fn u16_desc(mut self, val: u16) -> Self {
    encode_u16_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending `u32`.
  #[inline]
  pub fn u32(mut self, val: u32) -> Self {
    encode_u32(val, &mut self.sink);
    self
  }

  /// Appends a descending `u32`.
  #[inline]
  pub fn u32_desc(mut self, val: u32) -> Self {
    encode_u32_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending `u64`.
  #[inline]
  pub fn u64(mut self, val: u64) -> Self {
    encode_u64(val, &mut self.sink);
    self
  }

  /// Appends a descending `u64`.
  #[inline]
  pub fn u64_desc(mut self, val: u64) -> Self {
    encode_u64_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending `u128`.
  #[inline]
  pub fn u128(mut self, val: u128) -> Self {
    encode_u128(val, &mut self.sink);
    self
  }

  /// Appends a descending `u128`.
  #[inline]
  pub fn u128_desc(mut self, val: u128) -> Self {
    encode_u128_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending `i8`.
  #[inline]
  pub fn i8(mut self, val: i8) -> Self {
    encode_i8(val, &mut self.sink);
    self
  }

  /// Appends a descending `i8`.
  #[inline]
  pub fn i8_desc(mut self, val: i8) -> Self {
    encode_i8_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending `i16`.
  #[inline]
  pub fn i16(mut self, val: i16) -> Self {
    encode_i16(val, &mut self.sink);
    self
  }

  /// Appends a descending `i16`.
  #[inline]
  pub fn i16_desc(mut self, val: i16) -> Self {
    encode_i16_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending `i32`.
  #[inline]
  pub fn i32(mut self, val: i32) -> Self {
    encode_i32(val, &mut self.sink);
    self
  }

  /// Appends a descending `i32`.
  #[inline]
  pub fn i32_desc(mut self, val: i32) -> Self {
    encode_i32_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending `i64`.
  #[inline]
  pub fn i64(mut self, val: i64) -> Self {
    encode_i64(val, &mut self.sink);
    self
  }

  /// Appends a descending `i64`.
  #[inline]
  pub fn i64_desc(mut self, val: i64) -> Self {
    encode_i64_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending `i128`.
  #[inline]
  pub fn i128(mut self, val: i128) -> Self {
    encode_i128(val, &mut self.sink);
    self
  }

  /// Appends a descending `i128`.
  #[inline]
  pub fn i128_desc(mut self, val: i128) -> Self {
    encode_i128_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending IEEE-754 total-order `f32`.
  #[inline]
  pub fn f32(mut self, val: f32) -> Self {
    encode_f32(val, &mut self.sink);
    self
  }

  /// Appends a descending IEEE-754 total-order `f32`.
  #[inline]
  pub fn f32_desc(mut self, val: f32) -> Self {
    encode_f32_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending IEEE-754 total-order `f64`.
  #[inline]
  pub fn f64(mut self, val: f64) -> Self {
    encode_f64(val, &mut self.sink);
    self
  }

  /// Appends a descending IEEE-754 total-order `f64`.
  #[inline]
  pub fn f64_desc(mut self, val: f64) -> Self {
    encode_f64_desc(val, &mut self.sink);
    self
  }

  /// Appends an ascending terminated byte slice.
  #[inline]
  pub fn bytes(mut self, val: &[u8]) -> Self {
    encode_bytes(val, &mut self.sink);
    self
  }

  /// Appends a descending terminated byte slice.
  #[inline]
  pub fn bytes_desc(mut self, val: &[u8]) -> Self {
    encode_bytes_desc(val, &mut self.sink);
    self
  }

  /// Appends raw pre-encoded fixed-width bytes verbatim (e.g., digest or fixed header).
  #[inline]
  pub fn raw_fixed(mut self, val: &[u8]) -> Self {
    self.sink.extend_from_slice(val);
    self
  }
}

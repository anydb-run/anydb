//! PostgreSQL `vector` type: pgvector-compatible text and binary wire formats
//! with `vec_dist` / `VectorFloat32` distance semantics.
//!
//! The SQL type is a varlena with text I/O and explicit binary I/O. The binary
//! image follows pgvector's `vector_send`: a big-endian `i16` dimension, a
//! big-endian `i16` reserved field that must be zero, then that many
//! big-endian `f32` elements. Binary `COPY` and logical replication
//! (`pgoutput`) therefore round-trip against pgvector unchanged.
//!
//! Values hold between [MIN_DIM] and [MAX_DIM] finite elements. Every
//! distance accumulates in `f32` and widens before the final root, matching
//! `anydb_tuple::VectorFloat32` (`vec_dist` SIMD kernels) and pgvector; `-0.0`
//! is normalized to `0.0` so equality, hashing and text output agree.

use core::{
  cmp::Ordering,
  ffi::CStr,
  fmt::{self, Write as _},
  hash::{Hash, Hasher},
  mem::size_of_val,
  str,
};

use pgrx::{Array, Internal, PostgresType, inoutfuncs::InOutFuncs, pg_sys, stringinfo::StringInfo};
use serde::{Deserialize, Serialize};

use crate::error;

/// Minimum accepted element count; pgvector rejects empty vectors.
const MIN_DIM: usize = 1;
/// Maximum accepted element count, matching pgvector's `vector` limit.
pub(crate) const MAX_DIM: usize = 16_000;
/// Width of the big-endian dimension header on the wire.
const DIM_LEN: usize = 2;
/// Width of pgvector's reserved header field, always zero.
const RESERVED_LEN: usize = 2;
/// Width of one big-endian `f32` element on the wire.
const F32_LEN: usize = 4;

/// PostgreSQL `vector` value.
#[derive(Clone, Debug, Serialize, Deserialize, PostgresType)]
#[inoutfuncs]
#[pgrx(sql = "
CREATE TYPE vector;
CREATE FUNCTION vector_in(cstring) RETURNS vector IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'vector_in_wrapper';
CREATE FUNCTION vector_out(vector) RETURNS cstring IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'vector_out_wrapper';
CREATE FUNCTION vector_recv(internal) RETURNS vector IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'vector_recv_wrapper';
CREATE FUNCTION vector_send(vector) RETURNS bytea IMMUTABLE STRICT PARALLEL SAFE LANGUAGE C AS '@MODULE_PATHNAME@', 'vector_send_wrapper';
CREATE TYPE vector (
  INPUT = vector_in,
  OUTPUT = vector_out,
  RECEIVE = vector_recv,
  SEND = vector_send,
  INTERNALLENGTH = variable,
  ALIGNMENT = int4,
  STORAGE = external
);
")]
pub struct Vector {
  /// Elements in order; always finite and never empty.
  value_li: Vec<f32>,
}

impl Vector {
  /// Validates the element count and every element, normalizing `-0.0`.
  ///
  /// Raises the matching SQLSTATE instead of returning an invalid value.
  fn from_value_li(mut value_li: Vec<f32>) -> Self {
    let dim = value_li.len();
    if dim < MIN_DIM {
      error::vector_min_dim()
    }
    if dim > MAX_DIM {
      error::vector_max_dim(MAX_DIM)
    }
    // Normalizing `-0.0` keeps `==`, `Hash` and text output consistent.
    for value in &mut value_li {
      if !value.is_finite() {
        if value.is_nan() {
          error::vector_nan()
        }
        error::vector_infinite()
      }
      if *value == 0.0 {
        *value = 0.0;
      }
    }
    Self { value_li }
  }

  /// Number of elements.
  #[inline]
  pub fn dim(&self) -> usize {
    self.value_li.len()
  }

  /// Compares shared elements first, then the element count, matching
  /// PostgreSQL array ordering and pgvector.
  fn order(&self, other: &Self) -> Ordering {
    self
      .value_li
      .iter()
      .zip(&other.value_li)
      .map(|(left, right)| left.total_cmp(right))
      .find(|order| order.is_ne())
      .map_or_else(|| self.dim().cmp(&other.dim()), |order| order)
  }

  /// Raises when the two vectors have different element counts.
  fn check_dim(&self, other: &Self) {
    if self.dim() != other.dim() {
      error::vector_dim_mismatch(self.dim(), other.dim())
    }
  }

  /// Manhattan distance, accumulated in `f32` matching pgvector and `vec_dist`.
  fn l1_distance(&self, other: &Self) -> f64 {
    self.check_dim(other);
    let distance = self
      .value_li
      .iter()
      .zip(&other.value_li)
      .fold(0.0_f32, |sum, (left, right)| sum + (left - right).abs());
    f64::from(distance)
  }

  /// Euclidean distance: `f32` accumulation, `f64` root, matching pgvector and
  /// `vec_dist`.
  fn l2_distance(&self, other: &Self) -> f64 {
    self.check_dim(other);
    let squared = self
      .value_li
      .iter()
      .zip(&other.value_li)
      .fold(0.0_f32, |sum, (left, right)| {
        let diff = left - right;
        sum + diff * diff
      });
    f64::from(squared).sqrt()
  }

  /// Dot product, accumulated in `f32` matching pgvector and `vec_dist`.
  fn inner_product(&self, other: &Self) -> f64 {
    self.check_dim(other);
    let product = self
      .value_li
      .iter()
      .zip(&other.value_li)
      .fold(0.0_f32, |sum, (left, right)| sum + left * right);
    f64::from(product)
  }

  /// Cosine distance `1 - cos(a, b)`, accumulated in `f32` matching pgvector and `vec_dist`.
  ///
  /// A zero vector makes the similarity undefined, so the result is `NaN`
  /// exactly as pgvector returns it.
  fn cosine_distance(&self, other: &Self) -> f64 {
    self.check_dim(other);
    let (product, norm_left, norm_right) = self.value_li.iter().zip(&other.value_li).fold(
      (0.0_f32, 0.0_f32, 0.0_f32),
      |(product, norm_left, norm_right), (left, right)| {
        (
          product + left * right,
          norm_left + left * left,
          norm_right + right * right,
        )
      },
    );
    let product = f64::from(product);
    let norm = (f64::from(norm_left) * f64::from(norm_right)).sqrt();
    let similarity = product / norm;
    if similarity.is_nan() {
      return f64::NAN;
    }
    1.0 - similarity.clamp(-1.0, 1.0)
  }
}

/// Parses pgvector's `[1.0, 2.5, -3]` text form.
///
/// Surrounding whitespace is accepted, as are spaces around each element.
/// Anything else, including empty elements and trailing text, is rejected.
fn parse_text(text: &str) -> Vector {
  let trimmed = text.trim_matches(is_ascii_space);
  let Some(inner) = trimmed
    .strip_prefix('[')
    .and_then(|rest| rest.strip_suffix(']'))
  else {
    error::invalid_vector_text(text)
  };
  if inner.trim_matches(is_ascii_space).is_empty() {
    error::vector_min_dim()
  }
  let mut value_li = Vec::new();
  for token in inner.split(',') {
    let token = token.trim_matches(is_ascii_space);
    let Ok(value) = token.parse::<f32>() else {
      error::invalid_vector_text(text)
    };
    if value_li.len() == MAX_DIM {
      error::vector_max_dim(MAX_DIM)
    }
    value_li.push(value);
  }
  Vector::from_value_li(value_li)
}

/// C `isspace` predicate shared by every text scan; unlike Rust's
/// `is_ascii_whitespace`, it also accepts the vertical tab pgvector trims.
#[inline]
fn is_ascii_space(character: char) -> bool {
  character.is_ascii_whitespace() || character == '\u{b}'
}

impl PartialEq for Vector {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.value_li == other.value_li
  }
}

impl Eq for Vector {}

impl PartialOrd for Vector {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Vector {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    self.order(other)
  }
}

impl Hash for Vector {
  fn hash<H: Hasher>(&self, state: &mut H) {
    state.write_usize(self.dim());
    for value in &self.value_li {
      state.write_u32(value.to_bits());
    }
  }
}

impl fmt::Display for Vector {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_char('[')?;
    for (index, value) in self.value_li.iter().enumerate() {
      if index != 0 {
        formatter.write_char(',')?;
      }
      write!(formatter, "{value}")?;
    }
    formatter.write_char(']')
  }
}

impl InOutFuncs for Vector {
  fn input(input: &CStr) -> Self {
    str::from_utf8(input.to_bytes()).map_or_else(
      |_| error::invalid_vector_text(input.to_string_lossy().as_ref()),
      parse_text,
    )
  }

  fn output(&self, buffer: &mut StringInfo) {
    // `StringInfo` writes only grow a palloc buffer and cannot fail.
    let _ = write!(buffer, "{self}");
  }
}

/// Reads pgvector's binary image: `i16_be(dim)`, `i16_be(reserved = 0)`, then
/// `f32_be[]`.
#[pgrx::pg_extern(immutable, strict, sql = false)]
fn vector_recv(input: Internal) -> Vector {
  // SAFETY: PostgreSQL passes a live `StringInfoData` to every typreceive
  // function for the duration of the call.
  let Some(message) = (unsafe { input.get::<pg_sys::StringInfoData>() }) else {
    error::invalid_binary()
  };
  let message = message as *const pg_sys::StringInfoData as pg_sys::StringInfo;
  // SAFETY: `pq_getmsgint` reads two bytes from the live receive buffer and
  // raises `22P03` on underflow. The header stores a signed `i16`, as
  // pgvector's `vector_recv` reads it.
  let dim = unsafe { pg_sys::pq_getmsgint(message, DIM_LEN as i32) } as i16;
  if dim < MIN_DIM as i16 {
    error::vector_min_dim()
  }
  if dim as usize > MAX_DIM {
    error::vector_max_dim(MAX_DIM)
  }
  let dim = dim as usize;
  // SAFETY: `pq_getmsgint` reads two bytes from the live receive buffer and
  // raises `22P03` on underflow.
  let reserved = unsafe { pg_sys::pq_getmsgint(message, RESERVED_LEN as i32) } as i16;
  if reserved != 0 {
    error::vector_reserved(reserved)
  }
  let mut value_li = Vec::with_capacity(dim);
  for _ in 0..dim {
    // SAFETY: `pq_getmsgfloat4` reads four network-order bytes and raises
    // `22P03` on underflow.
    value_li.push(unsafe { pg_sys::pq_getmsgfloat4(message) });
  }
  // SAFETY: `pq_getmsgend` rejects trailing bytes with `22P03`.
  unsafe { pg_sys::pq_getmsgend(message) };
  Vector::from_value_li(value_li)
}

/// Writes pgvector's binary image.
#[pgrx::pg_extern(immutable, strict, sql = false)]
fn vector_send(value: Vector) -> Vec<u8> {
  let mut byte_li = Vec::with_capacity(DIM_LEN + RESERVED_LEN + F32_LEN * value.dim());
  // `dim <= MAX_DIM < i16::MAX`, so the header never truncates.
  byte_li.extend_from_slice(&(value.dim() as i16).to_be_bytes());
  byte_li.extend_from_slice(&0_i16.to_be_bytes());
  for element in value.value_li {
    byte_li.extend_from_slice(&element.to_be_bytes());
  }
  byte_li
}

/// `vector <-> vector`: Euclidean distance.
#[pgrx::pg_operator(immutable, parallel_safe, strict)]
#[pgrx::opname(<->)]
#[pgrx::commutator(<->)]
fn l2_distance(left: Vector, right: Vector) -> f64 {
  left.l2_distance(&right)
}

/// `vector <=> vector`: cosine distance.
#[pgrx::pg_operator(immutable, parallel_safe, strict)]
#[pgrx::opname(<=>)]
#[pgrx::commutator(<=>)]
fn cosine_distance(left: Vector, right: Vector) -> f64 {
  left.cosine_distance(&right)
}

/// `vector <#> vector`: negated inner product, as pgvector defines it.
#[pgrx::pg_operator(immutable, parallel_safe, strict)]
#[pgrx::opname(<#>)]
#[pgrx::commutator(<#>)]
fn vector_negative_inner_product(left: Vector, right: Vector) -> f64 {
  -left.inner_product(&right)
}

/// Dot product.
#[pgrx::pg_extern(immutable, parallel_safe, strict)]
fn inner_product(left: Vector, right: Vector) -> f64 {
  left.inner_product(&right)
}

/// Manhattan distance.
#[pgrx::pg_extern(immutable, parallel_safe, strict)]
fn l1_distance(left: Vector, right: Vector) -> f64 {
  left.l1_distance(&right)
}

/// Number of elements.
#[pgrx::pg_extern(immutable, parallel_safe, strict, name = "vector_dims")]
fn vector_dim(value: Vector) -> i32 {
  value.dim() as i32
}

/// Equality over the lexicographic vector order.
#[pgrx::pg_operator(immutable, parallel_safe, strict)]
#[pgrx::opname(=)]
#[pgrx::negator(<>)]
#[pgrx::commutator(=)]
#[pgrx::restrict(eqsel)]
#[pgrx::join(eqjoinsel)]
#[pgrx::hashes]
#[pgrx::merges]
fn vector_eq(left: Vector, right: Vector) -> bool {
  left == right
}

/// Inequality over the lexicographic vector order.
#[pgrx::pg_operator(immutable, parallel_safe, strict)]
#[pgrx::opname(<>)]
#[pgrx::negator(=)]
#[pgrx::commutator(<>)]
#[pgrx::restrict(neqsel)]
#[pgrx::join(neqjoinsel)]
fn vector_ne(left: Vector, right: Vector) -> bool {
  left.order(&right).is_ne()
}

/// Less-than over the lexicographic vector order.
#[pgrx::pg_operator(immutable, parallel_safe, strict)]
#[pgrx::opname(<)]
#[pgrx::negator(>=)]
#[pgrx::commutator(>)]
#[pgrx::restrict(scalarltsel)]
#[pgrx::join(scalarltjoinsel)]
fn vector_lt(left: Vector, right: Vector) -> bool {
  left.order(&right).is_lt()
}

/// Less-than-or-equal over the lexicographic vector order.
#[pgrx::pg_operator(immutable, parallel_safe, strict)]
#[pgrx::opname(<=)]
#[pgrx::negator(>)]
#[pgrx::commutator(>=)]
#[pgrx::restrict(scalarltsel)]
#[pgrx::join(scalarltjoinsel)]
fn vector_le(left: Vector, right: Vector) -> bool {
  left.order(&right).is_le()
}

/// Greater-than over the lexicographic vector order.
#[pgrx::pg_operator(immutable, parallel_safe, strict)]
#[pgrx::opname(>)]
#[pgrx::negator(<=)]
#[pgrx::commutator(<)]
#[pgrx::restrict(scalargtsel)]
#[pgrx::join(scalargtjoinsel)]
fn vector_gt(left: Vector, right: Vector) -> bool {
  left.order(&right).is_gt()
}

/// Greater-than-or-equal over the lexicographic vector order.
#[pgrx::pg_operator(immutable, parallel_safe, strict)]
#[pgrx::opname(>=)]
#[pgrx::negator(<)]
#[pgrx::commutator(<=)]
#[pgrx::restrict(scalargtsel)]
#[pgrx::join(scalargtjoinsel)]
fn vector_ge(left: Vector, right: Vector) -> bool {
  left.order(&right).is_ge()
}

/// B-Tree comparison support function.
#[pgrx::pg_extern(immutable, parallel_safe, strict)]
fn vector_cmp(left: Vector, right: Vector) -> i32 {
  match left.order(&right) {
    Ordering::Less => -1,
    Ordering::Equal => 0,
    Ordering::Greater => 1,
  }
}

/// Hash support function; equal vectors hash identically.
#[pgrx::pg_extern(immutable, parallel_safe, strict)]
fn vector_hash(value: Vector) -> i32 {
  let byte_li = value.value_li.as_slice();
  let byte_len = size_of_val(byte_li);
  // SAFETY: `f32` has no padding, `byte_li` is initialized for `byte_len`
  // bytes, and `hash_bytes` only reads those bytes.
  unsafe { pg_sys::hash_bytes(byte_li.as_ptr().cast(), byte_len as i32) as i32 }
}

/// `real[]` -> `vector` cast; the array must be one-dimensional, non-empty
/// and NULL-free.
#[pgrx::pg_cast(assignment, immutable, strict, parallel_safe)]
fn array_to_vector(value: Array<'_, f32>) -> Vector {
  if value.contains_nulls() {
    error::array_null_element()
  }
  if value.is_empty() {
    error::vector_min_dim()
  }
  if value.len() > MAX_DIM {
    error::vector_max_dim(MAX_DIM)
  }
  let value_li: Vec<f32> = value.iter_deny_null().collect();
  let array = value.into_array_type();
  // SAFETY: `array` points at the live `ArrayType` this function was called
  // with, and `ARR_NDIM!` only reads its dimension count.
  if unsafe { pg_sys::ARR_NDIM!(array.cast_mut()).get() } > 1 {
    error::array_ndim()
  }
  Vector::from_value_li(value_li)
}

/// `vector` -> `real[]` cast; implicit like pgvector, since it only widens
/// the stored form.
#[pgrx::pg_cast(implicit, immutable, strict, parallel_safe)]
fn vector_to_float4(value: Vector) -> Vec<f32> {
  value.value_li
}

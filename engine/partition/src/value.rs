//! Typed partition keys, bounds and their canonical byte form.
//!
//! Range routing needs a total order that is identical on both sides of the
//! wire, while list routing and hash routing need one canonical byte string
//! per key tuple. [`PartValue`] supplies both: it is ordered by SQL value
//! (text uses C-collation byte order) and encodes every value with an explicit
//! type tag and length so two different tuples can never collide.

use core::{
  cmp::Ordering,
  hash::{Hash, Hasher},
  num::NonZeroU32,
};

use hipstr::LocalHipStr;
use ihash::IHasher;

/// A partition key value.
///
/// PostgreSQL has no unsigned integer types, so every integer width maps to
/// [`PartValue::Int`]. `timestamp`, `date`, `time` and `oid` are transported in
/// their native integer representation for the same reason.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PartValue {
  /// `bool`.
  Bool(bool),
  /// Any signed integer width plus `oid`, `date`, `timestamp` and `time`.
  Int(i64),
  /// `float4` or `float8`, ordered with [`f64::total_cmp`].
  Float(FloatKey),
  /// Text compared in C-collation byte order.
  Text(LocalHipStr<'static>),
  /// `bytea`.
  Bytes(Vec<u8>),
}

/// Value family of one partition key column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueKind {
  /// `bool`.
  Bool,
  /// Any integer-backed type.
  Int,
  /// `float4` or `float8`.
  Float,
  /// Text.
  Text,
  /// `bytea`.
  Bytes,
}

impl ValueKind {
  /// Human-readable type family.
  pub const fn name(self) -> &'static str {
    match self {
      Self::Bool => "bool",
      Self::Int => "integer",
      Self::Float => "float",
      Self::Text => "text",
      Self::Bytes => "bytea",
    }
  }
}

impl PartValue {
  /// Human-readable SQL type family of this value.
  pub const fn kind(&self) -> &'static str {
    self.value_kind().name()
  }

  /// Value family used to validate every row against its column.
  pub const fn value_kind(&self) -> ValueKind {
    match self {
      Self::Bool(_) => ValueKind::Bool,
      Self::Int(_) => ValueKind::Int,
      Self::Float(_) => ValueKind::Float,
      Self::Text(_) => ValueKind::Text,
      Self::Bytes(_) => ValueKind::Bytes,
    }
  }

  /// Short type tag written by [`Self::encode`].
  const fn tag(&self) -> u8 {
    match self {
      Self::Bool(_) => 0,
      Self::Int(_) => 1,
      Self::Float(_) => 2,
      Self::Text(_) => 3,
      Self::Bytes(_) => 4,
    }
  }

  /// Appends the canonical encoding of this value.
  pub fn encode(&self, out: &mut Vec<u8>) {
    out.push(self.tag());
    match self {
      Self::Bool(value) => out.push(u8::from(*value)),
      Self::Int(value) => out.extend_from_slice(&value.to_be_bytes()),
      Self::Float(value) => out.extend_from_slice(&value.bit_pattern().to_be_bytes()),
      Self::Text(value) => {
        put_len(out, value.len());
        out.extend_from_slice(value.as_bytes());
      }
      Self::Bytes(value) => {
        put_len(out, value.len());
        out.extend_from_slice(value);
      }
    }
  }
}

/// A `float` value with the bitwise, total order PostgreSQL exposes for
/// `NaN`-aware btree comparison.
#[derive(Debug, Clone, Copy)]
pub struct FloatKey(f64);

impl FloatKey {
  /// Normalizes negative zero and canonicalizes every `NaN`.
  pub fn new(value: f64) -> Self {
    if value == 0.0 {
      Self(0.0)
    } else if value.is_nan() {
      Self(f64::NAN)
    } else {
      Self(value)
    }
  }

  /// Raw value.
  pub const fn get(self) -> f64 {
    self.0
  }

  /// Canonical bits after normalization.
  const fn bit_pattern(self) -> u64 {
    self.0.to_bits()
  }
}

impl PartialEq for FloatKey {
  fn eq(&self, other: &Self) -> bool {
    self.bit_pattern() == other.bit_pattern()
  }
}

impl Eq for FloatKey {}

impl PartialOrd for FloatKey {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for FloatKey {
  fn cmp(&self, other: &Self) -> Ordering {
    self.0.total_cmp(&other.0)
  }
}

impl Hash for FloatKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    state.write_u64(self.bit_pattern());
  }
}

/// One endpoint of a range partition.
///
/// `MINVALUE` and `MAXVALUE` are represented by [`Self::Min`] and [`Self::Max`]
/// instead of nullable values, so a range never carries SQL `NULL`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum BoundValue {
  /// `MINVALUE`, below every concrete value.
  Min,
  /// A concrete value.
  Value(PartValue),
  /// `MAXVALUE`, above every concrete value.
  Max,
}

impl BoundValue {
  /// Ordering of this bound relative to a concrete key value.
  ///
  /// This is the primitive used by binary search: a lower bound admits a key
  /// exactly when the result is not [`Ordering::Greater`], and an upper bound
  /// admits it exactly when the result is [`Ordering::Greater`].
  pub fn cmp_value(&self, value: &PartValue) -> Ordering {
    match self {
      Self::Min => Ordering::Less,
      Self::Value(bound) => bound.cmp(value),
      Self::Max => Ordering::Greater,
    }
  }
}

/// Canonical bytes of one key tuple.
pub fn encode_key(key: &[PartValue]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len() * 9);
  put_len(&mut out, key.len());
  for value in key {
    value.encode(&mut out);
  }
  out
}

/// Ordering of two same-width bound tuples.
pub fn cmp_bound_li(left: &[BoundValue], right: &[BoundValue]) -> Ordering {
  for (left, right) in left.iter().zip(right) {
    let order = left.cmp(right);
    if order != Ordering::Equal {
      return order;
    }
  }
  left.len().cmp(&right.len())
}

/// Ordering of a bound tuple relative to a key tuple.
pub fn cmp_bound_key(bound: &[BoundValue], key: &[PartValue]) -> Ordering {
  for (bound, key) in bound.iter().zip(key) {
    let order = bound.cmp_value(key);
    if order != Ordering::Equal {
      return order;
    }
  }
  bound.len().cmp(&key.len())
}

/// Whether two half-open bound intervals intersect.
///
/// Both `lower` endpoints are inclusive and both `upper` endpoints are
/// exclusive, so touching intervals do not intersect.
pub fn intersect(
  part_lower: &[BoundValue],
  part_upper: &[BoundValue],
  query_lower: &[BoundValue],
  query_upper: &[BoundValue],
) -> bool {
  cmp_bound_li(part_lower, query_upper) == Ordering::Less
    && cmp_bound_li(query_lower, part_upper) == Ordering::Less
}

/// Whether `key` lies in the half-open interval `[lower, upper)`.
pub fn contains(lower: &[BoundValue], upper: &[BoundValue], key: &[PartValue]) -> bool {
  cmp_bound_key(lower, key) != Ordering::Greater && cmp_bound_key(upper, key) == Ordering::Greater
}

/// Hash remainder PostgreSQL routes a key tuple to.
///
/// The tuple is fed to the hasher component by component (tuple width, type
/// tag, length and payload) instead of allocating an `encode_key` buffer. The
/// component order is fixed, so two independently built key tuples hash
/// identically on every node. The modulus is a [`NonZeroU32`], so a zero
/// divisor can never reach the remainder operation.
///
/// Note that `ihash` folds the length of each `write` call into its state, so
/// this digest is defined by the component feeding sequence and is not
/// equivalent to hashing a concatenated `encode_key` buffer in one call. All
/// hash routing must therefore go through this function.
pub fn hash_remainder(key: &[PartValue], modulus: NonZeroU32) -> u32 {
  let mut hasher = IHasher::new();
  hasher.write(&(key.len() as u64).to_be_bytes());
  for value in key {
    hasher.write(&[value.tag()]);
    match value {
      PartValue::Bool(value) => hasher.write(&[u8::from(*value)]),
      PartValue::Int(value) => hasher.write(&value.to_be_bytes()),
      PartValue::Float(value) => hasher.write(&value.bit_pattern().to_be_bytes()),
      PartValue::Text(value) => {
        hasher.write(&(value.len() as u64).to_be_bytes());
        hasher.write(value.as_bytes());
      }
      PartValue::Bytes(value) => {
        hasher.write(&(value.len() as u64).to_be_bytes());
        hasher.write(value);
      }
    }
  }
  (hasher.finish() % u64::from(modulus.get())) as u32
}

/// Appends one length as a big-endian `u64`.
fn put_len(out: &mut Vec<u8>, len: usize) {
  out.extend_from_slice(&(len as u64).to_be_bytes());
}

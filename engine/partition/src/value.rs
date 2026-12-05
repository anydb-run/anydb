//! Typed partition keys, bounds and their canonical byte form.
//!
//! Range routing needs a total order identical on both sides of the wire,
//! while list routing and hash routing need one canonical byte string per key
//! tuple. [`PartValue`] supplies both: it is ordered by SQL value (`NULLS
//! LAST`, text in C-collation byte order) and encodes every value with an
//! explicit type tag and length so two different tuples never collide.

use core::{
  cmp::Ordering,
  hash::{Hash, Hasher},
  num::NonZeroU32,
};

use hipstr::{LocalHipByt, LocalHipStr};
use ihash::IHasher;

/// A partition key value.
///
/// PostgreSQL has no unsigned integer types, so every signed integer width
/// maps to [`PartValue::Int`]; MariaDB and Oracle unsigned columns use
/// [`PartValue::Uint`]. `NULL` is an explicit variant because PostgreSQL
/// routes it through `LIST ... IN (NULL)`, `HASH` and `RANGE ... DEFAULT`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PartValue {
  /// SQL `NULL`.
  Null,
  /// `bool`.
  Bool(bool),
  /// Any signed integer width plus `oid`, `date`, `timestamp` and `time`.
  Int(i64),
  /// Any unsigned integer width.
  Uint(u64),
  /// `float4` or `float8`, ordered with [`f64::total_cmp`].
  Float(FloatKey),
  /// Exact decimal with a fixed scale.
  Decimal(DecimalKey),
  /// Text compared in C-collation byte order.
  Text(LocalHipStr<'static>),
  /// `bytea`.
  Bytes(LocalHipByt<'static>),
}

/// Value family of one partition key column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueKind {
  /// SQL `NULL`; never fixes a column type.
  Null,
  /// `bool`.
  Bool,
  /// Any signed integer-backed type.
  Int,
  /// Any unsigned integer-backed type.
  Uint,
  /// `float4` or `float8`.
  Float,
  /// Exact decimal.
  Decimal,
  /// Text.
  Text,
  /// `bytea`.
  Bytes,
}

impl ValueKind {
  /// Human-readable type family.
  pub const fn name(self) -> &'static str {
    match self {
      Self::Null => "null",
      Self::Bool => "bool",
      Self::Int => "integer",
      Self::Uint => "unsigned integer",
      Self::Float => "float",
      Self::Decimal => "decimal",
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
      Self::Null => ValueKind::Null,
      Self::Bool(_) => ValueKind::Bool,
      Self::Int(_) => ValueKind::Int,
      Self::Uint(_) => ValueKind::Uint,
      Self::Float(_) => ValueKind::Float,
      Self::Decimal(_) => ValueKind::Decimal,
      Self::Text(_) => ValueKind::Text,
      Self::Bytes(_) => ValueKind::Bytes,
    }
  }

  /// Sort rank used only when two different non-null families meet.
  const fn rank(&self) -> u8 {
    match self {
      Self::Bool(_) => 0,
      Self::Int(_) => 1,
      Self::Uint(_) => 2,
      Self::Float(_) => 3,
      Self::Decimal(_) => 4,
      Self::Text(_) => 5,
      Self::Bytes(_) => 6,
      Self::Null => 7,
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
      Self::Null => 5,
      Self::Uint(_) => 6,
      Self::Decimal(_) => 7,
    }
  }

  /// Appends the canonical encoding of this value.
  pub fn encode(&self, out: &mut Vec<u8>) {
    out.push(self.tag());
    match self {
      Self::Null => {}
      Self::Bool(value) => out.push(u8::from(*value)),
      Self::Int(value) => out.extend_from_slice(&value.to_be_bytes()),
      Self::Uint(value) => out.extend_from_slice(&value.to_be_bytes()),
      Self::Float(value) => out.extend_from_slice(&value.bit_pattern().to_be_bytes()),
      Self::Decimal(value) => {
        out.extend_from_slice(&value.mantissa().to_be_bytes());
        out.extend_from_slice(&value.scale().to_be_bytes());
      }
      Self::Text(value) => {
        put_len(out, value.len());
        out.extend_from_slice(value.as_bytes());
      }
      Self::Bytes(value) => {
        put_len(out, value.len());
        out.extend_from_slice(value.as_ref());
      }
    }
  }
}

impl PartialOrd for PartValue {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for PartValue {
  fn cmp(&self, other: &Self) -> Ordering {
    match (self, other) {
      (Self::Null, Self::Null) => Ordering::Equal,
      // PostgreSQL sorts NULLs last in ascending order.
      (Self::Null, _) => Ordering::Greater,
      (_, Self::Null) => Ordering::Less,
      (Self::Bool(left), Self::Bool(right)) => left.cmp(right),
      (Self::Int(left), Self::Int(right)) => left.cmp(right),
      (Self::Uint(left), Self::Uint(right)) => left.cmp(right),
      (Self::Float(left), Self::Float(right)) => left.cmp(right),
      (Self::Decimal(left), Self::Decimal(right)) => left.cmp(right),
      (Self::Text(left), Self::Text(right)) => left.cmp(right),
      (Self::Bytes(left), Self::Bytes(right)) => left.cmp(right),
      _ => self.rank().cmp(&other.rank()),
    }
  }
}

/// A `float` value with the bitwise total order PostgreSQL exposes for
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

/// Exact decimal with a signed mantissa and a non-negative scale.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DecimalKey {
  mantissa: i128,
  scale: u32,
}

impl DecimalKey {
  /// Builds one decimal value.
  pub const fn new(mantissa: i128, scale: u32) -> Self {
    Self { mantissa, scale }
  }

  /// Signed mantissa.
  pub const fn mantissa(self) -> i128 {
    self.mantissa
  }

  /// Digits after the decimal point.
  pub const fn scale(self) -> u32 {
    self.scale
  }
}

impl PartialOrd for DecimalKey {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for DecimalKey {
  fn cmp(&self, other: &Self) -> Ordering {
    match (self.mantissa, other.mantissa) {
      (0, 0) => Ordering::Equal,
      _ => match rescale(self.mantissa, self.scale, other.scale).zip(rescale(
        other.mantissa,
        other.scale,
        self.scale,
      )) {
        Some((left, right)) => left.cmp(&right),
        None => self.mantissa.cmp(&other.mantissa),
      },
    }
  }
}

/// Scales `mantissa` to `scale`, or `None` when the result overflows.
fn rescale(mantissa: i128, from: u32, to: u32) -> Option<i128> {
  if to <= from {
    let divisor = 10_i128.checked_pow(from - to)?;
    return Some(mantissa / divisor);
  }
  let factor = 10_i128.checked_pow(to - from)?;
  mantissa.checked_mul(factor)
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
  pub fn cmp_value(&self, value: &PartValue) -> Ordering {
    match self {
      Self::Min => Ordering::Less,
      Self::Value(bound) => bound.cmp(value),
      Self::Max => Ordering::Greater,
    }
  }
}

/// Ordering of two same-width bound tuples.
pub(crate) fn cmp_bound_li(left: &[BoundValue], right: &[BoundValue]) -> Ordering {
  for (left, right) in left.iter().zip(right) {
    let order = left.cmp(right);
    if order != Ordering::Equal {
      return order;
    }
  }
  left.len().cmp(&right.len())
}

/// Ordering of a bound tuple relative to a key tuple.
pub(crate) fn cmp_bound_key(bound: &[BoundValue], key: &[PartValue]) -> Ordering {
  for (bound, key) in bound.iter().zip(key) {
    let order = bound.cmp_value(key);
    if order != Ordering::Equal {
      return order;
    }
  }
  bound.len().cmp(&key.len())
}

/// Whether `key` lies in the half-open interval `[lower, upper)`.
pub(crate) fn contains(lower: &[BoundValue], upper: &[BoundValue], key: &[PartValue]) -> bool {
  cmp_bound_key(lower, key) != Ordering::Greater && cmp_bound_key(upper, key) == Ordering::Greater
}

/// Hash remainder PostgreSQL routes a key tuple to.
///
/// The tuple is fed to the hasher component by component (tuple width, type
/// tag, length and payload) instead of allocating an `encode_key` buffer. The
/// component order is fixed, so two independently built key tuples hash
/// identically on every node.
pub fn hash_remainder(key: &[PartValue], modulus: NonZeroU32) -> u32 {
  let mut hasher = IHasher::new();
  hasher.write(&(key.len() as u64).to_be_bytes());
  for value in key {
    hasher.write(&[value.tag()]);
    match value {
      PartValue::Null => {}
      PartValue::Bool(value) => hasher.write(&[u8::from(*value)]),
      PartValue::Int(value) => hasher.write(&value.to_be_bytes()),
      PartValue::Uint(value) => hasher.write(&value.to_be_bytes()),
      PartValue::Float(value) => hasher.write(&value.bit_pattern().to_be_bytes()),
      PartValue::Decimal(value) => {
        hasher.write(&value.mantissa().to_be_bytes());
        hasher.write(&value.scale().to_be_bytes());
      }
      PartValue::Text(value) => {
        hasher.write(&(value.len() as u64).to_be_bytes());
        hasher.write(value.as_bytes());
      }
      PartValue::Bytes(value) => {
        hasher.write(&(value.len() as u64).to_be_bytes());
        hasher.write(value.as_ref());
      }
    }
  }
  (hasher.finish() % u64::from(modulus.get())) as u32
}

/// Appends one length as a big-endian `u64`.
fn put_len(out: &mut Vec<u8>, len: usize) {
  out.extend_from_slice(&(len as u64).to_be_bytes());
}

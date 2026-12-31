//! Typed partition keys, bounds and their canonical byte form.
//!
//! Range routing needs a total order identical on both sides of the wire,
//! while list routing and hash routing need one canonical byte string per key
//! tuple. [`PartValue`] supplies both: it is ordered by SQL value (canonical
//! `NULLS LAST`, text in C-collation byte order) and encodes every value with
//! an explicit type tag and length so two different tuples never collide.
//!
//! The default range policy sends a `NULL` key to the default partition, while
//! other engines compare `NULL` below or above every concrete value.
//! [`NullRoute`] selects that placement without changing the canonical order
//! used by list and hash encoding.

use core::{
  cmp::Ordering,
  hash::{Hash, Hasher},
  num::NonZeroU32,
};

use anydb_catalog::PartitionMeta as CatalogPartitionMeta;
use hipstr::{LocalHipByt, LocalHipStr};

use crate::error::{Error, Result};

/// A partition key value.
///
/// Every signed integer width maps to [`PartValue::Int`]; unsigned columns use
/// [`PartValue::Uint`]. `NULL` is an explicit variant because list partitions
/// capture it with an explicit tuple, hash partitions feed it to the tuple
/// hash, and range partitions route it through [`NullRoute`].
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

/// Placement of SQL `NULL` used by range routing.
///
/// The canonical tuple order always sorts `NULL` last so list and hash keys
/// stay stable; this policy only decides which range absorbs a key that
/// contains `NULL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NullRoute {
  /// `NULL` never matches an explicit range and falls to the default partition.
  #[default]
  Default,
  /// `NULL` compares below every concrete value and joins its range.
  Lowest,
  /// `NULL` compares above every concrete value and joins its range.
  Highest,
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

  /// Short type tag written into the canonical hash preimage.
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
      // The canonical order sorts NULLs last.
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

/// A `float` value with a bitwise total order for `NaN`-aware comparison.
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
  /// Builds one decimal value with trailing fractional zeros removed.
  ///
  /// Normalizing here keeps the derived `PartialEq`, `Eq` and `Hash` canonical,
  /// so `1.50` and `1.5` are one value with one hash. Zero always becomes
  /// `(0, 0)`.
  pub const fn new(mut mantissa: i128, mut scale: u32) -> Self {
    if mantissa == 0 {
      return Self {
        mantissa: 0,
        scale: 0,
      };
    }
    while scale > 0 && mantissa % 10 == 0 {
      mantissa /= 10;
      scale -= 1;
    }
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
    match self.scale.cmp(&other.scale) {
      Ordering::Equal => self.mantissa.cmp(&other.mantissa),
      // Only the coarser scale is widened; dividing the finer one would
      // truncate and break `Ord` transitivity.
      Ordering::Less => compare_scaled(self.mantissa, other.mantissa, other.scale - self.scale),
      Ordering::Greater => {
        compare_scaled(other.mantissa, self.mantissa, self.scale - other.scale).reverse()
      }
    }
  }
}

/// Largest power of ten whose value still fits in `i128`.
const MAX_SAFE_POW10: u32 = 38;

/// Compares `left * 10^diff` against `right` without overflowing.
///
/// The exponent is widened in safe chunks. Once a chunk overflows, the product
/// magnitude already exceeds every `i128`, so the sign of `left` decides
/// against the bounded `right`.
fn compare_scaled(left: i128, right: i128, diff: u32) -> Ordering {
  if left == 0 {
    return 0_i128.cmp(&right);
  }
  let mut value = left;
  let mut remaining = diff;
  while remaining > 0 {
    let step = remaining.min(MAX_SAFE_POW10);
    match 10_i128
      .checked_pow(step)
      .and_then(|factor| value.checked_mul(factor))
    {
      Some(next) => {
        value = next;
        remaining -= step;
      }
      None => {
        return if value > 0 {
          Ordering::Greater
        } else {
          Ordering::Less
        };
      }
    }
  }
  value.cmp(&right)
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

/// Ordering of a bound tuple relative to a key tuple under one `NULL` route.
///
/// [`NullRoute::Default`] keeps the canonical `NULLS LAST` order; the other
/// routes place a `NULL` component outside `MINVALUE` or `MAXVALUE`.
pub(crate) fn cmp_bound_key_route(
  bound: &[BoundValue],
  key: &[PartValue],
  route: NullRoute,
) -> Ordering {
  if route == NullRoute::Default {
    return cmp_bound_key(bound, key);
  }
  for (bound, key) in bound.iter().zip(key) {
    let order = match key {
      // Place NULL just inside the chosen sentinel so a range starting at
      // MINVALUE (or ending at MAXVALUE) absorbs it.
      PartValue::Null => match (route, bound) {
        (NullRoute::Lowest, BoundValue::Min) => Ordering::Less,
        (NullRoute::Lowest, _) => Ordering::Greater,
        (NullRoute::Highest, BoundValue::Max) => Ordering::Greater,
        (NullRoute::Highest, _) => Ordering::Less,
        (NullRoute::Default, _) => Ordering::Equal,
      },
      _ => bound.cmp_value(key),
    };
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

/// Whether `key` lies in `[lower, upper)` under one `NULL` placement.
pub(crate) fn contains_route(
  lower: &[BoundValue],
  upper: &[BoundValue],
  key: &[PartValue],
  route: NullRoute,
) -> bool {
  cmp_bound_key_route(lower, key, route) != Ordering::Greater
    && cmp_bound_key_route(upper, key, route) == Ordering::Greater
}

/// Durable PostgreSQL-aligned hash algorithm version 1.
pub const HASH_ALGO_PG_V1: u16 = CatalogPartitionMeta::HASH_ALGO_PG_V1;
/// Canonical hash input encoding layout identifier 1.
pub const HASH_LAYOUT_PG_V1: u16 = CatalogPartitionMeta::HASH_LAYOUT_PG_V1;
/// PostgreSQL `HASH_PARTITION_SEED` (`src/include/catalog/partition.h`).
pub const HASH_PARTITION_SEED: u64 = CatalogPartitionMeta::HASH_PARTITION_SEED;
/// PostgreSQL `hash_combine64` mixing constant (`src/include/common/hashfn.h`).
pub const HASH_COMBINE_MAGIC: u64 = CatalogPartitionMeta::HASH_COMBINE_MAGIC;

/// Streaming SipHash-2-4 state with a fixed 128-bit key and 8-byte block buffer.
struct SipHash24 {
  v0: u64,
  v1: u64,
  v2: u64,
  v3: u64,
  buf: [u8; 8],
  buf_len: usize,
  total_len: usize,
}

impl SipHash24 {
  #[inline]
  const fn new(k0: u64, k1: u64) -> Self {
    Self {
      v0: k0 ^ 0x736f_6d65_7073_6575,
      v1: k1 ^ 0x646f_7261_6e64_6f6d,
      v2: k0 ^ 0x6c79_6765_6e65_7261,
      v3: k1 ^ 0x7465_6462_7974_6573,
      buf: [0; 8],
      buf_len: 0,
      total_len: 0,
    }
  }

  #[inline(always)]
  fn sip_round(&mut self) {
    self.v0 = self.v0.wrapping_add(self.v1);
    self.v1 = self.v1.rotate_left(13);
    self.v1 ^= self.v0;
    self.v0 = self.v0.rotate_left(32);
    self.v2 = self.v2.wrapping_add(self.v3);
    self.v3 = self.v3.rotate_left(16);
    self.v3 ^= self.v2;
    self.v0 = self.v0.wrapping_add(self.v3);
    self.v3 = self.v3.rotate_left(21);
    self.v3 ^= self.v0;
    self.v2 = self.v2.wrapping_add(self.v1);
    self.v1 = self.v1.rotate_left(17);
    self.v1 ^= self.v2;
    self.v2 = self.v2.rotate_left(32);
  }

  #[inline(always)]
  fn compress(&mut self, msg: u64) {
    self.v3 ^= msg;
    self.sip_round();
    self.sip_round();
    self.v0 ^= msg;
  }

  #[inline]
  fn write(&mut self, mut data: &[u8]) {
    self.total_len = self.total_len.wrapping_add(data.len());
    if self.buf_len > 0 {
      let take = (8 - self.buf_len).min(data.len());
      self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&data[..take]);
      self.buf_len += take;
      data = &data[take..];
      if self.buf_len == 8 {
        let msg = u64::from_le_bytes(self.buf);
        self.compress(msg);
        self.buf_len = 0;
      }
    }
    let (chunks, rem) = data.as_chunks::<8>();
    for chunk in chunks {
      self.compress(u64::from_le_bytes(*chunk));
    }
    if !rem.is_empty() {
      self.buf[..rem.len()].copy_from_slice(rem);
      self.buf_len = rem.len();
    }
  }

  #[inline]
  fn finish(mut self) -> u64 {
    let mut tail = ((self.total_len & 0xff) as u64) << 56;
    for (idx, &byte) in self.buf[..self.buf_len].iter().enumerate() {
      tail |= u64::from(byte) << (idx * 8);
    }
    self.compress(tail);
    self.v2 ^= 0xff;
    self.sip_round();
    self.sip_round();
    self.sip_round();
    self.sip_round();
    self.v0 ^ self.v1 ^ self.v2 ^ self.v3
  }
}

/// PostgreSQL `hash_combine64` (`src/include/common/hashfn.h`).
#[inline]
const fn hash_combine64(a: u64, b: u64) -> u64 {
  a ^ b
    .wrapping_add(HASH_COMBINE_MAGIC)
    .wrapping_add(a << 54)
    .wrapping_add(a >> 7)
}

/// Hashes one non-null `PartValue` using the canonical v1 preimage layout.
fn hash_single_value_v1(value: &PartValue) -> u64 {
  let mut hasher = SipHash24::new(HASH_PARTITION_SEED, HASH_COMBINE_MAGIC);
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
  hasher.finish()
}

/// Computes the versioned 64-bit durable partition hash for `key`.
///
/// Matches PostgreSQL `compute_partition_hash_value` (`partbounds.c`): SQL
/// `NULL` components are skipped and non-null components are combined left to
/// right with `hash_combine64`. An all-`NULL` tuple yields `0`.
pub fn durable_hash_value(key: &[PartValue], algo_version: u16, layout_id: u16) -> Result<u64> {
  if CatalogPartitionMeta::validate_hash_spec(algo_version, layout_id).is_err() {
    return Err(Error::UnsupportedHashAlgo {
      algo_version,
      layout_id,
    });
  }
  Ok(durable_hash_value_v1(key))
}

/// Hashes `key` under the durable v1 layout without revalidating its binding.
fn durable_hash_value_v1(key: &[PartValue]) -> u64 {
  let mut row_hash = 0_u64;
  for value in key {
    if matches!(value, PartValue::Null) {
      continue;
    }
    let col_hash = hash_single_value_v1(value);
    row_hash = hash_combine64(row_hash, col_hash);
  }
  row_hash
}

/// Hash remainder a key tuple routes to under an explicit versioned durable
/// hash specification.
pub fn hash_remainder_versioned(
  key: &[PartValue],
  modulus: NonZeroU32,
  algo_version: u16,
  layout_id: u16,
) -> Result<u32> {
  let row_hash = durable_hash_value(key, algo_version, layout_id)?;
  Ok((row_hash % u64::from(modulus.get())) as u32)
}

/// Hash remainder a key tuple routes to under the durable v1 layout.
///
/// Routing, pruning, attach checks and replication all share this single
/// durable hash definition instead of a volatile runtime hasher.
pub fn hash_remainder(key: &[PartValue], modulus: NonZeroU32) -> u32 {
  (durable_hash_value_v1(key) % u64::from(modulus.get())) as u32
}

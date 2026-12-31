//! Zero-copy scalar value views and their owned counterparts.

use core::{cmp::Ordering, fmt, mem::size_of};

use anydb_hash::{Hash16, Hash32};

use crate::{
  bit::{BitRef, OwnedBit},
  error::{TypeErr, TypeResult},
  fts_wire::{OwnedTsQuery, OwnedTsVector, TsQueryRef, TsVectorRef},
  sql_type::SqlType,
};

/// Microseconds in one second.
const MICRO_PER_SEC: i64 = 1_000_000;

/// Seconds in one day.
const SEC_PER_DAY: i64 = 86_400;

/// Microseconds in one day.
const MICRO_PER_DAY: i64 = SEC_PER_DAY * MICRO_PER_SEC;

/// 1-byte-aligned signed 128-bit integer stored in little-endian byte order.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct CompactI128([u8; 16]);

impl CompactI128 {
  /// Zero.
  pub const ZERO: Self = Self([0; 16]);

  /// Packs an `i128` without 16-byte alignment padding.
  #[inline]
  pub const fn from_i128(value: i128) -> Self {
    Self(value.to_le_bytes())
  }

  /// Unpacks back into a native `i128`.
  #[inline]
  pub const fn get(self) -> i128 {
    i128::from_le_bytes(self.0)
  }

  /// Returns raw little-endian bytes.
  #[inline]
  pub const fn to_le_bytes(self) -> [u8; 16] {
    self.0
  }

  /// Constructs from raw little-endian bytes.
  #[inline]
  pub const fn from_le_bytes(raw: [u8; 16]) -> Self {
    Self(raw)
  }
}

impl fmt::Debug for CompactI128 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(&self.get(), f)
  }
}

impl fmt::Display for CompactI128 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.get(), f)
  }
}

impl PartialOrd for CompactI128 {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for CompactI128 {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    self.get().cmp(&other.get())
  }
}

impl From<i128> for CompactI128 {
  #[inline]
  fn from(value: i128) -> Self {
    Self::from_i128(value)
  }
}

impl From<CompactI128> for i128 {
  #[inline]
  fn from(value: CompactI128) -> Self {
    value.get()
  }
}

/// 1-byte-aligned unsigned 128-bit integer stored in little-endian byte order.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct CompactU128([u8; 16]);

impl CompactU128 {
  /// Zero.
  pub const ZERO: Self = Self([0; 16]);

  /// Packs a `u128` without 16-byte alignment padding.
  #[inline]
  pub const fn from_u128(value: u128) -> Self {
    Self(value.to_le_bytes())
  }

  /// Unpacks back into a native `u128`.
  #[inline]
  pub const fn get(self) -> u128 {
    u128::from_le_bytes(self.0)
  }

  /// Returns raw little-endian bytes.
  #[inline]
  pub const fn to_le_bytes(self) -> [u8; 16] {
    self.0
  }

  /// Constructs from raw little-endian bytes.
  #[inline]
  pub const fn from_le_bytes(raw: [u8; 16]) -> Self {
    Self(raw)
  }
}

impl fmt::Debug for CompactU128 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(&self.get(), f)
  }
}

impl fmt::Display for CompactU128 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.get(), f)
  }
}

impl PartialOrd for CompactU128 {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for CompactU128 {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    self.get().cmp(&other.get())
  }
}

impl From<u128> for CompactU128 {
  #[inline]
  fn from(value: u128) -> Self {
    Self::from_u128(value)
  }
}

impl From<CompactU128> for u128 {
  #[inline]
  fn from(value: CompactU128) -> Self {
    value.get()
  }
}

/// Calendar interval in PostgreSQL's three independent fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct SqlInterval {
  /// Months, signed.
  pub month: i32,
  /// Days, signed.
  pub day: i32,
  /// Microseconds, signed.
  pub micro: i64,
}

impl SqlInterval {
  /// Comparable microsecond span matching PostgreSQL's `interval_cmp`:
  /// one month counts as 30 days and one day as 24 hours.
  #[inline]
  pub const fn cmp_micro(self) -> i128 {
    self.month as i128 * 30 * MICRO_PER_DAY as i128
      + self.day as i128 * MICRO_PER_DAY as i128
      + self.micro as i128
  }
}

/// Microseconds after UTC midnight for a `timetz` value and its east offset.
#[inline]
pub const fn timetz_utc(micro: i64, offset: i32) -> i128 {
  micro as i128 - offset as i128 * MICRO_PER_SEC as i128
}

/// Compares two `timetz` values in PostgreSQL `timetz` order.
///
/// Offsets are seconds east of UTC while PostgreSQL stores its zone field west
/// of UTC, so equal UTC instants order the larger east offset first.
#[inline]
pub fn timetz_cmp(a_micro: i64, a_off: i32, b_micro: i64, b_off: i32) -> Ordering {
  timetz_utc(a_micro, a_off)
    .cmp(&timetz_utc(b_micro, b_off))
    .then_with(|| b_off.cmp(&a_off))
}

/// Raw 16-byte UUID representation in network byte order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct UuidBytes(pub [u8; 16]);

impl UuidBytes {
  /// Wraps 16 raw bytes.
  #[inline]
  pub const fn new(raw: [u8; 16]) -> Self {
    Self(raw)
  }

  /// Borrows the raw byte slice.
  #[inline]
  pub const fn as_bytes(&self) -> &[u8; 16] {
    &self.0
  }
}

impl From<[u8; 16]> for UuidBytes {
  #[inline]
  fn from(raw: [u8; 16]) -> Self {
    Self(raw)
  }
}

impl From<UuidBytes> for [u8; 16] {
  #[inline]
  fn from(value: UuidBytes) -> Self {
    value.0
  }
}

/// IPv4 or IPv6 network address with prefix length, independent of `ipnet`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InetAddr {
  /// IPv4 address and prefix length (`0..=32`).
  V4 {
    /// Four IPv4 octets in network order.
    addr: [u8; 4],
    /// Network prefix length in bits.
    prefix: u8,
  },
  /// IPv6 address and prefix length (`0..=128`).
  V6 {
    /// Sixteen IPv6 octets in network order.
    addr: [u8; 16],
    /// Network prefix length in bits.
    prefix: u8,
  },
}

impl InetAddr {
  /// Validates and constructs an IPv4 network address.
  #[inline]
  pub const fn v4(addr: [u8; 4], prefix: u8) -> TypeResult<Self> {
    if prefix > 32 {
      return Err(TypeErr::InvalidValue("ipv4 prefix exceeds 32"));
    }
    Ok(Self::V4 { addr, prefix })
  }

  /// Validates and constructs an IPv6 network address.
  #[inline]
  pub const fn v6(addr: [u8; 16], prefix: u8) -> TypeResult<Self> {
    if prefix > 128 {
      return Err(TypeErr::InvalidValue("ipv6 prefix exceeds 128"));
    }
    Ok(Self::V6 { addr, prefix })
  }

  /// Compares two network values in PostgreSQL `inet` order:
  /// family (`V4 < V6`), common network prefix, mask length, full address.
  #[inline]
  pub fn cmp_pg(self, other: Self) -> Ordering {
    match (self, other) {
      (
        Self::V4 {
          addr: left,
          prefix: lp,
        },
        Self::V4 {
          addr: right,
          prefix: rp,
        },
      ) => {
        let common = lp.min(rp).min(32);
        cmp_inet_prefix(&left, &right, common)
          .then_with(|| lp.cmp(&rp))
          .then_with(|| left.cmp(&right))
      }
      (
        Self::V6 {
          addr: left,
          prefix: lp,
        },
        Self::V6 {
          addr: right,
          prefix: rp,
        },
      ) => {
        let common = lp.min(rp).min(128);
        cmp_inet_prefix(&left, &right, common)
          .then_with(|| lp.cmp(&rp))
          .then_with(|| left.cmp(&right))
      }
      (Self::V4 { .. }, Self::V6 { .. }) => Ordering::Less,
      (Self::V6 { .. }, Self::V4 { .. }) => Ordering::Greater,
    }
  }
}

/// Compares the leading `bit` bits of two address byte slices without panicking.
fn cmp_inet_prefix(left: &[u8], right: &[u8], bit: u8) -> Ordering {
  let full = usize::from(bit / 8);
  let max_full = left.len().min(right.len());
  let safe_full = full.min(max_full);
  let ord = left[..safe_full].cmp(&right[..safe_full]);
  let tail = bit % 8;
  if ord != Ordering::Equal || tail == 0 {
    return ord;
  }
  match (left.get(safe_full), right.get(safe_full)) {
    (Some(lb), Some(rb)) => {
      let shift = 8 - tail;
      (lb >> shift).cmp(&(rb >> shift))
    }
    _ => ord,
  }
}

macro_rules! define_byte_view_pair {
  ($ref_name:ident, $owned_name:ident, $ref_doc:literal, $owned_doc:literal) => {
    #[doc = $ref_doc]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    #[repr(transparent)]
    pub struct $ref_name<'a>(pub &'a [u8]);

    impl<'a> $ref_name<'a> {
      /// Wraps an opaque encoded byte slice.
      #[inline]
      pub const fn new(raw: &'a [u8]) -> Self {
        Self(raw)
      }

      /// Borrows the underlying bytes.
      #[inline]
      pub const fn as_bytes(self) -> &'a [u8] {
        self.0
      }

      /// Byte length.
      #[inline]
      pub const fn len(self) -> usize {
        self.0.len()
      }

      /// Whether the slice is empty.
      #[inline]
      pub const fn is_empty(self) -> bool {
        self.0.is_empty()
      }

      /// Copies the bytes into its owned counterpart.
      #[inline]
      pub fn to_owned_buf(self) -> $owned_name {
        $owned_name(self.0.into())
      }
    }

    impl<'a> From<&'a [u8]> for $ref_name<'a> {
      #[inline]
      fn from(raw: &'a [u8]) -> Self {
        Self(raw)
      }
    }

    #[doc = $owned_doc]
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    #[repr(transparent)]
    pub struct $owned_name(pub Box<[u8]>);

    impl $owned_name {
      /// Wraps owned encoded bytes.
      #[inline]
      pub fn new(raw: Box<[u8]>) -> Self {
        Self(raw)
      }

      /// Borrows the underlying byte slice.
      #[inline]
      pub fn as_bytes(&self) -> &[u8] {
        &self.0
      }

      /// Borrows as the corresponding zero-copy view type.
      #[inline]
      pub fn as_view(&self) -> $ref_name<'_> {
        $ref_name(&self.0)
      }

      /// Byte length.
      #[inline]
      pub fn len(&self) -> usize {
        self.0.len()
      }

      /// Whether the buffer is empty.
      #[inline]
      pub fn is_empty(&self) -> bool {
        self.0.is_empty()
      }
    }

    impl From<Box<[u8]>> for $owned_name {
      #[inline]
      fn from(raw: Box<[u8]>) -> Self {
        Self(raw)
      }
    }

    impl From<Vec<u8>> for $owned_name {
      #[inline]
      fn from(raw: Vec<u8>) -> Self {
        Self(raw.into_boxed_slice())
      }
    }
  };
}

define_byte_view_pair!(
  DecimalRef,
  OwnedDecimal,
  "Borrowed opaque encoded `numeric` payload.",
  "Owned opaque encoded `numeric` payload."
);
define_byte_view_pair!(
  JsonbRef,
  OwnedJsonb,
  "Borrowed opaque encoded `jsonb` payload.",
  "Owned opaque encoded `jsonb` payload."
);
define_byte_view_pair!(
  ArrayRef,
  OwnedArray,
  "Borrowed opaque encoded flat array payload.",
  "Owned opaque encoded flat array payload."
);

/// Borrowed zero-copy scalar value kept within `<= 24` bytes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Datum<'a> {
  /// SQL `NULL`.
  Null,
  /// `bool`.
  Bool(bool),
  /// Signed 8-bit integer.
  Int1(i8),
  /// Unsigned 8-bit integer.
  Uint1(u8),
  /// `int2`.
  Int2(i16),
  /// Unsigned 16-bit integer.
  Uint2(u16),
  /// `int4`.
  Int4(i32),
  /// Unsigned 32-bit integer.
  Uint4(u32),
  /// `int8`.
  Int8(i64),
  /// Unsigned 64-bit integer.
  Uint8(u64),
  /// Signed 128-bit integer packed without 16-byte padding.
  Int128(CompactI128),
  /// Unsigned 128-bit integer packed without 16-byte padding.
  Uint128(CompactU128),
  /// `float4`.
  Float4(f32),
  /// `float8`.
  Float8(f64),
  /// `text`.
  Text(&'a str),
  /// `bytea`.
  Bytea(&'a [u8]),
  /// `uuid` in network byte order.
  Uuid(UuidBytes),
  /// 16-byte fixed-width binary hash.
  Hash16(Hash16),
  /// 32-byte fixed-width binary hash.
  Hash32(&'a [u8; 32]),
  /// `timestamp` in microseconds since the Unix epoch.
  Timestamp(i64),
  /// `date` as days since the Unix epoch (1970-01-01).
  Date(i32),
  /// `time` as microseconds since midnight.
  Time(i64),
  /// `timetz` as microseconds since midnight and east UTC offset in seconds.
  TimeTz(i64, i32),
  /// Calendar `interval`.
  Interval(SqlInterval),
  /// Dense `float4` vector.
  Vector(&'a [f32]),
  /// Engine-neutral 32-bit catalog object identifier.
  Oid(u32),
  /// Opaque borrowed `jsonb` bytes.
  Jsonb(JsonbRef<'a>),
  /// `inet` or `cidr` address.
  Inet(InetAddr),
  /// Opaque borrowed `numeric` bytes.
  Numeric(DecimalRef<'a>),
  /// Opaque borrowed array bytes.
  Array(ArrayRef<'a>),
  /// 6-byte IEEE 802 MAC address.
  MacAddr([u8; 6]),
  /// 8-byte extended MAC address.
  MacAddr8([u8; 8]),
  /// Borrowed `bit` / `varbit` wire bytes.
  Bit(BitRef<'a>),
  /// Borrowed `tsvector` wire bytes.
  TsVector(TsVectorRef<'a>),
  /// Borrowed `tsquery` wire bytes.
  TsQuery(TsQueryRef<'a>),
}

crate::impl_datum_sql_type!(Datum<'a>);

impl<'a> Datum<'a> {
  /// Whether this is SQL `NULL`.
  #[inline]
  pub const fn is_null(self) -> bool {
    matches!(self, Self::Null)
  }

  /// Borrowed text when this is `Datum::Text`.
  #[inline]
  pub const fn as_text(self) -> Option<&'a str> {
    match self {
      Self::Text(text) => Some(text),
      _ => None,
    }
  }

  /// Copies the value into its owning representation.
  pub fn to_owned(&self) -> OwnedDatum {
    match *self {
      Self::Null => OwnedDatum::Null,
      Self::Bool(v) => OwnedDatum::Bool(v),
      Self::Int1(v) => OwnedDatum::Int1(v),
      Self::Uint1(v) => OwnedDatum::Uint1(v),
      Self::Int2(v) => OwnedDatum::Int2(v),
      Self::Uint2(v) => OwnedDatum::Uint2(v),
      Self::Int4(v) => OwnedDatum::Int4(v),
      Self::Uint4(v) => OwnedDatum::Uint4(v),
      Self::Int8(v) => OwnedDatum::Int8(v),
      Self::Uint8(v) => OwnedDatum::Uint8(v),
      Self::Int128(v) => OwnedDatum::Int128(v),
      Self::Uint128(v) => OwnedDatum::Uint128(v),
      Self::Float4(v) => OwnedDatum::Float4(v),
      Self::Float8(v) => OwnedDatum::Float8(v),
      Self::Text(v) => OwnedDatum::Text(v.into()),
      Self::Bytea(v) => OwnedDatum::Bytea(v.into()),
      Self::Uuid(v) => OwnedDatum::Uuid(v),
      Self::Hash16(v) => OwnedDatum::Hash16(v),
      Self::Hash32(v) => OwnedDatum::Hash32(Box::new(Hash32::new(*v))),
      Self::Timestamp(v) => OwnedDatum::Timestamp(v),
      Self::Date(v) => OwnedDatum::Date(v),
      Self::Time(v) => OwnedDatum::Time(v),
      Self::TimeTz(v, off) => OwnedDatum::TimeTz(v, off),
      Self::Interval(v) => OwnedDatum::Interval(v),
      Self::Vector(v) => OwnedDatum::Vector(v.into()),
      Self::Oid(v) => OwnedDatum::Oid(v),
      Self::Jsonb(v) => OwnedDatum::Jsonb(v.to_owned_buf()),
      Self::Inet(v) => OwnedDatum::Inet(v),
      Self::Numeric(v) => OwnedDatum::Numeric(v.to_owned_buf()),
      Self::Array(v) => OwnedDatum::Array(v.to_owned_buf()),
      Self::MacAddr(v) => OwnedDatum::MacAddr(v),
      Self::MacAddr8(v) => OwnedDatum::MacAddr8(v),
      Self::Bit(v) => OwnedDatum::Bit(v.to_owned_buf()),
      Self::TsVector(v) => OwnedDatum::TsVector(v.to_owned_buf()),
      Self::TsQuery(v) => OwnedDatum::TsQuery(v.to_owned_buf()),
    }
  }
}

/// Owned counterpart of [`Datum`].
#[derive(Debug, Clone, PartialEq)]
pub enum OwnedDatum {
  /// SQL `NULL`.
  Null,
  /// `bool`.
  Bool(bool),
  /// Signed 8-bit integer.
  Int1(i8),
  /// Unsigned 8-bit integer.
  Uint1(u8),
  /// `int2`.
  Int2(i16),
  /// Unsigned 16-bit integer.
  Uint2(u16),
  /// `int4`.
  Int4(i32),
  /// Unsigned 32-bit integer.
  Uint4(u32),
  /// `int8`.
  Int8(i64),
  /// Unsigned 64-bit integer.
  Uint8(u64),
  /// Signed 128-bit integer packed without 16-byte padding.
  Int128(CompactI128),
  /// Unsigned 128-bit integer packed without 16-byte padding.
  Uint128(CompactU128),
  /// `float4`.
  Float4(f32),
  /// `float8`.
  Float8(f64),
  /// `text`.
  Text(Box<str>),
  /// `bytea`.
  Bytea(Box<[u8]>),
  /// `uuid` in network byte order.
  Uuid(UuidBytes),
  /// 16-byte fixed-width binary hash.
  Hash16(Hash16),
  /// 32-byte fixed-width binary hash.
  Hash32(Box<Hash32>),
  /// `timestamp` in microseconds since the Unix epoch.
  Timestamp(i64),
  /// `date` as days since the Unix epoch (1970-01-01).
  Date(i32),
  /// `time` as microseconds since midnight.
  Time(i64),
  /// `timetz` as microseconds since midnight and east UTC offset in seconds.
  TimeTz(i64, i32),
  /// Calendar `interval`.
  Interval(SqlInterval),
  /// Dense `float4` vector.
  Vector(Box<[f32]>),
  /// Engine-neutral 32-bit catalog object identifier.
  Oid(u32),
  /// Opaque owned `jsonb` bytes.
  Jsonb(OwnedJsonb),
  /// `inet` or `cidr` address.
  Inet(InetAddr),
  /// Opaque owned `numeric` bytes.
  Numeric(OwnedDecimal),
  /// Opaque owned array bytes.
  Array(OwnedArray),
  /// 6-byte IEEE 802 MAC address.
  MacAddr([u8; 6]),
  /// 8-byte extended MAC address.
  MacAddr8([u8; 8]),
  /// Owned `bit` / `varbit` wire bytes.
  Bit(OwnedBit),
  /// Owned `tsvector` wire bytes.
  TsVector(OwnedTsVector),
  /// Owned `tsquery` wire bytes.
  TsQuery(OwnedTsQuery),
}

impl OwnedDatum {
  /// Whether this is SQL `NULL`.
  #[inline]
  pub const fn is_null(&self) -> bool {
    matches!(self, Self::Null)
  }

  /// Borrows the value as a [`Datum`].
  #[inline]
  pub fn as_datum(&self) -> Datum<'_> {
    match self {
      Self::Null => Datum::Null,
      Self::Bool(v) => Datum::Bool(*v),
      Self::Int1(v) => Datum::Int1(*v),
      Self::Uint1(v) => Datum::Uint1(*v),
      Self::Int2(v) => Datum::Int2(*v),
      Self::Uint2(v) => Datum::Uint2(*v),
      Self::Int4(v) => Datum::Int4(*v),
      Self::Uint4(v) => Datum::Uint4(*v),
      Self::Int8(v) => Datum::Int8(*v),
      Self::Uint8(v) => Datum::Uint8(*v),
      Self::Int128(v) => Datum::Int128(*v),
      Self::Uint128(v) => Datum::Uint128(*v),
      Self::Float4(v) => Datum::Float4(*v),
      Self::Float8(v) => Datum::Float8(*v),
      Self::Text(v) => Datum::Text(v),
      Self::Bytea(v) => Datum::Bytea(v),
      Self::Uuid(v) => Datum::Uuid(*v),
      Self::Hash16(v) => Datum::Hash16(*v),
      Self::Hash32(v) => Datum::Hash32(v.as_bytes()),
      Self::Timestamp(v) => Datum::Timestamp(*v),
      Self::Date(v) => Datum::Date(*v),
      Self::Time(v) => Datum::Time(*v),
      Self::TimeTz(v, off) => Datum::TimeTz(*v, *off),
      Self::Interval(v) => Datum::Interval(*v),
      Self::Vector(v) => Datum::Vector(v),
      Self::Oid(v) => Datum::Oid(*v),
      Self::Jsonb(v) => Datum::Jsonb(v.as_view()),
      Self::Inet(v) => Datum::Inet(*v),
      Self::Numeric(v) => Datum::Numeric(v.as_view()),
      Self::Array(v) => Datum::Array(v.as_view()),
      Self::MacAddr(v) => Datum::MacAddr(*v),
      Self::MacAddr8(v) => Datum::MacAddr8(*v),
      Self::Bit(v) => Datum::Bit(v.as_view()),
      Self::TsVector(v) => Datum::TsVector(v.as_view()),
      Self::TsQuery(v) => Datum::TsQuery(v.as_view()),
    }
  }

  /// SQL type of a non-null value.
  #[inline]
  pub fn sql_type(&self) -> Option<SqlType> {
    self.as_datum().sql_type()
  }
}

impl From<Datum<'_>> for OwnedDatum {
  #[inline]
  fn from(datum: Datum<'_>) -> Self {
    datum.to_owned()
  }
}

const _: () = assert!(size_of::<Datum<'_>>() <= 24);
const _: () = assert!(size_of::<OwnedDatum>() <= 24);

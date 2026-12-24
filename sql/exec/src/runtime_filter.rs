//! Static hash-join runtime filter over immutable build keys.
//!
//! Both the build side and the probe side pass through [`canonical_hash`], so
//! the two ends share one hash domain. The filter has one-sided error only: a
//! `false` answer proves absence and may skip the probe, while `true` must fall
//! through to the exact hash bucket. SQL `NULL` never enters an equi-join
//! filter, and a build side containing `NULL` disables `NOT IN` short-circuiting.

use core::{hash::Hasher, iter::repeat_n};

use anydb_base::{Datum, OwnedDatum, SqlArrayRef, SqlDecimal, SqlType};
use ihash::IHasher;
use smallvec::SmallVec;
use xor_filter::{
  Bf8, Bf8Ref, FastLocalBloom, FastLocalBloomRef, RangeDigestRef, Scratch,
};

use crate::error::Result;

mod batch_hash;
mod build_budget;
#[doc(hidden)]
pub use build_budget::filter_build_peak_byte;
mod direct_hash;
pub(crate) use batch_hash::{
  IntSlice, hash_exact_int_col_batch, hash_exact_int_multi_batch,
  hash_exact_int_multi_batch_filtered, hash_unified_col_batch,
};
use direct_hash::{DirectHash, direct_hash_exact, direct_hash_unified};
pub(crate) use direct_hash::{
  combine_int_hash, direct_int_hash_datum, next_spill_salt, salted_partition,
};

/// Builds at or below this key count use a single-pass cache-line Bloom.
pub const MAX_BLOOM_KEY_CNT: usize = 65_536;

/// Blob tag of a [`FastLocalBloom`].
pub const BLOB_BLOOM: u8 = 1;
/// Blob tag of a `Bf8`.
pub const BLOB_BF8: u8 = 2;
/// Blob tag of a sorted-run `RangeDigest`.
pub const BLOB_RANGE: u8 = 3;

/// Configuration of a budgeted columnar runtime-filter build.
#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub struct FilterBuildCfg {
  pub ty: SqlType,
  pub collation_is_binary: bool,
  pub exact_int_hash: bool,
  pub build_has_null: bool,
  pub budget_byte: usize,
}

/// Numeric hash domain of one key column.
///
/// A same-width integer join hashes the exact 128-bit value, so identifiers
/// wider than the 53-bit `f64` mantissa never collapse into one bucket. A join
/// that mixes an integer with a float or decimal keeps the shared `f64` domain
/// because [`crate::expr::cmp_datum`] already compares those values through
/// `f64`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumericHash {
  /// Normalize every numeric width into one `f64` bit pattern.
  Unified,
  /// Hash integer values exactly, falling back to `f64` for other numbers.
  ExactInt,
}

/// Destination of one canonical encoding.
///
/// Encoding streams directly into an hasher for [`canonical_hash`], so a key
/// never needs an intermediate `Vec<u8>`.
pub(crate) trait ByteSink {
  fn push_byte(&mut self, value: u8);
  fn push_slice(&mut self, value: &[u8]);
}

impl ByteSink for Vec<u8> {
  #[inline]
  fn push_byte(&mut self, value: u8) {
    self.push(value);
  }

  #[inline]
  fn push_slice(&mut self, value: &[u8]) {
    self.extend_from_slice(value);
  }
}

impl ByteSink for SmallVec<[u8; 32]> {
  #[inline]
  fn push_byte(&mut self, value: u8) {
    self.push(value);
  }

  #[inline]
  fn push_slice(&mut self, value: &[u8]) {
    self.extend_from_slice(value);
  }
}

impl ByteSink for SmallVec<[u8; 64]> {
  #[inline]
  fn push_byte(&mut self, value: u8) {
    self.push(value);
  }

  #[inline]
  fn push_slice(&mut self, value: &[u8]) {
    self.extend_from_slice(value);
  }
}

struct HashSink(ihash::IHasher);

impl<S: ByteSink + ?Sized> ByteSink for &mut S {
  #[inline]
  fn push_byte(&mut self, value: u8) {
    (**self).push_byte(value);
  }

  #[inline]
  fn push_slice(&mut self, value: &[u8]) {
    (**self).push_slice(value);
  }
}

impl ByteSink for HashSink {
  #[inline]
  fn push_byte(&mut self, value: u8) {
    self.0.write(&[value]);
  }

  #[inline]
  fn push_slice(&mut self, value: &[u8]) {
    self.0.write(value);
  }
}

/// Owned filter body.
enum FilterBody {
  Bloom(FastLocalBloom),
  Bf8(Bf8),
}

/// Canonical byte encoding of one key under its common join type.
///
/// `None` means SQL `NULL`, which never enters an equi-join filter.
pub fn canonical_encode(key: &OwnedDatum, ty: SqlType) -> Option<Vec<u8>> {
  canonical_encode_datum(key.as_datum(), ty)
}

/// Canonical byte encoding of one borrowed key under its common join type.
pub fn canonical_encode_datum(key: Datum<'_>, ty: SqlType) -> Option<Vec<u8>> {
  let mut out = Vec::with_capacity(16);
  encode_into_datum(key, ty, NumericHash::Unified, &mut out)?;
  Some(out)
}

/// Unified-domain canonical encoding that also covers `NULL`.
///
/// [`canonical_encode`] returns `None` only for `NULL`; callers that need one
/// byte string for every datum use this variant, where `NULL` gets a dedicated
/// marker instead of collapsing to an empty payload. The numeric domain stays
/// `Unified`, so the name keeps the lossy `f64` narrowing visible.
pub fn canonical_encode_unified(key: &OwnedDatum, ty: SqlType) -> Vec<u8> {
  let mut out = Vec::with_capacity(16);
  if encode_into_datum(key.as_datum(), ty, NumericHash::Unified, &mut out).is_none() {
    out.push(0x00);
  }
  out
}

/// Appends the canonical encoding of one key to a reusable inline buffer.
pub fn canonical_encode_into(
  key: &OwnedDatum,
  ty: SqlType,
  out: &mut SmallVec<[u8; 64]>,
) -> Option<()> {
  encode_into_datum(key.as_datum(), ty, NumericHash::Unified, out)
}

/// Appends the canonical encoding of one borrowed key to an inline buffer.
///
/// Hash joins and grouping read a column lane directly, so the key is never
/// copied into an owning datum before it reaches the encoder.
pub(crate) fn canonical_encode_datum_into(
  key: Datum<'_>,
  ty: SqlType,
  out: &mut SmallVec<[u8; 64]>,
) -> Option<()> {
  encode_into_datum(key, ty, NumericHash::Unified, out)
}

/// Appends the exact-integer canonical encoding of one borrowed key.
pub(crate) fn canonical_encode_datum_into_exact(
  key: Datum<'_>,
  ty: SqlType,
  out: &mut SmallVec<[u8; 64]>,
) -> Option<()> {
  encode_into_datum(key, ty, NumericHash::ExactInt, out)
}

/// Appends the exact-integer canonical encoding of one owning key.
pub(crate) fn canonical_encode_into_exact(
  key: &OwnedDatum,
  ty: SqlType,
  out: &mut SmallVec<[u8; 64]>,
) -> Option<()> {
  encode_into_datum(key.as_datum(), ty, NumericHash::ExactInt, out)
}

/// Injective byte encoding of one dedup-key payload.
///
/// Grouping, distinct and correlated dedup compare keys byte-wise with no
/// value fallback, so integers and decimals keep their full precision:
/// under the shared `f64` domain `2^53 + 1` and `2^53 + 2` would collapse
/// into one key. `None` means SQL `NULL`, whose payload stays empty; the
/// caller records nulls with its own marker byte.
pub(crate) fn exact_encode_datum_into(key: Datum<'_>, out: &mut SmallVec<[u8; 64]>) -> Option<()> {
  exact_encode_datum_to(key, out)
}

/// Streams the exact dedup-key payload directly into any [`ByteSink`].
pub(crate) fn exact_encode_datum_to(key: Datum<'_>, out: &mut impl ByteSink) -> Option<()> {
  encode_into_datum(key, SqlType::Unknown, NumericHash::ExactInt, out)
}

/// Exact payload of one integer or decimal key.
///
/// `None` falls through to the caller's shared-domain encoding.
fn encode_exact_payload(key: Datum<'_>, out: &mut impl ByteSink) -> Option<()> {
  if let Some(value) = exact_integer(key) {
    return encode_exact_integer(value, out);
  }
  if let Datum::Numeric(value) = key {
    return encode_exact_decimal(value, out);
  }
  None
}

/// Encodes one finite decimal through its normalized digits.
///
/// The normalized form is injective, so decimals never collide across the
/// `f64` mantissa grid. Non-finite decimals stay in the caller's shared
/// numeric domain, where `NaN` and the infinities already have dedicated
/// bit patterns.
fn encode_exact_decimal(value: &SqlDecimal, out: &mut impl ByteSink) -> Option<()> {
  if !value.is_finite() {
    return None;
  }
  let text = value.to_big_decimal()?.normalized().to_string();
  out.push_byte(0x15);
  out.push_slice(text.as_bytes());
  Some(())
}

fn encode_into_datum(
  key: Datum<'_>,
  ty: SqlType,
  mode: NumericHash,
  out: &mut impl ByteSink,
) -> Option<()> {
  // The exact domain covers integers and finite decimals; every other datum
  // falls through to the shared encoding below.
  if mode == NumericHash::ExactInt && encode_exact_payload(key, out).is_some() {
    return Some(());
  }
  match key {
    Datum::Null => return None,
    Datum::Bool(value) => {
      out.push_byte(0x10);
      out.push_byte(u8::from(value));
    }
    Datum::Int1(value) => encode_number(out, f64::from(value)),
    Datum::Int2(value) => encode_number(out, f64::from(value)),
    Datum::Int4(value) => encode_number(out, f64::from(value)),
    Datum::Int8(value) => encode_number(out, value as f64),
    Datum::Int128(value) => encode_number(out, value.get() as f64),
    Datum::Uint1(value) => encode_number(out, f64::from(value)),
    Datum::Uint2(value) => encode_number(out, f64::from(value)),
    Datum::Uint4(value) => encode_number(out, f64::from(value)),
    Datum::Uint8(value) => encode_number(out, value as f64),
    Datum::Uint128(value) => encode_number(out, value.get() as f64),
    Datum::Float4(value) => encode_number(out, f64::from(value)),
    Datum::Float8(value) => encode_number(out, value),
    Datum::Text(text) => {
      let raw = text.as_bytes();
      if ty == SqlType::Bpchar || ty == SqlType::Char {
        let end = raw
          .iter()
          .rposition(|byte| *byte != b' ')
          .map_or(0, |index| index + 1);
        out.push_slice(&raw[..end]);
      } else {
        out.push_slice(raw);
      }
    }
    Datum::Bytea(raw) => out.push_slice(raw),
    Datum::Uuid(value) => out.push_slice(value.as_bytes()),
    Datum::Timestamp(value) => {
      out.push_slice(&value.as_second().to_be_bytes());
      out.push_slice(&value.subsec_nanosecond().to_be_bytes());
    }
    Datum::Date(value) => out.push_slice(&value.to_be_bytes()),
    Datum::Time(value) => out.push_slice(&value.to_be_bytes()),
    Datum::TimeTz(value, offset) => {
      out.push_slice(&value.to_be_bytes());
      out.push_slice(&offset.to_be_bytes());
    }
    Datum::Interval(value) => {
      out.push_slice(&value.cmp_micro().to_be_bytes());
    }
    Datum::Vector(value) => {
      for element in value {
        let bits = if *element == 0.0 {
          0.0_f32.to_bits()
        } else if element.is_nan() {
          f32::NAN.to_bits()
        } else {
          element.to_bits()
        };
        out.push_slice(&bits.to_be_bytes());
      }
    }
    // `oid` compares numerically with every integer width, so it must share the
    // numeric hash domain instead of its own byte layout.
    Datum::Oid(value) => encode_number(out, f64::from(value)),
    Datum::Jsonb(doc) => {
      out.push_byte(0x16);
      let mut tmp = Vec::with_capacity(doc.as_bytes().len());
      doc.write_canonical_key(&mut tmp);
      out.push_slice(&tmp);
    }
    Datum::Inet(value) => out.push_slice(value.to_string().as_bytes()),
    Datum::Numeric(value) => match value {
      SqlDecimal::NaN => encode_number(out, f64::NAN),
      SqlDecimal::Infinity => encode_number(out, f64::INFINITY),
      SqlDecimal::NegInfinity => encode_number(out, f64::NEG_INFINITY),
      SqlDecimal::Small(_) | SqlDecimal::Big(_) => {
        if let Some(number) = value.to_f64_lossy() {
          encode_number(out, number);
        } else {
          out.push_byte(0x13);
          if let Some(decimal) = value.to_big_decimal() {
            out.push_slice(decimal.normalized().to_string().as_bytes());
          }
        }
      }
    },
    Datum::Array(value) => encode_array_canonical(value, mode, out),
  }
  Some(())
}

/// Canonical hash shared by the build and probe sides.
pub fn canonical_hash(key: &OwnedDatum, ty: SqlType) -> Option<u64> {
  canonical_hash_datum(key.as_datum(), ty)
}

/// Canonical hash of one borrowed key.
pub fn canonical_hash_datum(key: Datum<'_>, ty: SqlType) -> Option<u64> {
  match direct_hash_unified(key) {
    DirectHash::Hit(hash) => return Some(hash),
    DirectHash::Null => return None,
    DirectHash::Fallback => {}
  }
  let mut sink = HashSink(IHasher::new());
  encode_into_datum(key, ty, NumericHash::Unified, &mut sink)?;
  Some(sink.0.finish())
}

/// Exact integer hash shared by same-domain build and probe keys.
pub fn canonical_hash_datum_exact(key: Datum<'_>, ty: SqlType) -> Option<u64> {
  match direct_hash_exact(key) {
    DirectHash::Hit(hash) => return Some(hash),
    DirectHash::Null => return None,
    DirectHash::Fallback => {}
  }
  let mut sink = HashSink(IHasher::new());
  encode_into_datum(key, ty, NumericHash::ExactInt, &mut sink)?;
  Some(sink.0.finish())
}

/// Encodes an array canonically so equality matches [`SqlArrayRef::cmp`].
///
/// Each non-null element goes through [`encode_into_datum`] under `mode`,
/// normalizing signed zeros and `NaN`, interval durations and nested JSONB
/// numbers while keeping exact integer and decimal precision in `ExactInt`
/// mode.
fn encode_array_canonical(array: SqlArrayRef<'_>, mode: NumericHash, out: &mut impl ByteSink) {
  out.push_byte(0x17);
  out.push_slice(&array.elem_type().type_id().to_be_bytes());
  let len = array.len();
  out.push_slice(&(len as u32).to_be_bytes());
  let ndim = array.ndim();
  out.push_slice(&(ndim as u32).to_be_bytes());
  for dim_idx in 0..ndim {
    out.push_slice(&array.dim_len(dim_idx).unwrap_or(0).to_be_bytes());
    out.push_slice(&array.lbound(dim_idx).unwrap_or(1).to_be_bytes());
  }
  let mut elem_buf: SmallVec<[u8; 64]> = SmallVec::new();
  for idx in 0..len {
    if array.is_null(idx) {
      out.push_byte(0x00);
      continue;
    }
    elem_buf.clear();
    if let Some(elem) = array.get_datum(idx) {
      if encode_into_datum(elem, SqlType::Unknown, mode, &mut elem_buf).is_none() {
        out.push_byte(0x00);
        continue;
      }
      out.push_byte(0x01);
      out.push_slice(&(elem_buf.len() as u32).to_be_bytes());
      out.push_slice(&elem_buf);
    } else if let Some(elem) = array.get_owned(idx) {
      if encode_into_datum(elem.as_datum(), SqlType::Unknown, mode, &mut elem_buf).is_none() {
        out.push_byte(0x00);
        continue;
      }
      out.push_byte(0x01);
      out.push_slice(&(elem_buf.len() as u32).to_be_bytes());
      out.push_slice(&elem_buf);
    } else if let Some(raw) = array.raw_elem_slice(idx) {
      out.push_byte(0x02);
      out.push_slice(&(raw.len() as u32).to_be_bytes());
      out.push_slice(raw);
    } else {
      out.push_byte(0x00);
    }
  }
}

/// One static runtime filter.
pub struct RuntimeFilter {
  body: Option<FilterBody>,
  build_has_null: bool,
  mode: NumericHash,
}

impl RuntimeFilter {
  /// Builds a filter.
  ///
  /// A non-binary collation disables the filter because equal strings may then
  /// have different bytes. The key count selects exactly one implementation:
  /// at or below [`MAX_BLOOM_KEY_CNT`] the single-pass Bloom filter, above it
  /// the compact `Bf8` body. A construction failure is reported instead of
  /// silently switching to the other implementation.
  pub fn build(key_li: &[OwnedDatum], ty: SqlType, collation_is_binary: bool) -> Result<Self> {
    Self::build_datum(
      key_li.iter().map(OwnedDatum::as_datum),
      ty,
      collation_is_binary,
    )
  }

  /// Builds a filter from borrowed keys without copying them.
  pub fn build_datum<'a, I>(key_li: I, ty: SqlType, collation_is_binary: bool) -> Result<Self>
  where
    I: IntoIterator<Item = Datum<'a>>,
  {
    Self::build_with_null_datum(key_li, ty, collation_is_binary, false)
  }

  /// Builds a filter while recording whether the build side contained `NULL`.
  pub fn build_with_null(
    key_li: &[OwnedDatum],
    ty: SqlType,
    collation_is_binary: bool,
    build_has_null: bool,
  ) -> Result<Self> {
    Self::build_with_null_datum(
      key_li.iter().map(OwnedDatum::as_datum),
      ty,
      collation_is_binary,
      build_has_null,
    )
  }

  /// Builds a filter from borrowed keys and records whether `NULL` was seen.
  pub fn build_with_null_datum<'a, I>(
    key_li: I,
    ty: SqlType,
    collation_is_binary: bool,
    build_has_null: bool,
  ) -> Result<Self>
  where
    I: IntoIterator<Item = Datum<'a>>,
  {
    if !collation_is_binary {
      return Ok(Self {
        body: None,
        build_has_null,
        mode: NumericHash::Unified,
      });
    }
    Self::build_mode(key_li, ty, build_has_null, NumericHash::Unified)
  }

  /// Builds a filter whose integer keys keep their full 128-bit precision.
  pub fn build_with_null_datum_exact<'a, I>(
    key_li: I,
    ty: SqlType,
    build_has_null: bool,
  ) -> Result<Self>
  where
    I: IntoIterator<Item = Datum<'a>>,
  {
    Self::build_mode(key_li, ty, build_has_null, NumericHash::ExactInt)
  }

  fn build_mode<'a, I>(
    key_li: I,
    ty: SqlType,
    build_has_null: bool,
    mode: NumericHash,
  ) -> Result<Self>
  where
    I: IntoIterator<Item = Datum<'a>>,
  {
    Self::build_mode_budget(key_li, ty, build_has_null, mode, usize::MAX)
  }

  /// Whether the filter can reject candidates safely.
  pub const fn is_enabled(&self) -> bool {
    self.body.is_some()
  }

  /// Whether the build side held SQL `NULL`.
  pub const fn build_has_null(&self) -> bool {
    self.build_has_null
  }

  /// Whether an `ANTI`/`NOT IN` probe must skip the filter entirely.
  ///
  /// When the build side contains `NULL`, the negation is never definitely
  /// true, so no probe may be short-circuited.
  pub const fn forbids_anti_shortcut(&self) -> bool {
    self.build_has_null
  }

  /// Probes one canonical key.
  ///
  /// `false` proves absence; `true` may be a false positive and must be
  /// verified against the exact hash bucket.
  pub fn may_contain(&self, key: &OwnedDatum, ty: SqlType) -> bool {
    self.may_contain_datum(key.as_datum(), ty)
  }

  /// Probes one borrowed key without copying it into an owning datum.
  ///
  /// `false` proves absence; `true` may be a false positive and must be
  /// verified against the exact hash bucket.
  pub fn may_contain_datum(&self, key: Datum<'_>, ty: SqlType) -> bool {
    let Some(hash) = hash_datum_mode(key, ty, self.mode) else {
      return true;
    };
    self.may_contain_hash(hash)
  }

  /// Probes one already computed canonical hash.
  pub fn may_contain_hash(&self, hash: u64) -> bool {
    match &self.body {
      Some(FilterBody::Bloom(filter)) => filter.contains(hash),
      Some(FilterBody::Bf8(filter)) => filter.contains(hash),
      None => true,
    }
  }

  /// Batch probe; only enabled filters fill `out`.
  pub fn may_contain_batch(&self, hash_li: &[u64], out: &mut Vec<bool>) {
    out.clear();
    match &self.body {
      Some(FilterBody::Bloom(filter)) => {
        out.resize(hash_li.len(), false);
        filter.contains_batch(hash_li, out);
      }
      Some(FilterBody::Bf8(filter)) => {
        out.resize(hash_li.len(), false);
        filter.contains_batch(hash_li, out);
      }
      None => out.extend(repeat_n(true, hash_li.len())),
    }
  }

  /// Selects the exact probe for an `ANTI`/`NOT IN` operator.
  pub fn may_skip_anti(&self, key: &OwnedDatum, ty: SqlType) -> bool {
    !self.forbids_anti_shortcut() && !self.may_contain(key, ty)
  }

  /// Serializes the filter for one sealed spill run.
  pub fn to_blob(&self) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    match &self.body {
      Some(FilterBody::Bloom(filter)) => {
        let desc = filter.desc();
        out.push_byte(BLOB_BLOOM);
        out.push_slice(&desc.seed.to_le_bytes());
        out.push_slice(&desc.block_n.to_le_bytes());
        let data = filter.as_bytes();
        out.push_slice(&(data.len() as u32).to_le_bytes());
        out.push_slice(data);
      }
      Some(FilterBody::Bf8(filter)) => {
        let desc = filter.desc();
        out.push_byte(BLOB_BF8);
        out.push_slice(&(filter.len() as u32).to_le_bytes());
        out.push_slice(&desc.seed.to_le_bytes());
        out.push_slice(&desc.seg_len.to_le_bytes());
        out.push_slice(&desc.seg_count_len.to_le_bytes());
        out.push_slice(&(filter.bytes() as u32).to_le_bytes());
        out.push_slice(filter.fingerprint_li());
      }
      None => return None,
    }
    Some(out)
  }
}

/// Builds an 8-bit binary-fuse filter from unordered hashes in place.
fn bf8_from_hash_li(mut hash_li: Vec<u64>) -> Option<Bf8> {
  hash_li.sort_unstable();
  hash_li.dedup();
  let mut scratch = Scratch::new();
  Bf8::from_sorted_hashes_with(&mut scratch, &hash_li).ok()
}

/// Probes a serialized filter blob; `None` means the blob is unusable.
///
/// The caller must verify the enclosing CRC32 first: the borrowed `Ref` types
/// validate layout only, not fingerprint integrity.
pub fn probe_blob(blob: &[u8], hash: u64) -> Option<bool> {
  let tag = *blob.first()?;
  let rest = blob.get(1..)?;
  match tag {
    BLOB_BLOOM => {
      let seed = read_u64(rest, 0)?;
      let block_n = read_u32(rest, 8)?;
      let len = read_u32(rest, 12)? as usize;
      let end = 16usize.checked_add(len)?;
      let data = rest.get(16..end)?;
      let filter = FastLocalBloomRef::from_parts(seed, block_n, data).ok()?;
      Some(filter.contains(hash))
    }
    BLOB_BF8 => {
      let n = read_u32(rest, 0)?;
      let seed = read_u64(rest, 4)?;
      let seg_len = read_u32(rest, 12)?;
      let seg_count_len = read_u32(rest, 16)?;
      let len = read_u32(rest, 20)? as usize;
      let end = 24usize.checked_add(len)?;
      let data = rest.get(24..end)?;
      let filter = Bf8Ref::from_parts(n, seed, seg_len, seg_count_len, data).ok()?;
      Some(filter.contains(hash))
    }
    _ => None,
  }
}

/// Probes a serialized sorted-run digest with one memcomparable key prefix.
pub fn probe_range_blob(blob: &[u8], key: &[u8]) -> Option<bool> {
  if *blob.first()? != BLOB_RANGE {
    return None;
  }
  let rest = blob.get(1..)?;
  let max_len = *rest.first()?;
  let seed = read_u64(rest, 1)?;
  let block_n = read_u32(rest, 9)?;
  let len = read_u32(rest, 13)? as usize;
  let end = 17usize.checked_add(len)?;
  let data = rest.get(17..end)?;
  let digest = RangeDigestRef::from_parts(seed, block_n, max_len, data).ok()?;
  Some(digest.contains_prefix(key))
}

/// Serializes a sorted-run digest for one sealed spill run.
pub fn range_blob(digest: &xor_filter::RangeDigest) -> Vec<u8> {
  let desc = digest.desc();
  let data = digest.as_bytes();
  let mut out = Vec::with_capacity(17 + data.len());
  out.push_byte(BLOB_RANGE);
  out.push_byte(digest.max_len());
  out.push_slice(&desc.seed.to_le_bytes());
  out.push_slice(&desc.block_n.to_le_bytes());
  out.push_slice(&(data.len() as u32).to_le_bytes());
  out.push_slice(data);
  out
}

fn read_u32(raw: &[u8], offset: usize) -> Option<u32> {
  raw
    .get(offset..offset + 4)
    .and_then(|slice| <[u8; 4]>::try_from(slice).ok())
    .map(u32::from_le_bytes)
}

fn read_u64(raw: &[u8], offset: usize) -> Option<u64> {
  raw
    .get(offset..offset + 8)
    .and_then(|slice| <[u8; 8]>::try_from(slice).ok())
    .map(u64::from_le_bytes)
}

/// One numeric hash domain shared by every integer, float and decimal width.
///
/// [`crate::expr::cmp_datum`] considers `Int8(5)`, `Numeric(5)` and
/// `Float8(5.0)` equal, so their hashes must agree as well. Every numeric datum
/// widens to the same `f64` bit pattern; `NaN` and signed zero are normalized.
fn encode_number(out: &mut impl ByteSink, value: f64) {
  out.push_byte(0x11);
  let bits = if value == 0.0 {
    0.0_f64.to_bits()
  } else if value.is_nan() {
    f64::NAN.to_bits()
  } else {
    value.to_bits()
  };
  out.push_slice(&bits.to_be_bytes());
}

/// Integer value of one datum in the shared signed domain.
///
/// Unsigned values below `i128::MAX` map to the same encoding as their signed
/// peers, so `Int8(5)` and `Uint8(5)` hash together. Wider unsigned values use
/// their own tag because no signed value can equal them.
enum ExactInteger {
  Signed(i128),
  Unsigned(u128),
}

fn exact_integer(key: Datum<'_>) -> Option<ExactInteger> {
  Some(match key {
    Datum::Bool(value) => ExactInteger::Signed(i128::from(value)),
    Datum::Int1(value) => ExactInteger::Signed(i128::from(value)),
    Datum::Int2(value) => ExactInteger::Signed(i128::from(value)),
    Datum::Int4(value) => ExactInteger::Signed(i128::from(value)),
    Datum::Int8(value) => ExactInteger::Signed(i128::from(value)),
    Datum::Int128(value) => ExactInteger::Signed(value.get()),
    Datum::Uint1(value) => signed_or_wide(u128::from(value)),
    Datum::Uint2(value) => signed_or_wide(u128::from(value)),
    Datum::Uint4(value) => signed_or_wide(u128::from(value)),
    Datum::Uint8(value) => signed_or_wide(u128::from(value)),
    Datum::Uint128(value) => signed_or_wide(value.get()),
    Datum::Oid(value) => signed_or_wide(u128::from(value)),
    _ => return None,
  })
}

fn signed_or_wide(value: u128) -> ExactInteger {
  match i128::try_from(value) {
    Ok(value) => ExactInteger::Signed(value),
    Err(_) => ExactInteger::Unsigned(value),
  }
}

fn encode_exact_integer(value: ExactInteger, out: &mut impl ByteSink) -> Option<()> {
  // One contiguous write keeps the streaming hash identical to a one-shot
  // hash of the same 17 bytes, so a batch probe can reuse it for the filter.
  let (tag, raw) = match value {
    ExactInteger::Signed(value) => (0x12, value.to_be_bytes()),
    ExactInteger::Unsigned(value) => (0x14, value.to_be_bytes()),
  };
  let mut buf = [0_u8; 17];
  buf[0] = tag;
  buf[1..].copy_from_slice(&raw);
  out.push_slice(&buf);
  Some(())
}

fn hash_datum_mode(key: Datum<'_>, ty: SqlType, mode: NumericHash) -> Option<u64> {
  match mode {
    NumericHash::Unified => canonical_hash_datum(key, ty),
    NumericHash::ExactInt => canonical_hash_datum_exact(key, ty),
  }
}

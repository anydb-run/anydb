//! Static hash-join runtime filter over immutable build keys.
//!
//! Both the build side and the probe side pass through [`canonical_hash`], so
//! the two ends share one hash domain. The filter has one-sided error only: a
//! `false` answer proves absence and may skip the probe, while `true` must fall
//! through to the exact hash bucket. SQL `NULL` never enters an equi-join
//! filter, and a build side containing `NULL` disables `NOT IN` short-circuiting.

use core::{hash::Hasher, iter::repeat_n, str::from_utf8};

use anydb_base::{Datum, JsonbContainer, JsonbKind, JsonbValRef, OwnedDatum, SqlDecimal, SqlType};
use ihash::IHasher;
use smallvec::SmallVec;
use xor_filter::{Bf8, Bf8Ref, FastLocalBloom, FastLocalBloomRef, RangeDigestRef, Scratch};

use crate::error::{Error, Result};

/// Builds at or below this key count use a single-pass cache-line Bloom.
pub const MAX_BLOOM_KEY_CNT: usize = 65_536;

/// Blob tag of a [`FastLocalBloom`].
pub const BLOB_BLOOM: u8 = 1;
/// Blob tag of a `Bf8`.
pub const BLOB_BF8: u8 = 2;
/// Blob tag of a sorted-run `RangeDigest`.
pub const BLOB_RANGE: u8 = 3;

/// Destination of one canonical encoding.
///
/// Encoding streams directly into an hasher for [`canonical_hash`], so a key
/// never needs an intermediate `Vec<u8>`.
trait ByteSink {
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
  encode_into_datum(key, ty, &mut out)?;
  Some(out)
}

/// Appends the canonical encoding of one key to a reusable inline buffer.
pub fn canonical_encode_into(
  key: &OwnedDatum,
  ty: SqlType,
  out: &mut SmallVec<[u8; 64]>,
) -> Option<()> {
  encode_into_datum(key.as_datum(), ty, out)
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
  encode_into_datum(key, ty, out)
}

fn encode_into_datum(key: Datum<'_>, ty: SqlType, out: &mut impl ByteSink) -> Option<()> {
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
      out.push_slice(&value.month.to_be_bytes());
      out.push_slice(&value.day.to_be_bytes());
      out.push_slice(&value.micro.to_be_bytes());
    }
    Datum::Vector(value) => {
      for element in value {
        let bits = if *element == 0.0 {
          0.0_f32.to_bits()
        } else {
          element.to_bits()
        };
        out.push_slice(&bits.to_be_bytes());
      }
    }
    // `oid` compares numerically with every integer width, so it must share the
    // numeric hash domain instead of its own byte layout.
    Datum::Oid(value) => encode_number(out, f64::from(value)),
    Datum::Jsonb(doc) => encode_canonical_jsonb_ref(doc.container(), out),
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
    Datum::Array(value) => out.push_slice(value.as_bytes()),
  }
  Some(())
}

/// Canonical hash shared by the build and probe sides.
pub fn canonical_hash(key: &OwnedDatum, ty: SqlType) -> Option<u64> {
  canonical_hash_datum(key.as_datum(), ty)
}

/// Canonical hash of one borrowed key.
pub fn canonical_hash_datum(key: Datum<'_>, ty: SqlType) -> Option<u64> {
  let mut sink = HashSink(IHasher::new());
  encode_into_datum(key, ty, &mut sink)?;
  Some(sink.0.finish())
}

fn encode_canonical_jsonb_ref(doc: JsonbContainer<'_>, out: &mut impl ByteSink) {
  match doc.kind() {
    JsonbKind::Array => {
      let cnt = doc.array_len().unwrap_or(0);
      out.push_byte(0x05);
      out.push_slice(&(cnt as u32).to_be_bytes());
      for idx in 0..cnt {
        if let Some(elem) = doc.get_index(idx as i64) {
          encode_canonical_jsonb_val(elem, out);
        }
      }
    }
    JsonbKind::Object => {
      let cnt = doc.object_len().unwrap_or(0);
      out.push_byte(0x06);
      out.push_slice(&(cnt as u32).to_be_bytes());
      for idx in 0..cnt {
        if let Some((key, val)) = doc.object_pair(idx) {
          out.push_slice(&(key.len() as u32).to_be_bytes());
          out.push_slice(key.as_bytes());
          encode_canonical_jsonb_val(val, out);
        }
      }
    }
    _ => {
      if let Some(val) = doc.navigate_path(&[]) {
        encode_canonical_jsonb_val(val, out);
      }
    }
  }
}

fn encode_canonical_jsonb_val(val: JsonbValRef<'_>, out: &mut impl ByteSink) {
  if let Some(sub) = val.as_container() {
    encode_canonical_jsonb_ref(sub, out);
    return;
  }
  match val.kind() {
    JsonbKind::Null => out.push_byte(0x00),
    JsonbKind::Bool => {
      out.push_byte(if val.as_bool() == Some(true) {
        0x02
      } else {
        0x01
      });
    }
    JsonbKind::String => {
      out.push_byte(0x04);
      let text = val.as_str().unwrap_or("");
      out.push_slice(&(text.len() as u32).to_be_bytes());
      out.push_slice(text.as_bytes());
    }
    JsonbKind::Number => {
      out.push_byte(0x03);
      if let Some(i) = val.as_i64() {
        let dec = SqlDecimal::from(i).to_big_decimal();
        if let Some(d) = dec {
          out.push_slice(d.normalized().to_string().as_bytes());
        }
      } else {
        let mut tmp = Vec::new();
        val.write_json(&mut tmp);
        if let Ok(text) = from_utf8(&tmp)
          && let Ok(num) = text.parse::<SqlDecimal>()
          && let Some(d) = num.to_big_decimal()
        {
          out.push_slice(d.normalized().to_string().as_bytes());
        }
      }
    }
    JsonbKind::Array | JsonbKind::Object => {}
  }
}

/// One static runtime filter.
pub struct RuntimeFilter {
  body: Option<FilterBody>,
  build_has_null: bool,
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
      });
    }
    let hash_li: Vec<u64> = key_li
      .into_iter()
      .filter_map(|key| canonical_hash_datum(key, ty))
      .collect();
    if hash_li.is_empty() {
      return Ok(Self {
        body: None,
        build_has_null,
      });
    }
    let body = if hash_li.len() <= MAX_BLOOM_KEY_CNT {
      FilterBody::Bloom(
        FastLocalBloom::from_hashes(&hash_li)
          .map_err(|_| Error::Invalid("runtime filter construction failed"))?,
      )
    } else {
      FilterBody::Bf8(
        bf8_from_hash_li(&hash_li).ok_or(Error::Invalid("runtime filter construction failed"))?,
      )
    };
    Ok(Self {
      body: Some(body),
      build_has_null,
    })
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
    let Some(hash) = canonical_hash_datum(key, ty) else {
      return true;
    };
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
        out.extend(hash_li.iter().map(|hash| filter.contains(*hash)));
      }
      Some(FilterBody::Bf8(filter)) => out.extend(filter.contains_batch_vec(hash_li)),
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

/// Builds an 8-bit binary-fuse filter from unordered hashes.
fn bf8_from_hash_li(hash_li: &[u64]) -> Option<Bf8> {
  let mut sorted = hash_li.to_vec();
  sorted.sort_unstable();
  sorted.dedup();
  let mut scratch = Scratch::new();
  Bf8::from_sorted_hashes_with(&mut scratch, &sorted).ok()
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

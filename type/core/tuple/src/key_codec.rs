//! Unified physical keys for KV tables, rows, indexes, and FTS postings.
//!
//! Layout (`SF15` single physical key contract):
//! - Non-colocated table prefix: `b't' || u64_be(table_id)`
//! - Colocated table prefix: `b's' || u8(shard_len) || shard || u64_be(table_id)`
//! - Row key: `<table_prefix> || b'r' || handle`
//! - Index key: `<table_prefix> || b'i' || u64_be(index_id) || key_bytes`
//! - FTS posting key: `<table_prefix> || b'f' || u64_be(index_id) || key_bytes`
//! - SSI epoch key: `<table_prefix> || b's' || ...`

use ordkey::{KeySink, prefix_end};
use smallvec::{Array, SmallVec};

use crate::error::{Error, Result};

/// Stack buffer for one relative logical key.
pub type KeyBuf = SmallVec<[u8; 64]>;

/// Append-only byte sink shared by every tuple encoder.
///
/// The trait lets the same encoder write into a heap `Vec<u8>` or a stack
/// `SmallVec`, so hot index-key paths never allocate an intermediate buffer.
pub trait TupleBuf {
  /// Removes every byte so the sink can be reused for one key.
  fn clear(&mut self);

  /// Ensures room for at least `additional` more bytes.
  fn reserve(&mut self, additional: usize);

  /// Appends one byte.
  fn push(&mut self, byte: u8);

  /// Appends a byte slice.
  fn extend_from_slice(&mut self, raw: &[u8]);

  /// Borrows every byte written so far.
  fn as_mut_slice(&mut self) -> &mut [u8];
}

impl TupleBuf for Vec<u8> {
  #[inline]
  fn clear(&mut self) {
    Vec::clear(self);
  }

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

  #[inline]
  fn as_mut_slice(&mut self) -> &mut [u8] {
    Vec::as_mut_slice(self)
  }
}

impl<A: Array<Item = u8>> TupleBuf for SmallVec<A> {
  #[inline]
  fn clear(&mut self) {
    SmallVec::clear(self);
  }

  #[inline]
  fn reserve(&mut self, additional: usize) {
    SmallVec::reserve(self, additional);
  }

  #[inline]
  fn push(&mut self, byte: u8) {
    SmallVec::push(self, byte);
  }

  #[inline]
  fn extend_from_slice(&mut self, raw: &[u8]) {
    SmallVec::extend_from_slice(self, raw);
  }

  #[inline]
  fn as_mut_slice(&mut self) -> &mut [u8] {
    SmallVec::as_mut_slice(self)
  }
}

/// Zero-cost adapter exposing any [`TupleBuf`] as an `ordkey::KeySink`.
pub(crate) struct TupleKeySink<'a, B: TupleBuf>(pub &'a mut B);

impl<B: TupleBuf> KeySink for TupleKeySink<'_, B> {
  #[inline]
  fn reserve(&mut self, additional: usize) {
    self.0.reserve(additional);
  }

  #[inline]
  fn push(&mut self, byte: u8) {
    self.0.push(byte);
  }

  #[inline]
  fn extend_from_slice(&mut self, raw: &[u8]) {
    self.0.extend_from_slice(raw);
  }
}

/// Non-colocated physical table marker byte.
pub const TABLE_PREFIX: u8 = b't';
/// Colocated physical table marker byte (`b's' || u8(shard_len) || shard || u64_be(table_id)`).
pub const COLOCATED_PREFIX: u8 = b's';
/// Single-byte separator before the primary row handle.
pub const ROW_TAG: u8 = b'r';
/// Single-byte separator before a secondary index identifier.
pub const INDEX_TAG: u8 = b'i';
/// Single-byte separator before a full-text posting identifier.
pub const FTS_TAG: u8 = b'f';
/// Single-byte separator before SSI epoch entries of a physical table.
pub const SSI_TAG: u8 = b's';
/// Width of a table, index or handle identifier.
pub const ID_LEN: usize = 8;
/// Width of `b't' || u64_be(table_id) || kind_tag`.
pub const PREFIX_LEN: usize = 1 + ID_LEN + 1;
/// Width of an `IntHandle`.
pub const INT_HANDLE_LEN: usize = 8;

/// Version flag of `IndexValueForClusteredIndexVersion1`.
const INDEX_VERSION_FLAG: u8 = 125;
/// Version value emitted for clustered index v1.
const INDEX_VERSION: u8 = 1;
/// Common-handle flag of `IndexValueForClusteredIndexVersion1`.
const INDEX_COMMON_HANDLE_FLAG: u8 = 127;
/// Header prefix of `IndexValueForClusteredIndexVersion1`:
/// `tail_len(0) | 125 | 1 | 127`.
pub const CLUSTERED_VALUE_HEAD: [u8; 4] = [
  0,
  INDEX_VERSION_FLAG,
  INDEX_VERSION,
  INDEX_COMMON_HANDLE_FLAG,
];
/// Width of `tail_len(0) | 125 | 1 | 127 | u16_be(handle_len)`.
pub const CLUSTERED_VALUE_HEAD_LEN: usize = CLUSTERED_VALUE_HEAD.len() + 2;
/// Minimum common-handle length: a clustered handle always carries at least
/// one memcomparable byte.
///
/// Total width never identifies a common handle. The
/// [`CLUSTERED_VALUE_HEAD`] tag (`[0, 125, 1, 127]`) followed by the
/// `u16_be(handle_len)` header separates lawful short handles from legacy
/// payloads of the same width:
/// - the three-byte empty-string handle `0x01 0x00 0x00` forms a nine-byte
///   value whose declared length equals its three-byte body, so it decodes;
/// - a nine-byte legacy payload such as `[0x80, 0, 0, 0, 0, 0, 0, 1, 0x01]`
///   does not open with the tag and fails the tag check;
/// - a nine-byte payload that opens with the tag but declares another body
///   width fails the exact body split or the empty-tail check.
pub const MIN_COMMON_HANDLE_LEN: usize = 1;
/// Marker written for a non-unique or `NULLS DISTINCT`-demoted `IntHandle` index entry.
pub const NON_UNIQUE_INDEX_VALUE: [u8; 1] = [0x01];
/// Clustered index v1 marker written for a non-unique or `NULLS DISTINCT`-demoted
/// `CommonHandle` index entry: `tail_len(0) | 125 | 1`.
pub const CLUSTERED_NON_UNIQUE_INDEX_VALUE: [u8; 3] = [0, INDEX_VERSION_FLAG, INDEX_VERSION];

/// Physical table boundary prefix `b't' || u64_be(table_id)`.
#[inline]
pub fn table_boundary(table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + ID_LEN);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&(table_id as u64).to_be_bytes());
  out
}

/// Fixed record prefix `b't' || u64_be(table_id) || b'r'`.
#[inline]
pub const fn record_prefix_arr(table_id: i64) -> [u8; PREFIX_LEN] {
  let id_bytes = (table_id as u64).to_be_bytes();
  let mut out = [TABLE_PREFIX; PREFIX_LEN];
  let (_, rest) = out.split_at_mut(1);
  let (id, sep) = rest.split_at_mut(ID_LEN);
  id.copy_from_slice(&id_bytes);
  sep[0] = ROW_TAG;
  out
}

/// Appends a table record prefix (`b't' || u64_be(table_id) || b'r'`) to a tuple buffer.
#[inline]
pub fn push_record_prefix<B: TupleBuf>(out: &mut B, table_id: i64) {
  out.extend_from_slice(&record_prefix_arr(table_id));
}

/// Appends `b't' || u64_be(table_id) || b'i' || u64_be(index_id)`.
#[inline]
pub fn push_index_prefix<B: TupleBuf>(out: &mut B, table_id: i64, index_id: i64) {
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&(table_id as u64).to_be_bytes());
  out.push(INDEX_TAG);
  out.extend_from_slice(&(index_id as u64).to_be_bytes());
}

/// Appends `b't' || u64_be(table_id) || b'f' || u64_be(index_id)`.
#[inline]
pub fn push_fts_prefix<B: TupleBuf>(out: &mut B, table_id: i64, index_id: i64) {
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&(table_id as u64).to_be_bytes());
  out.push(FTS_TAG);
  out.extend_from_slice(&(index_id as u64).to_be_bytes());
}

/// Builds `b't' || u64_be(table_id) || b'i' || u64_be(index_id) || encoded_col`,
/// optionally followed by the memcomparable handle tail.
pub fn encode_index_key(
  table_id: i64,
  index_id: i64,
  encoded_col: &[u8],
  handle_tail: Option<&[u8]>,
) -> KeyBuf {
  let tail_len = handle_tail.map_or(0, <[u8]>::len);
  let mut out = KeyBuf::with_capacity(PREFIX_LEN + ID_LEN + encoded_col.len() + tail_len);
  push_index_prefix(&mut out, table_id, index_id);
  out.extend_from_slice(encoded_col);
  if let Some(handle) = handle_tail {
    out.extend_from_slice(handle);
  }
  out
}

/// Validates one common-handle width for both encoding and decoding.
///
/// Rejects an empty handle and any width above `u16::MAX` with the same error
/// on both sides, so every value the encoder writes can be decoded.
fn validate_common_handle_len(len: usize) -> Result<u16> {
  if len < MIN_COMMON_HANDLE_LEN {
    return Err(Error::InvalidLength {
      kind: "common handle",
      actual: len,
    });
  }
  u16::try_from(len).map_err(|_| Error::InvalidLength {
    kind: "common handle",
    actual: len,
  })
}

/// Encodes a unique clustered-index value as
/// `IndexValueForClusteredIndexVersion1`:
/// `tail_len(0) | 125 | 1 | 127 | u16_be(handle_len) | handle`.
pub fn encode_common_handle_index_value(handle: &[u8]) -> Result<KeyBuf> {
  let handle_len = validate_common_handle_len(handle.len())?;
  let mut out = KeyBuf::with_capacity(CLUSTERED_VALUE_HEAD_LEN + handle.len());
  out.extend_from_slice(&CLUSTERED_VALUE_HEAD);
  out.extend_from_slice(&handle_len.to_be_bytes());
  out.extend_from_slice(handle);
  Ok(out)
}

/// Validates and borrows the common handle inside an
/// `IndexValueForClusteredIndexVersion1` value.
pub fn decode_common_handle_index_value(raw: &[u8]) -> Result<&[u8]> {
  let (&head, body) =
    raw
      .split_first_chunk::<CLUSTERED_VALUE_HEAD_LEN>()
      .ok_or(Error::InvalidLength {
        kind: "clustered index value",
        actual: raw.len(),
      })?;
  let [b0, b1, b2, b3, len_hi, len_lo] = head;
  if let Some(&bad) = [b0, b1, b2, b3]
    .iter()
    .zip(CLUSTERED_VALUE_HEAD)
    .find_map(|(got, expected)| (*got != expected).then_some(got))
  {
    return Err(Error::InvalidTag(bad));
  }
  let declared = usize::from(u16::from_be_bytes([len_hi, len_lo]));
  let handle_len = usize::from(validate_common_handle_len(declared)?);
  let (handle, tail) = body
    .split_at_checked(handle_len)
    .ok_or(Error::InvalidLength {
      kind: "clustered index value",
      actual: raw.len(),
    })?;
  if !tail.is_empty() {
    return Err(Error::InvalidLength {
      kind: "clustered index value",
      actual: raw.len(),
    });
  }
  Ok(handle)
}

/// Exclusive upper bound of one non-colocated physical table namespace.
///
/// Positive `i64` identifiers saturate at `i64::MAX`, closing at `[TABLE_PREFIX + 1]` (`b"u"`).
pub fn table_end(table_id: i64) -> Vec<u8> {
  if table_id < 0 {
    return match (table_id as u64).checked_add(1) {
      Some(next) => {
        let mut out = Vec::with_capacity(1 + ID_LEN);
        out.push(TABLE_PREFIX);
        out.extend_from_slice(&next.to_be_bytes());
        out
      }
      None => vec![TABLE_PREFIX + 1],
    };
  }
  match table_id.checked_add(1) {
    Some(next) => table_boundary(next),
    None => vec![TABLE_PREFIX + 1],
  }
}

/// Derives the unique exclusive upper bound of one SQL destroy range.
///
/// Accepts unified physical table prefixes (`b't' || u64_be(table_id)` or
/// `b's' || u8(shard_len) || shard || u64_be(table_id)`) and single-byte
/// `b'r' | b'i' | b'f' | b's'` sub-domain suffixes.
pub fn sql_range_end(start: &[u8]) -> Option<Vec<u8>> {
  let (&head, rest) = start.split_first()?;
  let after_prefix = if head == TABLE_PREFIX {
    let (id_raw, tail) = rest.split_at_checked(ID_LEN)?;
    if tail.is_empty() {
      let table_id = u64::from_be_bytes(id_raw.try_into().ok()?) as i64;
      return Some(table_end(table_id));
    }
    tail
  } else if head == COLOCATED_PREFIX {
    let (&shard_len, after_len) = rest.split_first()?;
    let (_, after_shard) = after_len.split_at_checked(usize::from(shard_len))?;
    let (_id_raw, tail) = after_shard.split_at_checked(ID_LEN)?;
    if tail.is_empty() {
      return prefix_end(start);
    }
    tail
  } else {
    return None;
  };
  let (&kind, body) = after_prefix.split_first()?;
  match kind {
    ROW_TAG | SSI_TAG => body.is_empty().then(|| prefix_end(start)).flatten(),
    INDEX_TAG | FTS_TAG => {
      let (_index_raw, after_index) = body.split_at_checked(ID_LEN)?;
      after_index.is_empty().then(|| prefix_end(start)).flatten()
    }
    _ => None,
  }
}

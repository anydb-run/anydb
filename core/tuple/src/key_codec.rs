//! Relative logical keys for TiKV tables and indexes.
//!
//! Every key produced here starts at the TiKV table marker `b't'` and never
//! carries the API v2 keyspace prefix: the single prefix choke point is
//! `kv/tikv`, which reuses [`anydb_base::KeyPrefix`].

use anydb_base::{KeyBound, KeyRange};
use smallvec::SmallVec;

use crate::{
  datum_codec::UINT_TAG,
  error::{Error, Result},
};

/// Stack buffer for one relative logical key.
pub type KeyBuf = SmallVec<[u8; 64]>;

/// Append-only byte sink shared by every tuple encoder.
///
/// The trait lets the same encoder write into a heap `Vec<u8>` or a stack
/// `SmallVec`, so hot index-key paths never allocate an intermediate buffer.
pub trait TupleBuf {
  /// Ensures room for at least `additional` more bytes.
  fn reserve(&mut self, additional: usize);

  /// Appends one byte.
  fn push(&mut self, byte: u8);

  /// Appends a byte slice.
  fn extend_from_slice(&mut self, raw: &[u8]);
}

impl TupleBuf for Vec<u8> {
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

macro_rules! impl_tuple_buf_small {
  ($($n:literal),*) => {
    $(
      impl TupleBuf for SmallVec<[u8; $n]> {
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
      }
    )*
  };
}

impl_tuple_buf_small!(8, 12, 16, 24, 32, 36, 64, 96, 128, 256, 512);

/// TiKV table marker byte.
pub const TABLE_PREFIX: u8 = b't';
/// Record key separator between table id and handle.
pub const RECORD_PREFIX_SEP: [u8; 2] = *b"_r";
/// Index key separator between table id and index id.
pub const INDEX_PREFIX_SEP: [u8; 2] = *b"_i";
/// Width of a TiKV table, index or handle identifier.
pub const ID_LEN: usize = 8;
/// Width of `b't' || table_id || separator`.
pub const PREFIX_LEN: usize = 1 + ID_LEN + 2;
/// Sign bit flipped by the TiKV comparable integer encoding.
pub const SIGN_MARK: u64 = 1 << 63;
/// Width of an `IntHandle`.
pub const INT_HANDLE_LEN: usize = 8;

/// Version flag of `IndexValueForClusteredIndexVersion1`.
pub const INDEX_VERSION_FLAG: u8 = 125;
/// Version value emitted by TiDB for clustered index v1.
pub const INDEX_VERSION: u8 = 1;
/// Common-handle flag of `IndexValueForClusteredIndexVersion1`.
pub const INDEX_COMMON_HANDLE_FLAG: u8 = 127;
/// anydb marker written for a non-unique index entry.
///
/// TiKV `IndexScan` ignores the payload of non-unique entries, so the one-byte
/// value only needs to stay below `MAX_OLD_ENCODED_VALUE_LEN`.
pub const NON_UNIQUE_INDEX_VALUE: [u8; 1] = [0x01];

/// Tag immediately above the comparable `u64` tag, used as the exclusive upper
/// bound when the scope identifier is `u64::MAX`.
const SCOPE_UPPER_TAG: u8 = 0x05;

/// Bytes per memcomparable group.
const ENC_GROUP_SIZE: usize = 8;
/// Marker stored after a full memcomparable group.
const ENC_MARKER: u8 = 0xFF;
/// Width of one memcomparable group including its marker.
const ENC_GROUP_LEN: usize = ENC_GROUP_SIZE + 1;

/// Encodes a signed integer in TiKV comparable form: the sign bit is flipped
/// and the result is big-endian.
#[inline]
pub fn encode_i64(value: i64) -> [u8; ID_LEN] {
  ((value as u64) ^ SIGN_MARK).to_be_bytes()
}

/// Decodes a TiKV comparable signed integer from the first eight bytes.
#[inline]
pub fn decode_i64(raw: &[u8]) -> Result<i64> {
  let chunk = raw.get(..ID_LEN).ok_or(Error::ShortKey("comparable i64"))?;
  let mut buf = [0_u8; ID_LEN];
  buf.copy_from_slice(chunk);
  Ok((u64::from_be_bytes(buf) ^ SIGN_MARK) as i64)
}

/// Appends `b't' || encode_i64(table_id) || sep` to `out`.
fn push_prefix(out: &mut KeyBuf, table_id: i64, sep: [u8; 2]) {
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(&sep);
}

/// Builds `b't' || encode_i64(table_id) || b"_r" || encode_i64(handle)`.
pub fn encode_int_handle_row_key(table_id: i64, handle: i64) -> KeyBuf {
  let mut out = KeyBuf::with_capacity(PREFIX_LEN + INT_HANDLE_LEN);
  push_prefix(&mut out, table_id, RECORD_PREFIX_SEP);
  out.extend_from_slice(&encode_i64(handle));
  out
}

/// Builds a row key whose handle is an already memcomparable-encoded common
/// handle.
pub fn encode_common_handle_row_key(table_id: i64, handle: &[u8]) -> KeyBuf {
  let mut out = KeyBuf::with_capacity(PREFIX_LEN + handle.len());
  push_prefix(&mut out, table_id, RECORD_PREFIX_SEP);
  out.extend_from_slice(handle);
  out
}

/// Builds `b't' || encode_i64(table_id) || b"_i" || encode_i64(index_id) ||
/// encoded_col`, optionally followed by the memcomparable handle tail.
pub fn encode_index_key(
  table_id: i64,
  index_id: i64,
  encoded_col: &[u8],
  handle_tail: Option<&[u8]>,
) -> KeyBuf {
  let tail_len = handle_tail.map_or(0, <[u8]>::len);
  let mut out = KeyBuf::with_capacity(PREFIX_LEN + ID_LEN + encoded_col.len() + tail_len);
  push_prefix(&mut out, table_id, INDEX_PREFIX_SEP);
  out.extend_from_slice(&encode_i64(index_id));
  out.extend_from_slice(encoded_col);
  if let Some(handle) = handle_tail {
    out.extend_from_slice(handle);
  }
  out
}

/// Builds an index seek key without a handle tail.
pub fn encode_index_seek_key(table_id: i64, index_id: i64, encoded_col: &[u8]) -> KeyBuf {
  encode_index_key(table_id, index_id, encoded_col, None)
}

/// Encodes a unique clustered-index value as
/// `IndexValueForClusteredIndexVersion1`:
/// `tail_len(0) | 125 | 1 | 127 | u16_be(handle_len) | handle`.
///
/// The length is big-endian because TiKV `split_common_handle` reads it with
/// `read_u16`, not `read_u16_le`.
pub fn encode_common_handle_index_value(handle: &[u8]) -> Result<KeyBuf> {
  // Values of at most nine bytes are decoded by TiKV as the old encoding. A
  // real common handle is memcomparable and therefore at least nine bytes, so
  // a shorter input cannot be a valid handle.
  if handle.len() <= 3 {
    return Err(Error::InvalidLength {
      kind: "clustered index value",
      actual: 6 + handle.len(),
    });
  }
  let handle_len = u16::try_from(handle.len()).map_err(|_| Error::InvalidLength {
    kind: "common handle",
    actual: handle.len(),
  })?;
  let mut out = KeyBuf::with_capacity(6 + handle.len());
  out.push(0);
  out.push(INDEX_VERSION_FLAG);
  out.push(INDEX_VERSION);
  out.push(INDEX_COMMON_HANDLE_FLAG);
  out.extend_from_slice(&handle_len.to_be_bytes());
  out.extend_from_slice(handle);
  Ok(out)
}

/// Encodes a `_scope_id` as a TiKV `Datum::U64`: `[0x04, u64_be(scope_id)]`.
///
/// The TiKV datum tag keeps the prefix compatible with `datum::split_datum`.
#[inline]
pub fn encode_scope_datum(scope_id: u64) -> [u8; 1 + ID_LEN] {
  let mut out = [0_u8; 1 + ID_LEN];
  out[0] = UINT_TAG;
  out[1..].copy_from_slice(&scope_id.to_be_bytes());
  out
}

/// Exclusive upper datum for `scope_id`, or `[0x05]` at `u64::MAX`.
fn scope_end(scope_id: u64) -> SmallVec<[u8; 1 + ID_LEN]> {
  if scope_id == u64::MAX {
    let mut out = SmallVec::new();
    out.push(SCOPE_UPPER_TAG);
    out
  } else {
    SmallVec::from_buf(encode_scope_datum(scope_id + 1))
  }
}

/// Row range for one Mode A scope: every `t{table}_r[0x04, scope]` key.
pub fn scope_range(table_id: i64, scope_id: u64) -> KeyRange {
  let mut begin = KeyBuf::with_capacity(PREFIX_LEN + 1 + ID_LEN);
  push_prefix(&mut begin, table_id, RECORD_PREFIX_SEP);
  begin.extend_from_slice(&encode_scope_datum(scope_id));

  let mut end = KeyBuf::with_capacity(PREFIX_LEN + 1 + ID_LEN);
  push_prefix(&mut end, table_id, RECORD_PREFIX_SEP);
  end.extend_from_slice(&scope_end(scope_id));

  KeyRange::with_bound(
    KeyBound::Included(begin.into_vec()),
    KeyBound::Excluded(end.into_vec()),
  )
}

/// Index range for one Mode A scope: every
/// `t{table}_i{index}[0x04, scope]` key.
pub fn scope_index_range(table_id: i64, index_id: i64, scope_id: u64) -> KeyRange {
  let mut begin = KeyBuf::with_capacity(PREFIX_LEN + ID_LEN + 1 + ID_LEN);
  push_prefix(&mut begin, table_id, INDEX_PREFIX_SEP);
  begin.extend_from_slice(&encode_i64(index_id));
  begin.extend_from_slice(&encode_scope_datum(scope_id));

  let mut end = KeyBuf::with_capacity(PREFIX_LEN + ID_LEN + 1 + ID_LEN);
  push_prefix(&mut end, table_id, INDEX_PREFIX_SEP);
  end.extend_from_slice(&encode_i64(index_id));
  end.extend_from_slice(&scope_end(scope_id));

  KeyRange::with_bound(
    KeyBound::Included(begin.into_vec()),
    KeyBound::Excluded(end.into_vec()),
  )
}

/// Writes the memcomparable (ascending) encoding of `raw`.
///
/// This is TiKV `encode_bytes(.., false)`: eight-byte groups, zero padding and
/// a marker byte `0xFF - pad`.
pub fn encode_memcmp<B: TupleBuf>(raw: &[u8], out: &mut B) {
  out.reserve((raw.len() / ENC_GROUP_SIZE + 1) * ENC_GROUP_LEN);
  let (chunk_li, tail) = raw.as_chunks::<ENC_GROUP_SIZE>();
  for chunk in chunk_li {
    out.extend_from_slice(chunk);
    out.push(ENC_MARKER);
  }
  let pad = ENC_GROUP_SIZE - tail.len();
  out.extend_from_slice(tail);
  out.extend_from_slice(&[0_u8; ENC_GROUP_SIZE][..pad]);
  out.push(ENC_MARKER - pad as u8);
}

/// Length of the first memcomparable value in `raw`, including its markers.
///
/// Returns `raw.len()` when the buffer ends before a marker.
pub fn encoded_memcmp_len(raw: &[u8]) -> usize {
  let mut index = ENC_GROUP_SIZE;
  loop {
    if raw.len() < index + 1 {
      return raw.len();
    }
    if raw[index] != ENC_MARKER {
      return index + 1;
    }
    index += ENC_GROUP_LEN;
  }
}

/// Validated length of the first memcomparable value in `raw`.
///
/// Unlike [`encoded_memcmp_len`], a truncated frame or a malformed marker is
/// reported instead of being silently accepted.
pub(crate) fn checked_memcmp_len(raw: &[u8]) -> Result<usize> {
  let mut offset = 0;
  loop {
    let end = offset + ENC_GROUP_LEN;
    let group = raw
      .get(offset..end)
      .ok_or(Error::UnexpectedEof("memcomparable bytes"))?;
    let marker = group[ENC_GROUP_SIZE];
    let pad = (ENC_MARKER - marker) as usize;
    if pad == 0 {
      offset = end;
      continue;
    }
    if pad > ENC_GROUP_SIZE {
      return Err(Error::KeyPadding(marker));
    }
    let keep = ENC_GROUP_SIZE - pad;
    if group[keep..ENC_GROUP_SIZE].iter().any(|byte| *byte != 0) {
      return Err(Error::KeyPadding(marker));
    }
    return Ok(end);
  }
}

/// Decodes one ascending memcomparable value, returning it and the number of
/// bytes consumed.
pub fn decode_memcmp(raw: &[u8]) -> Result<(Vec<u8>, usize)> {
  // First pass: scan only the marker bytes to learn the exact decoded length,
  // so a short value inside a large block never reserves the whole block.
  let mut offset = 0;
  let (exact_len, total) = loop {
    let end = offset + ENC_GROUP_LEN;
    let group = raw
      .get(offset..end)
      .ok_or(Error::UnexpectedEof("memcomparable bytes"))?;
    let marker = group[ENC_GROUP_SIZE];
    let pad = (ENC_MARKER - marker) as usize;
    if pad == 0 {
      offset = end;
      continue;
    }
    if pad > ENC_GROUP_SIZE {
      return Err(Error::KeyPadding(marker));
    }
    let keep = ENC_GROUP_SIZE - pad;
    if group[keep..ENC_GROUP_SIZE].iter().any(|byte| *byte != 0) {
      return Err(Error::KeyPadding(marker));
    }
    break (offset + keep, end);
  };

  let mut out = Vec::with_capacity(exact_len);
  let last = total - ENC_GROUP_LEN;
  let mut pos = 0;
  while pos < last {
    out.extend_from_slice(&raw[pos..pos + ENC_GROUP_SIZE]);
    pos += ENC_GROUP_LEN;
  }
  let marker = raw[total - 1];
  let keep = ENC_GROUP_SIZE - (ENC_MARKER - marker) as usize;
  out.extend_from_slice(&raw[last..last + keep]);
  Ok((out, total))
}

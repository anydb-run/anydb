//! Relative logical keys for TiKV tables and indexes.
//!
//! Every key produced here starts at the TiKV table marker `b't'` and never
//! carries the API v2 keyspace prefix: the single prefix choke point is
//! `kv/tikv`, which reuses [`anydb_base::KeyspaceId`].

use anydb_base::strinc;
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
const INDEX_VERSION_FLAG: u8 = 125;
/// Version value emitted by TiDB for clustered index v1.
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
/// Minimum common-handle length so `CLUSTERED_VALUE_HEAD_LEN + len > 9`,
/// keeping every clustered value above TiKV's legacy integer/clustered layout.
pub const MIN_COMMON_HANDLE_LEN: usize = 4;
/// anydb marker written for a non-unique or `NULLS DISTINCT`-demoted
/// `IntHandle` index entry.
///
/// TiKV `IndexScan` ignores the payload of non-unique entries, so the one-byte
/// value stays below the legacy nine-byte layout threshold.
pub const NON_UNIQUE_INDEX_VALUE: [u8; 1] = [0x01];
/// TiDB `IndexValueForClusteredIndexVersion1` marker written for a non-unique
/// or `NULLS DISTINCT`-demoted `CommonHandle` index entry:
/// `tail_len(0) | 125 | 1`.
///
/// Keeping the 3-byte versioned header ensures TiKV 9's per-scan
/// `index_version` cache observes version `1` even when a leading `NULL` entry
/// precedes strict unique common-handle entries.
pub const CLUSTERED_NON_UNIQUE_INDEX_VALUE: [u8; 3] = [0, INDEX_VERSION_FLAG, INDEX_VERSION];


/// Bytes per memcomparable group.
pub(crate) const ENC_GROUP_SIZE: usize = 8;
/// Marker stored after a full memcomparable group.
pub(crate) const ENC_MARKER: u8 = 0xFF;
/// Width of one memcomparable group including its marker.
pub(crate) const ENC_GROUP_LEN: usize = ENC_GROUP_SIZE + 1;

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

/// Appends `b't' || encode_i64(table_id) || b"_r"` to `out`.
pub fn push_record_prefix<B: TupleBuf>(out: &mut B, table_id: i64) {
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(&RECORD_PREFIX_SEP);
}

/// Appends `b't' || encode_i64(table_id) || b"_i" || encode_i64(index_id)`.
pub fn push_index_prefix<B: TupleBuf>(out: &mut B, table_id: i64, index_id: i64) {
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(&INDEX_PREFIX_SEP);
  out.extend_from_slice(&encode_i64(index_id));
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
  push_index_prefix(&mut out, table_id, index_id);
  out.extend_from_slice(encoded_col);
  if let Some(handle) = handle_tail {
    out.extend_from_slice(handle);
  }
  out
}

/// Encodes a unique clustered-index value as
/// `IndexValueForClusteredIndexVersion1`:
/// `tail_len(0) | 125 | 1 | 127 | u16_be(handle_len) | handle`.
///
/// The length is big-endian because TiKV `split_common_handle` reads it with
/// `read_u16`, not `read_u16_le`.
pub fn encode_common_handle_index_value(handle: &[u8]) -> Result<KeyBuf> {
  // `IndexValueForClusteredIndexVersion1` adds a six-byte header, and TiKV
  // decodes any value of at most 9 bytes as the old integer/clustered layout.
  // Requiring at least `MIN_COMMON_HANDLE_LEN` bytes keeps the total above 9.
  if handle.len() < MIN_COMMON_HANDLE_LEN {
    return Err(Error::InvalidLength {
      kind: "clustered index value",
      actual: CLUSTERED_VALUE_HEAD_LEN + handle.len(),
    });
  }
  let handle_len = u16::try_from(handle.len()).map_err(|_| Error::InvalidLength {
    kind: "common handle",
    actual: handle.len(),
  })?;
  let mut out = KeyBuf::with_capacity(CLUSTERED_VALUE_HEAD_LEN + handle.len());
  out.extend_from_slice(&CLUSTERED_VALUE_HEAD);
  out.extend_from_slice(&handle_len.to_be_bytes());
  out.extend_from_slice(handle);
  Ok(out)
}

/// Validates and borrows the common handle inside an
/// `IndexValueForClusteredIndexVersion1` value.
///
/// Enforces the exact header, declared length within
/// `[MIN_COMMON_HANDLE_LEN, u16::MAX]`, no truncation and no trailing bytes.
pub fn decode_common_handle_index_value(raw: &[u8]) -> Result<&[u8]> {
  let (&head, body) = raw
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
  let handle_len = usize::from(u16::from_be_bytes([len_hi, len_lo]));
  if handle_len < MIN_COMMON_HANDLE_LEN {
    return Err(Error::InvalidLength {
      kind: "common handle",
      actual: handle_len,
    });
  }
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

/// Exclusive upper bound of one physical table namespace.
///
/// The range of table `table_id` ends at the full prefix of the next table id.
/// The last `i64` table has no successor, so its exclusive end is `b'u'`, the
/// byte immediately above the table namespace marker.
pub fn table_end(table_id: i64) -> Vec<u8> {
  match table_id.checked_add(1) {
    Some(next) => {
      let mut out = Vec::with_capacity(1 + ID_LEN);
      out.push(TABLE_PREFIX);
      out.extend_from_slice(&encode_i64(next));
      out
    }
    None => vec![TABLE_PREFIX + 1],
  }
}

/// Derives the unique exclusive upper bound of one SQL destroy range.
///
/// The rule is shared with every producer of table, row, index and SSI ranges:
/// - a bare table boundary `t{id}` ends at [`table_end`];
/// - a row, index or SSI prefix ends at its lexicographic successor.
///
/// Returns `None` for a malformed or unrecognised start, so a tampered bound
/// can never widen a destruction beyond its own table or domain interval.
pub fn sql_range_end(start: &[u8]) -> Option<Vec<u8>> {
  let raw = start.strip_prefix(&[TABLE_PREFIX])?;
  let (id_raw, tail) = raw.split_at_checked(ID_LEN)?;
  let table_id = decode_i64(id_raw).ok()?;
  if tail.is_empty() {
    return Some(table_end(table_id));
  }
  let (sep, rest) = tail.split_at_checked(2)?;
  if sep == RECORD_PREFIX_SEP {
    return rest.is_empty().then(|| strinc(start)).flatten();
  }
  if sep == INDEX_PREFIX_SEP {
    let (index_raw, after_index) = rest.split_at_checked(ID_LEN)?;
    decode_i64(index_raw).ok()?;
    return after_index.is_empty().then(|| strinc(start)).flatten();
  }
  if sep == *b"_s" {
    return strinc(start);
  }
  None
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

/// One validated memcomparable frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MemcmpSpan {
  /// Encoded bytes consumed from the input, including group markers.
  pub total: usize,
  /// Decoded bytes without the zero padding of the final group.
  pub exact: usize,
}

/// Scans the first memcomparable frame in `raw`.
///
/// `as_chunks` removes the per-group bounds checks, and a truncated frame or a
/// malformed padding marker is reported instead of being silently accepted.
pub(crate) fn memcmp_span(raw: &[u8]) -> Result<MemcmpSpan> {
  let mut exact = 0_usize;
  for (index, group) in raw.as_chunks::<ENC_GROUP_LEN>().0.iter().enumerate() {
    let marker = group[ENC_GROUP_SIZE];
    let pad = usize::from(ENC_MARKER - marker);
    if pad == 0 {
      exact += ENC_GROUP_SIZE;
      continue;
    }
    if pad > ENC_GROUP_SIZE {
      return Err(Error::KeyPadding(marker));
    }
    let keep = ENC_GROUP_SIZE - pad;
    if group[keep..ENC_GROUP_SIZE].iter().any(|byte| *byte != 0) {
      return Err(Error::KeyPadding(marker));
    }
    return Ok(MemcmpSpan {
      total: (index + 1) * ENC_GROUP_LEN,
      exact: exact + keep,
    });
  }
  Err(Error::UnexpectedEof("memcomparable bytes"))
}

/// Decodes one ascending memcomparable value, returning it and the number of
/// bytes consumed.
pub fn decode_memcmp(raw: &[u8]) -> Result<(Vec<u8>, usize)> {
  let span = memcmp_span(raw)?;
  // An empty value still occupies one fully padded group, so skip the heap
  // allocation the caller would otherwise discard.
  if span.exact == 0 {
    return Ok((Vec::new(), span.total));
  }
  let (group_li, _) = raw[..span.total].as_chunks::<ENC_GROUP_LEN>();
  // `span.exact > 0` implies at least one full frame, so the split point is
  // always inside `group_li` and needs no empty fallback.
  let last_index = span.total / ENC_GROUP_LEN - 1;
  let (last, head) = (&group_li[last_index], &group_li[..last_index]);
  // The final group may be zero padded; copy only its decoded bytes so the
  // exact-capacity buffer never reallocates or truncates.
  let tail_len = span.exact - head.len() * ENC_GROUP_SIZE;
  let mut out = Vec::with_capacity(span.exact);
  for group in head {
    out.extend_from_slice(&group[..ENC_GROUP_SIZE]);
  }
  out.extend_from_slice(&last[..tail_len]);
  Ok((out, span.total))
}

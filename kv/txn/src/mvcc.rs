//! Zero-escape order-preserving MVCC key and value encoding over inverted [`HlcTs`].

use anydb_spi_kv::WriteOp;
use hlc_clock::HlcTs;
use icode::varint::{decode_var_u64, varint_len};

/// Length in bytes of the fixed MVCC suffix (`!physical_ms: u64_be || !logical: u32_be || kind_flags`).
pub const MVCC_TRAILER_LEN: usize = 13;
/// Kind tag for a co-located 2PC intent at `(!u64::MAX, !u32::MAX, 0x00)` right before all versions.
pub const MVCC_KIND_INTENT: u8 = 0x00;
/// Kind tag for a committed MVCC data version `(raw_user_key, ts)`.
pub const MVCC_KIND_DATA: u8 = 0x01;
/// Kind tag terminating durable 2PC transaction decision records.
pub const MVCC_KIND_TXN: u8 = 0x02;
/// Disjoint prefix for durable 2PC transaction decision records inside shard LSM storage.
pub const TXN_KEY_PREFIX: [u8; 2] = [0x00, 0x02];
/// Kind tag for durable 2PC primary participant tracking records.
pub const MVCC_KIND_TXN_TRACK: u8 = 0x03;
/// Disjoint prefix for durable 2PC primary participant tracking records.
pub const TXN_TRACK_PREFIX: [u8; 2] = [0x00, 0x03];
/// Kind tag for the durable 2PC cleanup floor record.
pub const MVCC_KIND_TXN_FLOOR: u8 = 0x04;
/// Fixed metadata key storing the durable 2PC cleanup safe point.
///
/// The trailing 13-byte trailer yields a 10-byte `UserKeyPrefix` split key starting
/// with `TXNFLR`, keeping the split disjoint from short user keys such as `[0x00, 0x04]`.
pub const TXN_FLOOR_KEY: [u8; 23] = [
  0x00, 0x04, 0x00, 0x00, b'T', b'X', b'N', b'F', b'L', b'R', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
  0x04,
];

const TS_TRAILER_LEN: usize = 12;
const TXN_KEY_LEN: usize = 2 + 8 + 4 + 8 + 1;
const STACK_MVCC_KEY_CAP: usize = 64;

/// Stack-buffered MVCC key builder avoiding heap allocation for user keys up to 51 bytes.
pub enum MvccKeyBuf {
  /// Inline fixed-size stack storage (`user_key.len() + MVCC_TRAILER_LEN <= 64`).
  Stack {
    /// Active byte length within `buf`.
    len: usize,
    /// Inline buffer holding `user_key || trailer`.
    buf: [u8; STACK_MVCC_KEY_CAP],
  },
  /// Heap fallback for user keys exceeding the stack buffer.
  Heap(Vec<u8>),
}

impl MvccKeyBuf {
  fn with_trailer(user_key: &[u8], trailer_fill: u8) -> Self {
    let total = user_key.len() + MVCC_TRAILER_LEN;
    if total <= STACK_MVCC_KEY_CAP {
      let mut buf = [trailer_fill; STACK_MVCC_KEY_CAP];
      buf[..user_key.len()].copy_from_slice(user_key);
      Self::Stack { len: total, buf }
    } else {
      let mut out = Vec::with_capacity(total);
      out.extend_from_slice(user_key);
      out.resize(total, trailer_fill);
      Self::Heap(out)
    }
  }

  /// Builds the inclusive lower bound (`user_key || [0x00; 13]`) covering intents and versions.
  #[must_use]
  pub fn user_prefix(user_key: &[u8]) -> Self {
    Self::with_trailer(user_key, 0x00)
  }

  /// Builds the exclusive upper bound (`user_key || [0xFF; 13]`) covering all versions.
  #[must_use]
  pub fn user_end(user_key: &[u8]) -> Self {
    Self::with_trailer(user_key, 0xFF)
  }

  /// Builds a data key `(user_key, ts)` in place using stack storage when possible.
  #[must_use]
  pub fn mvcc_key(user_key: &[u8], ts: HlcTs) -> Self {
    let mut key = Self::with_trailer(user_key, 0x00);
    key.set_mvcc_ts(ts);
    key
  }

  /// Rewrites the trailing 13-byte MVCC timestamp and `MVCC_KIND_DATA` tag in place.
  pub fn set_mvcc_ts(&mut self, ts: HlcTs) {
    let bytes = match self {
      Self::Stack { len, buf } => &mut buf[..*len],
      Self::Heap(vec) => vec.as_mut_slice(),
    };
    let ts_off = bytes.len() - MVCC_TRAILER_LEN;
    bytes[ts_off..ts_off + 8].copy_from_slice(&(!ts.physical_ms).to_be_bytes());
    bytes[ts_off + 8..ts_off + 12].copy_from_slice(&(!ts.logical).to_be_bytes());
    bytes[ts_off + 12] = MVCC_KIND_DATA;
  }

  /// Borrows the encoded key bytes.
  #[inline]
  #[must_use]
  pub fn as_slice(&self) -> &[u8] {
    match self {
      Self::Stack { len, buf } => &buf[..*len],
      Self::Heap(vec) => vec.as_slice(),
    }
  }
}

const VAL_TAG_DELETE: u8 = 0;
const VAL_TAG_PUT: u8 = 1;
const VAL_TAG_DELETE_SOURCED: u8 = 2;
const VAL_TAG_PUT_SOURCED: u8 = 3;
const VAL_FLAG_EXT_TAIL: u8 = 1 << 2;
const VAL_TAG_DELETE_EXT: u8 = VAL_TAG_DELETE | VAL_FLAG_EXT_TAIL;
const VAL_TAG_PUT_EXT: u8 = VAL_TAG_PUT | VAL_FLAG_EXT_TAIL;
const VAL_TAG_KNOWN_MASK: u8 = 0x07;
const MAX_MVCC_EXT_TAIL_LEN: usize = 32;

/// Extensible MVCC value tail required bit: `varint u64` `txn_source` is encoded.
pub const MVCC_VAL_INCOMPAT_TXN_SOURCE: u64 = 1 << 0;
const MVCC_VAL_INCOMPAT_KNOWN_MASK: u64 = MVCC_VAL_INCOMPAT_TXN_SOURCE;

/// Encodes the co-located shard-local intent/lock key at `raw_user_key || [0x00; 12] || 0x00`.
pub fn encode_intent_key(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + MVCC_TRAILER_LEN);
  out.extend_from_slice(user_key);
  out.resize(user_key.len() + TS_TRAILER_LEN, 0);
  out.push(MVCC_KIND_INTENT);
  out
}

/// Returns the borrowed `user_key` slice if `raw` is a valid co-located intent key.
#[inline]
pub(crate) fn decode_intent_key_slice(raw: &[u8]) -> Option<&[u8]> {
  let ts_off = raw.len().checked_sub(MVCC_TRAILER_LEN)?;
  if raw[ts_off + TS_TRAILER_LEN] != MVCC_KIND_INTENT
    || raw[ts_off..ts_off + TS_TRAILER_LEN] != [0_u8; TS_TRAILER_LEN]
  {
    return None;
  }
  Some(&raw[..ts_off])
}

/// Decodes a co-located shard-local intent/lock key back into `user_key`.
pub fn decode_intent_key(raw: &[u8]) -> Option<Vec<u8>> {
  decode_intent_key_slice(raw).map(<[u8]>::to_vec)
}

/// Encodes the shard-local transaction decision key for `(start_ts, txn_id)`.
pub fn encode_txn_key(start_ts: HlcTs, txn_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(TXN_KEY_LEN);
  out.extend_from_slice(&TXN_KEY_PREFIX);
  out.extend_from_slice(&start_ts.physical_ms.to_be_bytes());
  out.extend_from_slice(&start_ts.logical.to_be_bytes());
  out.extend_from_slice(&txn_id.to_be_bytes());
  out.push(MVCC_KIND_TXN);
  out
}

#[inline]
fn is_txn_key(raw: &[u8]) -> bool {
  raw.len() == TXN_KEY_LEN
    && raw.starts_with(&TXN_KEY_PREFIX)
    && raw[TXN_KEY_LEN - 1] == MVCC_KIND_TXN
}

/// Encodes the shard-local transaction tracking key for `(start_ts, txn_id)`.
pub fn encode_txn_track_key(start_ts: HlcTs, txn_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(TXN_KEY_LEN);
  out.extend_from_slice(&TXN_TRACK_PREFIX);
  out.extend_from_slice(&start_ts.physical_ms.to_be_bytes());
  out.extend_from_slice(&start_ts.logical.to_be_bytes());
  out.extend_from_slice(&txn_id.to_be_bytes());
  out.push(MVCC_KIND_TXN_TRACK);
  out
}

#[inline]
fn is_txn_track_key(raw: &[u8]) -> bool {
  raw.len() == TXN_KEY_LEN
    && raw.starts_with(&TXN_TRACK_PREFIX)
    && raw[TXN_KEY_LEN - 1] == MVCC_KIND_TXN_TRACK
}

/// Splits a fixed-width transaction metadata key into `(start_ts, txn_id)`.
#[inline]
fn decode_txn_like_key(raw: &[u8], prefix: [u8; 2], kind: u8) -> Option<(HlcTs, u64)> {
  if raw.len() != TXN_KEY_LEN || !raw.starts_with(&prefix) || raw[TXN_KEY_LEN - 1] != kind {
    return None;
  }
  let mut ms_bytes = [0_u8; 8];
  ms_bytes.copy_from_slice(&raw[2..10]);
  let mut log_bytes = [0_u8; 4];
  log_bytes.copy_from_slice(&raw[10..14]);
  let mut id_bytes = [0_u8; 8];
  id_bytes.copy_from_slice(&raw[14..22]);
  Some((
    HlcTs::new(u64::from_be_bytes(ms_bytes), u32::from_be_bytes(log_bytes)),
    u64::from_be_bytes(id_bytes),
  ))
}

/// Decodes a durable 2PC transaction decision key into `(start_ts, txn_id)`.
pub fn decode_txn_key(raw: &[u8]) -> Option<(HlcTs, u64)> {
  decode_txn_like_key(raw, TXN_KEY_PREFIX, MVCC_KIND_TXN)
}

/// Decodes a durable 2PC transaction tracking key into `(start_ts, txn_id)`.
pub fn decode_txn_track_key(raw: &[u8]) -> Option<(HlcTs, u64)> {
  decode_txn_like_key(raw, TXN_TRACK_PREFIX, MVCC_KIND_TXN_TRACK)
}

/// Exclusive upper bound covering every durable 2PC transaction decision key.
pub(crate) fn txn_key_end() -> Vec<u8> {
  let mut out = Vec::with_capacity(TXN_KEY_LEN);
  out.extend_from_slice(&TXN_KEY_PREFIX);
  out.resize(TXN_KEY_LEN, 0xFF);
  out
}

/// Returns `true` when `raw` belongs to internal 2PC participant metadata.
#[inline]
pub fn is_meta_key(raw: &[u8]) -> bool {
  decode_intent_key_slice(raw).is_some()
    || is_txn_key(raw)
    || is_txn_track_key(raw)
    || raw == TXN_FLOOR_KEY
}

/// Encodes the inclusive lower bound covering optional co-located intent and all versions of `user_key`.
pub fn encode_user_prefix(user_key: &[u8]) -> Vec<u8> {
  encode_intent_key(user_key)
}

/// Encodes `(user_key, ts)` without escaping as `raw_user_key || !ms(8B) || !logical(4B) || 0x01`.
pub fn encode_mvcc_key(user_key: &[u8], ts: HlcTs) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + MVCC_TRAILER_LEN);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&(!ts.physical_ms).to_be_bytes());
  out.extend_from_slice(&(!ts.logical).to_be_bytes());
  out.push(MVCC_KIND_DATA);
  out
}

/// Exclusive upper bound covering all MVCC versions of `user_key` (including `HlcTs::ZERO`).
pub fn encode_user_end(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + MVCC_TRAILER_LEN);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&[0xFF; MVCC_TRAILER_LEN]);
  out
}

/// Returns the lexicographic successor of a fixed-width raw key, if representable.
pub(crate) fn next_raw_key(mut key: Vec<u8>) -> Option<Vec<u8>> {
  for idx in (0..key.len()).rev() {
    if key[idx] < u8::MAX {
      key[idx] += 1;
      key[idx + 1..].fill(0);
      return Some(key);
    }
  }
  None
}

#[inline]
fn read_ts_trailer(raw: &[u8], ts_off: usize) -> HlcTs {
  let mut ms_arr = [0_u8; 8];
  ms_arr.copy_from_slice(&raw[ts_off..ts_off + 8]);
  let mut log_arr = [0_u8; 4];
  log_arr.copy_from_slice(&raw[ts_off + 8..ts_off + 12]);
  HlcTs::new(!u64::from_be_bytes(ms_arr), !u32::from_be_bytes(log_arr))
}

/// Decodes an MVCC data key into borrowed `(user_key, ts)` without heap allocation.
#[inline]
pub(crate) fn decode_mvcc_key_slice(raw: &[u8]) -> Option<(&[u8], HlcTs)> {
  let ts_off = raw.len().checked_sub(MVCC_TRAILER_LEN)?;
  if raw[ts_off + TS_TRAILER_LEN] != MVCC_KIND_DATA {
    return None;
  }
  Some((&raw[..ts_off], read_ts_trailer(raw, ts_off)))
}

/// Decodes an MVCC key back into `(user_key, ts)`.
pub fn decode_mvcc_key(raw: &[u8]) -> Option<(Vec<u8>, HlcTs)> {
  let (user_key, ts) = decode_mvcc_key_slice(raw)?;
  Some((user_key.to_vec(), ts))
}

/// Decodes an MVCC key into a caller-owned reusable `out` buffer and returns its [`HlcTs`].
pub(crate) fn decode_mvcc_key_into(raw: &[u8], out: &mut Vec<u8>) -> Option<HlcTs> {
  let Some((user_key, ts)) = decode_mvcc_key_slice(raw) else {
    out.clear();
    return None;
  };
  out.clear();
  out.extend_from_slice(user_key);
  Some(ts)
}

/// Extracts only the [`HlcTs`] trailer from an MVCC key in O(1) without allocation.
pub fn decode_mvcc_ts_only(raw: &[u8]) -> Option<HlcTs> {
  let ts_off = raw.len().checked_sub(MVCC_TRAILER_LEN)?;
  if raw[ts_off + TS_TRAILER_LEN] != MVCC_KIND_DATA {
    return None;
  }
  Some(read_ts_trailer(raw, ts_off))
}

/// Returns the exact encoded MVCC value trailer byte length for `txn_source`.
#[inline]
pub(crate) fn mvcc_val_tail_len(txn_source: u64) -> usize {
  if txn_source == 0 {
    1
  } else if u8::try_from(txn_source).is_ok() {
    2
  } else {
    // incompat_flags(1B) + compat_flags(1B) + varint(txn_source) + ext_len(1B) + tag(1B)
    4 + varint_len(txn_source)
  }
}

#[inline]
fn take_var_u64(src: &mut &[u8]) -> Option<u64> {
  let Ok((val, used)) = decode_var_u64(src) else {
    return None;
  };
  *src = &src[used..];
  Some(val)
}

#[inline]
fn push_var_u64_counted(out: &mut Vec<u8>, mut val: u64) -> u8 {
  let mut cnt = 0_u8;
  loop {
    let byte = (val & 0x7F).to_le_bytes()[0];
    val >>= 7;
    if val == 0 {
      out.push(byte);
      return cnt + 1;
    }
    out.push(byte | 0x80);
    cnt += 1;
  }
}

#[inline]
fn append_mvcc_val_tail(out: &mut Vec<u8>, is_put: bool, txn_source: u64) {
  if txn_source == 0 {
    out.push(if is_put { VAL_TAG_PUT } else { VAL_TAG_DELETE });
  } else if let Ok(src_u8) = u8::try_from(txn_source) {
    out.push(src_u8);
    out.push(if is_put {
      VAL_TAG_PUT_SOURCED
    } else {
      VAL_TAG_DELETE_SOURCED
    });
  } else {
    let mut ext_len = push_var_u64_counted(out, MVCC_VAL_INCOMPAT_TXN_SOURCE);
    ext_len += push_var_u64_counted(out, 0);
    ext_len += push_var_u64_counted(out, txn_source);
    out.push(ext_len);
    out.push(if is_put {
      VAL_TAG_PUT_EXT
    } else {
      VAL_TAG_DELETE_EXT
    });
  }
}

/// Encodes an MVCC value tag (`val || 0x01` for Put, `[0x00]` for Delete tombstone).
pub fn encode_mvcc_val(op: &WriteOp) -> Vec<u8> {
  encode_mvcc_val_with_source(op, 0)
}

/// Consumes an owned Put payload buffer and appends its compact MVCC trailer tag in place.
pub fn encode_mvcc_put_owned(mut val: Vec<u8>, txn_source: u64) -> Vec<u8> {
  append_mvcc_val_tail(&mut val, true, txn_source);
  val
}

/// Consumes an owned [`WriteOp`] without cloning Put value bytes.
pub fn encode_mvcc_val_owned(op: WriteOp, txn_source: u64) -> Vec<u8> {
  match op {
    WriteOp::Put(val) => encode_mvcc_put_owned(val, txn_source),
    WriteOp::Delete => {
      let mut out = Vec::with_capacity(mvcc_val_tail_len(txn_source));
      append_mvcc_val_tail(&mut out, false, txn_source);
      out
    }
  }
}

/// Encodes an MVCC `Put` value slice directly without constructing a temporary [`WriteOp`].
pub fn encode_mvcc_put_slice(val: &[u8], txn_source: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(val.len() + mvcc_val_tail_len(txn_source));
  out.extend_from_slice(val);
  append_mvcc_val_tail(&mut out, true, txn_source);
  out
}

/// Encodes an MVCC value payload preserving the `varint u64` `txn_source` anti-loop tag.
pub fn encode_mvcc_val_with_source(op: &WriteOp, txn_source: u64) -> Vec<u8> {
  match op {
    WriteOp::Put(val) => encode_mvcc_put_slice(val, txn_source),
    WriteOp::Delete => {
      let mut out = Vec::with_capacity(mvcc_val_tail_len(txn_source));
      append_mvcc_val_tail(&mut out, false, txn_source);
      out
    }
  }
}

/// Decodes an MVCC value payload into `Some(Some(val))` for live or `Some(None)` for tombstone.
pub fn decode_mvcc_val(raw: &[u8]) -> Option<Option<&[u8]>> {
  decode_mvcc_val_with_source(raw).map(|(val, _)| val)
}

/// Decoded MVCC value payload `(value_opt, txn_source)`.
pub type DecodedMvccVal<'a> = (Option<&'a [u8]>, u64);

/// Decodes an MVCC value payload along with its committed `varint u64` `txn_source` tag.
pub fn decode_mvcc_val_with_source(raw: &[u8]) -> Option<DecodedMvccVal<'_>> {
  let (&tag, head) = raw.split_last()?;
  if (tag & !VAL_TAG_KNOWN_MASK) != 0 {
    return None;
  }
  match tag {
    VAL_TAG_DELETE if head.is_empty() => Some((None, 0)),
    VAL_TAG_PUT => Some((Some(head), 0)),
    // Sourced variants require a non-zero source tag; `src == 0` must use unsourced canonical tags.
    VAL_TAG_DELETE_SOURCED if head.len() == 1 && head[0] != 0 => Some((None, u64::from(head[0]))),
    VAL_TAG_PUT_SOURCED => {
      let (&src, payload) = head.split_last()?;
      (src != 0).then_some((Some(payload), u64::from(src)))
    }
    VAL_TAG_DELETE_EXT | VAL_TAG_PUT_EXT => {
      let is_put = tag == VAL_TAG_PUT_EXT;
      let (&ext_len_u8, before_len) = head.split_last()?;
      let ext_len = usize::from(ext_len_u8);
      if ext_len == 0 || ext_len > MAX_MVCC_EXT_TAIL_LEN || before_len.len() < ext_len {
        return None;
      }
      let split_at = before_len.len() - ext_len;
      let (payload, mut ext) = before_len.split_at(split_at);
      if !is_put && !payload.is_empty() {
        return None;
      }
      let incompat_flags = take_var_u64(&mut ext)?;
      if (incompat_flags & !MVCC_VAL_INCOMPAT_KNOWN_MASK) != 0 {
        return None;
      }
      let compat_flags = take_var_u64(&mut ext)?;
      if incompat_flags == 0 && compat_flags == 0 {
        return None;
      }
      let txn_source = if (incompat_flags & MVCC_VAL_INCOMPAT_TXN_SOURCE) != 0 {
        let src = take_var_u64(&mut ext)?;
        if src == 0
          || (incompat_flags == MVCC_VAL_INCOMPAT_TXN_SOURCE && compat_flags == 0 && src < 256)
        {
          return None;
        }
        src
      } else {
        0
      };
      if !ext.is_empty() {
        return None;
      }
      Some((is_put.then_some(payload), txn_source))
    }
    _ => None,
  }
}

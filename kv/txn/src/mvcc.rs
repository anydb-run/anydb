//! Zero-escape order-preserving MVCC key and value encoding over inverted [`HlcTs`].

use anydb_spi_kv::WriteOp;
use hlc_clock::HlcTs;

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

const TS_TRAILER_LEN: usize = 12;
const TXN_KEY_LEN: usize = 2 + 8 + 4 + 8 + 1;

const VAL_TAG_DELETE: u8 = 0;
const VAL_TAG_PUT: u8 = 1;
const VAL_TAG_DELETE_SOURCED: u8 = 2;
const VAL_TAG_PUT_SOURCED: u8 = 3;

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

/// Returns `true` when `raw` belongs to internal 2PC participant metadata (intent or txn record).
#[inline]
pub fn is_meta_key(raw: &[u8]) -> bool {
  decode_intent_key_slice(raw).is_some() || is_txn_key(raw)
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

/// Encodes an MVCC value tag (`val || 0x01` for Put, `[0x00]` for Delete tombstone).
pub fn encode_mvcc_val(op: &WriteOp) -> Vec<u8> {
  encode_mvcc_val_with_source(op, 0)
}

/// Consumes an owned Put payload buffer and appends its compact MVCC trailer tag in place.
pub fn encode_mvcc_put_owned(mut val: Vec<u8>, txn_source: u8) -> Vec<u8> {
  if txn_source == 0 {
    val.push(VAL_TAG_PUT);
  } else {
    val.push(txn_source);
    val.push(VAL_TAG_PUT_SOURCED);
  }
  val
}

/// Consumes an owned [`WriteOp`] without cloning Put value bytes.
pub fn encode_mvcc_val_owned(op: WriteOp, txn_source: u8) -> Vec<u8> {
  match (op, txn_source) {
    (WriteOp::Put(val), src) => encode_mvcc_put_owned(val, src),
    (WriteOp::Delete, 0) => vec![VAL_TAG_DELETE],
    (WriteOp::Delete, src) => vec![src, VAL_TAG_DELETE_SOURCED],
  }
}

/// Encodes an MVCC `Put` value slice directly without constructing a temporary [`WriteOp`].
pub fn encode_mvcc_put_slice(val: &[u8], txn_source: u8) -> Vec<u8> {
  if txn_source == 0 {
    let mut out = Vec::with_capacity(val.len() + 1);
    out.extend_from_slice(val);
    out.push(VAL_TAG_PUT);
    out
  } else {
    let mut out = Vec::with_capacity(val.len() + 2);
    out.extend_from_slice(val);
    out.push(txn_source);
    out.push(VAL_TAG_PUT_SOURCED);
    out
  }
}

/// Encodes an MVCC value payload preserving the low-byte `txn_source` anti-loop tag.
pub fn encode_mvcc_val_with_source(op: &WriteOp, txn_source: u8) -> Vec<u8> {
  match (op, txn_source) {
    (WriteOp::Put(val), src) => encode_mvcc_put_slice(val, src),
    (WriteOp::Delete, 0) => vec![VAL_TAG_DELETE],
    (WriteOp::Delete, src) => vec![src, VAL_TAG_DELETE_SOURCED],
  }
}

/// Decodes an MVCC value payload into `Some(Some(val))` for live or `Some(None)` for tombstone.
pub fn decode_mvcc_val(raw: &[u8]) -> Option<Option<&[u8]>> {
  decode_mvcc_val_with_source(raw).map(|(val, _)| val)
}

/// Decoded MVCC value payload `(value_opt, txn_source)`.
pub type DecodedMvccVal<'a> = (Option<&'a [u8]>, u8);

/// Decodes an MVCC value payload along with its committed low-byte `txn_source` tag.
pub fn decode_mvcc_val_with_source(raw: &[u8]) -> Option<DecodedMvccVal<'_>> {
  let (&tag, head) = raw.split_last()?;
  match tag {
    VAL_TAG_DELETE if head.is_empty() => Some((None, 0)),
    VAL_TAG_PUT => Some((Some(head), 0)),
    VAL_TAG_DELETE_SOURCED if head.len() == 1 => Some((None, head[0])),
    VAL_TAG_PUT_SOURCED => {
      let (&src, payload) = head.split_last()?;
      Some((Some(payload), src))
    }
    _ => None,
  }
}

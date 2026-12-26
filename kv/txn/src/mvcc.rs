//! Order-preserving MVCC key and value encoding over inverted [`HlcTs`].

use anydb_spi_kv::WriteOp;
use hlc_clock::HlcTs;
use ordkey::{decode_bytes, decode_bytes_into, encode_bytes};

const TS_TRAILER_LEN: usize = 12;
/// Disjoint prefix for durable 2PC lock/intent records inside shard LSM storage.
///
/// Valid `ordkey::encode_bytes` keys start with `0x00, 0xFF` (leading zero) or `>= 0x01`,
/// or `0x00, 0x00` for an empty key, so `[0x00, 0x01]` and `[0x00, 0x02]` never collide
/// with any encoded MVCC user key.
pub const INTENT_KEY_PREFIX: [u8; 2] = [0x00, 0x01];
/// Disjoint prefix for durable 2PC transaction decision records inside shard LSM storage.
pub const TXN_KEY_PREFIX: [u8; 2] = [0x00, 0x02];
/// Exclusive upper bound covering all durable 2PC intent keys.
pub const INTENT_KEY_PREFIX_END: [u8; 2] = [0x00, 0x02];

/// Encodes the shard-local intent/lock key for `user_key`.
pub fn encode_intent_key(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(2 + user_key.len() + 2);
  out.extend_from_slice(&INTENT_KEY_PREFIX);
  encode_bytes(user_key, &mut out);
  out
}

/// Decodes a shard-local intent/lock key back into `user_key`.
pub fn decode_intent_key(raw: &[u8]) -> Option<Vec<u8>> {
  let rest = raw.strip_prefix(&INTENT_KEY_PREFIX)?;
  let (user_key, used) = decode_bytes(rest).ok()?;
  if used != rest.len() {
    return None;
  }
  Some(user_key)
}

/// Encodes the shard-local transaction decision key for `(start_ts, txn_id)`.
pub fn encode_txn_key(start_ts: HlcTs, txn_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(2 + 8 + 4 + 8);
  out.extend_from_slice(&TXN_KEY_PREFIX);
  out.extend_from_slice(&start_ts.physical_ms.to_be_bytes());
  out.extend_from_slice(&start_ts.logical.to_be_bytes());
  out.extend_from_slice(&txn_id.to_be_bytes());
  out
}

/// Returns `true` when `raw` belongs to internal 2PC participant metadata.
#[inline]
pub fn is_meta_key(raw: &[u8]) -> bool {
  raw.len() >= 2 && raw[0] == 0x00 && matches!(raw[1], 0x01 | 0x02)
}

/// Encodes `user_key` prefix escaped so distinct keys never share an MVCC boundary.
pub fn encode_user_prefix(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 2);
  encode_bytes(user_key, &mut out);
  out
}

/// Encodes `(user_key, ts)` sorting ascending by `user_key` and descending by `ts`.
pub fn encode_mvcc_key(user_key: &[u8], ts: HlcTs) -> Vec<u8> {
  let mut out = encode_user_prefix(user_key);
  out.extend_from_slice(&(!ts.physical_ms).to_be_bytes());
  out.extend_from_slice(&(!ts.logical).to_be_bytes());
  out
}

/// Exclusive upper bound covering all MVCC versions of `user_key`.
pub fn encode_user_end(user_key: &[u8]) -> Vec<u8> {
  let mut out = encode_user_prefix(user_key);
  out.extend_from_slice(&[0xFF; TS_TRAILER_LEN]);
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

/// Decodes an MVCC key back into `(user_key, ts)`.
pub fn decode_mvcc_key(raw: &[u8]) -> Option<(Vec<u8>, HlcTs)> {
  let ts_off = raw.len().checked_sub(TS_TRAILER_LEN)?;
  let (user_key, used) = decode_bytes(raw).ok()?;
  if used != ts_off {
    return None;
  }
  Some((user_key, read_ts_trailer(raw, ts_off)))
}

/// Decodes an MVCC key into a caller-owned reusable `out` buffer and returns its [`HlcTs`].
pub(crate) fn decode_mvcc_key_into(raw: &[u8], out: &mut Vec<u8>) -> Option<HlcTs> {
  let ts_off = raw.len().checked_sub(TS_TRAILER_LEN)?;
  let used = decode_bytes_into(raw, out).ok()?;
  if used != ts_off {
    out.clear();
    return None;
  }
  Some(read_ts_trailer(raw, ts_off))
}

/// Extracts only the [`HlcTs`] trailer from an MVCC key without allocating a decoded key buffer.
pub fn decode_mvcc_ts_only(raw: &[u8]) -> Option<HlcTs> {
  let ts_off = raw.len().checked_sub(TS_TRAILER_LEN)?;
  let prefix = &raw[..ts_off];
  let mut off = 0_usize;
  loop {
    let rel = prefix.get(off..)?.iter().position(|&b| b == 0x00)?;
    let esc_pos = off + rel;
    let next = *prefix.get(esc_pos + 1)?;
    match next {
      0x00 => {
        if esc_pos + 2 != ts_off {
          return None;
        }
        break;
      }
      0xFF => off = esc_pos + 2,
      _ => return None,
    }
  }
  Some(read_ts_trailer(raw, ts_off))
}

/// Encodes an MVCC value tag (`0x01 || val` for Put, `0x00` for Delete tombstone).
pub fn encode_mvcc_val(op: &WriteOp) -> Vec<u8> {
  encode_mvcc_val_with_source(op, 0)
}

/// Encodes an MVCC `Put` value slice directly without cloning into a temporary [`WriteOp`].
pub fn encode_mvcc_put_slice(val: &[u8], txn_source: u8) -> Vec<u8> {
  if txn_source == 0 {
    let mut out = Vec::with_capacity(1 + val.len());
    out.push(1);
    out.extend_from_slice(val);
    out
  } else {
    let mut out = Vec::with_capacity(2 + val.len());
    out.push(3);
    out.push(txn_source);
    out.extend_from_slice(val);
    out
  }
}

/// Encodes an MVCC value payload preserving the low-byte `txn_source` anti-loop tag.
pub fn encode_mvcc_val_with_source(op: &WriteOp, txn_source: u8) -> Vec<u8> {
  match (op, txn_source) {
    (WriteOp::Put(val), src) => encode_mvcc_put_slice(val, src),
    (WriteOp::Delete, 0) => vec![0],
    (WriteOp::Delete, src) => vec![2, src],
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
  let (&tag, rest) = raw.split_first()?;
  match tag {
    0 if rest.is_empty() => Some((None, 0)),
    1 => Some((Some(rest), 0)),
    2 if rest.len() == 1 => Some((None, rest[0])),
    3 => {
      let (&src, payload) = rest.split_first()?;
      Some((Some(payload), src))
    }
    _ => None,
  }
}

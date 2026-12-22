//! Order-preserving MVCC key and value encoding over inverted [`HlcTs`].

use anydb_spi_kv::WriteOp;
use hlc_clock::HlcTs;
use ordkey::{decode_bytes, encode_bytes};

const TS_TRAILER_LEN: usize = 12;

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

/// Decodes an MVCC key back into `(user_key, ts)`.
pub fn decode_mvcc_key(raw: &[u8]) -> Option<(Vec<u8>, HlcTs)> {
  let ts_off = raw.len().checked_sub(TS_TRAILER_LEN)?;
  let (user_key, used) = decode_bytes(raw).ok()?;
  if used != ts_off {
    return None;
  }
  let mut ms_arr = [0_u8; 8];
  ms_arr.copy_from_slice(&raw[ts_off..ts_off + 8]);
  let mut log_arr = [0_u8; 4];
  log_arr.copy_from_slice(&raw[ts_off + 8..ts_off + 12]);
  let ts = HlcTs::new(!u64::from_be_bytes(ms_arr), !u32::from_be_bytes(log_arr));
  Some((user_key, ts))
}

/// Encodes an MVCC value tag (`0x01 || val` for Put, `0x00` for Delete tombstone).
pub fn encode_mvcc_val(op: &WriteOp) -> Vec<u8> {
  match op {
    WriteOp::Put(val) => {
      let mut out = Vec::with_capacity(1 + val.len());
      out.push(1);
      out.extend_from_slice(val);
      out
    }
    WriteOp::Delete => vec![0],
  }
}

/// Decodes an MVCC value payload into `Some(Some(val))` for live or `Some(None)` for tombstone.
pub fn decode_mvcc_val(raw: &[u8]) -> Option<Option<&[u8]>> {
  let (&tag, rest) = raw.split_first()?;
  match tag {
    1 => Some(Some(rest)),
    0 => Some(None),
    _ => None,
  }
}

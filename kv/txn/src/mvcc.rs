//! Order-preserving MVCC key and value encoding over inverted [`HlcTs`].

use anydb_kv_spi::WriteOp;
use hlc_clock::HlcTs;

const TS_TRAILER_LEN: usize = 12;

/// Encodes `user_key` prefix escaped so distinct keys never share an MVCC boundary.
pub fn encode_user_prefix(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 2);
  for &b in user_key {
    if b == 0 {
      out.push(0);
      out.push(0xFF);
    } else {
      out.push(b);
    }
  }
  out.push(0);
  out.push(0);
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
  if raw.len() < TS_TRAILER_LEN + 2 {
    return None;
  }
  let ts_off = raw.len() - TS_TRAILER_LEN;
  if ts_off < 2 || raw[ts_off - 2] != 0 || raw[ts_off - 1] != 0 {
    return None;
  }
  let body = &raw[..ts_off - 2];
  let mut user_key = Vec::with_capacity(body.len());
  let mut i = 0_usize;
  while i < body.len() {
    if body[i] == 0 {
      if i + 1 >= body.len() || body[i + 1] != 0xFF {
        return None;
      }
      user_key.push(0);
      i += 2;
    } else {
      user_key.push(body[i]);
      i += 1;
    }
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

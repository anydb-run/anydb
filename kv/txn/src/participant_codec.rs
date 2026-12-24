//! Binary encoding and decoding for durable 2PC intent and transaction records.

use anydb_spi_kv::{KvErr, KvResult};
use hlc_clock::HlcTs;

use crate::participant::{IntentOp, IntentRecord, TxnDecision, TxnRecord};

const INTENT_MAGIC: [u8; 2] = *b"IN";
const TXN_MAGIC: [u8; 2] = *b"TX";

fn put_u32(out: &mut Vec<u8>, v: u32) {
  out.extend_from_slice(&v.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, v: u64) {
  out.extend_from_slice(&v.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> KvResult<()> {
  let len = u32::try_from(bytes.len())
    .map_err(|_| KvErr::Internal(Box::from("2pc record field too large")))?;
  put_u32(out, len);
  out.extend_from_slice(bytes);
  Ok(())
}

fn take_u8(cur: &mut &[u8]) -> KvResult<u8> {
  let (&first, rest) = cur
    .split_first()
    .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc record: truncated u8")))?;
  *cur = rest;
  Ok(first)
}

fn take_u32(cur: &mut &[u8]) -> KvResult<u32> {
  if cur.len() < 4 {
    return Err(KvErr::Internal(Box::from("corrupt 2pc record: truncated u32")));
  }
  let (head, rest) = cur.split_at(4);
  *cur = rest;
  Ok(u32::from_le_bytes([head[0], head[1], head[2], head[3]]))
}

fn take_u64(cur: &mut &[u8]) -> KvResult<u64> {
  if cur.len() < 8 {
    return Err(KvErr::Internal(Box::from("corrupt 2pc record: truncated u64")));
  }
  let (head, rest) = cur.split_at(8);
  *cur = rest;
  Ok(u64::from_le_bytes([
    head[0], head[1], head[2], head[3], head[4], head[5], head[6], head[7],
  ]))
}

fn take_bytes(cur: &mut &[u8]) -> KvResult<Vec<u8>> {
  let len = take_u32(cur)? as usize;
  if cur.len() < len {
    return Err(KvErr::Internal(Box::from("corrupt 2pc record: truncated bytes")));
  }
  let (head, rest) = cur.split_at(len);
  *cur = rest;
  Ok(head.to_vec())
}

/// Encodes an [`IntentRecord`] deterministically for WAL/LSM storage.
pub fn encode_intent_record(rec: &IntentRecord) -> KvResult<Vec<u8>> {
  let mut out = Vec::with_capacity(32 + rec.primary_key.len());
  out.extend_from_slice(&INTENT_MAGIC);
  put_u64(&mut out, rec.txn_id);
  put_u64(&mut out, rec.start_ts.physical_ms);
  put_u32(&mut out, rec.start_ts.logical);
  put_bytes(&mut out, &rec.primary_key)?;
  out.push(rec.txn_source);
  put_u64(&mut out, rec.expire_ms);
  match &rec.op {
    IntentOp::LockOnly => out.push(0),
    IntentOp::Put(val) => {
      out.push(1);
      put_bytes(&mut out, val)?;
    }
    IntentOp::Delete => out.push(2),
  }
  Ok(out)
}

/// Decodes an [`IntentRecord`] from WAL/LSM storage bytes.
pub fn decode_intent_record(raw: &[u8]) -> KvResult<IntentRecord> {
  if raw.len() < 2 || raw[..2] != INTENT_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent magic")));
  }
  let mut cur = &raw[2..];
  let txn_id = take_u64(&mut cur)?;
  let physical_ms = take_u64(&mut cur)?;
  let logical = take_u32(&mut cur)?;
  let primary_key = take_bytes(&mut cur)?;
  let txn_source = take_u8(&mut cur)?;
  let expire_ms = take_u64(&mut cur)?;
  let op = match take_u8(&mut cur)? {
    0 => IntentOp::LockOnly,
    1 => IntentOp::Put(take_bytes(&mut cur)?),
    2 => IntentOp::Delete,
    _ => return Err(KvErr::Internal(Box::from("corrupt 2pc intent op"))),
  };
  if !cur.is_empty() {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent trailing bytes")));
  }
  Ok(IntentRecord {
    txn_id,
    start_ts: HlcTs::new(physical_ms, logical),
    primary_key,
    op,
    txn_source,
    expire_ms,
  })
}

/// Encodes a [`TxnRecord`] deterministically for WAL/LSM storage.
pub fn encode_txn_record(rec: &TxnRecord) -> KvResult<Vec<u8>> {
  let mut out = Vec::with_capacity(48 + rec.primary_key.len());
  out.extend_from_slice(&TXN_MAGIC);
  put_u64(&mut out, rec.txn_id);
  put_u64(&mut out, rec.start_ts.physical_ms);
  put_u32(&mut out, rec.start_ts.logical);
  put_bytes(&mut out, &rec.primary_key)?;
  out.push(u8::from(rec.is_primary));
  match rec.decision {
    TxnDecision::Pending => out.push(0),
    TxnDecision::Committed { commit_ts } => {
      out.push(1);
      put_u64(&mut out, commit_ts.physical_ms);
      put_u32(&mut out, commit_ts.logical);
    }
    TxnDecision::Aborted => out.push(2),
  }
  let cnt = u32::try_from(rec.key_li.len())
    .map_err(|_| KvErr::Internal(Box::from("2pc key_li too large")))?;
  put_u32(&mut out, cnt);
  for k in &rec.key_li {
    put_bytes(&mut out, k)?;
  }
  Ok(out)
}

/// Decodes a [`TxnRecord`] from WAL/LSM storage bytes.
pub fn decode_txn_record(raw: &[u8]) -> KvResult<TxnRecord> {
  if raw.len() < 2 || raw[..2] != TXN_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn magic")));
  }
  let mut cur = &raw[2..];
  let txn_id = take_u64(&mut cur)?;
  let physical_ms = take_u64(&mut cur)?;
  let logical = take_u32(&mut cur)?;
  let primary_key = take_bytes(&mut cur)?;
  let is_primary = match take_u8(&mut cur)? {
    0 => false,
    1 => true,
    _ => return Err(KvErr::Internal(Box::from("corrupt 2pc is_primary flag"))),
  };
  let decision = match take_u8(&mut cur)? {
    0 => TxnDecision::Pending,
    1 => {
      let c_ms = take_u64(&mut cur)?;
      let c_log = take_u32(&mut cur)?;
      TxnDecision::Committed {
        commit_ts: HlcTs::new(c_ms, c_log),
      }
    }
    2 => TxnDecision::Aborted,
    _ => return Err(KvErr::Internal(Box::from("corrupt 2pc txn decision"))),
  };
  let cnt = take_u32(&mut cur)? as usize;
  let mut key_li = Vec::with_capacity(cnt.min(4096));
  for _ in 0..cnt {
    key_li.push(take_bytes(&mut cur)?);
  }
  if !cur.is_empty() {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn trailing bytes")));
  }
  Ok(TxnRecord {
    txn_id,
    start_ts: HlcTs::new(physical_ms, logical),
    primary_key,
    is_primary,
    decision,
    key_li,
  })
}

//! Fixed `#[repr(C)]` binary encoding and decoding for durable 2PC intent and txn records.

use core::mem::size_of;

use anydb_spi_kv::{KvErr, KvResult, WriteOp};
use hlc_clock::HlcTs;

use crate::participant::{IntentOp, IntentRecord, TxnDecision, TxnRecord};

const INTENT_MAGIC: [u8; 2] = *b"IN";
const TXN_MAGIC: [u8; 2] = *b"TX";

const OP_MASK: u8 = 0x03;
const OP_LOCK_ONLY: u8 = 0;
const OP_PUT: u8 = 1;
const OP_DELETE: u8 = 2;
const FLAG_PK_IN_TXN: u8 = 1 << 2;

const DEC_PENDING: u8 = 0;
const DEC_COMMITTED: u8 = 1;
const DEC_ABORTED: u8 = 2;

const INTENT_HDR_LEN: usize = 40;
const TXN_HDR_LEN: usize = 48;

#[repr(C)]
#[derive(Clone, Copy)]
struct IntentWireHdr {
  txn_id: u64,
  start_ms: u64,
  expire_ms: u64,
  start_log: u32,
  pk_len: u32,
  val_len: u32,
  magic: [u8; 2],
  op_flags: u8,
  txn_source: u8,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct TxnWireHdr {
  txn_id: u64,
  start_ms: u64,
  commit_ms: u64,
  start_log: u32,
  commit_log: u32,
  pk_len: u32,
  key_cnt: u32,
  magic: [u8; 2],
  is_primary: u8,
  dec_tag: u8,
  _reserved: u32,
}

const _: () = assert!(size_of::<IntentWireHdr>() == INTENT_HDR_LEN);
const _: () = assert!(size_of::<TxnWireHdr>() == TXN_HDR_LEN);

#[inline]
fn read_u32_le(src: &[u8]) -> u32 {
  let mut buf = [0_u8; 4];
  buf.copy_from_slice(src);
  u32::from_le_bytes(buf)
}

#[inline]
fn read_u64_le(src: &[u8]) -> u64 {
  let mut buf = [0_u8; 8];
  buf.copy_from_slice(src);
  u64::from_le_bytes(buf)
}

#[inline]
fn checked_u32(len: usize, label: &str) -> KvResult<u32> {
  u32::try_from(len).map_err(|_| KvErr::Internal(format!("{label} exceeds u32::MAX").into()))
}

#[inline]
fn push_intent_hdr(out: &mut Vec<u8>, hdr: &IntentWireHdr) {
  out.extend_from_slice(&hdr.txn_id.to_le_bytes());
  out.extend_from_slice(&hdr.start_ms.to_le_bytes());
  out.extend_from_slice(&hdr.expire_ms.to_le_bytes());
  out.extend_from_slice(&hdr.start_log.to_le_bytes());
  out.extend_from_slice(&hdr.pk_len.to_le_bytes());
  out.extend_from_slice(&hdr.val_len.to_le_bytes());
  out.extend_from_slice(&hdr.magic);
  out.push(hdr.op_flags);
  out.push(hdr.txn_source);
}

#[inline]
fn push_txn_hdr(out: &mut Vec<u8>, hdr: &TxnWireHdr) {
  out.extend_from_slice(&hdr.txn_id.to_le_bytes());
  out.extend_from_slice(&hdr.start_ms.to_le_bytes());
  out.extend_from_slice(&hdr.commit_ms.to_le_bytes());
  out.extend_from_slice(&hdr.start_log.to_le_bytes());
  out.extend_from_slice(&hdr.commit_log.to_le_bytes());
  out.extend_from_slice(&hdr.pk_len.to_le_bytes());
  out.extend_from_slice(&hdr.key_cnt.to_le_bytes());
  out.extend_from_slice(&hdr.magic);
  out.push(hdr.is_primary);
  out.push(hdr.dec_tag);
  out.extend_from_slice(&hdr._reserved.to_le_bytes());
}

pub(crate) fn encode_intent_from_write_op(
  txn_id: u64,
  start_ts: HlcTs,
  expire_ms: u64,
  txn_source: u8,
  op: &WriteOp,
) -> KvResult<Vec<u8>> {
  let (op_tag, op_val): (u8, &[u8]) = match op {
    WriteOp::Put(val) => (OP_PUT, val.as_slice()),
    WriteOp::Delete => (OP_DELETE, &[]),
  };
  let val_len = checked_u32(op_val.len(), "intent val")?;
  let hdr = IntentWireHdr {
    txn_id,
    start_ms: start_ts.physical_ms,
    expire_ms,
    start_log: start_ts.logical,
    pk_len: 0,
    val_len,
    magic: INTENT_MAGIC,
    op_flags: op_tag | FLAG_PK_IN_TXN,
    txn_source,
  };
  let mut out = Vec::with_capacity(INTENT_HDR_LEN + op_val.len());
  push_intent_hdr(&mut out, &hdr);
  out.extend_from_slice(op_val);
  Ok(out)
}

/// Encodes an [`IntentRecord`] into a deterministic fixed-header layout for WAL/LSM storage.
pub fn encode_intent_record(rec: &IntentRecord) -> KvResult<Vec<u8>> {
  let (op_tag, op_val): (u8, &[u8]) = match &rec.op {
    IntentOp::LockOnly => (OP_LOCK_ONLY, &[]),
    IntentOp::Put(val) => (OP_PUT, val.as_slice()),
    IntentOp::Delete => (OP_DELETE, &[]),
  };
  let pk_len = checked_u32(rec.primary_key.len(), "intent primary_key")?;
  let val_len = checked_u32(op_val.len(), "intent val")?;
  let hdr = IntentWireHdr {
    txn_id: rec.txn_id,
    start_ms: rec.start_ts.physical_ms,
    expire_ms: rec.expire_ms,
    start_log: rec.start_ts.logical,
    pk_len,
    val_len,
    magic: INTENT_MAGIC,
    op_flags: op_tag,
    txn_source: rec.txn_source,
  };
  let mut out = Vec::with_capacity(INTENT_HDR_LEN + rec.primary_key.len() + op_val.len());
  push_intent_hdr(&mut out, &hdr);
  out.extend_from_slice(&rec.primary_key);
  out.extend_from_slice(op_val);
  Ok(out)
}

pub(crate) fn decode_intent_record_with_flag(raw: &[u8]) -> KvResult<(IntentRecord, bool)> {
  if raw.len() < INTENT_HDR_LEN {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent record")));
  }
  if raw[36..38] != INTENT_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent magic")));
  }
  let hdr = IntentWireHdr {
    txn_id: read_u64_le(&raw[0..8]),
    start_ms: read_u64_le(&raw[8..16]),
    expire_ms: read_u64_le(&raw[16..24]),
    start_log: read_u32_le(&raw[24..28]),
    pk_len: read_u32_le(&raw[28..32]),
    val_len: read_u32_le(&raw[32..36]),
    magic: INTENT_MAGIC,
    op_flags: raw[38],
    txn_source: raw[39],
  };
  let op_tag = hdr.op_flags & OP_MASK;
  let pk_in_txn = (hdr.op_flags & FLAG_PK_IN_TXN) != 0;
  if (hdr.op_flags & !(OP_MASK | FLAG_PK_IN_TXN)) != 0 || (pk_in_txn && hdr.pk_len != 0) {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent flags")));
  }
  let pk_len = hdr.pk_len as usize;
  let val_len = hdr.val_len as usize;
  let expected_len = INTENT_HDR_LEN
    .checked_add(pk_len)
    .and_then(|n| n.checked_add(val_len))
    .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc intent length")))?;
  if raw.len() != expected_len {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent record")));
  }
  let pk_end = INTENT_HDR_LEN + pk_len;
  let primary_key = raw[INTENT_HDR_LEN..pk_end].to_vec();
  let val_slice = &raw[pk_end..];
  let op = match op_tag {
    OP_LOCK_ONLY if val_slice.is_empty() => IntentOp::LockOnly,
    OP_PUT => IntentOp::Put(val_slice.to_vec()),
    OP_DELETE if val_slice.is_empty() => IntentOp::Delete,
    _ => return Err(KvErr::Internal(Box::from("corrupt 2pc intent op"))),
  };
  Ok((
    IntentRecord {
      txn_id: hdr.txn_id,
      start_ts: HlcTs::new(hdr.start_ms, hdr.start_log),
      primary_key,
      op,
      txn_source: hdr.txn_source,
      expire_ms: hdr.expire_ms,
    },
    pk_in_txn,
  ))
}

/// Decodes an [`IntentRecord`] from fixed-header WAL/LSM storage bytes.
pub fn decode_intent_record(raw: &[u8]) -> KvResult<IntentRecord> {
  decode_intent_record_with_flag(raw).map(|(rec, _)| rec)
}

/// Encodes a [`TxnRecord`] into a deterministic fixed-header layout for WAL/LSM storage.
pub fn encode_txn_record(rec: &TxnRecord) -> KvResult<Vec<u8>> {
  let (dec_tag, commit_ms, commit_log) = match rec.decision {
    TxnDecision::Pending => (DEC_PENDING, 0_u64, 0_u32),
    TxnDecision::Committed { commit_ts } => {
      (DEC_COMMITTED, commit_ts.physical_ms, commit_ts.logical)
    }
    TxnDecision::Aborted => (DEC_ABORTED, 0, 0),
  };
  let pk_len = checked_u32(rec.primary_key.len(), "txn primary_key")?;
  let key_cnt = checked_u32(rec.key_li.len(), "txn key_cnt")?;
  let keys_bytes: usize = rec.key_li.iter().map(|k| 4 + k.len()).sum();
  let hdr = TxnWireHdr {
    txn_id: rec.txn_id,
    start_ms: rec.start_ts.physical_ms,
    commit_ms,
    start_log: rec.start_ts.logical,
    commit_log,
    pk_len,
    key_cnt,
    magic: TXN_MAGIC,
    is_primary: u8::from(rec.is_primary),
    dec_tag,
    _reserved: 0,
  };
  let mut out = Vec::with_capacity(TXN_HDR_LEN + rec.primary_key.len() + keys_bytes);
  push_txn_hdr(&mut out, &hdr);
  out.extend_from_slice(&rec.primary_key);
  for k in &rec.key_li {
    let k_len = checked_u32(k.len(), "txn key entry")?;
    out.extend_from_slice(&k_len.to_le_bytes());
    out.extend_from_slice(k);
  }
  Ok(out)
}

/// Decodes a [`TxnRecord`] from fixed-header WAL/LSM storage bytes.
pub fn decode_txn_record(raw: &[u8]) -> KvResult<TxnRecord> {
  if raw.len() < TXN_HDR_LEN {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn record")));
  }
  if raw[40..42] != TXN_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn magic")));
  }
  let hdr = TxnWireHdr {
    txn_id: read_u64_le(&raw[0..8]),
    start_ms: read_u64_le(&raw[8..16]),
    commit_ms: read_u64_le(&raw[16..24]),
    start_log: read_u32_le(&raw[24..28]),
    commit_log: read_u32_le(&raw[28..32]),
    pk_len: read_u32_le(&raw[32..36]),
    key_cnt: read_u32_le(&raw[36..40]),
    magic: TXN_MAGIC,
    is_primary: raw[42],
    dec_tag: raw[43],
    _reserved: read_u32_le(&raw[44..48]),
  };
  let is_primary = match hdr.is_primary {
    0 => false,
    1 => true,
    _ => return Err(KvErr::Internal(Box::from("corrupt 2pc txn is_primary"))),
  };
  let decision = match hdr.dec_tag {
    DEC_PENDING => TxnDecision::Pending,
    DEC_COMMITTED => TxnDecision::Committed {
      commit_ts: HlcTs::new(hdr.commit_ms, hdr.commit_log),
    },
    DEC_ABORTED => TxnDecision::Aborted,
    _ => return Err(KvErr::Internal(Box::from("corrupt 2pc txn decision"))),
  };
  let pk_len = hdr.pk_len as usize;
  let mut pos = TXN_HDR_LEN
    .checked_add(pk_len)
    .filter(|&end| end <= raw.len())
    .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc txn primary_key length")))?;
  let primary_key = raw[TXN_HDR_LEN..pos].to_vec();
  let key_cnt = hdr.key_cnt as usize;
  let mut key_li = Vec::with_capacity(key_cnt.min(1024));
  for _ in 0..key_cnt {
    if pos + 4 > raw.len() {
      return Err(KvErr::Internal(Box::from("corrupt 2pc txn key len")));
    }
    let k_len = read_u32_le(&raw[pos..pos + 4]) as usize;
    pos += 4;
    let end = pos
      .checked_add(k_len)
      .filter(|&end| end <= raw.len())
      .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc txn key payload")))?;
    key_li.push(raw[pos..end].to_vec());
    pos = end;
  }
  if pos != raw.len() {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn trailing bytes")));
  }
  Ok(TxnRecord {
    txn_id: hdr.txn_id,
    start_ts: HlcTs::new(hdr.start_ms, hdr.start_log),
    primary_key,
    is_primary,
    decision,
    key_li,
  })
}

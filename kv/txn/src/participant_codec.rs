//! Fixed `#[repr(C, packed)]` binary encoding and decoding for durable 2PC intent and txn records.

use core::mem::{size_of, transmute};

use anydb_spi_kv::{KvErr, KvResult, WriteOp};
use hlc_clock::HlcTs;
use icode::varint::{decode_var_u64, push_var_u64, varint_len};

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
const TXN_HDR_LEN: usize = 44;

#[repr(C, packed)]
#[derive(Clone, Copy)]
struct IntentWireHdr {
  magic: [u8; 2],
  op_flags: u8,
  txn_source: u8,
  start_log: u32,
  pk_len: u32,
  val_len: u32,
  txn_id: u64,
  start_ms: u64,
  expire_ms: u64,
}

#[repr(C, packed)]
#[derive(Clone, Copy)]
struct TxnWireHdr {
  magic: [u8; 2],
  is_primary: u8,
  dec_tag: u8,
  start_log: u32,
  commit_log: u32,
  pk_len: u32,
  key_cnt: u32,
  txn_id: u64,
  start_ms: u64,
  commit_ms: u64,
}

const _: () = assert!(size_of::<IntentWireHdr>() == INTENT_HDR_LEN);
const _: () = assert!(size_of::<TxnWireHdr>() == TXN_HDR_LEN);

impl IntentWireHdr {
  #[inline]
  fn write_prefix<'a>(&self, buf: &'a mut [u8]) -> KvResult<&'a mut [u8]> {
    let le = Self {
      start_log: self.start_log.to_le(),
      pk_len: self.pk_len.to_le(),
      val_len: self.val_len.to_le(),
      txn_id: self.txn_id.to_le(),
      start_ms: self.start_ms.to_le(),
      expire_ms: self.expire_ms.to_le(),
      ..*self
    };
    let (head, tail) = buf
      .split_first_chunk_mut::<INTENT_HDR_LEN>()
      .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc intent header buffer")))?;
    // SAFETY: `IntentWireHdr` is `#[repr(C, packed)]` of size `INTENT_HDR_LEN` with no padding.
    *head = unsafe { transmute::<Self, [u8; INTENT_HDR_LEN]>(le) };
    Ok(tail)
  }

  #[inline]
  fn parse_prefix(raw: &[u8]) -> KvResult<(Self, &[u8])> {
    let (head, tail) = raw
      .split_first_chunk::<INTENT_HDR_LEN>()
      .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc intent record")))?;
    // SAFETY: `IntentWireHdr` is `#[repr(C, packed)]` of size `INTENT_HDR_LEN` with all bit patterns valid.
    let raw_hdr = unsafe { transmute::<[u8; INTENT_HDR_LEN], Self>(*head) };
    Ok((
      Self {
        start_log: u32::from_le(raw_hdr.start_log),
        pk_len: u32::from_le(raw_hdr.pk_len),
        val_len: u32::from_le(raw_hdr.val_len),
        txn_id: u64::from_le(raw_hdr.txn_id),
        start_ms: u64::from_le(raw_hdr.start_ms),
        expire_ms: u64::from_le(raw_hdr.expire_ms),
        ..raw_hdr
      },
      tail,
    ))
  }
}

impl TxnWireHdr {
  #[inline]
  fn write_prefix<'a>(&self, buf: &'a mut [u8]) -> KvResult<&'a mut [u8]> {
    let le = Self {
      start_log: self.start_log.to_le(),
      commit_log: self.commit_log.to_le(),
      pk_len: self.pk_len.to_le(),
      key_cnt: self.key_cnt.to_le(),
      txn_id: self.txn_id.to_le(),
      start_ms: self.start_ms.to_le(),
      commit_ms: self.commit_ms.to_le(),
      ..*self
    };
    let (head, tail) = buf
      .split_first_chunk_mut::<TXN_HDR_LEN>()
      .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc txn header buffer")))?;
    // SAFETY: `TxnWireHdr` is `#[repr(C, packed)]` of size `TXN_HDR_LEN` with no padding.
    *head = unsafe { transmute::<Self, [u8; TXN_HDR_LEN]>(le) };
    Ok(tail)
  }

  #[inline]
  fn parse_prefix(raw: &[u8]) -> KvResult<(Self, &[u8])> {
    let (head, tail) = raw
      .split_first_chunk::<TXN_HDR_LEN>()
      .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc txn record")))?;
    // SAFETY: `TxnWireHdr` is `#[repr(C, packed)]` of size `TXN_HDR_LEN` with all bit patterns valid.
    let raw_hdr = unsafe { transmute::<[u8; TXN_HDR_LEN], Self>(*head) };
    Ok((
      Self {
        start_log: u32::from_le(raw_hdr.start_log),
        commit_log: u32::from_le(raw_hdr.commit_log),
        pk_len: u32::from_le(raw_hdr.pk_len),
        key_cnt: u32::from_le(raw_hdr.key_cnt),
        txn_id: u64::from_le(raw_hdr.txn_id),
        start_ms: u64::from_le(raw_hdr.start_ms),
        commit_ms: u64::from_le(raw_hdr.commit_ms),
        ..raw_hdr
      },
      tail,
    ))
  }
}

#[inline]
fn checked_u32(len: usize, label: &str) -> KvResult<u32> {
  u32::try_from(len).map_err(|_| KvErr::Internal(format!("{label} exceeds u32::MAX").into()))
}

fn encode_intent_bytes(
  hdr: &IntentWireHdr,
  primary_key: &[u8],
  op_val: &[u8],
) -> KvResult<Vec<u8>> {
  let total = INTENT_HDR_LEN
    .checked_add(primary_key.len())
    .and_then(|n| n.checked_add(op_val.len()))
    .ok_or_else(|| KvErr::Internal(Box::from("intent record exceeds usize::MAX")))?;
  let mut out = vec![0_u8; total];
  let tail = hdr.write_prefix(&mut out)?;
  let (pk_dst, val_dst) = tail.split_at_mut(primary_key.len());
  pk_dst.copy_from_slice(primary_key);
  val_dst.copy_from_slice(op_val);
  Ok(out)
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
    magic: INTENT_MAGIC,
    op_flags: op_tag | FLAG_PK_IN_TXN,
    txn_source,
    start_log: start_ts.logical,
    pk_len: 0,
    val_len,
    txn_id,
    start_ms: start_ts.physical_ms,
    expire_ms,
  };
  encode_intent_bytes(&hdr, &[], op_val)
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
    magic: INTENT_MAGIC,
    op_flags: op_tag,
    txn_source: rec.txn_source,
    start_log: rec.start_ts.logical,
    pk_len,
    val_len,
    txn_id: rec.txn_id,
    start_ms: rec.start_ts.physical_ms,
    expire_ms: rec.expire_ms,
  };
  encode_intent_bytes(&hdr, &rec.primary_key, op_val)
}

pub(crate) fn decode_intent_record_with_flag(raw: &[u8]) -> KvResult<(IntentRecord, bool)> {
  let (hdr, rest) = IntentWireHdr::parse_prefix(raw)?;
  if hdr.magic != INTENT_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent magic")));
  }
  let op_tag = hdr.op_flags & OP_MASK;
  let pk_in_txn = (hdr.op_flags & FLAG_PK_IN_TXN) != 0;
  if (hdr.op_flags & !(OP_MASK | FLAG_PK_IN_TXN)) != 0 || (pk_in_txn && hdr.pk_len != 0) {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent flags")));
  }
  let pk_len = hdr.pk_len as usize;
  let val_len = hdr.val_len as usize;
  let expected_tail = pk_len
    .checked_add(val_len)
    .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc intent length")))?;
  if rest.len() != expected_tail {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent record")));
  }
  let (pk_slice, val_slice) = rest.split_at(pk_len);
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
      primary_key: pk_slice.to_vec(),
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
  let mut keys_bytes = 0_usize;
  for k in &rec.key_li {
    let k_len = checked_u32(k.len(), "txn key entry")?;
    keys_bytes = keys_bytes.saturating_add(varint_len(u64::from(k_len)) + k.len());
  }
  let hdr_plus_pk = TXN_HDR_LEN + rec.primary_key.len();
  let mut out = Vec::with_capacity(hdr_plus_pk + keys_bytes);
  out.resize(hdr_plus_pk, 0);
  let hdr = TxnWireHdr {
    magic: TXN_MAGIC,
    is_primary: u8::from(rec.is_primary),
    dec_tag,
    start_log: rec.start_ts.logical,
    commit_log,
    pk_len,
    key_cnt,
    txn_id: rec.txn_id,
    start_ms: rec.start_ts.physical_ms,
    commit_ms,
  };
  let pk_dst = hdr.write_prefix(&mut out)?;
  pk_dst.copy_from_slice(&rec.primary_key);
  for k in &rec.key_li {
    let k_len = checked_u32(k.len(), "txn key entry")?;
    push_var_u64(&mut out, u64::from(k_len));
    out.extend_from_slice(k);
  }
  Ok(out)
}

/// Decodes a [`TxnRecord`] from fixed-header WAL/LSM storage bytes.
pub fn decode_txn_record(raw: &[u8]) -> KvResult<TxnRecord> {
  let (hdr, rest) = TxnWireHdr::parse_prefix(raw)?;
  if hdr.magic != TXN_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn magic")));
  }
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
  let (primary_bytes, mut rem) = rest
    .split_at_checked(pk_len)
    .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc txn primary_key length")))?;
  let primary_key = primary_bytes.to_vec();
  let key_cnt = hdr.key_cnt as usize;
  let mut key_li = Vec::with_capacity(key_cnt.min(1024));
  for _ in 0..key_cnt {
    let (k_len_u64, used) =
      decode_var_u64(rem).map_err(|_| KvErr::Internal(Box::from("corrupt 2pc txn key len")))?;
    let k_len = u32::try_from(k_len_u64)
      .ok()
      .and_then(|v| usize::try_from(v).ok())
      .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc txn key len")))?;
    rem = &rem[used..];
    let (k_bytes, tail) = rem
      .split_at_checked(k_len)
      .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc txn key payload")))?;
    key_li.push(k_bytes.to_vec());
    rem = tail;
  }
  if !rem.is_empty() {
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

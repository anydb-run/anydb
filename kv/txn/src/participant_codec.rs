//! Binary encoding and decoding for durable 2PC intent and transaction records via `icode`.

use anydb_spi_kv::{KvErr, KvResult};
use hlc_clock::HlcTs;

use crate::participant::{IntentOp, IntentRecord, TxnDecision, TxnRecord};

const INTENT_MAGIC: [u8; 2] = *b"IN";
const TXN_MAGIC: [u8; 2] = *b"TX";

type IntentWire<'a> = (u64, u64, u32, &'a [u8], u8, u64, u8, &'a [u8]);
type IntentWireOwned = (u64, u64, u32, Vec<u8>, u8, u64, u8, Vec<u8>);
type TxnWire<'a> = (u64, u64, u32, &'a [u8], bool, u8, u64, u32, &'a [Vec<u8>]);
type TxnWireOwned = (u64, u64, u32, Vec<u8>, bool, u8, u64, u32, Vec<Vec<u8>>);

/// Encodes an [`IntentRecord`] deterministically via `icode` for WAL/LSM storage.
pub fn encode_intent_record(rec: &IntentRecord) -> KvResult<Vec<u8>> {
  let (op_tag, op_val): (u8, &[u8]) = match &rec.op {
    IntentOp::LockOnly => (0, &[]),
    IntentOp::Put(val) => (1, val.as_slice()),
    IntentOp::Delete => (2, &[]),
  };
  let wire: IntentWire<'_> = (
    rec.txn_id,
    rec.start_ts.physical_ms,
    rec.start_ts.logical,
    rec.primary_key.as_slice(),
    rec.txn_source,
    rec.expire_ms,
    op_tag,
    op_val,
  );
  let body = icode::encode(&wire);
  let mut out = Vec::with_capacity(INTENT_MAGIC.len() + body.len());
  out.extend_from_slice(&INTENT_MAGIC);
  out.extend_from_slice(&body);
  Ok(out)
}

/// Decodes an [`IntentRecord`] from `icode` WAL/LSM storage bytes.
pub fn decode_intent_record(raw: &[u8]) -> KvResult<IntentRecord> {
  if raw.len() < 2 || raw[..2] != INTENT_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent magic")));
  }
  let (txn_id, physical_ms, logical, primary_key, txn_source, expire_ms, op_tag, op_val): IntentWireOwned =
    icode::decode(&raw[2..])
      .map_err(|e| KvErr::Internal(format!("corrupt 2pc intent record: {e}").into()))?;
  let op = match op_tag {
    0 => IntentOp::LockOnly,
    1 => IntentOp::Put(op_val),
    2 => IntentOp::Delete,
    _ => return Err(KvErr::Internal(Box::from("corrupt 2pc intent op"))),
  };
  Ok(IntentRecord {
    txn_id,
    start_ts: HlcTs::new(physical_ms, logical),
    primary_key,
    op,
    txn_source,
    expire_ms,
  })
}

/// Encodes a [`TxnRecord`] deterministically via `icode` for WAL/LSM storage.
pub fn encode_txn_record(rec: &TxnRecord) -> KvResult<Vec<u8>> {
  let (dec_tag, commit_ms, commit_log) = match rec.decision {
    TxnDecision::Pending => (0_u8, 0_u64, 0_u32),
    TxnDecision::Committed { commit_ts } => (1, commit_ts.physical_ms, commit_ts.logical),
    TxnDecision::Aborted => (2, 0, 0),
  };
  let wire: TxnWire<'_> = (
    rec.txn_id,
    rec.start_ts.physical_ms,
    rec.start_ts.logical,
    rec.primary_key.as_slice(),
    rec.is_primary,
    dec_tag,
    commit_ms,
    commit_log,
    rec.key_li.as_slice(),
  );
  let body = icode::encode(&wire);
  let mut out = Vec::with_capacity(TXN_MAGIC.len() + body.len());
  out.extend_from_slice(&TXN_MAGIC);
  out.extend_from_slice(&body);
  Ok(out)
}

/// Decodes a [`TxnRecord`] from `icode` WAL/LSM storage bytes.
pub fn decode_txn_record(raw: &[u8]) -> KvResult<TxnRecord> {
  if raw.len() < 2 || raw[..2] != TXN_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn magic")));
  }
  let (
    txn_id,
    physical_ms,
    logical,
    primary_key,
    is_primary,
    dec_tag,
    commit_ms,
    commit_log,
    key_li,
  ): TxnWireOwned = icode::decode(&raw[2..])
    .map_err(|e| KvErr::Internal(format!("corrupt 2pc txn record: {e}").into()))?;
  let decision = match dec_tag {
    0 => TxnDecision::Pending,
    1 => TxnDecision::Committed {
      commit_ts: HlcTs::new(commit_ms, commit_log),
    },
    2 => TxnDecision::Aborted,
    _ => return Err(KvErr::Internal(Box::from("corrupt 2pc txn decision"))),
  };
  Ok(TxnRecord {
    txn_id,
    start_ts: HlcTs::new(physical_ms, logical),
    primary_key,
    is_primary,
    decision,
    key_li,
  })
}

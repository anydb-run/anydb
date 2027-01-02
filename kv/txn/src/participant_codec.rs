//! Compact binary encoding and decoding for durable 2PC intent and txn records (`zerocopy` fixed
//! headers with `icode::varint` key lengths).

use core::mem::{align_of, size_of};

use anydb_kv_format::WalRecord;
use anydb_spi_kv::{KvErr, KvResult, WriteOp};
use hlc_clock::HlcTs;
use icode::varint::{decode_var_u64, push_var_u64, varint_len};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U32, U64},
};

use crate::participant::{AsyncCommitSpec, IntentOp, IntentRecord, TxnDecision, TxnRecord};

const INTENT_MAGIC: [u8; 2] = *b"IN";
const TXN_MAGIC: [u8; 2] = *b"TX";
const TRACK_MAGIC: [u8; 2] = *b"TT";
const FLOOR_MAGIC: [u8; 2] = *b"TF";

const OP_MASK: u8 = 0x03;
const OP_LOCK_ONLY: u8 = 0;
const OP_PUT: u8 = 1;
const OP_DELETE: u8 = 2;
const FLAG_PK_IN_TXN: u8 = 1 << 2;
const FLAG_INLINE_VAL: u8 = 1 << 3;
const FLAG_INTENT_EXT: u8 = 1 << 4;
const INTENT_OP_FLAGS_KNOWN_MASK: u8 = OP_MASK | FLAG_PK_IN_TXN | FLAG_INLINE_VAL | FLAG_INTENT_EXT;
const INLINE_SHORT_VAL_MAX: usize = 4;

/// Extensible 2PC intent required bit: `varint u64` `txn_source` is encoded.
pub const INTENT_INCOMPAT_TXN_SOURCE: u64 = 1 << 0;
/// Extensible 2PC intent required bit: Async Commit metadata is encoded.
pub const INTENT_INCOMPAT_ASYNC_COMMIT: u64 = 1 << 1;
const INTENT_INCOMPAT_KNOWN_MASK: u64 = INTENT_INCOMPAT_TXN_SOURCE | INTENT_INCOMPAT_ASYNC_COMMIT;

const TXN_FLAG_PRIMARY: u8 = 1 << 0;
const TXN_FLAG_EXT: u8 = 1 << 7;
const TXN_FLAGS_KNOWN_MASK: u8 = TXN_FLAG_PRIMARY | TXN_FLAG_EXT;

/// Extensible 2PC txn record required bit: Async Commit metadata is encoded.
pub const TXN_INCOMPAT_ASYNC_COMMIT: u64 = 1 << 0;
const TXN_INCOMPAT_KNOWN_MASK: u64 = TXN_INCOMPAT_ASYNC_COMMIT;

const DEC_PENDING: u8 = 0;
const DEC_COMMITTED: u8 = 1;
const DEC_ABORTED: u8 = 2;

const INTENT_HDR_LEN: usize = 40;
const TXN_HDR_LEN: usize = 44;
const TRACK_HDR_LEN: usize = 34;
const FLOOR_HDR_LEN: usize = 30;

/// Fixed-width wire header (`#[repr(C)]`, 1-byte aligned) for durable 2PC intents.
#[repr(C)]
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct IntentWireHdr {
  magic: [u8; 2],
  op_flags: u8,
  txn_source: u8,
  start_log: U32,
  pk_len_or_inline: [u8; 4],
  val_len: U32,
  txn_id: U64,
  start_ms: U64,
  expire_ms: U64,
}

/// Fixed-width wire header (`#[repr(C)]`, 1-byte aligned) for durable 2PC txn records.
#[repr(C)]
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct TxnWireHdr {
  magic: [u8; 2],
  is_primary: u8,
  dec_tag: u8,
  start_log: U32,
  commit_log: U32,
  pk_len: U32,
  key_cnt: U32,
  txn_id: U64,
  start_ms: U64,
  commit_ms: U64,
}

/// Fixed-width wire header (`#[repr(C)]`, 1-byte aligned) for durable 2PC tracking records.
#[repr(C)]
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct TrackWireHdr {
  magic: [u8; 2],
  shard_cnt: U32,
  start_log: U32,
  txn_id: U64,
  start_ms: U64,
  min_wal_seq: U64,
}

/// Fixed-width wire header (`#[repr(C)]`, 1-byte aligned) for the durable 2PC cleanup floor.
#[repr(C)]
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct FloorWireHdr {
  magic: [u8; 2],
  safe_log: U32,
  safe_ms: U64,
  absorbed_seq: U64,
  reclaimed_cnt: U64,
}

const _: () = assert!(size_of::<IntentWireHdr>() == INTENT_HDR_LEN);
const _: () = assert!(align_of::<IntentWireHdr>() == 1);
const _: () = assert!(size_of::<TxnWireHdr>() == TXN_HDR_LEN);
const _: () = assert!(align_of::<TxnWireHdr>() == 1);
const _: () = assert!(size_of::<TrackWireHdr>() == TRACK_HDR_LEN);
const _: () = assert!(align_of::<TrackWireHdr>() == 1);
const _: () = assert!(size_of::<FloorWireHdr>() == FLOOR_HDR_LEN);
const _: () = assert!(align_of::<FloorWireHdr>() == 1);

/// Durable primary-side tracking of participant shards that have not confirmed resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnTrackRecord {
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp.
  pub start_ts: HlcTs,
  /// Highest WAL sequence that must be absorbed before this track can be reclaimed.
  pub min_wal_seq: u64,
  /// Sorted participant shard identifiers still awaiting confirmation.
  pub pending_shard_li: Vec<u64>,
}

/// Durable cleanup safe point recording the absorbed transaction horizon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnCleanupFloor {
  /// Safe timestamp: terminal decisions at or below it are reclaimable.
  pub safe_ts: HlcTs,
  /// Highest WAL sequence absorbed across participant confirmations.
  pub absorbed_seq: u64,
  /// Total number of reclaimed transaction records.
  pub reclaimed_cnt: u64,
}

#[inline]
fn corrupt<T>(msg: &str) -> KvResult<T> {
  Err(KvErr::Internal(Box::from(msg)))
}

#[inline]
fn checked_u32(len: usize, label: &str) -> KvResult<u32> {
  u32::try_from(len).map_err(|_| KvErr::Internal(format!("{label} exceeds u32::MAX").into()))
}

fn validate_async_commit(
  spec: &AsyncCommitSpec,
  start_ts: HlcTs,
  commit_ts: Option<HlcTs>,
) -> KvResult<()> {
  if spec.min_commit_ts <= start_ts {
    return corrupt("2pc async commit min_commit_ts must exceed start_ts");
  }
  if let Some(cts) = commit_ts
    && cts < spec.min_commit_ts
  {
    return corrupt("2pc async commit commit_ts precedes min_commit_ts");
  }
  if spec.secondary_key_li.len() > WalRecord::COLUMN_LIMIT {
    return corrupt("2pc async commit secondary key count exceeds limit");
  }
  if spec
    .secondary_key_li
    .windows(2)
    .any(|pair| pair[0] >= pair[1])
  {
    return corrupt("2pc async commit secondary_key_li must be strictly sorted and unique");
  }
  Ok(())
}

fn push_async_commit(out: &mut Vec<u8>, spec: &AsyncCommitSpec) -> KvResult<()> {
  push_var_u64(out, spec.min_commit_ts.physical_ms);
  push_var_u64(out, u64::from(spec.min_commit_ts.logical));
  let sec_cnt = checked_u32(spec.secondary_key_li.len(), "async commit secondary count")?;
  push_var_u64(out, u64::from(sec_cnt));
  for k in &spec.secondary_key_li {
    let k_len = checked_u32(k.len(), "async commit secondary key")?;
    push_var_u64(out, u64::from(k_len));
    out.extend_from_slice(k);
  }
  Ok(())
}

fn take_var_u64(rem: &mut &[u8], label: &str) -> KvResult<u64> {
  let (val, used) =
    decode_var_u64(rem).map_err(|_| KvErr::Internal(format!("corrupt {label}").into()))?;
  *rem = &rem[used..];
  Ok(val)
}

fn decode_sorted_var_keys(rem: &mut &[u8], cnt: usize, label: &str) -> KvResult<Vec<Vec<u8>>> {
  if cnt > WalRecord::COLUMN_LIMIT {
    return Err(KvErr::Internal(format!("corrupt {label} count").into()));
  }
  let mut keys: Vec<Vec<u8>> = Vec::with_capacity(cnt.min(1024));
  for _ in 0..cnt {
    let raw_len = take_var_u64(rem, label)?;
    let k_len = usize::try_from(raw_len)
      .map_err(|_| KvErr::Internal(format!("corrupt {label} len overflow").into()))?;
    let (k_bytes, tail) = rem
      .split_at_checked(k_len)
      .ok_or_else(|| KvErr::Internal(format!("corrupt {label} payload").into()))?;
    if keys.last().is_some_and(|prev| prev.as_slice() >= k_bytes) {
      return Err(KvErr::Internal(format!("corrupt {label} order").into()));
    }
    keys.push(k_bytes.to_vec());
    *rem = tail;
  }
  Ok(keys)
}

fn decode_async_commit(rem: &mut &[u8], start_ts: HlcTs) -> KvResult<AsyncCommitSpec> {
  let min_ms = take_var_u64(rem, "2pc async commit min_commit_ms")?;
  let min_log_raw = take_var_u64(rem, "2pc async commit min_commit_log")?;
  let min_log = u32::try_from(min_log_raw)
    .map_err(|_| KvErr::Internal(Box::from("corrupt 2pc async commit min_commit_log")))?;
  let min_commit_ts = HlcTs::new(min_ms, min_log);
  if min_commit_ts <= start_ts {
    return corrupt("corrupt 2pc async commit min_commit_ts order");
  }
  let cnt_raw = take_var_u64(rem, "2pc async commit secondary count")?;
  let cnt = usize::try_from(cnt_raw)
    .map_err(|_| KvErr::Internal(Box::from("corrupt 2pc async commit secondary count")))?;
  let secondary_key_li = decode_sorted_var_keys(rem, cnt, "2pc async commit secondary key")?;
  Ok(AsyncCommitSpec {
    min_commit_ts,
    secondary_key_li,
  })
}

fn encode_intent_bytes(
  hdr: &IntentWireHdr,
  ext_bytes: &[u8],
  primary_key: &[u8],
  op_val: &[u8],
) -> KvResult<Vec<u8>> {
  let total = INTENT_HDR_LEN
    .checked_add(ext_bytes.len())
    .and_then(|n| n.checked_add(primary_key.len()))
    .and_then(|n| n.checked_add(op_val.len()))
    .ok_or_else(|| KvErr::Internal(Box::from("intent record exceeds usize::MAX")))?;
  let mut out = Vec::with_capacity(total);
  out.extend_from_slice(hdr.as_bytes());
  out.extend_from_slice(ext_bytes);
  out.extend_from_slice(primary_key);
  out.extend_from_slice(op_val);
  Ok(out)
}

fn encode_intent_ext(
  start_ts: HlcTs,
  txn_source: u64,
  async_commit: Option<&AsyncCommitSpec>,
) -> KvResult<(u8, u8, Vec<u8>)> {
  let low_src = u8::try_from(txn_source);
  if let Ok(src_u8) = low_src
    && async_commit.is_none()
  {
    return Ok((0, src_u8, Vec::new()));
  }
  let mut incompat_flags = 0_u64;
  if txn_source != 0 {
    incompat_flags |= INTENT_INCOMPAT_TXN_SOURCE;
  }
  if let Some(spec) = async_commit {
    validate_async_commit(spec, start_ts, None)?;
    incompat_flags |= INTENT_INCOMPAT_ASYNC_COMMIT;
  }
  let mut ext = Vec::new();
  push_var_u64(&mut ext, incompat_flags);
  push_var_u64(&mut ext, 0);
  if txn_source != 0 {
    push_var_u64(&mut ext, txn_source);
  }
  if let Some(spec) = async_commit {
    push_async_commit(&mut ext, spec)?;
  }
  Ok((FLAG_INTENT_EXT, 0, ext))
}

pub(crate) fn encode_intent_from_write_op(
  txn_id: u64,
  start_ts: HlcTs,
  expire_ms: u64,
  txn_source: u64,
  op: &WriteOp,
) -> KvResult<Vec<u8>> {
  let (op_tag, op_val): (u8, &[u8]) = match op {
    WriteOp::Put(val) => (OP_PUT, val.as_slice()),
    WriteOp::Delete => (OP_DELETE, &[]),
  };
  let val_len = checked_u32(op_val.len(), "intent val")?;
  let (ext_flag, src_low, ext_bytes) = encode_intent_ext(start_ts, txn_source, None)?;
  if op_tag == OP_PUT && op_val.len() <= INLINE_SHORT_VAL_MAX {
    let mut inline_slot = [0_u8; INLINE_SHORT_VAL_MAX];
    inline_slot[..op_val.len()].copy_from_slice(op_val);
    let hdr = IntentWireHdr {
      magic: INTENT_MAGIC,
      op_flags: op_tag | FLAG_PK_IN_TXN | FLAG_INLINE_VAL | ext_flag,
      txn_source: src_low,
      start_log: U32::new(start_ts.logical),
      pk_len_or_inline: inline_slot,
      val_len: U32::new(val_len),
      txn_id: U64::new(txn_id),
      start_ms: U64::new(start_ts.physical_ms),
      expire_ms: U64::new(expire_ms),
    };
    return encode_intent_bytes(&hdr, &ext_bytes, &[], &[]);
  }
  let hdr = IntentWireHdr {
    magic: INTENT_MAGIC,
    op_flags: op_tag | FLAG_PK_IN_TXN | ext_flag,
    txn_source: src_low,
    start_log: U32::new(start_ts.logical),
    pk_len_or_inline: [0_u8; 4],
    val_len: U32::new(val_len),
    txn_id: U64::new(txn_id),
    start_ms: U64::new(start_ts.physical_ms),
    expire_ms: U64::new(expire_ms),
  };
  encode_intent_bytes(&hdr, &ext_bytes, &[], op_val)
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
  let (ext_flag, src_low, ext_bytes) =
    encode_intent_ext(rec.start_ts, rec.txn_source, rec.async_commit.as_ref())?;
  let hdr = IntentWireHdr {
    magic: INTENT_MAGIC,
    op_flags: op_tag | ext_flag,
    txn_source: src_low,
    start_log: U32::new(rec.start_ts.logical),
    pk_len_or_inline: pk_len.to_le_bytes(),
    val_len: U32::new(val_len),
    txn_id: U64::new(rec.txn_id),
    start_ms: U64::new(rec.start_ts.physical_ms),
    expire_ms: U64::new(rec.expire_ms),
  };
  encode_intent_bytes(&hdr, &ext_bytes, &rec.primary_key, op_val)
}

type ParsedIntentRaw<'a> = (
  &'a IntentWireHdr,
  &'a [u8],
  &'a [u8],
  bool,
  u64,
  Option<AsyncCommitSpec>,
);

fn validate_and_parse_intent_raw(raw: &[u8]) -> KvResult<ParsedIntentRaw<'_>> {
  let (hdr, mut rest) = IntentWireHdr::ref_from_prefix(raw)
    .map_err(|_| KvErr::Internal(Box::from("corrupt 2pc intent record")))?;
  if hdr.magic != INTENT_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent magic")));
  }
  if (hdr.op_flags & !INTENT_OP_FLAGS_KNOWN_MASK) != 0 {
    return Err(KvErr::Internal(Box::from("corrupt 2pc intent flags")));
  }
  let op_tag = hdr.op_flags & OP_MASK;
  let pk_in_txn = (hdr.op_flags & FLAG_PK_IN_TXN) != 0;
  let inline_val = (hdr.op_flags & FLAG_INLINE_VAL) != 0;
  let has_ext = (hdr.op_flags & FLAG_INTENT_EXT) != 0;
  let start_ts = HlcTs::new(hdr.start_ms.get(), hdr.start_log.get());
  let (txn_source, async_commit) = if has_ext {
    if hdr.txn_source != 0 {
      return corrupt("corrupt 2pc intent non-canonical txn_source");
    }
    let incompat_flags = take_var_u64(&mut rest, "2pc intent incompat_flags")?;
    if (incompat_flags & !INTENT_INCOMPAT_KNOWN_MASK) != 0 {
      return corrupt("unsupported 2pc intent incompat_flags");
    }
    let compat_flags = take_var_u64(&mut rest, "2pc intent compat_flags")?;
    if incompat_flags == 0 && compat_flags == 0 {
      return corrupt("corrupt 2pc intent empty ext section");
    }
    let txn_source = if (incompat_flags & INTENT_INCOMPAT_TXN_SOURCE) != 0 {
      let src = take_var_u64(&mut rest, "2pc intent txn_source")?;
      if src == 0
        || (incompat_flags == INTENT_INCOMPAT_TXN_SOURCE && compat_flags == 0 && src < 256)
      {
        return corrupt("corrupt 2pc intent non-canonical txn_source");
      }
      src
    } else {
      0
    };
    let async_commit = if (incompat_flags & INTENT_INCOMPAT_ASYNC_COMMIT) != 0 {
      Some(decode_async_commit(&mut rest, start_ts)?)
    } else {
      None
    };
    (txn_source, async_commit)
  } else {
    (u64::from(hdr.txn_source), None)
  };
  let val_len = hdr.val_len.get() as usize;
  let (pk_slice, val_slice): (&[u8], &[u8]) = if inline_val {
    if !pk_in_txn
      || op_tag != OP_PUT
      || val_len > INLINE_SHORT_VAL_MAX
      || !rest.is_empty()
      || hdr.pk_len_or_inline[val_len..].iter().any(|&b| b != 0)
    {
      return Err(KvErr::Internal(Box::from("corrupt 2pc intent inline")));
    }
    (&[], &hdr.pk_len_or_inline[..val_len])
  } else {
    if pk_in_txn && op_tag == OP_PUT && val_len <= INLINE_SHORT_VAL_MAX {
      return Err(KvErr::Internal(Box::from(
        "corrupt 2pc intent non-canonical inline",
      )));
    }
    let pk_len = u32::from_le_bytes(hdr.pk_len_or_inline) as usize;
    if pk_in_txn && pk_len != 0 {
      return Err(KvErr::Internal(Box::from("corrupt 2pc intent flags")));
    }
    let expected_tail = pk_len
      .checked_add(val_len)
      .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc intent length")))?;
    if rest.len() != expected_tail {
      return Err(KvErr::Internal(Box::from("corrupt 2pc intent record")));
    }
    rest.split_at(pk_len)
  };
  match op_tag {
    OP_LOCK_ONLY | OP_DELETE if val_slice.is_empty() => {}
    OP_PUT => {}
    _ => return Err(KvErr::Internal(Box::from("corrupt 2pc intent op"))),
  }
  Ok((
    hdr,
    pk_slice,
    val_slice,
    pk_in_txn,
    txn_source,
    async_commit,
  ))
}

pub(crate) fn decode_intent_start_ts(raw: &[u8]) -> KvResult<HlcTs> {
  let (hdr, ..) = validate_and_parse_intent_raw(raw)?;
  Ok(HlcTs::new(hdr.start_ms.get(), hdr.start_log.get()))
}

pub(crate) fn decode_intent_record_with_flag(raw: &[u8]) -> KvResult<(IntentRecord, bool)> {
  let (hdr, pk_slice, val_slice, pk_in_txn, txn_source, async_commit) =
    validate_and_parse_intent_raw(raw)?;
  let op_tag = hdr.op_flags & OP_MASK;
  let op = match op_tag {
    OP_LOCK_ONLY => IntentOp::LockOnly,
    OP_PUT => IntentOp::Put(val_slice.to_vec()),
    OP_DELETE => IntentOp::Delete,
    _ => return Err(KvErr::Internal(Box::from("corrupt 2pc intent op"))),
  };
  Ok((
    IntentRecord {
      txn_id: hdr.txn_id.get(),
      start_ts: HlcTs::new(hdr.start_ms.get(), hdr.start_log.get()),
      primary_key: pk_slice.to_vec(),
      op,
      txn_source,
      expire_ms: hdr.expire_ms.get(),
      async_commit,
    },
    pk_in_txn,
  ))
}

/// Decodes an [`IntentRecord`] from fixed-header WAL/LSM storage bytes.
pub fn decode_intent_record(raw: &[u8]) -> KvResult<IntentRecord> {
  decode_intent_record_with_flag(raw).map(|(rec, _)| rec)
}

/// Encodes a [`TxnRecord`] into a deterministic fixed-header layout with `icode::varint` key lengths.
pub fn encode_txn_record(rec: &TxnRecord) -> KvResult<Vec<u8>> {
  if matches!(rec.decision, TxnDecision::Pending) && rec.key_li.is_empty() {
    return Err(KvErr::Internal(Box::from(
      "pending 2pc txn record requires non-empty key_li",
    )));
  }
  if rec.key_li.windows(2).any(|pair| pair[0] >= pair[1]) {
    return Err(KvErr::Internal(Box::from(
      "2pc txn key_li must be strictly sorted and unique",
    )));
  }
  let (dec_tag, commit_ts_opt, commit_ms, commit_log) = match rec.decision {
    TxnDecision::Pending => (DEC_PENDING, None, 0_u64, 0_u32),
    TxnDecision::Committed { commit_ts } => {
      if commit_ts <= rec.start_ts {
        return Err(KvErr::Internal(Box::from(
          "2pc committed txn commit_ts must exceed start_ts",
        )));
      }
      (
        DEC_COMMITTED,
        Some(commit_ts),
        commit_ts.physical_ms,
        commit_ts.logical,
      )
    }
    TxnDecision::Aborted => (DEC_ABORTED, None, 0, 0),
  };
  let mut ext_bytes = Vec::new();
  let ext_flag = if let Some(spec) = &rec.async_commit {
    validate_async_commit(spec, rec.start_ts, commit_ts_opt)?;
    push_var_u64(&mut ext_bytes, TXN_INCOMPAT_ASYNC_COMMIT);
    push_var_u64(&mut ext_bytes, 0);
    push_async_commit(&mut ext_bytes, spec)?;
    TXN_FLAG_EXT
  } else {
    0
  };
  let pk_len = checked_u32(rec.primary_key.len(), "txn primary_key")?;
  let key_cnt = checked_u32(rec.key_li.len(), "txn key_cnt")?;
  let mut keys_bytes = 0_usize;
  for k in &rec.key_li {
    let k_len = checked_u32(k.len(), "txn key entry")?;
    keys_bytes = keys_bytes.saturating_add(varint_len(u64::from(k_len)) + k.len());
  }
  let mut out =
    Vec::with_capacity(TXN_HDR_LEN + ext_bytes.len() + rec.primary_key.len() + keys_bytes);
  let hdr = TxnWireHdr {
    magic: TXN_MAGIC,
    is_primary: u8::from(rec.is_primary) | ext_flag,
    dec_tag,
    start_log: U32::new(rec.start_ts.logical),
    commit_log: U32::new(commit_log),
    pk_len: U32::new(pk_len),
    key_cnt: U32::new(key_cnt),
    txn_id: U64::new(rec.txn_id),
    start_ms: U64::new(rec.start_ts.physical_ms),
    commit_ms: U64::new(commit_ms),
  };
  out.extend_from_slice(hdr.as_bytes());
  out.extend_from_slice(&ext_bytes);
  out.extend_from_slice(&rec.primary_key);
  for k in &rec.key_li {
    push_var_u64(&mut out, k.len() as u64);
    out.extend_from_slice(k);
  }
  Ok(out)
}

/// Decodes a [`TxnRecord`] from fixed-header WAL/LSM storage bytes.
pub fn decode_txn_record(raw: &[u8]) -> KvResult<TxnRecord> {
  let (hdr, mut rest) = TxnWireHdr::ref_from_prefix(raw)
    .map_err(|_| KvErr::Internal(Box::from("corrupt 2pc txn record")))?;
  if hdr.magic != TXN_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn magic")));
  }
  if (hdr.is_primary & !TXN_FLAGS_KNOWN_MASK) != 0 {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn is_primary")));
  }
  let is_primary = (hdr.is_primary & TXN_FLAG_PRIMARY) != 0;
  let has_ext = (hdr.is_primary & TXN_FLAG_EXT) != 0;
  let start_ts = HlcTs::new(hdr.start_ms.get(), hdr.start_log.get());
  let commit_ms = hdr.commit_ms.get();
  let commit_log = hdr.commit_log.get();
  let decision = match hdr.dec_tag {
    DEC_PENDING => {
      if commit_ms != 0 || commit_log != 0 {
        return Err(KvErr::Internal(Box::from("corrupt 2pc pending commit_ts")));
      }
      TxnDecision::Pending
    }
    DEC_COMMITTED => {
      let commit_ts = HlcTs::new(commit_ms, commit_log);
      if commit_ts <= start_ts {
        return Err(KvErr::Internal(Box::from(
          "corrupt 2pc committed timestamp order",
        )));
      }
      TxnDecision::Committed { commit_ts }
    }
    DEC_ABORTED => {
      if commit_ms != 0 || commit_log != 0 {
        return Err(KvErr::Internal(Box::from("corrupt 2pc aborted commit_ts")));
      }
      TxnDecision::Aborted
    }
    _ => return Err(KvErr::Internal(Box::from("corrupt 2pc txn decision"))),
  };
  let async_commit = if has_ext {
    let incompat_flags = take_var_u64(&mut rest, "2pc txn incompat_flags")?;
    if (incompat_flags & !TXN_INCOMPAT_KNOWN_MASK) != 0 {
      return corrupt("unsupported 2pc txn incompat_flags");
    }
    let compat_flags = take_var_u64(&mut rest, "2pc txn compat_flags")?;
    if incompat_flags == 0 && compat_flags == 0 {
      return corrupt("corrupt 2pc txn empty ext section");
    }
    if (incompat_flags & TXN_INCOMPAT_ASYNC_COMMIT) != 0 {
      let spec = decode_async_commit(&mut rest, start_ts)?;
      if let TxnDecision::Committed { commit_ts } = decision
        && commit_ts < spec.min_commit_ts
      {
        return corrupt("corrupt 2pc txn commit_ts precedes async min_commit_ts");
      }
      Some(spec)
    } else {
      None
    }
  } else {
    None
  };
  let pk_len = hdr.pk_len.get() as usize;
  let (primary_bytes, mut rem) = rest
    .split_at_checked(pk_len)
    .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc txn primary_key length")))?;
  let primary_key = primary_bytes.to_vec();
  let key_cnt = hdr.key_cnt.get() as usize;
  if matches!(decision, TxnDecision::Pending) && key_cnt == 0 {
    return corrupt("corrupt 2pc pending key_cnt");
  }
  let key_li = decode_sorted_var_keys(&mut rem, key_cnt, "2pc txn key")?;
  if !rem.is_empty() {
    return corrupt("corrupt 2pc txn trailing bytes");
  }
  Ok(TxnRecord {
    txn_id: hdr.txn_id.get(),
    start_ts,
    primary_key,
    is_primary,
    decision,
    key_li,
    async_commit,
  })
}

/// Encodes a [`TxnTrackRecord`] into a deterministic fixed-header layout.
pub fn encode_txn_track(rec: &TxnTrackRecord) -> KvResult<Vec<u8>> {
  if rec
    .pending_shard_li
    .windows(2)
    .any(|pair| pair[0] >= pair[1])
  {
    return Err(KvErr::Internal(Box::from(
      "2pc txn track shard list must be strictly sorted",
    )));
  }
  let shard_cnt = checked_u32(rec.pending_shard_li.len(), "txn track shard_cnt")?;
  let total = rec
    .pending_shard_li
    .len()
    .checked_mul(8)
    .and_then(|n| TRACK_HDR_LEN.checked_add(n))
    .ok_or_else(|| KvErr::Internal(Box::from("txn track record exceeds usize::MAX")))?;
  let mut out = Vec::with_capacity(total);
  let hdr = TrackWireHdr {
    magic: TRACK_MAGIC,
    shard_cnt: U32::new(shard_cnt),
    start_log: U32::new(rec.start_ts.logical),
    txn_id: U64::new(rec.txn_id),
    start_ms: U64::new(rec.start_ts.physical_ms),
    min_wal_seq: U64::new(rec.min_wal_seq),
  };
  out.extend_from_slice(hdr.as_bytes());
  for &shard_id in &rec.pending_shard_li {
    out.extend_from_slice(&shard_id.to_le_bytes());
  }
  Ok(out)
}

/// Decodes a [`TxnTrackRecord`] from fixed-header WAL/LSM storage bytes.
pub fn decode_txn_track(raw: &[u8]) -> KvResult<TxnTrackRecord> {
  let (hdr, rest) = TrackWireHdr::ref_from_prefix(raw)
    .map_err(|_| KvErr::Internal(Box::from("corrupt 2pc txn track record")))?;
  if hdr.magic != TRACK_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn track magic")));
  }
  let shard_cnt = hdr.shard_cnt.get() as usize;
  let expected_tail = shard_cnt
    .checked_mul(8)
    .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc txn track shard count")))?;
  if rest.len() != expected_tail {
    return Err(KvErr::Internal(Box::from(
      "corrupt 2pc txn track shard payload",
    )));
  }
  let mut pending_shard_li: Vec<u64> = Vec::with_capacity(shard_cnt);
  let (chunks, _) = rest.as_chunks::<8>();
  for chunk in chunks {
    let sid = u64::from_le_bytes(*chunk);
    if pending_shard_li.last().is_some_and(|&prev| prev >= sid) {
      return Err(KvErr::Internal(Box::from(
        "corrupt 2pc txn track shard order",
      )));
    }
    pending_shard_li.push(sid);
  }
  Ok(TxnTrackRecord {
    txn_id: hdr.txn_id.get(),
    start_ts: HlcTs::new(hdr.start_ms.get(), hdr.start_log.get()),
    min_wal_seq: hdr.min_wal_seq.get(),
    pending_shard_li,
  })
}

/// Encodes a [`TxnCleanupFloor`] into a deterministic fixed-header layout.
pub fn encode_txn_cleanup_floor(floor: &TxnCleanupFloor) -> KvResult<Vec<u8>> {
  let hdr = FloorWireHdr {
    magic: FLOOR_MAGIC,
    safe_log: U32::new(floor.safe_ts.logical),
    safe_ms: U64::new(floor.safe_ts.physical_ms),
    absorbed_seq: U64::new(floor.absorbed_seq),
    reclaimed_cnt: U64::new(floor.reclaimed_cnt),
  };
  Ok(hdr.as_bytes().to_vec())
}

/// Decodes a [`TxnCleanupFloor`] from fixed-header WAL/LSM storage bytes.
pub fn decode_txn_cleanup_floor(raw: &[u8]) -> KvResult<TxnCleanupFloor> {
  let hdr = FloorWireHdr::ref_from_bytes(raw)
    .map_err(|_| KvErr::Internal(Box::from("corrupt 2pc txn floor record")))?;
  if hdr.magic != FLOOR_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn floor magic")));
  }
  Ok(TxnCleanupFloor {
    safe_ts: HlcTs::new(hdr.safe_ms.get(), hdr.safe_log.get()),
    absorbed_seq: hdr.absorbed_seq.get(),
    reclaimed_cnt: hdr.reclaimed_cnt.get(),
  })
}

//! `icode` wire messages and structured `StaleEpoch` hint encoding for shard KV and 2PC RPC.

#[cfg(feature = "server")]
use anydb_spi_kv::KeyVersion;
use anydb_spi_kv::{WriteCond, WriteOp};
use hlc_clock::HlcTs;

pub use crate::proto_err::{
  ERR_ALREADY_EXISTS, ERR_CDC_CURSOR_EXPIRED, ERR_CONFLICT, ERR_INTERNAL, ERR_INVALID_RANGE,
  ERR_KEY_LOCKED, ERR_KEY_NOT_FOUND, ERR_KEY_TOO_LARGE, ERR_LOCK_TIMEOUT, ERR_NOT_HELD,
  ERR_NOT_OWNER, ERR_SNAPSHOT_TOO_OLD, ERR_STALE_EPOCH, ERR_UNAVAILABLE, ERR_UNDETERMINED,
  ERR_VERSION_MISMATCH, KvRpcErr, decode_err, encode_err, map_kv_to_rpc_err,
};

/// Current wire protocol version for KV RPCs (one-shot upgrade, no legacy fallback).
pub const KV_WIRE_VERSION: u16 = 6;

/// Maximum keys admitted in a single-shard `BatchGet` or `BatchGetLeased` request.
pub const MAX_BATCH_GET_KEYS: usize = 4096;

/// Maximum logical rows admitted in a single-shard `txn_scan` / `txn_scan_leased` response.
pub const MAX_TXN_SCAN_LIMIT: usize = 4096;

/// Maximum response byte budget (4 MiB, accounting for conservative framing overhead)
/// for a single-shard `txn_scan` / `txn_scan_leased` reply.
pub const MAX_TXN_SCAN_BYTES: usize = 4 * 1024 * 1024;

/// Conservative fixed wire header overhead reserved when budgeting `KvTxnScanResp`.
#[cfg(feature = "server")]
pub(crate) const SCAN_RESP_HEADER_OVERHEAD_BYTES: usize = 64;

/// Conservative per-item wire overhead reserved when budgeting `KvScanItem`.
#[cfg(feature = "server")]
pub(crate) const SCAN_ITEM_OVERHEAD_BYTES: usize = 16;

/// Validates that a single-shard `BatchGet` or `BatchGetLeased` key count fits [`MAX_BATCH_GET_KEYS`].
pub fn validate_batch_get_len(len: usize) -> Result<(), KvRpcErr> {
  if len > MAX_BATCH_GET_KEYS {
    return Err(KvRpcErr::Internal(
      format!("batch_get key count {len} exceeds limit {MAX_BATCH_GET_KEYS}").into(),
    ));
  }
  Ok(())
}

/// Service identifier for shard KV internal RPCs.
pub const SVC_KV: u32 = 0x20;
/// `get(shard, epoch, key) -> Option<val>`.
pub const M_GET: u32 = 1;
/// `put(shard, epoch, key, val) -> ()`.
pub const M_PUT: u32 = 2;
/// `delete(shard, epoch, key) -> ()`.
pub const M_DELETE: u32 = 3;
/// `scan(shard, epoch, start, end, reverse, limit) -> Vec<(key, val)>`.
pub const M_SCAN: u32 = 4;
/// `query_idem(idem_key) -> KvIdemQueryResp`.
pub const M_QUERY_IDEM: u32 = 5;
/// `txn_prepare(shard, epoch, ...) -> KvTxnPrepareResp`.
pub const M_TXN_PREPARE: u32 = 6;
/// `txn_commit(shard, epoch, ...) -> KvTxnCommitResp`.
pub const M_TXN_COMMIT: u32 = 7;
/// `txn_abort(shard, epoch, ...) -> KvAck`.
pub const M_TXN_ABORT: u32 = 8;
/// `txn_status(shard, epoch, ...) -> KvTxnStatusResp`.
pub const M_TXN_STATUS: u32 = 9;
/// `txn_unlock(shard, epoch, ...) -> KvAck`.
pub const M_TXN_UNLOCK: u32 = 10;
/// `txn_get(shard, epoch, key, read_ts) -> KvTxnGetResp`.
pub const M_TXN_GET: u32 = 11;
/// `txn_scan(shard, epoch, start, end, reverse, limit, read_ts) -> KvTxnScanResp`.
pub const M_TXN_SCAN: u32 = 12;
/// `txn_lock(shard, epoch, ...) -> KvTxnLockResp`.
pub const M_TXN_LOCK: u32 = 13;
/// `txn_unlock_pess(shard, epoch, ...) -> KvAck`.
pub const M_TXN_UNLOCK_PESS: u32 = 14;
/// `txn_delete_range(shard, epoch, ...) -> KvTxnDeleteRangeResp`.
pub const M_TXN_DELETE_RANGE: u32 = 15;
/// `poll_cdc(shard, epoch, cursor, limit) -> KvPollCdcResp`.
pub const M_POLL_CDC: u32 = 16;
/// `reader_register(shard, epoch, req) -> KvReaderLease`.
pub const M_READER_REGISTER: u32 = 17;
/// `reader_renew(shard, epoch, req) -> KvReaderLease`.
pub const M_READER_RENEW: u32 = 18;
/// `reader_release(shard, epoch, req) -> KvAck`.
pub const M_READER_RELEASE: u32 = 19;
/// `txn_get_leased(shard, epoch, req) -> KvTxnGetResp`.
pub const M_TXN_GET_LEASED: u32 = 20;
/// `txn_scan_leased(shard, epoch, req) -> KvTxnScanResp`.
pub const M_TXN_SCAN_LEASED: u32 = 21;
/// `txn_register_shards(shard, epoch, req) -> KvAck`.
pub const M_TXN_REGISTER_SHARDS: u32 = 22;
/// `txn_confirm_shards(shard, epoch, req) -> KvTxnConfirmShardsResp`.
pub const M_TXN_CONFIRM_SHARDS: u32 = 23;
/// `txn_cleanup(shard, epoch, req) -> KvTxnCleanupResp`.
pub const M_TXN_CLEANUP: u32 = 24;
/// `txn_batch_get(shard, epoch, read_ts, key_li) -> KvTxnBatchGetResp`.
pub const M_TXN_BATCH_GET: u32 = 25;
/// `txn_batch_get_leased(shard, epoch, lease, key_li) -> KvTxnBatchGetLeasedResp`.
pub const M_TXN_BATCH_GET_LEASED: u32 = 26;
/// `reader_report_safe(shard, epoch, req) -> KvMemberSafeReportResp`.
pub const M_READER_REPORT_SAFE: u32 = 27;
/// `txn_multi_batch_get(wire_ver, read_ts, shard_li) -> KvTxnMultiBatchGetResp`.
pub const M_TXN_MULTI_BATCH_GET: u32 = 28;

/// Idempotency state: unknown or expired.
pub const IDEM_UNKNOWN: u8 = 0;
/// Idempotency state: first attempt currently executing.
pub const IDEM_IN_FLIGHT: u8 = 1;
/// Idempotency state: committed with success.
pub const IDEM_DONE_OK: u8 = 2;
/// Idempotency state: committed with deterministic error.
pub const IDEM_DONE_ERR: u8 = 3;

/// Transaction status wire code: unknown.
pub const TXN_STATUS_UNKNOWN: u8 = 0;
/// Transaction status wire code: pending.
pub const TXN_STATUS_PENDING: u8 = 1;
/// Transaction status wire code: committed.
pub const TXN_STATUS_COMMITTED: u8 = 2;
/// Transaction status wire code: aborted.
pub const TXN_STATUS_ABORTED: u8 = 3;

/// Decision hint wire code: none.
pub const TXN_DECISION_NONE: u8 = 0;
/// Decision hint wire code: pending.
pub const TXN_DECISION_PENDING: u8 = 1;
/// Decision hint wire code: committed.
pub const TXN_DECISION_COMMITTED: u8 = 2;
/// Decision hint wire code: aborted.
pub const TXN_DECISION_ABORTED: u8 = 3;

/// `KvTxnGetResp` state: no conflicting intent; read result returned.
pub const TXN_GET_OK: u8 = 0;
/// `KvTxnGetResp` state: blocked by active intent at `start_ts <= read_ts`.
pub const TXN_GET_LOCKED: u8 = 1;

/// `KvTxnScanResp` state: no conflicting intent; snapshot rows returned.
pub const TXN_SCAN_OK: u8 = 0;
/// `KvTxnScanResp` state: blocked by active intent at `start_ts <= read_ts`.
pub const TXN_SCAN_LOCKED: u8 = 1;

/// Pessimistic lock mode code: exclusive.
pub const LOCK_MODE_EXCLUSIVE: u8 = 0;
/// Pessimistic lock mode code: shared.
pub const LOCK_MODE_SHARED: u8 = 1;

/// Pessimistic lock wait policy code: block until deadline.
pub const LOCK_WAIT_BLOCK: u8 = 0;
/// Pessimistic lock wait policy code: fail immediately with `KeyLocked`.
pub const LOCK_WAIT_NO_WAIT: u8 = 1;

/// Confirmation status: some participant shards still await confirmation.
pub const CONFIRM_PENDING_OTHERS: u8 = 0;
/// Confirmation status: every participant shard confirmed resolution.
pub const CONFIRM_ALL_CONFIRMED: u8 = 1;
/// Confirmation status: transaction metadata was already reclaimed.
pub const CONFIRM_ALREADY_CLEANED: u8 = 2;

/// Request message for `M_GET`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvGetReq {
  pub shard_id: u64,
  pub epoch: Option<u64>,
  pub key: Vec<u8>,
}

/// Response message for `M_GET`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvGetResp {
  pub found: bool,
  pub val: Vec<u8>,
}

/// Request message for `M_PUT`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvPutReq {
  pub shard_id: u64,
  pub epoch: Option<u64>,
  pub key: Vec<u8>,
  pub val: Vec<u8>,
}

/// Request message for `M_DELETE`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvDeleteReq {
  pub shard_id: u64,
  pub epoch: Option<u64>,
  pub key: Vec<u8>,
}

/// Request message for `M_SCAN`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvScanReq {
  pub shard_id: u64,
  pub epoch: Option<u64>,
  /// Inclusive lower bound.
  pub start: Vec<u8>,
  /// Exclusive upper bound (empty means unbounded).
  pub end: Vec<u8>,
  /// Scan descending when `true`.
  pub reverse: bool,
  /// Maximum items returned.
  pub limit: u32,
}

/// Single key/value entry inside [`KvScanResp`].
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvScanItem {
  pub key: Vec<u8>,
  pub val: Vec<u8>,
}

/// Response message for `M_SCAN`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvScanResp {
  pub item_li: Vec<KvScanItem>,
}

/// Empty acknowledgement payload for mutation RPCs.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvAck {
  pub ok: bool,
}

/// Request message for `M_QUERY_IDEM`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvIdemQueryReq {
  pub idem_key: u64,
}

/// Response message for `M_QUERY_IDEM`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvIdemQueryResp {
  /// Lifecycle state (`IDEM_UNKNOWN` / `IDEM_IN_FLIGHT` / `IDEM_DONE_OK` / `IDEM_DONE_ERR`).
  pub state: u8,
  /// Status code when `state == IDEM_DONE_ERR`.
  pub err_code: u16,
  /// Error detail when `state == IDEM_DONE_ERR`.
  pub err_msg: String,
}

/// Single key mutation item inside [`KvTxnPrepareReq`].
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnPrepareItem {
  /// User key bytes.
  pub key: Vec<u8>,
  /// Operation kind (`1 = Put`, `2 = Delete`).
  pub op_kind: u8,
  /// Value bytes (`Put`) or empty (`Delete`).
  pub val: Vec<u8>,
  /// Precondition kind (`0 = None`, `1 = IfAbsent`, `2 = IfPresent`, `3 = IfVersion`).
  pub cond_kind: u8,
  /// Expected physical ms when `cond_kind == 3`.
  pub cond_ms: u64,
  /// Expected logical counter when `cond_kind == 3`.
  pub cond_log: u32,
  /// Low-byte CDC anti-loop origin tag.
  pub txn_source: u8,
  /// Effective conflict timestamp physical ms.
  pub conflict_ms: u64,
  /// Effective conflict timestamp logical counter.
  pub conflict_log: u32,
}

impl KvTxnPrepareItem {
  /// Builds one wire prepare item directly from write parts.
  #[must_use]
  pub fn from_parts(
    key: Vec<u8>,
    op: WriteOp,
    cond: WriteCond,
    txn_source: u8,
    conflict_ts: HlcTs,
  ) -> Self {
    let (op_kind, val) = match op {
      WriteOp::Put(v) => (1_u8, v),
      WriteOp::Delete => (2_u8, Vec::new()),
    };
    let (cond_kind, cond_ms, cond_log) = match cond {
      WriteCond::None => (0_u8, 0, 0),
      WriteCond::IfAbsent => (1_u8, 0, 0),
      WriteCond::IfPresent => (2_u8, 0, 0),
      WriteCond::IfVersion(v) => (3_u8, v.get().physical_ms, v.get().logical),
    };
    Self {
      key,
      op_kind,
      val,
      cond_kind,
      cond_ms,
      cond_log,
      txn_source,
      conflict_ms: conflict_ts.physical_ms,
      conflict_log: conflict_ts.logical,
    }
  }

  /// Converts into `anydb_kv_txn::PrepareItem`.
  #[cfg(feature = "server")]
  pub fn into_prepare_item(self) -> Result<anydb_kv_txn::PrepareItem, KvRpcErr> {
    let op = match self.op_kind {
      1 => WriteOp::Put(self.val),
      2 => WriteOp::Delete,
      _ => return Err(KvRpcErr::Internal("invalid prepare op kind".into())),
    };
    let cond = match self.cond_kind {
      0 => WriteCond::None,
      1 => WriteCond::IfAbsent,
      2 => WriteCond::IfPresent,
      3 => WriteCond::IfVersion(KeyVersion::new(HlcTs::new(self.cond_ms, self.cond_log))),
      _ => return Err(KvRpcErr::Internal("invalid prepare cond kind".into())),
    };
    Ok(anydb_kv_txn::PrepareItem {
      key: self.key,
      op,
      cond,
      txn_source: self.txn_source,
      conflict_ts: HlcTs::new(self.conflict_ms, self.conflict_log),
    })
  }
}

/// Request message for `M_TXN_PREPARE`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnPrepareReq {
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp physical ms.
  pub start_ms: u64,
  /// Transaction start timestamp logical counter.
  pub start_log: u32,
  /// Primary key bytes.
  pub primary_key: Vec<u8>,
  /// Whether this shard hosts `primary_key`.
  pub is_primary: bool,
  /// Lock time-to-live in milliseconds anchored on participant HLC clock.
  pub lock_ttl_ms: u64,
  /// Prewrite mutations.
  pub item_li: Vec<KvTxnPrepareItem>,
}

/// Response message for `M_TXN_PREPARE`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnPrepareResp {
  /// Observed remote HLC physical ms strictly exceeding `start_ts`.
  pub observed_ms: u64,
  /// Observed remote HLC logical counter.
  pub observed_log: u32,
}

/// Request message for `M_TXN_COMMIT`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnCommitReq {
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp physical ms.
  pub start_ms: u64,
  /// Transaction start timestamp logical counter.
  pub start_log: u32,
  /// Commit timestamp physical ms.
  pub commit_ms: u64,
  /// Commit timestamp logical counter.
  pub commit_log: u32,
}

/// Response message for `M_TXN_COMMIT`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnCommitResp {
  /// Committed HLC physical ms.
  pub commit_ms: u64,
  /// Committed HLC logical counter.
  pub commit_log: u32,
}

/// Request message for `M_TXN_ABORT`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnAbortReq {
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp physical ms.
  pub start_ms: u64,
  /// Transaction start timestamp logical counter.
  pub start_log: u32,
  /// Primary key bytes.
  pub primary_key: Vec<u8>,
}

/// Request message for `M_TXN_STATUS`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnStatusReq {
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp physical ms.
  pub start_ms: u64,
  /// Transaction start timestamp logical counter.
  pub start_log: u32,
}

/// Response message for `M_TXN_STATUS`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnStatusResp {
  /// Status tag (`TXN_STATUS_*`).
  pub status: u8,
  /// Commit timestamp physical ms when `Committed`.
  pub commit_ms: u64,
  /// Commit timestamp logical counter when `Committed`.
  pub commit_log: u32,
  /// Lock expiration deadline in HLC physical ms when `Pending`.
  pub expire_ms: u64,
  /// Primary shard's authoritative current HLC physical ms for expiration comparison.
  pub hlc_now_ms: u64,
  /// Primary key bytes when `Pending`.
  pub primary_key: Vec<u8>,
}

/// Request message for `M_TXN_UNLOCK`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnUnlockReq {
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp physical ms.
  pub start_ms: u64,
  /// Transaction start timestamp logical counter.
  pub start_log: u32,
  /// Keys to resolve on this shard.
  pub key_li: Vec<Vec<u8>>,
  /// Decision hint tag (`TXN_DECISION_*`).
  pub decision_kind: u8,
  /// Commit timestamp physical ms when `decision_kind == TXN_DECISION_COMMITTED`.
  pub commit_ms: u64,
  /// Commit timestamp logical counter when `decision_kind == TXN_DECISION_COMMITTED`.
  pub commit_log: u32,
}

/// Request message for `M_TXN_GET`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnGetReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Key bytes.
  pub key: Vec<u8>,
  /// Reader snapshot physical ms.
  pub read_ms: u64,
  /// Reader snapshot logical counter.
  pub read_log: u32,
}

/// Response message for `M_TXN_GET`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnGetResp {
  /// `TXN_GET_OK` or `TXN_GET_LOCKED`.
  pub state: u8,
  /// `true` when value is present (`state == TXN_GET_OK`).
  pub found: bool,
  /// Value bytes (`state == TXN_GET_OK && found`).
  pub val: Vec<u8>,
  /// Committed value HLC physical ms (`state == TXN_GET_OK && found`).
  pub ver_ms: u64,
  /// Committed value HLC logical counter (`state == TXN_GET_OK && found`).
  pub ver_log: u32,
  /// Holding transaction id (`state == TXN_GET_LOCKED`).
  pub lock_txn_id: u64,
  /// Holding transaction start timestamp physical ms (`state == TXN_GET_LOCKED`).
  pub lock_start_ms: u64,
  /// Holding transaction start timestamp logical counter (`state == TXN_GET_LOCKED`).
  pub lock_start_log: u32,
  /// Holding transaction primary key (`state == TXN_GET_LOCKED`).
  pub lock_primary: Vec<u8>,
  /// Lock expiration deadline in ms (`state == TXN_GET_LOCKED`).
  pub lock_expire_ms: u64,
}

/// Single unlocked key outcome inside [`KvTxnBatchGetResp`].
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnBatchGetItem {
  /// Index of the key in the request key list.
  pub idx: u32,
  /// `true` when a visible value exists.
  pub found: bool,
  /// Value bytes when `found` is `true`.
  pub val: Vec<u8>,
  /// Committed value HLC physical ms when `found` is `true`.
  pub ver_ms: u64,
  /// Committed value HLC logical counter when `found` is `true`.
  pub ver_log: u32,
}

/// Conflicting intent metadata for one blocked key inside [`KvTxnBatchGetResp`].
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnBatchGetLock {
  /// Index of the key in the request key list.
  pub idx: u32,
  /// Conflicting key bytes.
  pub key: Vec<u8>,
  /// Holding transaction id.
  pub txn_id: u64,
  /// Holding transaction start timestamp physical ms.
  pub start_ms: u64,
  /// Holding transaction start timestamp logical counter.
  pub start_log: u32,
  /// Holding transaction primary key.
  pub primary_key: Vec<u8>,
  /// Lock expiration deadline in ms.
  pub expire_ms: u64,
}

/// Request message for `M_TXN_BATCH_GET`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnBatchGetReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Reader snapshot physical ms.
  pub read_ms: u64,
  /// Reader snapshot logical counter.
  pub read_log: u32,
  /// Key bytes in request slot order.
  pub key_li: Vec<Vec<u8>>,
}

/// Response message for `M_TXN_BATCH_GET`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnBatchGetResp {
  /// Unlocked key outcomes indexed by request slot.
  pub item_li: Vec<KvTxnBatchGetItem>,
  /// Blocked keys with lock metadata indexed by request slot.
  pub lock_li: Vec<KvTxnBatchGetLock>,
}

/// Single-shard sub-request inside [`KvTxnMultiBatchGetReq`].
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnShardBatchGet {
  pub shard_id: u64,
  pub epoch: Option<u64>,
  pub key_li: Vec<Vec<u8>>,
}

/// Request message for `M_TXN_MULTI_BATCH_GET` batching shards on one owner node.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnMultiBatchGetReq {
  pub wire_ver: u16,
  pub read_ms: u64,
  pub read_log: u32,
  pub shard_li: Vec<KvTxnShardBatchGet>,
}

/// Per-shard outcome inside [`KvTxnMultiBatchGetResp`]; `err_code == 0` denotes success.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnShardBatchGetResp {
  pub shard_id: u64,
  pub err_code: u16,
  pub err_msg: String,
  pub item_li: Vec<KvTxnBatchGetItem>,
  pub lock_li: Vec<KvTxnBatchGetLock>,
}

/// Response message for `M_TXN_MULTI_BATCH_GET`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnMultiBatchGetResp {
  pub shard_li: Vec<KvTxnShardBatchGetResp>,
}

/// Request message for `M_TXN_SCAN`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnScanReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Inclusive lower bound.
  pub start: Vec<u8>,
  /// Exclusive upper bound (empty means unbounded).
  pub end: Vec<u8>,
  /// Scan descending when `true`.
  pub reverse: bool,
  /// Return visible keys with empty values so delete paths never materialize values.
  pub key_only: bool,
  /// Maximum logical rows returned.
  pub limit: u32,
  /// Reader snapshot physical ms.
  pub read_ms: u64,
  /// Reader snapshot logical counter.
  pub read_log: u32,
}

/// Response message for `M_TXN_SCAN`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnScanResp {
  /// `TXN_SCAN_OK` or `TXN_SCAN_LOCKED`.
  pub state: u8,
  /// Logical visible key/value rows (`state == TXN_SCAN_OK`).
  pub item_li: Vec<KvScanItem>,
  /// `true` when additional logical rows exist beyond `limit`.
  pub has_more: bool,
  /// Conflicting intent key (`state == TXN_SCAN_LOCKED`).
  pub lock_key: Vec<u8>,
  /// Holding transaction id (`state == TXN_SCAN_LOCKED`).
  pub lock_txn_id: u64,
  /// Holding transaction start timestamp physical ms (`state == TXN_SCAN_LOCKED`).
  pub lock_start_ms: u64,
  /// Holding transaction start timestamp logical counter (`state == TXN_SCAN_LOCKED`).
  pub lock_start_log: u32,
  /// Holding transaction primary key (`state == TXN_SCAN_LOCKED`).
  pub lock_primary: Vec<u8>,
  /// Lock expiration deadline in ms (`state == TXN_SCAN_LOCKED`).
  pub lock_expire_ms: u64,
}

/// Request message for `M_TXN_LOCK`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnLockReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Transaction identifier holding the locks.
  pub txn_id: u64,
  /// Keys to lock on this shard.
  pub key_li: Vec<Vec<u8>>,
  /// Primary key identifying this transaction.
  pub primary_key: Vec<u8>,
  /// Lock mode (`LOCK_MODE_EXCLUSIVE` or `LOCK_MODE_SHARED`).
  pub mode: u8,
  /// Contention wait policy (`LOCK_WAIT_BLOCK` or `LOCK_WAIT_NO_WAIT`).
  pub wait: u8,
  /// Lock lease TTL in milliseconds.
  pub lease_ttl_ms: u64,
}

/// Response message for `M_TXN_LOCK`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnLockResp {
  /// HLC physical ms at lock acquisition (used as `conflict_ts` at commit).
  pub lock_ms: u64,
  /// HLC logical counter at lock acquisition.
  pub lock_log: u32,
}

/// Request message for `M_TXN_UNLOCK_PESS`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnUnlockPessReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Transaction identifier releasing locks.
  pub txn_id: u64,
  /// Keys to unlock; empty releases all pessimistic locks held by `txn_id` on this shard.
  pub key_li: Vec<Vec<u8>>,
}

/// Request message for `M_TXN_DELETE_RANGE`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnDeleteRangeReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Inclusive lower bound.
  pub start: Vec<u8>,
  /// Exclusive upper bound (empty means unbounded).
  pub end: Vec<u8>,
  /// When `true`, validates shard fence and range lock conflicts without mutating.
  pub check_only: bool,
}

/// Response message for `M_TXN_DELETE_RANGE`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnDeleteRangeResp {
  /// Number of deleted keys (`0` when `check_only == true`).
  pub deleted: u64,
}

/// Request message for `M_TXN_REGISTER_SHARDS`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnRegisterShardsReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target primary shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp physical ms.
  pub start_ms: u64,
  /// Transaction start timestamp logical counter.
  pub start_log: u32,
  /// Secondary participant shard ids registered for later confirmation.
  pub shard_li: Vec<u64>,
}

/// Request message for `M_TXN_CONFIRM_SHARDS`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnConfirmShardsReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target primary shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp physical ms.
  pub start_ms: u64,
  /// Transaction start timestamp logical counter.
  pub start_log: u32,
  /// Secondary participant shard ids whose resolution is confirmed.
  pub confirmed_shard_li: Vec<u64>,
}

/// Response message for `M_TXN_CONFIRM_SHARDS`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnConfirmShardsResp {
  /// Confirmation status (`CONFIRM_*`).
  pub status: u8,
  /// Number of participant shards still awaiting confirmation.
  pub remaining_cnt: u32,
}

/// Request message for `M_TXN_CLEANUP`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnCleanupReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Terminal decisions at or below this timestamp are reclaimable.
  pub safe_ms: u64,
  /// Terminal decisions at or below this logical counter are reclaimable.
  pub safe_log: u32,
  /// Explicit absorbed WAL sequence; `None` uses the durable sequence.
  pub absorbed_seq: Option<u64>,
  /// Maximum records reclaimed in one batch; `0` uses the default batch size.
  pub batch_limit: u32,
}

/// Response message for `M_TXN_CLEANUP`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvTxnCleanupResp {
  /// Number of terminal transaction records reclaimed in this pass.
  pub cleaned_cnt: u32,
  /// Number of terminal records retained because confirmation or absorption is pending.
  pub retained_cnt: u32,
  /// Safe timestamp physical ms persisted in the cleanup floor.
  pub safe_ms: u64,
  /// Safe timestamp logical counter persisted in the cleanup floor.
  pub safe_log: u32,
  /// Whether another cleanup batch may have work remaining.
  pub has_more: bool,
}

//! `icode` wire messages and structured `StaleEpoch` hint encoding for shard KV and 2PC RPC.

#[cfg(feature = "server")]
use anydb_spi_kv::KeyVersion;
use anydb_spi_kv::{KvErr, WriteCond, WriteOp};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hlc_clock::HlcTs;
use thiserror::Error;

/// Current wire protocol version for KV RPCs (one-shot upgrade, no legacy fallback).
pub const KV_WIRE_VERSION: u16 = 2;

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

/// Idempotency state: unknown or expired.
pub const IDEM_UNKNOWN: u8 = 0;
/// Idempotency state: first attempt currently executing.
pub const IDEM_IN_FLIGHT: u8 = 1;
/// Idempotency state: committed with success.
pub const IDEM_DONE_OK: u8 = 2;
/// Idempotency state: committed with deterministic error.
pub const IDEM_DONE_ERR: u8 = 3;

/// Status code indicating a shard ownership epoch mismatch with optional `hint_owner`.
pub const ERR_STALE_EPOCH: u16 = 1;
/// Status code indicating the target shard is not hosted locally.
pub const ERR_NOT_HELD: u16 = 2;
/// Status code for generic internal KV RPC failures.
pub const ERR_INTERNAL: u16 = 3;
/// Status code indicating an active transaction lock conflict (`KeyLocked`).
pub const ERR_KEY_LOCKED: u16 = 4;
/// Status code indicating MVCC write-write or commit/abort conflict (`Conflict`).
pub const ERR_CONFLICT: u16 = 5;
/// Status code indicating `IfAbsent` precondition failure (`AlreadyExists`).
pub const ERR_ALREADY_EXISTS: u16 = 6;
/// Status code indicating missing key / `IfPresent` precondition failure (`KeyNotFound`).
pub const ERR_KEY_NOT_FOUND: u16 = 7;
/// Status code indicating `IfVersion` precondition failure (`VersionMismatch`).
pub const ERR_VERSION_MISMATCH: u16 = 8;
/// Status code indicating lock wait or deadline expiry (`Timeout`).
pub const ERR_LOCK_TIMEOUT: u16 = 9;
/// Status code indicating invalid key or range bounds (`InvalidRange`).
pub const ERR_INVALID_RANGE: u16 = 10;
/// Status code indicating key length limit exceeded (`KeyTooLarge`).
pub const ERR_KEY_TOO_LARGE: u16 = 11;
/// Status code indicating shard lease owner mismatch (`NotOwner`).
pub const ERR_NOT_OWNER: u16 = 12;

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

/// Structured KV RPC error carrying routing hints on failover.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum KvRpcErr {
  /// Target node rejected the call because shard ownership moved to a newer epoch.
  #[error("stale epoch for {shard}, expected {expected}")]
  StaleEpoch {
    /// Target shard id.
    shard: ShardId,
    /// Authoritative epoch reported by the server.
    expected: Epoch,
    /// Optional replacement owner hint for fast client refresh.
    hint_owner: Option<NodeId>,
  },
  /// Target shard is not hosted on the responding node.
  #[error("shard {0} not held")]
  NotHeld(ShardId),
  /// Target key is locked by an active uncommitted transaction.
  #[error("key locked")]
  KeyLocked,
  /// MVCC or transaction lifecycle conflict (including commit/abort mutual exclusion).
  #[error("transaction conflict")]
  Conflict,
  /// `IfAbsent` write precondition failed because key already exists.
  #[error("key already exists")]
  AlreadyExists,
  /// Target key or transaction record not found.
  #[error("key not found")]
  KeyNotFound,
  /// `IfVersion` write precondition failed.
  #[error("version mismatch")]
  VersionMismatch,
  /// Lock acquisition or deadline expired.
  #[error("lock timeout")]
  Timeout,
  /// Invalid key or range bounds.
  #[error("invalid range")]
  InvalidRange,
  /// Key length exceeded maximum limit.
  #[error("key too large")]
  KeyTooLarge,
  /// Caller fence owner does not match authoritative shard owner.
  #[error("not shard owner: expected {expected}, actual {actual}")]
  NotOwner {
    /// Authoritative owner node.
    expected: NodeId,
    /// Caller-presented owner node.
    actual: NodeId,
  },
  /// Transport or backend error message.
  #[error("kv rpc error: {0}")]
  Internal(Box<str>),
}

/// Maps a [`KvErr`] into [`KvRpcErr`].
pub fn map_kv_to_rpc_err(err: KvErr) -> KvRpcErr {
  match err {
    KvErr::StaleEpoch { expected, .. } => KvRpcErr::StaleEpoch {
      shard: ShardId(0),
      expected,
      hint_owner: None,
    },
    KvErr::NotOwner { expected, actual } => KvRpcErr::NotOwner { expected, actual },
    KvErr::LockTimeout => KvRpcErr::Timeout,
    KvErr::InvalidRange => KvRpcErr::InvalidRange,
    KvErr::KeyTooLarge => KvRpcErr::KeyTooLarge,
    KvErr::KeyLocked => KvRpcErr::KeyLocked,
    KvErr::Conflict => KvRpcErr::Conflict,
    KvErr::AlreadyExists => KvRpcErr::AlreadyExists,
    KvErr::KeyNotFound => KvRpcErr::KeyNotFound,
    KvErr::VersionMismatch => KvRpcErr::VersionMismatch,
    other => KvRpcErr::Internal(other.to_string().into()),
  }
}

/// Request message for `M_GET`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvGetReq {
  /// Target shard id.
  pub shard_id: u64,
  /// Caller-expected shard lease epoch (`None` when routed via uncached default hash).
  pub epoch: Option<u64>,
  /// Key bytes.
  pub key: Vec<u8>,
}

/// Response message for `M_GET`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvGetResp {
  /// `true` when `val` is present.
  pub found: bool,
  /// Value bytes when `found` is `true`.
  pub val: Vec<u8>,
}

/// Request message for `M_PUT`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvPutReq {
  /// Target shard id.
  pub shard_id: u64,
  /// Caller-expected shard lease epoch (`None` when routed via uncached default hash).
  pub epoch: Option<u64>,
  /// Key bytes.
  pub key: Vec<u8>,
  /// Value bytes.
  pub val: Vec<u8>,
}

/// Request message for `M_DELETE`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvDeleteReq {
  /// Target shard id.
  pub shard_id: u64,
  /// Caller-expected shard lease epoch (`None` when routed via uncached default hash).
  pub epoch: Option<u64>,
  /// Key bytes.
  pub key: Vec<u8>,
}

/// Request message for `M_SCAN`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvScanReq {
  /// Target shard id.
  pub shard_id: u64,
  /// Caller-expected shard lease epoch (`None` when routed via uncached default hash).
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
  /// Key bytes.
  pub key: Vec<u8>,
  /// Value bytes.
  pub val: Vec<u8>,
}

/// Response message for `M_SCAN`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvScanResp {
  /// Ordered key/value pairs matching the scan bounds.
  pub item_li: Vec<KvScanItem>,
}

/// Empty acknowledgement payload for mutation RPCs.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvAck {
  /// Always `true`.
  pub ok: bool,
}

/// Request message for `M_QUERY_IDEM`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvIdemQueryReq {
  /// Idempotency key to inspect.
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

  /// Converts from `anydb_kv_txn::PrepareItem`.
  #[cfg(feature = "server")]
  pub fn from_prepare_item(item: &anydb_kv_txn::PrepareItem) -> Self {
    Self::from_parts(
      item.key.clone(),
      item.op.clone(),
      item.cond,
      item.txn_source,
      item.conflict_ts,
    )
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

/// Encodes [`KvRpcErr`] into `(status_code, status_message)` for `hio_rpc`.
pub fn encode_err(err: &KvRpcErr) -> (u16, String) {
  match err {
    KvRpcErr::StaleEpoch {
      shard,
      expected,
      hint_owner,
    } => {
      let hint = hint_owner.map_or(0_u64, |n| n.0);
      let has_hint = u8::from(hint_owner.is_some());
      (
        ERR_STALE_EPOCH,
        format!("{}:{}:{has_hint}:{hint}", shard.0, expected.0),
      )
    }
    KvRpcErr::NotHeld(shard) => (ERR_NOT_HELD, shard.0.to_string()),
    KvRpcErr::KeyLocked => (ERR_KEY_LOCKED, String::from("key locked")),
    KvRpcErr::Conflict => (ERR_CONFLICT, String::from("conflict")),
    KvRpcErr::AlreadyExists => (ERR_ALREADY_EXISTS, String::from("already exists")),
    KvRpcErr::KeyNotFound => (ERR_KEY_NOT_FOUND, String::from("key not found")),
    KvRpcErr::VersionMismatch => (ERR_VERSION_MISMATCH, String::from("version mismatch")),
    KvRpcErr::Timeout => (ERR_LOCK_TIMEOUT, String::from("lock timeout")),
    KvRpcErr::InvalidRange => (ERR_INVALID_RANGE, String::from("invalid range")),
    KvRpcErr::KeyTooLarge => (ERR_KEY_TOO_LARGE, String::from("key too large")),
    KvRpcErr::NotOwner { expected, actual } => {
      (ERR_NOT_OWNER, format!("{}:{}", expected.0, actual.0))
    }
    KvRpcErr::Internal(msg) => (ERR_INTERNAL, msg.as_ref().to_owned()),
  }
}

/// Decodes `(status_code, status_message)` back into [`KvRpcErr`].
pub fn decode_err(code: u16, msg: &str) -> KvRpcErr {
  match code {
    ERR_STALE_EPOCH => {
      let mut parts = msg.split(':');
      let Some(shard) = parts.next().and_then(|s| s.parse::<u64>().ok()) else {
        return KvRpcErr::Internal(Box::from(msg));
      };
      let Some(expected) = parts.next().and_then(|s| s.parse::<u64>().ok()) else {
        return KvRpcErr::Internal(Box::from(msg));
      };
      let hint_owner = match parts.next() {
        Some("1") => {
          let Some(hint) = parts.next().and_then(|s| s.parse::<u64>().ok()) else {
            return KvRpcErr::Internal(Box::from(msg));
          };
          Some(NodeId(hint))
        }
        Some("0") => None,
        _ => return KvRpcErr::Internal(Box::from(msg)),
      };
      KvRpcErr::StaleEpoch {
        shard: ShardId(shard),
        expected: Epoch(expected),
        hint_owner,
      }
    }
    ERR_NOT_HELD => match msg.parse::<u64>() {
      Ok(shard) => KvRpcErr::NotHeld(ShardId(shard)),
      Err(_) => KvRpcErr::Internal(Box::from(msg)),
    },
    ERR_KEY_LOCKED => KvRpcErr::KeyLocked,
    ERR_CONFLICT => KvRpcErr::Conflict,
    ERR_ALREADY_EXISTS => KvRpcErr::AlreadyExists,
    ERR_KEY_NOT_FOUND => KvRpcErr::KeyNotFound,
    ERR_VERSION_MISMATCH => KvRpcErr::VersionMismatch,
    ERR_LOCK_TIMEOUT => KvRpcErr::Timeout,
    ERR_INVALID_RANGE => KvRpcErr::InvalidRange,
    ERR_KEY_TOO_LARGE => KvRpcErr::KeyTooLarge,
    ERR_NOT_OWNER => {
      let mut parts = msg.split(':');
      let Some(expected) = parts.next().and_then(|s| s.parse::<u64>().ok()) else {
        return KvRpcErr::Internal(Box::from(msg));
      };
      let Some(actual) = parts.next().and_then(|s| s.parse::<u64>().ok()) else {
        return KvRpcErr::Internal(Box::from(msg));
      };
      KvRpcErr::NotOwner {
        expected: NodeId(expected),
        actual: NodeId(actual),
      }
    }
    _ => KvRpcErr::Internal(Box::from(msg)),
  }
}

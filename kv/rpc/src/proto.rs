//! `icode` wire messages and structured `StaleEpoch` hint encoding for shard KV RPC.

use anydb_spi_type::{Epoch, NodeId, ShardId};
use thiserror::Error;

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
  /// Transport or backend error message.
  #[error("kv rpc error: {0}")]
  Internal(Box<str>),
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

/// Empty acknowledgement payload for `M_PUT` and `M_DELETE`.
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
    _ => KvRpcErr::Internal(Box::from(msg)),
  }
}

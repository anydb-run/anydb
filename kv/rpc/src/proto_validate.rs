//! Request bounds and multi-shard batch validation shared by server and local short-circuit.

use core::time::Duration;

use anydb_spi_type::DeadlineMs;

use crate::proto::{KV_WIRE_VERSION, KvRpcErr, KvTxnMultiBatchGetReq};

/// Maximum keys admitted in a single-shard `BatchGet` or `BatchGetLeased` request.
pub const MAX_BATCH_GET_KEYS: usize = 4096;

/// Maximum sub-shard requests admitted in a single `M_TXN_MULTI_BATCH_GET` request.
pub const MAX_MULTI_BATCH_GET_SHARDS: usize = 1024;

/// Validates the wire protocol version of an inbound KV RPC request.
pub(crate) fn check_wire_ver(ver: u16) -> Result<(), KvRpcErr> {
  if ver != KV_WIRE_VERSION {
    return Err(KvRpcErr::Internal(
      format!("unsupported kv wire version {ver}, expected {KV_WIRE_VERSION}").into(),
    ));
  }
  Ok(())
}

/// Validates that a single-shard `BatchGet` or `BatchGetLeased` key count fits [`MAX_BATCH_GET_KEYS`].
pub fn validate_batch_get_len(len: usize) -> Result<(), KvRpcErr> {
  if len > MAX_BATCH_GET_KEYS {
    return Err(KvRpcErr::Internal(
      format!("batch_get key count {len} exceeds limit {MAX_BATCH_GET_KEYS}").into(),
    ));
  }
  Ok(())
}

/// Validates wire version, shard count, total key count, and shard uniqueness for `M_TXN_MULTI_BATCH_GET`.
pub fn validate_multi_batch_get_req(req: &KvTxnMultiBatchGetReq) -> Result<(), KvRpcErr> {
  check_wire_ver(req.wire_ver)?;
  if req.shard_li.len() > MAX_MULTI_BATCH_GET_SHARDS {
    return Err(KvRpcErr::Internal(
      format!(
        "multi_batch_get shard count {} exceeds limit {MAX_MULTI_BATCH_GET_SHARDS}",
        req.shard_li.len()
      )
      .into(),
    ));
  }
  let mut total = 0_usize;
  let small = req.shard_li.len() <= 16;
  for (i, sub) in req.shard_li.iter().enumerate() {
    total = total.saturating_add(sub.key_li.len());
    if small && req.shard_li[..i].iter().any(|p| p.shard_id == sub.shard_id) {
      return Err(KvRpcErr::Internal(
        format!("duplicate shard_id {} in multi_batch_get", sub.shard_id).into(),
      ));
    }
  }
  validate_batch_get_len(total)?;
  if !small {
    let mut ids: Vec<u64> = req.shard_li.iter().map(|s| s.shard_id).collect();
    ids.sort_unstable();
    if let Some(pair) = ids.windows(2).find(|w| w[0] == w[1]) {
      return Err(KvRpcErr::Internal(
        format!("duplicate shard_id {} in multi_batch_get", pair[0]).into(),
      ));
    }
  }
  Ok(())
}

/// Converts a remaining RPC budget duration into a runtime monotonic [`DeadlineMs`].
pub(crate) fn deadline_ms_from_remaining(rem: Duration) -> Result<DeadlineMs, KvRpcErr> {
  let now_ms = hio_exec::try_now_ms()
    .map_err(|_| KvRpcErr::Internal("hio runtime monotonic clock unavailable".into()))?;
  let delta_ms = rem
    .as_secs()
    .saturating_mul(1_000)
    .saturating_add(u64::from(rem.subsec_millis()))
    .max(1);
  Ok(DeadlineMs::new(now_ms.saturating_add(delta_ms)))
}

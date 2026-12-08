//! Small helpers shared by the real client submodules.

use anydb_tuple::decode_memcmp;

use crate::{
  backend::CoprReq,
  copr::CoprBatch,
  error::{KvError, KvResult},
  transport::TiKvTransport,
  usage::RpcUsage,
};

/// Builds the empty accumulator of one coprocessor dispatch.
pub(crate) fn empty_copr_batch(req: &CoprReq) -> CoprBatch {
  CoprBatch {
    row_li: Vec::new(),
    raw_li: Vec::new(),
    region_cnt: req.task_li.len(),
    is_cache_hit: false,
    cache_last_version: 0,
    paging_size: req.paging_size,
    slow_score: 1,
    rtt_us: 0,
    usage: RpcUsage::default(),
    next_range: None,
  }
}

/// Merges one store result into the accumulator.
pub(crate) fn merge_copr_batch(out: &mut CoprBatch, batch: CoprBatch) {
  out.row_li.extend(batch.row_li);
  out.raw_li.extend(batch.raw_li);
  out.is_cache_hit |= batch.is_cache_hit;
  out.cache_last_version = out.cache_last_version.max(batch.cache_last_version);
  out.slow_score = out.slow_score.max(batch.slow_score);
  out.rtt_us = out.rtt_us.max(batch.rtt_us);
  out.usage.add(batch.usage);
  if batch.next_range.is_some() {
    out.next_range = batch.next_range;
  }
}

/// Completes a pending single-flight key if the leader future is cancelled.
pub(crate) struct FlightGuard {
  pub(crate) transport: TiKvTransport,
  pub(crate) key: Vec<u8>,
  pub(crate) armed: bool,
}

impl Drop for FlightGuard {
  fn drop(&mut self) {
    if self.armed {
      self
        .transport
        .flight()
        .complete(&self.key, Err("region refresh cancelled"));
    }
  }
}

/// Decodes one PD region bound, requiring a whole memcmp-encoded key.
///
/// An empty bound is the unbounded end of the last region. Anything else must
/// be one complete memcmp group: a partial or plain key would silently shift
/// the routing cache onto the wrong interval.
pub(crate) fn decode_region_bound(raw: &[u8]) -> KvResult<Vec<u8>> {
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  let (decoded, consumed) =
    decode_memcmp(raw).map_err(|_| KvError::RegionError("malformed region bound key"))?;
  if consumed != raw.len() {
    return Err(KvError::RegionError("trailing bytes in region bound key"));
  }
  Ok(decoded)
}

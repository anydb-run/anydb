//! Small helpers shared by the real client submodules.

use anydb_base::strinc;
use anydb_grpc::GrpcError;
use anydb_kv_proto::coprocessor;
use anydb_tuple::decode_memcmp;

use crate::{
  backend::CoprReq,
  copr::CoprBatch,
  error::{KvError, KvResult},
  transport::TiKvTransport,
  usage::RpcUsage,
};

/// Returns whether a store semantic version supports `kvrpcpb::Op::SharedLock`.
///
/// Upstream TiKV `9.0.0-beta.1` predates `Op::SharedLock = 7` and rejects it
/// as a protobuf codec error. Empty or unparseable version strings stay enabled
/// so direct transports and test harnesses continue exercising the new opcode.
pub(crate) fn store_version_supports_shared_lock(version: &str) -> bool {
  let trimmed = version.trim().trim_start_matches(['v', 'V']);
  if trimmed.is_empty() {
    return true;
  }
  let without_build = trimmed.split('+').next().unwrap_or("");
  let (core, pre) = match without_build.split_once('-') {
    Some((core, pre)) => (core, pre),
    None => (without_build, ""),
  };
  let mut part_li = core.split('.');
  let Some(Ok(major)) = part_li.next().map(str::parse::<u64>) else {
    return true;
  };
  let minor = part_li
    .next()
    .and_then(|part| part.parse::<u64>().ok())
    .unwrap_or(0);
  let patch = part_li
    .next()
    .and_then(|part| part.parse::<u64>().ok())
    .unwrap_or(0);
  if major != 9 {
    return major > 9;
  }
  if minor > 0 || patch > 0 {
    return true;
  }
  if pre.is_empty() {
    return true;
  }
  let pre_lower = pre.to_ascii_lowercase();
  if pre_lower.starts_with("alpha") || pre_lower == "beta" {
    return false;
  }
  if let Some(rest) = pre_lower.strip_prefix("beta.") {
    let digits_end = rest
      .bytes()
      .position(|b| !b.is_ascii_digit())
      .unwrap_or(rest.len());
    if let Ok(ordinal) = rest[..digits_end].parse::<u64>() {
      return ordinal >= 2;
    }
    return false;
  }
  true
}

/// Returns whether a transport failure indicates the store rejected `Op::SharedLock`.
///
/// TiKV terminates `BatchCommands` with `CANCELLED` (and unary calls may map
/// codec/unimplemented errors to `INVALID_ARGUMENT = 3` or `UNIMPLEMENTED = 12`).
pub(crate) fn is_shared_lock_codec_err(err: &KvError) -> bool {
  const STATUS_CANCELLED: i32 = 1;
  const STATUS_INVALID_ARGUMENT: i32 = 3;
  const STATUS_UNIMPLEMENTED: i32 = 12;
  matches!(
    err,
    KvError::Grpc(GrpcError::Status(status))
      if matches!(
        status.code,
        STATUS_CANCELLED | STATUS_INVALID_ARGUMENT | STATUS_UNIMPLEMENTED
      )
  )
}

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

/// Splits a `[start, end)` prefix range where `end == strinc(start)` into two
/// non-point sub-ranges so TiKV's coprocessor executes a range scan instead of a
/// single-key `PointRange` lookup.
///
/// TiKV's `tidb_query_common::RangesScanner` classifies a range as a point
/// get whenever `is_point(range)` holds: `range.end == prefix_next(range.start)`.
/// In `TiKV`, `prefix_next(k)` strips trailing `0xFF` bytes and increments the
/// last non-`0xFF` byte, or appends `0x00` if none exist — identical to
/// `strinc(start)`. Every full-table scan `[t<tid>_r, t<tid>_s)` and Mode A
/// scope scan satisfies `end == strinc(start)`, so TiKV treats the whole table
/// range as a point get on the bare prefix key `t<tid>_r`, misses every row key
/// `t<tid>_r || handle`, and returns 0 rows.
///
/// Splitting `[start, end)` at `mid = start || 0x00` yields
/// `[start, start || 0x00) U [start || 0x00, end)`. Neither sub-range satisfies
/// `prefix_next(sub.start) == sub.end` (since `prefix_next(start || 0x00)` is
/// `start || 0x01`, and `prefix_next(start)` is `end != start || 0x00`), while
/// their union covers the exact same bytes (including the exact key `start`).
pub(crate) fn copr_wire_range_li(start: Vec<u8>, end: Vec<u8>) -> Vec<coprocessor::KeyRange> {
  if !start.is_empty() && !end.is_empty() && strinc(&start).as_deref() == Some(end.as_slice()) {
    let mut mid = Vec::with_capacity(start.len() + 1);
    mid.extend_from_slice(&start);
    mid.push(0x00);
    return vec![
      coprocessor::KeyRange {
        start,
        end: mid.clone(),
      },
      coprocessor::KeyRange { start: mid, end },
    ];
  }
  vec![coprocessor::KeyRange { start, end }]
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

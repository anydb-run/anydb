//! Same-core single-shard latest MVCC scan bypass.

use anydb_kv_lsm::ReadSpan;
use anydb_kv_rpc::{MAX_TXN_SCAN_BYTES, MAX_TXN_SCAN_LIMIT, map_kv_to_rpc_err, map_rpc_to_kv_err};
use anydb_kv_txn::{ScanProjection, ScanWindow, scan_shard_mvcc_window};
use anydb_spi_kv::{KeyRange, KvBatch, KvErr, KvPair, KvResult, ScanStatus};
use anydb_spi_type::{DeadlineMs, ShardId};

use super::{
  GuardReadCtx, LocalEngine, READ_ATTEMPT_MAX, ReadOpts, SNAPSHOT_BLOCK_WAIT, ValidationMode,
  admit_unregistered_local, check_deadline_live, fence_ts, finish_attempt, local_dispatch,
  validate_guard_for_mode,
};
use crate::server::kv_remote::{LATEST, RemoteKvStore, push_ordered_into_batch};

const SCAN_ITEM_OVERHEAD_BYTES: usize = 64;
const SCAN_HEADER_OVERHEAD_BYTES: usize = 64;

async fn snapshot_scan_seq_wait(engine: &LocalEngine, span: ReadSpan<'_>) -> Option<u64> {
  let ts = fence_ts(LATEST);
  if !engine.blocks_snapshot(ts, span) {
    return Some(engine.durable_wal_seq());
  }
  let _ = engine
    .wait_snapshot_unblocked(ts, span, SNAPSHOT_BLOCK_WAIT)
    .await;
  if engine.blocks_snapshot(ts, span) {
    None
  } else {
    Some(engine.durable_wal_seq())
  }
}

async fn direct_scan_page_latest(
  store: &RemoteKvStore,
  range: &KeyRange,
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<(Vec<KvPair>, bool)>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  if !range.end.is_empty() && range.start > range.end {
    return Err(KvErr::InvalidRange);
  }
  if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
    return Ok(Some((Vec::new(), false)));
  }
  let route_now_ms = store.refresh_now()?;
  let Ok(targets) = store
    .client
    .scan_targets(&range.start, &range.end, route_now_ms)
  else {
    return Ok(None);
  };
  let [target] = targets.as_slice() else {
    return Ok(None);
  };
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  let Some((engine, guard)) =
    admit_unregistered_local(store, dispatch, *target, LATEST, mgr_now_ms)?
  else {
    return Ok(None);
  };
  let shard = ShardId(engine.shard_id());
  let ctx = GuardReadCtx {
    store,
    dispatch,
    engine: &engine,
    guard: &guard,
    opts: ReadOpts {
      read_ts: LATEST,
      deadline,
      mode: ValidationMode::Unregistered,
    },
  };
  let limit = range.limit.min(MAX_TXN_SCAN_LIMIT);
  let mut pending: Option<(Vec<KvPair>, bool)> = None;
  for _ in 0..READ_ATTEMPT_MAX {
    check_deadline_live(store, deadline)?;
    let Some(seq) =
      snapshot_scan_seq_wait(&engine, ReadSpan::Range(&range.start, &range.end)).await
    else {
      return Ok(None);
    };
    let window = ScanWindow {
      start: &range.start,
      end: &range.end,
      read_ts: LATEST,
      reverse: range.reverse,
      limit,
      projection: ScanProjection::Values,
    };
    let (raw_pairs, shard_has_more, lock) = scan_shard_mvcc_window(&engine, window)
      .await
      .map_err(|err| map_rpc_to_kv_err(map_kv_to_rpc_err(err), engine.epoch()))?;
    if lock.is_some() {
      return Ok(None);
    }
    let Some(after_seq) =
      snapshot_scan_seq_wait(&engine, ReadSpan::Range(&range.start, &range.end)).await
    else {
      return Ok(None);
    };
    if let Err(err_opt) = validate_guard_for_mode(&ctx, shard) {
      return match err_opt {
        Some(err) => Err(err),
        None => Ok(None),
      };
    }
    let mut pairs = Vec::with_capacity(raw_pairs.len());
    let mut used_bytes = SCAN_HEADER_OVERHEAD_BYTES;
    let mut byte_truncated = false;
    for (key, val) in raw_pairs {
      let row_bytes = key
        .len()
        .saturating_add(val.len())
        .saturating_add(SCAN_ITEM_OVERHEAD_BYTES);
      if !pairs.is_empty() && used_bytes.saturating_add(row_bytes) > MAX_TXN_SCAN_BYTES {
        byte_truncated = true;
        break;
      }
      used_bytes = used_bytes.saturating_add(row_bytes);
      pairs.push(KvPair { key, val });
    }
    let has_more = shard_has_more || byte_truncated;
    match finish_attempt(&mut pending, (pairs, has_more), seq == after_seq) {
      Some(Ok(res)) => {
        store.client.record_local_hit();
        return Ok(Some(res));
      }
      Some(Err(())) => return Ok(None),
      None => {}
    }
  }
  Ok(None)
}

/// Same-core direct bypass for single-shard unpinned latest `scan`.
pub(in crate::server::kv_adapter) async fn direct_scan_latest(
  store: &RemoteKvStore,
  range: &KeyRange,
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<KvPair>>> {
  Ok(
    direct_scan_page_latest(store, range, deadline)
      .await?
      .map(|(pairs, _)| pairs),
  )
}

/// Same-core direct bypass for single-shard unpinned latest `scan_into`.
pub(in crate::server::kv_adapter) async fn direct_scan_into_latest(
  store: &RemoteKvStore,
  range: &KeyRange,
  out: &mut KvBatch,
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<ScanStatus>> {
  let Some((pairs, has_more)) = direct_scan_page_latest(store, range, deadline).await? else {
    return Ok(None);
  };
  let status = push_ordered_into_batch(
    pairs
      .iter()
      .map(|pair| (pair.key.as_slice(), pair.val.as_slice())),
    range.limit,
    has_more,
    out,
  )?;
  Ok(Some(status))
}

//! Unpinned direct-read paths and shared guard-validated point/batch readers.

use std::collections::BTreeMap;

use anydb_cluster_route::RouteTarget;
use anydb_kv_lsm::{PrefixScanReq, ReadSpan};
use anydb_kv_rpc::{MAX_BATCH_GET_KEYS, map_rpc_to_kv_err};
use anydb_kv_txn::{decode_intent_record, decode_mvcc_val};
use anydb_spi_kv::{KeyVersion, KvErr, KvResult, VersionedVal};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

use super::{
  GuardReadCtx, LINEAR_DEDUP_LIMIT, LocalEngine, MvccKeyBuf, READ_ATTEMPT_MAX, ReadOpts,
  SNAPSHOT_BLOCK_WAIT, ValidationMode, admit_unregistered_local, check_deadline_live, fence_ts,
  finish_attempt, is_intent_key_for, local_dispatch, split_mvcc_key, validate_guard_for_mode,
};
use crate::server::kv_remote::{LATEST, RemoteKvStore};

async fn snapshot_seq_wait(
  engine: &LocalEngine,
  read_ts: HlcTs,
  span: ReadSpan<'_>,
) -> Option<u64> {
  let ts = fence_ts(read_ts);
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

async fn snapshot_seq_wait_slices(
  engine: &LocalEngine,
  read_ts: HlcTs,
  key_li: &[&[u8]],
) -> Option<u64> {
  let ts = fence_ts(read_ts);
  if let Some(&blocked_key) = key_li
    .iter()
    .find(|&&k| engine.blocks_snapshot(ts, ReadSpan::Point(k)))
  {
    let _ = engine
      .wait_snapshot_unblocked(ts, ReadSpan::Point(blocked_key), SNAPSHOT_BLOCK_WAIT)
      .await;
    if key_li
      .iter()
      .any(|&k| engine.blocks_snapshot(ts, ReadSpan::Point(k)))
    {
      return None;
    }
  }
  Some(engine.durable_wal_seq())
}

pub(super) enum PointReadStep {
  Hit(Option<VersionedVal>),
  Fallback,
}

async fn read_point_once(
  engine: &LocalEngine,
  key: &[u8],
  read_ts: HlcTs,
) -> KvResult<PointReadStep> {
  let mut prefix_buf = MvccKeyBuf::user_prefix(key);
  let end_buf = MvccKeyBuf::user_end(key);
  let mut rows = engine
    .scan_latest_by_prefix(key, prefix_buf.as_slice(), end_buf.as_slice(), 2)
    .await
    .map_err(|err| KvErr::Internal(err.to_string().into()))?
    .into_iter();
  let Some((k0, v0)) = rows.next() else {
    return Ok(PointReadStep::Hit(None));
  };
  let data_row = if is_intent_key_for(&k0, key) {
    let intent = decode_intent_record(&v0)?;
    if intent.start_ts <= read_ts {
      return Ok(PointReadStep::Fallback);
    }
    rows.next()
  } else {
    Some((k0, v0))
  };
  let Some((raw_k, raw_v)) = data_row else {
    return Ok(PointReadStep::Hit(None));
  };
  let (uk, ver_ts) =
    split_mvcc_key(&raw_k).ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
  if uk != key {
    return Ok(PointReadStep::Hit(None));
  }
  let (resolved_ts, mut resolved_val) = if ver_ts <= read_ts {
    (ver_ts, raw_v)
  } else {
    prefix_buf.set_mvcc_ts(read_ts);
    let Some((ts_k, ts_v)) = engine
      .get_latest_by_prefix(key, prefix_buf.as_slice(), end_buf.as_slice())
      .await
      .map_err(|err| KvErr::Internal(err.to_string().into()))?
    else {
      return Ok(PointReadStep::Hit(None));
    };
    let (ts_uk, ts) =
      split_mvcc_key(&ts_k).ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
    if ts_uk != key {
      return Ok(PointReadStep::Hit(None));
    }
    (ts, ts_v)
  };
  let val_len = match decode_mvcc_val(&resolved_val) {
    Some(Some(val)) => val.len(),
    Some(None) => return Ok(PointReadStep::Hit(None)),
    None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
  };
  resolved_val.truncate(val_len);
  Ok(PointReadStep::Hit(Some(VersionedVal {
    val: resolved_val,
    version: KeyVersion::from_hlc(resolved_ts),
  })))
}

pub(super) async fn read_point_with_guard(
  ctx: &GuardReadCtx<'_>,
  key: &[u8],
) -> KvResult<PointReadStep> {
  let shard = ShardId(ctx.engine.shard_id());
  let mut pending: Option<Option<VersionedVal>> = None;
  for _ in 0..READ_ATTEMPT_MAX {
    check_deadline_live(ctx.store, ctx.opts.deadline)?;
    let Some(seq) = snapshot_seq_wait(ctx.engine, ctx.opts.read_ts, ReadSpan::Point(key)).await
    else {
      return Ok(PointReadStep::Fallback);
    };
    let candidate = match read_point_once(ctx.engine, key, ctx.opts.read_ts).await? {
      PointReadStep::Hit(val) => val,
      PointReadStep::Fallback => return Ok(PointReadStep::Fallback),
    };
    let Some(after_seq) =
      snapshot_seq_wait(ctx.engine, ctx.opts.read_ts, ReadSpan::Point(key)).await
    else {
      return Ok(PointReadStep::Fallback);
    };
    if let Err(err_opt) = validate_guard_for_mode(ctx, shard) {
      return match err_opt {
        Some(err) => Err(err),
        None => Ok(PointReadStep::Fallback),
      };
    }
    match finish_attempt(&mut pending, candidate, seq == after_seq) {
      Some(Ok(val)) => return Ok(PointReadStep::Hit(val)),
      Some(Err(())) => return Ok(PointReadStep::Fallback),
      None => {}
    }
  }
  Ok(PointReadStep::Fallback)
}

pub(super) enum BatchReadStep {
  Hit(Vec<Option<Vec<u8>>>),
  Fallback,
}

async fn read_batch_once(
  engine: &LocalEngine,
  key_li: &[&[u8]],
  read_ts: HlcTs,
) -> KvResult<BatchReadStep> {
  let mut key_bounds: Vec<(MvccKeyBuf, MvccKeyBuf)> = key_li
    .iter()
    .map(|&key| (MvccKeyBuf::user_prefix(key), MvccKeyBuf::user_end(key)))
    .collect();
  let reqs: Vec<PrefixScanReq<'_>> = key_li
    .iter()
    .zip(&key_bounds)
    .map(|(&key, (start_buf, end_buf))| PrefixScanReq {
      prefix: key,
      seek_start: start_buf.as_slice(),
      range_end: end_buf.as_slice(),
    })
    .collect();
  let rows_li = engine
    .batch_scan_latest_by_prefix(&reqs, 2)
    .await
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  if rows_li.len() != key_li.len() {
    return Err(KvErr::Internal(Box::from("batch scan count mismatch")));
  }
  let mut out = Vec::with_capacity(key_li.len());
  let mut hist_fallbacks: Vec<usize> = Vec::new();
  for (idx, (&key, rows)) in key_li.iter().zip(rows_li).enumerate() {
    let mut iter = rows.into_iter();
    let Some((k0, v0)) = iter.next() else {
      out.push(None);
      continue;
    };
    let data_row = if is_intent_key_for(&k0, key) {
      let intent = decode_intent_record(&v0)?;
      if intent.start_ts <= read_ts {
        return Ok(BatchReadStep::Fallback);
      }
      iter.next()
    } else {
      Some((k0, v0))
    };
    let Some((raw_k, mut raw_v)) = data_row else {
      out.push(None);
      continue;
    };
    let (uk, ver_ts) =
      split_mvcc_key(&raw_k).ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
    if uk != key {
      out.push(None);
      continue;
    }
    if ver_ts <= read_ts {
      let val_len = match decode_mvcc_val(&raw_v) {
        Some(Some(val)) => val.len(),
        Some(None) => {
          out.push(None);
          continue;
        }
        None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
      };
      raw_v.truncate(val_len);
      out.push(Some(raw_v));
    } else {
      out.push(None);
      key_bounds[idx].0.set_mvcc_ts(read_ts);
      hist_fallbacks.push(idx);
    }
  }
  if !hist_fallbacks.is_empty() {
    let hist_reqs: Vec<PrefixScanReq<'_>> = hist_fallbacks
      .iter()
      .map(|&idx| PrefixScanReq {
        prefix: key_li[idx],
        seek_start: key_bounds[idx].0.as_slice(),
        range_end: key_bounds[idx].1.as_slice(),
      })
      .collect();
    let hist_rows_li = engine
      .batch_scan_latest_by_prefix(&hist_reqs, 1)
      .await
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    for (&idx, hist_rows) in hist_fallbacks.iter().zip(hist_rows_li) {
      let Some((ts_k, mut ts_v)) = hist_rows.into_iter().next() else {
        continue;
      };
      let (ts_uk, _) =
        split_mvcc_key(&ts_k).ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
      if ts_uk != key_li[idx] {
        continue;
      }
      let val_len = match decode_mvcc_val(&ts_v) {
        Some(Some(val)) => val.len(),
        Some(None) => continue,
        None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
      };
      ts_v.truncate(val_len);
      out[idx] = Some(ts_v);
    }
  }
  Ok(BatchReadStep::Hit(out))
}

async fn read_batch_chunk_with_guard(
  ctx: &GuardReadCtx<'_>,
  key_li: &[&[u8]],
) -> KvResult<BatchReadStep> {
  if key_li.is_empty() {
    return Ok(BatchReadStep::Hit(Vec::new()));
  }
  if let [single] = key_li {
    return match read_point_with_guard(ctx, single).await? {
      PointReadStep::Hit(opt) => Ok(BatchReadStep::Hit(vec![opt.map(|v| v.val)])),
      PointReadStep::Fallback => Ok(BatchReadStep::Fallback),
    };
  }
  let shard = ShardId(ctx.engine.shard_id());
  let mut pending: Option<Vec<Option<Vec<u8>>>> = None;
  for _ in 0..READ_ATTEMPT_MAX {
    check_deadline_live(ctx.store, ctx.opts.deadline)?;
    let Some(seq) = snapshot_seq_wait_slices(ctx.engine, ctx.opts.read_ts, key_li).await else {
      return Ok(BatchReadStep::Fallback);
    };
    let candidate = match read_batch_once(ctx.engine, key_li, ctx.opts.read_ts).await? {
      BatchReadStep::Hit(vals) => vals,
      BatchReadStep::Fallback => return Ok(BatchReadStep::Fallback),
    };
    let Some(after_seq) = snapshot_seq_wait_slices(ctx.engine, ctx.opts.read_ts, key_li).await
    else {
      return Ok(BatchReadStep::Fallback);
    };
    if let Err(err_opt) = validate_guard_for_mode(ctx, shard) {
      return match err_opt {
        Some(err) => Err(err),
        None => Ok(BatchReadStep::Fallback),
      };
    }
    match finish_attempt(&mut pending, candidate, seq == after_seq) {
      Some(Ok(vals)) => return Ok(BatchReadStep::Hit(vals)),
      Some(Err(())) => return Ok(BatchReadStep::Fallback),
      None => {}
    }
  }
  Ok(BatchReadStep::Fallback)
}

pub(super) async fn read_batch_with_guard(
  ctx: &GuardReadCtx<'_>,
  key_li: &[&[u8]],
) -> KvResult<BatchReadStep> {
  if key_li.len() <= MAX_BATCH_GET_KEYS {
    return read_batch_chunk_with_guard(ctx, key_li).await;
  }
  let mut out = Vec::with_capacity(key_li.len());
  for chunk in key_li.chunks(MAX_BATCH_GET_KEYS) {
    match read_batch_chunk_with_guard(ctx, chunk).await? {
      BatchReadStep::Hit(vals) => out.extend(vals),
      BatchReadStep::Fallback => return Ok(BatchReadStep::Fallback),
    }
  }
  Ok(BatchReadStep::Hit(out))
}

fn dedup_slices<'a>(key_li: &[&'a [u8]]) -> (Vec<usize>, Vec<&'a [u8]>) {
  if key_li.len() <= 1 {
    return (vec![0; key_li.len()], key_li.to_vec());
  }
  let mut slot_uid = Vec::with_capacity(key_li.len());
  let mut unique_keys = Vec::with_capacity(key_li.len());
  let mut unique_map =
    (key_li.len() > LINEAR_DEDUP_LIMIT).then(|| HashMap::with_capacity(key_li.len()));
  for &key in key_li {
    let existing = if let Some(map) = &unique_map {
      map.get(key).copied()
    } else {
      unique_keys.iter().position(|&k| k == key)
    };
    if let Some(uid) = existing {
      slot_uid.push(uid);
      continue;
    }
    let uid = unique_keys.len();
    if let Some(map) = &mut unique_map {
      map.insert(key, uid);
    }
    unique_keys.push(key);
    slot_uid.push(uid);
  }
  (slot_uid, unique_keys)
}

fn fill_slots(
  slot_uid: &[usize],
  mut unique_val_li: Vec<Option<Option<Vec<u8>>>>,
) -> KvResult<Vec<Option<Vec<u8>>>> {
  let missing_err = || KvErr::Internal(Box::from("local bypass batch_get missing result slot"));
  let mut out = Vec::with_capacity(slot_uid.len());
  if slot_uid.len() == unique_val_li.len() {
    for &uid in slot_uid {
      let val = unique_val_li
        .get_mut(uid)
        .and_then(Option::take)
        .ok_or_else(missing_err)?;
      out.push(val);
    }
    return Ok(out);
  }
  let mut rem_li = vec![0_usize; unique_val_li.len()];
  for &uid in slot_uid {
    let cnt = rem_li.get_mut(uid).ok_or_else(missing_err)?;
    *cnt = cnt.saturating_add(1);
  }
  for &uid in slot_uid {
    let cnt = rem_li.get_mut(uid).ok_or_else(missing_err)?;
    if *cnt == 0 {
      return Err(missing_err());
    }
    *cnt -= 1;
    let slot = unique_val_li.get_mut(uid).ok_or_else(missing_err)?;
    let val = if *cnt == 0 { slot.take() } else { slot.clone() }.ok_or_else(missing_err)?;
    out.push(val);
  }
  Ok(out)
}

/// Zero-copy same-core direct bypass for unpinned latest point reads (`get` / `get_versioned(None)`).
pub(in crate::server::kv_adapter) async fn direct_get_latest(
  store: &RemoteKvStore,
  key: &[u8],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Option<VersionedVal>>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  let route_now_ms = store.refresh_now()?;
  let Ok(target) = store.client.route_key(key, route_now_ms) else {
    return Ok(None);
  };
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  let Some((engine, guard)) =
    admit_unregistered_local(store, dispatch, target, LATEST, mgr_now_ms)?
  else {
    return Ok(None);
  };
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
  match read_point_with_guard(&ctx, key).await? {
    PointReadStep::Hit(val) => {
      store.client.record_local_hit();
      Ok(Some(val))
    }
    PointReadStep::Fallback => Ok(None),
  }
}

pub(super) struct ShardKeyGroup<'a> {
  pub(super) target: RouteTarget,
  pub(super) keys: Vec<(usize, &'a [u8])>,
}

pub(super) type ShardGroupMap<'a> = BTreeMap<(NodeId, ShardId), ShardKeyGroup<'a>>;

/// Zero-copy same-core direct bypass for unpinned single-shard or multi-shard batch reads.
pub(in crate::server::kv_adapter) async fn direct_batch_get_unpinned(
  store: &RemoteKvStore,
  key_li: &[&[u8]],
  explicit_ts: Option<HlcTs>,
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<Option<Vec<u8>>>>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  let route_now_ms = store.refresh_now()?;
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  if key_li.is_empty() {
    return Ok(Some(Vec::new()));
  }
  if key_li.len() == 1 {
    let Ok(target) = store.client.route_key(key_li[0], route_now_ms) else {
      return Ok(None);
    };
    let ts = explicit_ts.unwrap_or(LATEST);
    let Some((engine, guard)) = admit_unregistered_local(store, dispatch, target, ts, mgr_now_ms)?
    else {
      return Ok(None);
    };
    let ctx = GuardReadCtx {
      store,
      dispatch,
      engine: &engine,
      guard: &guard,
      opts: ReadOpts {
        read_ts: ts,
        deadline,
        mode: ValidationMode::Unregistered,
      },
    };
    return match read_point_with_guard(&ctx, key_li[0]).await? {
      PointReadStep::Hit(val) => {
        store.client.record_local_hit();
        Ok(Some(vec![val.map(|v| v.val)]))
      }
      PointReadStep::Fallback => Ok(None),
    };
  }

  let (slot_uid, unique_keys) = dedup_slices(key_li);
  let mut group_map: ShardGroupMap<'_> = BTreeMap::new();
  for (uid, &key) in unique_keys.iter().enumerate() {
    let Ok(target) = store.client.route_key(key, route_now_ms) else {
      return Ok(None);
    };
    group_map
      .entry((target.owner, target.shard))
      .or_insert_with(|| ShardKeyGroup {
        target,
        keys: Vec::new(),
      })
      .keys
      .push((uid, key));
  }

  let single_target = group_map.len() == 1;
  let ts = match explicit_ts {
    Some(ts) => ts,
    None if single_target => LATEST,
    None => store
      .clock
      .now()
      .map_err(|err| KvErr::Internal(err.to_string().into()))?,
  };

  let mut local_groups = Vec::new();
  let mut remote_groups = Vec::new();
  for (
    _,
    ShardKeyGroup {
      target,
      keys: key_group,
    },
  ) in group_map
  {
    if let Some((engine, guard)) =
      admit_unregistered_local(store, dispatch, target, ts, mgr_now_ms)?
    {
      local_groups.push((engine, guard, key_group));
    } else {
      remote_groups.push(key_group);
    }
  }
  if local_groups.is_empty() {
    return Ok(None);
  }

  let mut unique_val_li: Vec<Option<Option<Vec<u8>>>> = vec![None; unique_keys.len()];
  let mut fallback_keys: Vec<(usize, &[u8])> = Vec::new();
  for group in remote_groups {
    fallback_keys.extend(group);
  }

  for (engine, guard, key_group) in local_groups {
    let shard_keys: Vec<&[u8]> = key_group.iter().map(|&(_, k)| k).collect();
    let ctx = GuardReadCtx {
      store,
      dispatch,
      engine: &engine,
      guard: &guard,
      opts: ReadOpts {
        read_ts: ts,
        deadline,
        mode: ValidationMode::Unregistered,
      },
    };
    match read_batch_with_guard(&ctx, &shard_keys).await? {
      BatchReadStep::Hit(vals) => {
        store.client.record_local_hit();
        for ((uid, _), val) in key_group.into_iter().zip(vals) {
          unique_val_li[uid] = Some(val);
        }
      }
      BatchReadStep::Fallback => {
        if ts == LATEST {
          return Ok(None);
        }
        fallback_keys.extend(key_group);
      }
    }
  }

  if !fallback_keys.is_empty() {
    let rem_refs: Vec<&[u8]> = fallback_keys.iter().map(|&(_, k)| k).collect();
    let rem_vals = store
      .coord
      .batch_get_unpinned_fast(&rem_refs, ts, deadline)
      .await
      .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;
    if rem_vals.len() != fallback_keys.len() {
      return Err(KvErr::Internal(Box::from(
        "local bypass remote fallback count mismatch",
      )));
    }
    for ((uid, _), val) in fallback_keys.into_iter().zip(rem_vals) {
      unique_val_li[uid] = Some(val);
    }
  }

  fill_slots(&slot_uid, unique_val_li).map(Some)
}

/// Zero-copy same-core direct bypass for single-shard unpinned latest `batch_get(..., None)`.
pub(in crate::server::kv_adapter) async fn direct_batch_get_latest_single_shard(
  store: &RemoteKvStore,
  key_li: &[&[u8]],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<Option<Vec<u8>>>>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  let route_now_ms = store.refresh_now()?;
  if key_li.is_empty() {
    return Ok(Some(Vec::new()));
  }
  let Ok(first_target) = store.client.route_key(key_li[0], route_now_ms) else {
    return Ok(None);
  };
  if !first_target.is_local || first_target.shard_epoch.is_none() {
    return Ok(None);
  }
  let (slot_uid, unique_keys) = dedup_slices(key_li);
  for &key in &unique_keys[1..] {
    let Ok(target) = store.client.route_key(key, route_now_ms) else {
      return Ok(None);
    };
    if (target.owner, target.shard) != (first_target.owner, first_target.shard) {
      return Ok(None);
    }
  }
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  let Some((engine, guard)) =
    admit_unregistered_local(store, dispatch, first_target, LATEST, mgr_now_ms)?
  else {
    return Ok(None);
  };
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
  match read_batch_with_guard(&ctx, &unique_keys).await? {
    BatchReadStep::Hit(vals) => {
      store.client.record_local_hit();
      let unique_slots = vals.into_iter().map(Some).collect();
      fill_slots(&slot_uid, unique_slots).map(Some)
    }
    BatchReadStep::Fallback => Ok(None),
  }
}

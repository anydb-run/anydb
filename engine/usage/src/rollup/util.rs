//! Helper codecs and bounded-container utilities for the usage rollup.

use core::hash::Hash;

use anydb_base::{BoundedLru, DatabaseId, OrgId, RoleId, UsageSlice};
use anydb_tuple::KeyBuf;
use ihash::HashMap;

use super::{
  CounterLru, DEFAULT_USAGE_CAP, EngineMap, HIGH_WATER_DEN, HIGH_WATER_NUM, OrgMap, OrgTotalMap,
};
use crate::{
  bucket::{DAY_MS, HOUR_MS, UsageCounter, UsageKey, UsageRow, UsageTarget},
  codec::{encode_engine_value, encode_total_value},
  error::{Error, Result},
  key::{
    SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY, active_bucket_key, engine_daily_key,
    engine_hourly_key, org_daily_key, org_hourly_key,
  },
};

/// Emits the rows of one org total map.
pub(super) fn push_org_row_li(row_li: &mut Vec<UsageRow>, map: &OrgMap, hourly: bool) {
  for (&(org_id, bucket, node_id), total) in map {
    let key = if hourly {
      org_hourly_key(org_id, bucket, node_id)
    } else {
      org_daily_key(org_id, bucket, node_id)
    };
    row_li.push(UsageRow {
      target: UsageTarget::Sys,
      key,
      value: KeyBuf::from_vec(encode_total_value(total)),
    });
  }
}

/// Emits the activity directory rows of one pending set.
pub(super) fn push_active_row_li(row_li: &mut Vec<UsageRow>, map: &HashMap<(u64, u64), ()>) {
  for &(org_id, bucket) in map.keys() {
    row_li.push(UsageRow {
      target: UsageTarget::Sys,
      key: active_bucket_key(org_id, bucket),
      value: KeyBuf::new(),
    });
  }
}

/// Drops org buckets below one resolution.
pub(super) fn prune_org_map(map: &mut OrgMap, min_bucket: u64) {
  map.retain(|(_, bucket, _), _| *bucket >= min_bucket);
}

/// Builds one engine bucket row.
pub(super) fn engine_row(
  key: UsageKey,
  bucket: u64,
  counter: UsageCounter,
  hourly: bool,
) -> UsageRow {
  let (table_id, width) = if hourly {
    (SYS_USAGE_ENGINE_HOURLY, HOUR_MS)
  } else {
    (SYS_USAGE_ENGINE_DAILY, DAY_MS)
  };
  let mut slice = UsageSlice::new(
    key.engine,
    key.node_id,
    OrgId::new(key.org_id),
    DatabaseId::new(key.db_id),
    RoleId::new(key.role_id),
  );
  counter.apply(&mut slice);
  slice.window_start_ms = bucket.saturating_mul(width);
  let row_key = if table_id == SYS_USAGE_ENGINE_HOURLY {
    engine_hourly_key(&key, bucket)
  } else {
    engine_daily_key(&key, bucket)
  };
  UsageRow {
    target: UsageTarget::Engine(key.engine),
    key: row_key,
    value: KeyBuf::from_vec(encode_engine_value(key.engine, &slice)),
  }
}

/// Whether `len` reached half of `cap`.
#[inline]
pub(super) fn at_high_water(len: usize, cap: usize) -> bool {
  len.saturating_mul(HIGH_WATER_DEN) >= cap.saturating_mul(HIGH_WATER_NUM)
}

/// Releases the backing allocation of every drained pending map.
pub(super) fn shrink_pending(
  hourly: &mut EngineMap,
  daily: &mut EngineMap,
  org_hourly: &mut OrgMap,
  org_daily: &mut OrgMap,
) {
  if hourly.is_empty() {
    hourly.shrink_to_fit();
  }
  if daily.is_empty() {
    daily.shrink_to_fit();
  }
  if org_hourly.is_empty() {
    org_hourly.shrink_to_fit();
  }
  if org_daily.is_empty() {
    org_daily.shrink_to_fit();
  }
}

/// Merges one counter into an engine map, refusing a new key past the ceiling.
pub(super) fn merge_engine(
  map: &mut EngineMap,
  dropped: &mut u64,
  cap: usize,
  key: (UsageKey, u64),
  counter: UsageCounter,
) {
  if let Some(existing) = map.get_mut(&key) {
    existing.merge(counter);
    return;
  }
  if map.len() >= cap {
    *dropped = dropped.saturating_add(1);
    return;
  }
  map.insert(key, counter);
}

/// Creates one default-capacity counter LRU that registers an idle reclaim hook.
///
/// The capacity is the compile-time default, so the only construction error is
/// an unreachable capacity rejection; the non-reclaim fallback keeps the
/// infallible [`UsageRollup::new`] signature without silently disabling the map.
pub(super) fn reclaimed<K, V>(cap: usize) -> BoundedLru<K, V>
where
  K: Eq + Hash + 'static,
  V: 'static,
{
  BoundedLru::with_reclaim(cap)
    .unwrap_or_else(|_| BoundedLru::with_const_cap::<DEFAULT_USAGE_CAP>())
}

/// Creates one bounded counter LRU with an idle reclaim hook.
pub(super) fn bounded<K, V>(cap: usize) -> Result<BoundedLru<K, V>>
where
  K: Eq + Hash + 'static,
  V: 'static,
{
  BoundedLru::with_reclaim(cap).map_err(|_| Error::Capacity { cap })
}

/// Rebuilds the incremental org hourly sum after a prune.
pub(super) fn rebuild_org_total(pending: &OrgMap, total: &mut OrgTotalMap) {
  total.clear();
  for (&(org_id, ..), row) in pending {
    total.entry(org_id).or_default().merge(row.counter());
  }
}

/// Merges one counter into a bounded LRU.
pub(super) fn merge_counter<K>(lru: &CounterLru<K>, key: K, delta: UsageCounter)
where
  K: Eq + Hash + 'static,
{
  // One lookup: an in-place update, or the insert when the key is absent.
  if !lru.update(&key, |counter| counter.merge(delta)) {
    let _ = lru.insert(key, delta);
  }
}

/// Reads one counter from a bounded LRU.
pub(super) fn counter_get<K>(lru: &CounterLru<K>, key: &K) -> Option<UsageCounter>
where
  K: Eq + Hash + 'static,
{
  lru.peek(key)
}

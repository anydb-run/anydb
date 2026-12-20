//! Infra-core usage rollup over hourly, daily and cross-engine org buckets.
//!
//! Pending (not yet persisted) deltas and the bounded observation windows are
//! separate containers: a flush drains only the pending deltas, so a scrape or
//! `/v1/usage` read after a flush still reports the current rolling window. The
//! observation windows are fixed-capacity LRUs, and every pending map refuses
//! new bucket keys beyond its configured ceiling so a long outage cannot grow
//! memory without bound.
//!
//! Non-billable `internal_*` slices never enter a pending billing map or a
//! persisted row; they accumulate in their own bounded LRU and a separate
//! Prometheus metric family.

use core::mem::take;

use anydb_base::{BoundedLru, EngineKind, OrgScope, UsageSlice};
use anydb_tuple::{ID_LEN, PREFIX_LEN};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

mod util;

use self::util::{
  at_high_water, bounded, counter_get, engine_row, merge_counter, merge_engine, prune_org_map,
  push_active_row_li, push_org_row_li, rebuild_org_total, reclaimed, shrink_pending,
};
use crate::{
  bucket::{
    BucketKind, DAY_MS, HOUR_MS, UsageCounter, UsageKey, UsageRow, UsageTarget, UsageTotal,
  },
  error::{Error, Result},
  key::{SYS_USAGE_CPU_HOURLY, SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY, record_table_id},
  owner::usage_hour,
};

/// Default capacity of every bounded observation window.
pub const DEFAULT_USAGE_CAP: usize = 65_536;
/// Per-hour capacity of the active-org deduplication set (1M distinct orgs per hour).
pub const DEFAULT_ACTIVE_SEEN_CAP: usize = 1_048_576;
/// Largest capacity the shared bounded LRU slot index can address.
const MAX_LRU_CAP: usize = u32::MAX as usize;
/// Org totals keep four times the detail budget so a full detail map never
/// drops the org-level bill.
const ORG_CAP_FACTOR: usize = 4;
/// Pending maps flush once they reach half of their capacity.
const HIGH_WATER_NUM: usize = 1;
/// High-water denominator paired with [`HIGH_WATER_NUM`].
const HIGH_WATER_DEN: usize = 2;

/// Bounded capacity knobs of one [`UsageRollup`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageRollupCfg {
  /// Prometheus lifetime counter capacity.
  pub realtime_cap: usize,
  /// Rolling hourly and daily query window capacity.
  pub recent_cap: usize,
  /// Non-billable internal observation capacity.
  pub internal_cap: usize,
  /// Maximum number of pending bucket keys per pending map.
  pub max_pending_bucket: usize,
}

impl Default for UsageRollupCfg {
  fn default() -> Self {
    Self {
      realtime_cap: DEFAULT_USAGE_CAP,
      recent_cap: DEFAULT_USAGE_CAP,
      internal_cap: DEFAULT_USAGE_CAP,
      max_pending_bucket: DEFAULT_USAGE_CAP,
    }
  }
}

type EngineMap = HashMap<(UsageKey, u64), UsageCounter>;
/// `(org, bucket, node) -> total`, aggregated across engine, database and role.
type OrgMap = HashMap<(u64, u64, u64), UsageTotal>;
type CounterLru<K> = BoundedLru<K, UsageCounter>;
/// Org hourly totals kept in step with the pending hourly map.
type OrgTotalMap = HashMap<u64, UsageCounter>;
/// Identity of one non-billable internal counter.
type InternalKey = (EngineKind, u64);

/// One pending org total bucket identity.
struct OrgBucket {
  org_id: u64,
  bucket: u64,
  node_id: u64,
  window_start_ms: u64,
}

/// Admission-controlled view of one pending org map.
struct OrgPending<'a> {
  map: &'a mut OrgMap,
  total: Option<&'a mut OrgTotalMap>,
  dropped: &'a mut u64,
  cap: usize,
}

impl OrgPending<'_> {
  /// Merges one counter, refusing a new key past the ceiling.
  fn merge(&mut self, bucket: OrgBucket, counter: UsageCounter) {
    let key = (bucket.org_id, bucket.bucket, bucket.node_id);
    let total = UsageTotal::from_counter(
      bucket.org_id,
      bucket.node_id,
      bucket.window_start_ms,
      counter,
    );
    match self.map.get_mut(&key) {
      Some(existing) => existing.merge(total),
      None => {
        if self.map.len() >= self.cap {
          *self.dropped = self.dropped.saturating_add(1);
          return;
        }
        self.map.insert(key, total);
      }
    }
    if let Some(total_li) = self.total.as_mut() {
      total_li.entry(bucket.org_id).or_default().merge(counter);
    }
  }
}

/// Cross-engine billing rollup owned by the Infra core.
pub struct UsageRollup {
  /// Pending engine-local hourly buckets keyed by `(key, bucket_hour)`.
  pub(crate) hourly_pending: EngineMap,
  /// Pending engine-local daily buckets keyed by `(key, bucket_day)`.
  pub(crate) daily_pending: EngineMap,
  /// Pending org hourly totals keyed by `(org, bucket, node)`.
  pub(crate) org_hourly_pending: OrgMap,
  /// Pending org daily totals keyed by `(org, bucket, node)`.
  pub(crate) org_daily_pending: OrgMap,
  /// Hourly org sum kept in step with `org_hourly_pending`.
  org_hourly_total: OrgTotalMap,
  /// Current UTC hour tracked by `active_seen_cur`.
  active_hour: u64,
  /// Orgs already announced for `active_hour`.
  active_seen_cur: HashSet<u64>,
  /// Orgs already announced for `active_hour - 1` (prevents churn around hour boundaries).
  active_seen_prev: HashSet<u64>,
  /// New activity markers not yet persisted.
  active_pending: HashMap<(u64, u64), ()>,
  realtime: CounterLru<UsageKey>,
  recent_hourly: CounterLru<(UsageKey, u64)>,
  recent_daily: CounterLru<(UsageKey, u64)>,
  internal_realtime: CounterLru<(EngineKind, u64)>,
  max_pending_bucket: usize,
  dropped_pending_cnt: u64,
}

impl Default for UsageRollup {
  fn default() -> Self {
    Self::new()
  }
}

impl UsageRollup {
  /// Creates an empty rollup with the default bounded capacities.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      hourly_pending: HashMap::new(),
      daily_pending: HashMap::new(),
      org_hourly_pending: HashMap::new(),
      org_daily_pending: HashMap::new(),
      org_hourly_total: HashMap::new(),
      active_hour: 0,
      active_seen_cur: HashSet::new(),
      active_seen_prev: HashSet::new(),
      active_pending: HashMap::new(),
      realtime: reclaimed(DEFAULT_USAGE_CAP),
      recent_hourly: reclaimed(DEFAULT_USAGE_CAP),
      recent_daily: reclaimed(DEFAULT_USAGE_CAP),
      internal_realtime: reclaimed(DEFAULT_USAGE_CAP),
      max_pending_bucket: DEFAULT_USAGE_CAP,
      dropped_pending_cnt: 0,
    }
  }

  /// Creates an empty rollup with explicit capacities.
  ///
  /// Every capacity must be positive. A zero capacity is rejected with
  /// [`Error::Capacity`] instead of silently degrading to an unbounded or
  /// disabled container.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Capacity`] when a configured capacity is zero or when a
  /// [`BoundedLru`] rejects its capacity.
  pub fn with_cfg(cfg: UsageRollupCfg) -> Result<Self> {
    for cap in [
      cfg.realtime_cap,
      cfg.recent_cap,
      cfg.internal_cap,
      cfg.max_pending_bucket,
    ] {
      if cap == 0 || cap >= MAX_LRU_CAP {
        return Err(Error::Capacity { cap });
      }
    }
    Ok(Self {
      hourly_pending: HashMap::new(),
      daily_pending: HashMap::new(),
      org_hourly_pending: HashMap::new(),
      org_daily_pending: HashMap::new(),
      org_hourly_total: HashMap::new(),
      active_hour: 0,
      active_seen_cur: HashSet::new(),
      active_seen_prev: HashSet::new(),
      active_pending: HashMap::new(),
      realtime: bounded(cfg.realtime_cap)?,
      recent_hourly: bounded(cfg.recent_cap)?,
      recent_daily: bounded(cfg.recent_cap)?,
      internal_realtime: bounded(cfg.internal_cap)?,
      max_pending_bucket: cfg.max_pending_bucket,
      dropped_pending_cnt: 0,
    })
  }

  /// Folds one usage slice into every pending bucket it contributes to.
  ///
  /// Returns `false` when the slice is empty, names no protocol engine, or is
  /// non-billable (system org or flagged internal), which only updates the
  /// bounded internal observation.
  pub fn ingest(&mut self, slice: UsageSlice) -> bool {
    if slice.is_zero() {
      return false;
    }
    let Some(key) = UsageKey::from_slice(&slice) else {
      return false;
    };
    let counter = UsageCounter::from_slice(&slice);
    let Ok(scope) = OrgScope::from_raw(slice.org_id) else {
      return false;
    };
    if scope.is_system() || slice.is_internal() {
      merge_counter(&self.internal_realtime, (key.engine, key.node_id), counter);
      return false;
    }
    let bucket_hour = BucketKind::Hourly.window_id(slice.window_start_ms);
    let bucket_day = BucketKind::Daily.window_id(slice.window_start_ms);
    self.announce_active(key.org_id, bucket_hour);
    merge_engine(
      &mut self.hourly_pending,
      &mut self.dropped_pending_cnt,
      self.max_pending_bucket,
      (key, bucket_hour),
      counter,
    );
    merge_engine(
      &mut self.daily_pending,
      &mut self.dropped_pending_cnt,
      self.max_pending_bucket,
      (key, bucket_day),
      counter,
    );
    // The org total budget is wider than the detail budget, so a saturated
    // detail map never drops the org-level bill.
    let cap = self.org_cap();
    let mut hourly_pending = OrgPending {
      map: &mut self.org_hourly_pending,
      total: Some(&mut self.org_hourly_total),
      dropped: &mut self.dropped_pending_cnt,
      cap,
    };
    hourly_pending.merge(
      OrgBucket {
        org_id: key.org_id,
        bucket: bucket_hour,
        node_id: key.node_id,
        window_start_ms: bucket_hour.saturating_mul(HOUR_MS),
      },
      counter,
    );
    let mut daily_pending = OrgPending {
      map: &mut self.org_daily_pending,
      total: None,
      dropped: &mut self.dropped_pending_cnt,
      cap,
    };
    daily_pending.merge(
      OrgBucket {
        org_id: key.org_id,
        bucket: bucket_day,
        node_id: key.node_id,
        window_start_ms: bucket_day.saturating_mul(DAY_MS),
      },
      counter,
    );
    merge_counter(&self.realtime, key, counter);
    merge_counter(&self.recent_hourly, (key, bucket_hour), counter);
    merge_counter(&self.recent_daily, (key, bucket_day), counter);
    true
  }

  /// Records activity for the production ledger rows built by a flush.
  ///
  /// CPU and storage rows bypass the diagnostic rollup in billing-only mode,
  /// so the active-org index is fed from the ledger keys themselves. Seen
  /// buckets stay in the hourly LRU and emit at most one marker per org-hour.
  pub(crate) fn note_active_row_li(
    &mut self,
    batch_li: &[(UsageTarget, Vec<UsageRow>)],
  ) -> Result<()> {
    for (target, row_li) in batch_li {
      if !matches!(target, UsageTarget::Engine(_)) {
        continue;
      }
      for row in row_li {
        let Some(table) = record_table_id(&row.key) else {
          continue;
        };
        if !matches!(
          table,
          SYS_USAGE_CPU_HOURLY | SYS_USAGE_STORAGE_HOURLY | SYS_USAGE_STORAGE_GAP
        ) {
          continue;
        }
        let bytes = row
          .key
          .get(PREFIX_LEN..PREFIX_LEN + ID_LEN)
          .ok_or(Error::CorruptValue)?;
        let org_id = u64::from_be_bytes(bytes.try_into().map_err(|_| Error::CorruptValue)?);
        let bucket_hour = usage_hour(row, table)?;
        self.announce_active(org_id, bucket_hour);
      }
    }
    Ok(())
  }

  /// Records one org-hour in the activity directory at most once per hour.
  ///
  /// The seen set rotates by UTC hour (`cur -> prev`) so crossing an hour
  /// boundary drops old entries in one shot without LRU thrashing.
  fn announce_active(&mut self, org_id: u64, bucket_hour: u64) {
    if bucket_hour > self.active_hour {
      if bucket_hour == self.active_hour.saturating_add(1) {
        self.active_seen_prev = take(&mut self.active_seen_cur);
      } else {
        self.active_seen_prev.clear();
        self.active_seen_cur.clear();
      }
      self.active_hour = bucket_hour;
    }
    let already_seen = if bucket_hour == self.active_hour {
      self.active_seen_cur.contains(&org_id)
    } else if bucket_hour.saturating_add(1) == self.active_hour {
      self.active_seen_prev.contains(&org_id)
    } else {
      false
    };
    if already_seen {
      return;
    }
    let key = (org_id, bucket_hour);
    if self.active_pending.contains_key(&key) {
      return;
    }
    if self.active_pending.len() >= self.org_cap() {
      return;
    }
    self.active_pending.insert(key, ());
    if bucket_hour == self.active_hour && self.active_seen_cur.len() < DEFAULT_ACTIVE_SEEN_CAP {
      self.active_seen_cur.insert(org_id);
    } else if bucket_hour.saturating_add(1) == self.active_hour
      && self.active_seen_prev.len() < DEFAULT_ACTIVE_SEEN_CAP
    {
      self.active_seen_prev.insert(org_id);
    }
  }

  /// Capacity of the org total maps.
  fn org_cap(&self) -> usize {
    self
      .max_pending_bucket
      .saturating_mul(ORG_CAP_FACTOR)
      .min(MAX_LRU_CAP - 1)
  }

  /// Engine-local hourly bucket of `key`.
  #[inline]
  #[must_use]
  pub fn hourly_for(&self, key: UsageKey, bucket_hour: u64) -> Option<UsageCounter> {
    self.hourly_pending.get(&(key, bucket_hour)).copied()
  }

  /// Engine-local daily bucket of `key`.
  #[inline]
  #[must_use]
  pub fn daily_for(&self, key: UsageKey, bucket_day: u64) -> Option<UsageCounter> {
    self.daily_pending.get(&(key, bucket_day)).copied()
  }

  /// Non-billable internal counters of one engine and node.
  #[inline]
  #[must_use]
  pub fn internal_for(&self, engine: EngineKind, node_id: u64) -> Option<UsageCounter> {
    counter_get(&self.internal_realtime, &(engine, node_id))
  }

  /// Total hourly counters across every engine, database, role and node of one
  /// org.
  ///
  /// Counters are commutative, so the result never depends on map iteration
  /// order and never picks an arbitrary node or window of a merged row.
  #[must_use]
  pub fn org_total(&self, org_id: u64) -> Option<UsageCounter> {
    self.org_hourly_total.get(&org_id).copied()
  }

  /// Number of engine-local hourly buckets.
  #[inline]
  #[must_use]
  pub fn hourly_cnt(&self) -> usize {
    self.hourly_pending.len()
  }

  /// Number of engine-local daily buckets.
  #[inline]
  #[must_use]
  pub fn daily_cnt(&self) -> usize {
    self.daily_pending.len()
  }

  /// Number of pending bucket keys refused because a map reached its ceiling.
  #[inline]
  #[must_use]
  pub const fn dropped_pending_cnt(&self) -> u64 {
    self.dropped_pending_cnt
  }

  /// Whether no pending billable bucket remains.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.hourly_pending.is_empty()
      && self.daily_pending.is_empty()
      && self.org_hourly_pending.is_empty()
      && self.org_daily_pending.is_empty()
      && self.active_pending.is_empty()
  }

  /// Whether any pending map reached its 50% high-water mark.
  ///
  /// The Infra core polls this to start a flush before a map saturates, so a
  /// burst never reaches the degraded path that drops detail buckets.
  #[must_use]
  pub fn pending_high_water(&self) -> bool {
    let detail = self.max_pending_bucket;
    let total = self.org_cap();
    at_high_water(self.hourly_pending.len(), detail)
      || at_high_water(self.daily_pending.len(), detail)
      || at_high_water(self.org_hourly_pending.len(), total)
      || at_high_water(self.org_daily_pending.len(), total)
      || at_high_water(self.active_pending.len(), detail)
  }

  /// Number of activity markers not yet persisted.
  #[inline]
  #[must_use]
  pub fn active_cnt(&self) -> usize {
    self.active_pending.len()
  }

  /// Drops pending buckets and rolling observations older than the resolutions.
  pub fn prune_before(&mut self, min_hour: u64, min_day: u64) {
    self
      .hourly_pending
      .retain(|(_, bucket), _| *bucket >= min_hour);
    self
      .daily_pending
      .retain(|(_, bucket), _| *bucket >= min_day);
    prune_org_map(&mut self.org_hourly_pending, min_hour);
    prune_org_map(&mut self.org_daily_pending, min_day);
    rebuild_org_total(&self.org_hourly_pending, &mut self.org_hourly_total);
    let _ = self
      .recent_hourly
      .remove_where(|(_, bucket), _| *bucket < min_hour);
    let _ = self
      .recent_daily
      .remove_where(|(_, bucket), _| *bucket < min_day);
    self
      .active_pending
      .retain(|(_, bucket), ()| *bucket >= min_hour);
    if self.active_hour < min_hour {
      self.active_seen_cur.clear();
      self.active_seen_prev.clear();
    } else if self.active_hour == min_hour {
      self.active_seen_prev.clear();
    }
  }

  /// Encodes every pending bucket without draining the rollup.
  #[must_use]
  pub fn row_li(&self) -> Vec<UsageRow> {
    let batch_li = self.take_target_batch_li();
    let mut row_li = Vec::new();
    for (_, mut batch) in batch_li {
      row_li.append(&mut batch);
    }
    row_li
  }

  /// Keyspaces with at least one pending row.
  #[must_use]
  pub fn pending_target_li(&self) -> Vec<UsageTarget> {
    let mut flag_li = [false; EngineKind::ALL.len()];
    for (key, _) in self.hourly_pending.keys() {
      flag_li[key.engine as usize] = true;
    }
    for (key, _) in self.daily_pending.keys() {
      flag_li[key.engine as usize] = true;
    }
    let mut out = Vec::new();
    for (idx, engine) in EngineKind::ALL.into_iter().enumerate() {
      if flag_li[idx] {
        out.push(UsageTarget::Engine(engine));
      }
    }
    if !self.org_hourly_pending.is_empty()
      || !self.org_daily_pending.is_empty()
      || !self.active_pending.is_empty()
    {
      out.push(UsageTarget::Sys);
    }
    out
  }

  /// Encodes the pending rows of exactly one keyspace.
  #[must_use]
  pub fn row_li_for(&self, target: UsageTarget) -> Vec<UsageRow> {
    let mut row_li = Vec::new();
    match target {
      UsageTarget::Engine(engine) => {
        for (&(key, bucket), counter) in &self.hourly_pending {
          if key.engine == engine {
            row_li.push(engine_row(key, bucket, *counter, true));
          }
        }
        for (&(key, bucket), counter) in &self.daily_pending {
          if key.engine == engine {
            row_li.push(engine_row(key, bucket, *counter, false));
          }
        }
      }
      UsageTarget::Sys => {
        push_org_row_li(&mut row_li, &self.org_hourly_pending, true);
        push_org_row_li(&mut row_li, &self.org_daily_pending, false);
        push_active_row_li(&mut row_li, &self.active_pending);
      }
    }
    row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    row_li
  }

  /// Groups every pending row into one batch per keyspace in one `O(H + D)`
  /// pass, without draining.
  #[must_use]
  pub fn take_target_batch_li(&self) -> Vec<(UsageTarget, Vec<UsageRow>)> {
    let mut batch_map: HashMap<UsageTarget, Vec<UsageRow>> = HashMap::new();
    for (&(key, bucket), counter) in &self.hourly_pending {
      batch_map
        .entry(UsageTarget::Engine(key.engine))
        .or_default()
        .push(engine_row(key, bucket, *counter, true));
    }
    for (&(key, bucket), counter) in &self.daily_pending {
      batch_map
        .entry(UsageTarget::Engine(key.engine))
        .or_default()
        .push(engine_row(key, bucket, *counter, false));
    }
    let mut sys_li = Vec::new();
    push_org_row_li(&mut sys_li, &self.org_hourly_pending, true);
    push_org_row_li(&mut sys_li, &self.org_daily_pending, false);
    push_active_row_li(&mut sys_li, &self.active_pending);
    let mut out = Vec::with_capacity(batch_map.len() + 1);
    for engine in EngineKind::ALL {
      if let Some(mut row_li) = batch_map.remove(&UsageTarget::Engine(engine)) {
        row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
        out.push((UsageTarget::Engine(engine), row_li));
      }
    }
    if !sys_li.is_empty() {
      sys_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
      out.push((UsageTarget::Sys, sys_li));
    }
    out
  }

  /// Removes every pending row of one keyspace after a successful write.
  pub fn commit_target(&mut self, target: UsageTarget) {
    match target {
      UsageTarget::Engine(engine) => {
        self
          .hourly_pending
          .retain(|(key, _), _| key.engine != engine);
        self
          .daily_pending
          .retain(|(key, _), _| key.engine != engine);
      }
      UsageTarget::Sys => {
        self.org_hourly_pending.clear();
        self.org_daily_pending.clear();
        self.org_hourly_total.clear();
        self.active_pending.clear();
        self.active_pending.shrink_to_fit();
      }
    }
    shrink_pending(
      &mut self.hourly_pending,
      &mut self.daily_pending,
      &mut self.org_hourly_pending,
      &mut self.org_daily_pending,
    );
  }

  /// Builds cumulative diagnostic rows combining `base` with pending deltas
  /// without mutating `base` (cancel-safe across failed or dropped writes).
  pub(crate) fn cumulative_target_batch_li(&self, base: &Self) -> Vec<(UsageTarget, Vec<UsageRow>)> {
    let mut batch_map: HashMap<UsageTarget, Vec<UsageRow>> = HashMap::new();
    for (&(key, bucket), delta) in &self.hourly_pending {
      let mut total = base.hourly_pending.get(&(key, bucket)).copied().unwrap_or_default();
      total.merge(*delta);
      batch_map
        .entry(UsageTarget::Engine(key.engine))
        .or_default()
        .push(engine_row(key, bucket, total, true));
    }
    for (&(key, bucket), delta) in &self.daily_pending {
      let mut total = base.daily_pending.get(&(key, bucket)).copied().unwrap_or_default();
      total.merge(*delta);
      batch_map
        .entry(UsageTarget::Engine(key.engine))
        .or_default()
        .push(engine_row(key, bucket, total, false));
    }
    let mut sys_hourly = OrgMap::new();
    for (&k, &delta) in &self.org_hourly_pending {
      let mut total = base.org_hourly_pending.get(&k).copied().unwrap_or(delta);
      if base.org_hourly_pending.contains_key(&k) {
        total.merge(delta);
      }
      sys_hourly.insert(k, total);
    }
    let mut sys_daily = OrgMap::new();
    for (&k, &delta) in &self.org_daily_pending {
      let mut total = base.org_daily_pending.get(&k).copied().unwrap_or(delta);
      if base.org_daily_pending.contains_key(&k) {
        total.merge(delta);
      }
      sys_daily.insert(k, total);
    }
    let mut sys_li = Vec::new();
    push_org_row_li(&mut sys_li, &sys_hourly, true);
    push_org_row_li(&mut sys_li, &sys_daily, false);
    push_active_row_li(&mut sys_li, &self.active_pending);
    let mut out = Vec::with_capacity(batch_map.len() + 1);
    for engine in EngineKind::ALL {
      if let Some(mut row_li) = batch_map.remove(&UsageTarget::Engine(engine)) {
        row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
        out.push((UsageTarget::Engine(engine), row_li));
      }
    }
    if !sys_li.is_empty() {
      sys_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
      out.push((UsageTarget::Sys, sys_li));
    }
    out
  }

  /// Folds committed deltas of `target` into `base` and clears them from `self`.
  pub(crate) fn commit_cumulative_target(&mut self, base: &mut Self, target: UsageTarget) {
    match target {
      UsageTarget::Engine(engine) => {
        for (&(key, bucket), &delta) in &self.hourly_pending {
          if key.engine == engine {
            base.hourly_pending.entry((key, bucket)).or_default().merge(delta);
          }
        }
        for (&(key, bucket), &delta) in &self.daily_pending {
          if key.engine == engine {
            base.daily_pending.entry((key, bucket)).or_default().merge(delta);
          }
        }
      }
      UsageTarget::Sys => {
        for (&k, &delta) in &self.org_hourly_pending {
          if let Some(existing) = base.org_hourly_pending.get_mut(&k) {
            existing.merge(delta);
          } else {
            base.org_hourly_pending.insert(k, delta);
          }
        }
        for (&k, &delta) in &self.org_daily_pending {
          if let Some(existing) = base.org_daily_pending.get_mut(&k) {
            existing.merge(delta);
          } else {
            base.org_daily_pending.insert(k, delta);
          }
        }
      }
    }
    self.commit_target(target);
  }

  /// Drains and encodes every pending bucket.
  pub fn drain_row_li(&mut self) -> Vec<UsageRow> {
    let row_li = self.row_li();
    self.clear();
    row_li
  }

  /// Discards every pending bucket, keeping the bounded observation windows.
  pub fn clear(&mut self) {
    self.hourly_pending.clear();
    self.daily_pending.clear();
    self.org_hourly_pending.clear();
    self.org_daily_pending.clear();
    self.org_hourly_total.clear();
    self.active_pending.clear();
    shrink_pending(
      &mut self.hourly_pending,
      &mut self.daily_pending,
      &mut self.org_hourly_pending,
      &mut self.org_daily_pending,
    );
    self.active_pending.shrink_to_fit();
  }

  /// Snapshot of the bounded Prometheus lifetime counters.
  pub(crate) fn realtime_li(&self) -> Vec<(UsageKey, UsageCounter)> {
    let mut out = Vec::new();
    self
      .realtime
      .for_each(|key, counter| out.push((*key, *counter)));
    out
  }

  /// Snapshot of the rolling hourly query window.
  pub(crate) fn recent_hourly_li(&self) -> Vec<(UsageKey, u64, UsageCounter)> {
    let mut out = Vec::new();
    self
      .recent_hourly
      .for_each(|&(key, bucket), counter| out.push((key, bucket, *counter)));
    out
  }

  /// Snapshot of the rolling daily query window.
  pub(crate) fn recent_daily_li(&self) -> Vec<(UsageKey, u64, UsageCounter)> {
    let mut out = Vec::new();
    self
      .recent_daily
      .for_each(|&(key, bucket), counter| out.push((key, bucket, *counter)));
    out
  }

  /// Snapshot of the bounded non-billable internal counters.
  pub(crate) fn internal_li(&self) -> Vec<(InternalKey, UsageCounter)> {
    let mut out = Vec::new();
    self
      .internal_realtime
      .for_each(|key, counter| out.push((*key, *counter)));
    out
  }
}

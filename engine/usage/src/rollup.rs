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

use core::hash::Hash;

use anydb_base::{BoundedLru, DatabaseId, EngineKind, OrgId, OrgScope, RoleId, UsageSlice};
use anydb_tuple::{ID_LEN, KeyBuf, PREFIX_LEN};
use ihash::{HashMap, HashMapExt};

use crate::{
  bucket::{
    BucketKind, DAY_MS, HOUR_MS, UsageCounter, UsageKey, UsageRow, UsageTarget, UsageTotal,
  },
  codec::{encode_engine_value, encode_total_value},
  error::{Error, Result},
  key::{
    SYS_USAGE_CPU_HOURLY, SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY,
    SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY, active_bucket_key, engine_daily_key,
    engine_hourly_key, org_daily_key, org_hourly_key, record_table_id,
  },
  owner::usage_hour,
};

/// Default capacity of every bounded observation window.
pub const DEFAULT_USAGE_CAP: usize = 65_536;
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
  /// `(org, bucket_hour)` pairs already announced to the activity directory.
  active_seen: BoundedLru<(u64, u64), ()>,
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
      active_seen: reclaimed(DEFAULT_USAGE_CAP),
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
      active_seen: bounded(cfg.max_pending_bucket)?,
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

  /// Records one org-hour in the activity directory at most once.
  ///
  /// A marker is remembered as announced only after it entered
  /// `active_pending`. Marking a refused marker would lose that org
  /// permanently, because no later slice would ever queue it again.
  fn announce_active(&mut self, org_id: u64, bucket_hour: u64) {
    let key = (org_id, bucket_hour);
    if self.active_seen.update(&key, |_| {}) {
      return;
    }
    if self.active_pending.len() >= self.org_cap() {
      return;
    }
    self.active_pending.insert(key, ());
    self.active_seen.insert(key, ());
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
    let _ = self
      .active_seen
      .remove_where(|(_, bucket), ()| *bucket < min_hour);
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
  ///
  /// The caller moves each batch into its in-flight container and then calls
  /// [`Self::commit_target`] with no `.await` in between. That ordering is the
  /// cancel-safe invariant: a dropped flush future keeps the exact rows and
  /// [`crate::FlushToken`] in flight, so the retry is idempotent, while the
  /// committed rollup entry can never be folded into an attempted token again.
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

/// Emits the rows of one org total map.
fn push_org_row_li(row_li: &mut Vec<UsageRow>, map: &OrgMap, hourly: bool) {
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
fn push_active_row_li(row_li: &mut Vec<UsageRow>, map: &HashMap<(u64, u64), ()>) {
  for &(org_id, bucket) in map.keys() {
    row_li.push(UsageRow {
      target: UsageTarget::Sys,
      key: active_bucket_key(org_id, bucket),
      value: KeyBuf::new(),
    });
  }
}

/// Drops org buckets below one resolution.
fn prune_org_map(map: &mut OrgMap, min_bucket: u64) {
  map.retain(|(_, bucket, _), _| *bucket >= min_bucket);
}

/// Builds one engine bucket row.
fn engine_row(key: UsageKey, bucket: u64, counter: UsageCounter, hourly: bool) -> UsageRow {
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
fn at_high_water(len: usize, cap: usize) -> bool {
  len.saturating_mul(HIGH_WATER_DEN) >= cap.saturating_mul(HIGH_WATER_NUM)
}

/// Releases the backing allocation of every drained pending map.
fn shrink_pending(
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
fn merge_engine(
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
fn reclaimed<K, V>(cap: usize) -> BoundedLru<K, V>
where
  K: Eq + Hash + 'static,
  V: 'static,
{
  BoundedLru::with_reclaim(cap)
    .unwrap_or_else(|_| BoundedLru::with_const_cap::<DEFAULT_USAGE_CAP>())
}

/// Creates one bounded counter LRU with an idle reclaim hook.
fn bounded<K, V>(cap: usize) -> Result<BoundedLru<K, V>>
where
  K: Eq + Hash + 'static,
  V: 'static,
{
  BoundedLru::with_reclaim(cap).map_err(|_| Error::Capacity { cap })
}

/// Rebuilds the incremental org hourly sum after a prune.
fn rebuild_org_total(pending: &OrgMap, total: &mut OrgTotalMap) {
  total.clear();
  for (&(org_id, ..), row) in pending {
    total.entry(org_id).or_default().merge(row.counter());
  }
}

/// Merges one counter into a bounded LRU.
fn merge_counter<K>(lru: &CounterLru<K>, key: K, delta: UsageCounter)
where
  K: Eq + Hash + 'static,
{
  // One lookup: an in-place update, or the insert when the key is absent.
  if !lru.update(&key, |counter| counter.merge(delta)) {
    let _ = lru.insert(key, delta);
  }
}

/// Reads one counter from a bounded LRU.
fn counter_get<K>(lru: &CounterLru<K>, key: &K) -> Option<UsageCounter>
where
  K: Eq + Hash + 'static,
{
  lru.peek(key)
}

//! Infra-core usage rollup over hourly, daily and cross-engine tenant buckets.
//!
//! Pending (not yet persisted) deltas and the monotonic Prometheus counters are
//! separate maps: a flush drains only the deltas, so a scrape after a flush
//! keeps every counter at or above its previous value.

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, UsageSlice};
use ihash::HashMap;

use crate::{
  bucket::{DAY_MS, HOUR_MS, UsageCounter, UsageKey, UsageRow, UsageTarget, UsageTotal},
  codec::{encode_total_value, encode_value},
  key::{
    SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY, engine_daily_key, engine_hourly_key,
    tenant_daily_key, tenant_hourly_key,
  },
};

type EngineMap = HashMap<(UsageKey, u64), UsageCounter>;
/// `(bucket, engine, role, node) -> total` for one `(tenant, database)`.
type TenantDbMap = HashMap<(u64, EngineKind, u64, u64), UsageTotal>;
type TenantMap = HashMap<(u64, u64), TenantDbMap>;

/// Cross-engine billing rollup owned by the Infra core.
#[derive(Debug, Default)]
pub struct UsageRollup {
  /// Pending engine-local hourly buckets keyed by `(key, bucket_hour)`.
  pub(crate) hourly_pending: EngineMap,
  /// Pending engine-local daily buckets keyed by `(key, bucket_day)`.
  pub(crate) daily_pending: EngineMap,
  /// Pending tenant hourly totals keyed by `(tenant, db)` then node identity.
  pub(crate) tenant_hourly_pending: TenantMap,
  /// Pending tenant daily totals keyed by `(tenant, db)` then node identity.
  pub(crate) tenant_daily_pending: TenantMap,
  /// Monotonic lifetime counters exposed to Prometheus.
  pub(crate) realtime: HashMap<UsageKey, UsageCounter>,
}

impl UsageRollup {
  /// Creates an empty rollup.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Folds one usage slice into every pending bucket it contributes to.
  ///
  /// Returns `false` when the slice is empty, belongs to the system tenant or
  /// names no protocol engine.
  pub fn ingest(&mut self, slice: UsageSlice) -> bool {
    if slice.is_zero() || slice.tenant_id == 0 {
      return false;
    }
    let Some(key) = UsageKey::from_slice(&slice) else {
      return false;
    };
    let counter = UsageCounter::from_slice(&slice);
    let bucket_hour = slice.window_start_ms / HOUR_MS;
    let bucket_day = slice.window_start_ms / DAY_MS;

    merge_engine(&mut self.hourly_pending, (key, bucket_hour), counter);
    merge_engine(&mut self.daily_pending, (key, bucket_day), counter);
    merge_total(
      &mut self.tenant_hourly_pending,
      (key.tenant_id, key.db_id),
      (bucket_hour, key.engine, key.role_id, key.node_id),
      bucket_hour.saturating_mul(HOUR_MS),
      counter,
    );
    merge_total(
      &mut self.tenant_daily_pending,
      (key.tenant_id, key.db_id),
      (bucket_day, key.engine, key.role_id, key.node_id),
      bucket_day.saturating_mul(DAY_MS),
      counter,
    );
    self
      .realtime
      .entry(key)
      .and_modify(|prev| prev.merge(counter))
      .or_insert(counter);
    true
  }

  /// Folds every slice of one batch, returning how many were accepted.
  pub fn ingest_li(&mut self, slice_li: &[UsageSlice]) -> usize {
    slice_li.iter().filter(|slice| self.ingest(**slice)).count()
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

  /// Hourly tenant total across every engine, role, node and bucket of one
  /// database.
  ///
  /// The outer map is keyed by `(tenant, database)`, so this scans only the
  /// buckets recorded for that database instead of every tenant row.
  #[must_use]
  pub fn tenant_total(&self, tenant_id: u64, db_id: u64) -> Option<UsageTotal> {
    let db_map = self.tenant_hourly_pending.get(&(tenant_id, db_id))?;
    let mut total: Option<UsageTotal> = None;
    for &one in db_map.values() {
      match &mut total {
        Some(agg) => agg.merge(one),
        None => total = Some(one),
      }
    }
    total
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

  /// Whether no pending bucket remains.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.hourly_pending.is_empty()
      && self.daily_pending.is_empty()
      && self.tenant_hourly_pending.is_empty()
      && self.tenant_daily_pending.is_empty()
  }

  /// Drops pending buckets older than the given resolutions.
  pub fn prune_before(&mut self, min_hour: u64, min_day: u64) {
    self
      .hourly_pending
      .retain(|(_, bucket), _| *bucket >= min_hour);
    self
      .daily_pending
      .retain(|(_, bucket), _| *bucket >= min_day);
    prune_tenant_map(&mut self.tenant_hourly_pending, min_hour);
    prune_tenant_map(&mut self.tenant_daily_pending, min_day);
  }

  /// Encodes every pending bucket without draining the rollup.
  #[must_use]
  pub fn row_li(&self) -> Vec<UsageRow> {
    let mut row_li = Vec::new();
    for target in self.pending_target_li() {
      row_li.extend(self.row_li_for(target));
    }
    row_li
  }

  /// Keyspaces with at least one pending row.
  #[must_use]
  pub fn pending_target_li(&self) -> Vec<UsageTarget> {
    let mut target_li = Vec::new();
    for engine in EngineKind::ALL {
      if self
        .hourly_pending
        .keys()
        .any(|(key, _)| key.engine == engine)
        || self
          .daily_pending
          .keys()
          .any(|(key, _)| key.engine == engine)
      {
        target_li.push(UsageTarget::Engine(engine));
      }
    }
    if !self.tenant_hourly_pending.is_empty() || !self.tenant_daily_pending.is_empty() {
      target_li.push(UsageTarget::Sys);
    }
    target_li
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
        push_tenant_row_li(&mut row_li, &self.tenant_hourly_pending, true);
        push_tenant_row_li(&mut row_li, &self.tenant_daily_pending, false);
      }
    }
    row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    row_li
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
        self.tenant_hourly_pending.clear();
        self.tenant_daily_pending.clear();
      }
    }
  }

  /// Drains and encodes every pending bucket.
  pub fn drain_row_li(&mut self) -> Vec<UsageRow> {
    let row_li = self.row_li();
    self.clear();
    row_li
  }

  /// Discards every pending bucket, keeping the monotonic counters.
  pub fn clear(&mut self) {
    self.hourly_pending.clear();
    self.daily_pending.clear();
    self.tenant_hourly_pending.clear();
    self.tenant_daily_pending.clear();
  }
}

/// Emits the rows of one tenant total map.
fn push_tenant_row_li(row_li: &mut Vec<UsageRow>, map: &TenantMap, hourly: bool) {
  for (&(tenant_id, db_id), db_map) in map {
    for (&(bucket, engine, role_id, node_id), total) in db_map {
      let key = if hourly {
        tenant_hourly_key(tenant_id, bucket, engine, db_id, role_id, node_id)
      } else {
        tenant_daily_key(tenant_id, bucket, engine, db_id, role_id, node_id)
      };
      row_li.push(UsageRow {
        target: UsageTarget::Sys,
        key,
        value: encode_total_value(total),
      });
    }
  }
}

/// Drops tenant buckets below one resolution.
fn prune_tenant_map(map: &mut TenantMap, min_bucket: u64) {
  map.retain(|_, db_map| {
    db_map.retain(|(bucket, ..), _| *bucket >= min_bucket);
    !db_map.is_empty()
  });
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
    TenantId::new(key.tenant_id),
    DatabaseId::new(key.db_id),
    RoleId::new(key.role_id),
  );
  counter.apply(&mut slice);
  slice.window_start_ms = bucket.saturating_mul(width);
  UsageRow {
    target: UsageTarget::Engine(key.engine),
    key: if table_id == SYS_USAGE_ENGINE_HOURLY {
      engine_hourly_key(&key, bucket)
    } else {
      engine_daily_key(&key, bucket)
    },
    value: encode_value(&slice),
  }
}

/// Merges one counter into an engine map.
fn merge_engine(map: &mut EngineMap, key: (UsageKey, u64), counter: UsageCounter) {
  map
    .entry(key)
    .and_modify(|prev| prev.merge(counter))
    .or_insert(counter);
}

/// Merges one counter into a tenant node map.
fn merge_total(
  map: &mut TenantMap,
  db_key: (u64, u64),
  node_key: (u64, EngineKind, u64, u64),
  window_start_ms: u64,
  counter: UsageCounter,
) {
  let total = UsageTotal::from_counter(db_key.0, node_key.3, window_start_ms, counter);
  map
    .entry(db_key)
    .or_default()
    .entry(node_key)
    .and_modify(|prev| prev.merge(total))
    .or_insert(total);
}

//! Infra-core usage rollup over hourly, daily and cross-engine tenant buckets.

use core::{hash::Hash, mem::take};

use anydb_base::UsageSlice;
use ihash::HashMap;

use crate::{
  bucket::{DAY_MS, HOUR_MS, UsageKey, UsageRow, UsageTarget},
  codec::encode_value,
  key::{engine_daily_key, engine_hourly_key, tenant_daily_key, tenant_hourly_key},
};

type EngineMap = HashMap<(UsageKey, u64), UsageSlice>;
type TenantMap = HashMap<(u64, u64, u64, u64), UsageSlice>;

/// Cross-engine billing rollup owned by the Infra core.
#[derive(Debug, Default)]
pub struct UsageRollup {
  /// Engine-local hourly buckets keyed by `(key, bucket_hour)`.
  pub(crate) hourly_map: EngineMap,
  /// Engine-local daily buckets keyed by `(key, bucket_day)`.
  pub(crate) daily_map: EngineMap,
  /// Cross-engine hourly tenant totals keyed by `(tenant, db, role, bucket_hour)`.
  pub(crate) tenant_hourly_map: TenantMap,
  /// Cross-engine daily tenant totals keyed by `(tenant, db, role, bucket_day)`.
  pub(crate) tenant_daily_map: TenantMap,
}

impl UsageRollup {
  /// Creates an empty rollup.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Folds one usage slice into every bucket it contributes to.
  pub fn ingest(&mut self, slice: UsageSlice) {
    if slice.is_zero() || slice.tenant_id == 0 {
      return;
    }
    let Some(key) = UsageKey::from_slice(&slice) else {
      return;
    };
    let bucket_hour = slice.window_start_ms / HOUR_MS;
    let bucket_day = slice.window_start_ms / DAY_MS;

    let mut hourly = slice;
    hourly.window_start_ms = bucket_hour.saturating_mul(HOUR_MS);
    merge_into(&mut self.hourly_map, (key, bucket_hour), hourly);

    let mut daily = slice;
    daily.window_start_ms = bucket_day.saturating_mul(DAY_MS);
    merge_into(&mut self.daily_map, (key, bucket_day), daily);

    let mut tenant_hourly = slice;
    tenant_hourly.node_id = 0;
    tenant_hourly.window_start_ms = bucket_hour.saturating_mul(HOUR_MS);
    merge_into(
      &mut self.tenant_hourly_map,
      (key.tenant_id, key.db_id, key.role_id, bucket_hour),
      tenant_hourly,
    );

    let mut tenant_daily = slice;
    tenant_daily.node_id = 0;
    tenant_daily.window_start_ms = bucket_day.saturating_mul(DAY_MS);
    merge_into(
      &mut self.tenant_daily_map,
      (key.tenant_id, key.db_id, key.role_id, bucket_day),
      tenant_daily,
    );
  }

  /// Folds every slice of one batch.
  pub fn ingest_li(&mut self, slice_li: &[UsageSlice]) {
    for &slice in slice_li {
      self.ingest(slice);
    }
  }

  /// Engine-local hourly bucket of `key`.
  #[inline]
  #[must_use]
  pub fn hourly_for(&self, key: UsageKey, bucket_hour: u64) -> Option<UsageSlice> {
    self.hourly_map.get(&(key, bucket_hour)).copied()
  }

  /// Engine-local daily bucket of `key`.
  #[inline]
  #[must_use]
  pub fn daily_for(&self, key: UsageKey, bucket_day: u64) -> Option<UsageSlice> {
    self.daily_map.get(&(key, bucket_day)).copied()
  }

  /// Cross-engine hourly tenant total for one role.
  #[inline]
  #[must_use]
  pub fn tenant_hourly_for(
    &self,
    tenant_id: u64,
    db_id: u64,
    role_id: u64,
    bucket_hour: u64,
  ) -> Option<UsageSlice> {
    self
      .tenant_hourly_map
      .get(&(tenant_id, db_id, role_id, bucket_hour))
      .copied()
  }

  /// Cross-engine daily tenant total for one role.
  #[inline]
  #[must_use]
  pub fn tenant_daily_for(
    &self,
    tenant_id: u64,
    db_id: u64,
    role_id: u64,
    bucket_day: u64,
  ) -> Option<UsageSlice> {
    self
      .tenant_daily_map
      .get(&(tenant_id, db_id, role_id, bucket_day))
      .copied()
  }

  /// Hourly tenant total across every role and engine of one database.
  #[must_use]
  pub fn tenant_total(&self, tenant_id: u64, db_id: u64) -> Option<UsageSlice> {
    let mut total: Option<UsageSlice> = None;
    for (&(tid, did, ..), &slice) in &self.tenant_hourly_map {
      if tid == tenant_id && did == db_id {
        match &mut total {
          Some(agg) => agg.merge(slice),
          None => total = Some(slice),
        }
      }
    }
    total
  }

  /// Number of engine-local hourly buckets.
  #[inline]
  #[must_use]
  pub fn hourly_cnt(&self) -> usize {
    self.hourly_map.len()
  }

  /// Number of engine-local daily buckets.
  #[inline]
  #[must_use]
  pub fn daily_cnt(&self) -> usize {
    self.daily_map.len()
  }

  /// Whether no bucket was accumulated.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.hourly_map.is_empty() && self.daily_map.is_empty()
  }

  /// Encodes every current bucket without draining the rollup.
  #[must_use]
  pub fn row_li(&self) -> Vec<UsageRow> {
    row_li_from(
      &self.hourly_map,
      &self.daily_map,
      &self.tenant_hourly_map,
      &self.tenant_daily_map,
    )
  }

  /// Drains and encodes every pending bucket.
  pub fn drain_row_li(&mut self) -> Vec<UsageRow> {
    let hourly_map = take(&mut self.hourly_map);
    let daily_map = take(&mut self.daily_map);
    let tenant_hourly_map = take(&mut self.tenant_hourly_map);
    let tenant_daily_map = take(&mut self.tenant_daily_map);
    row_li_from(
      &hourly_map,
      &daily_map,
      &tenant_hourly_map,
      &tenant_daily_map,
    )
  }

  /// Discards every accumulated bucket.
  pub fn clear(&mut self) {
    self.hourly_map.clear();
    self.daily_map.clear();
    self.tenant_hourly_map.clear();
    self.tenant_daily_map.clear();
  }
}

fn merge_into<K>(map: &mut HashMap<K, UsageSlice>, key: K, slice: UsageSlice)
where
  K: Eq + Hash,
{
  map
    .entry(key)
    .and_modify(|prev| prev.merge(slice))
    .or_insert(slice);
}

fn row_li_from(
  hourly_map: &EngineMap,
  daily_map: &EngineMap,
  tenant_hourly_map: &TenantMap,
  tenant_daily_map: &TenantMap,
) -> Vec<UsageRow> {
  let mut row_li = Vec::with_capacity(
    hourly_map.len() + daily_map.len() + tenant_hourly_map.len() + tenant_daily_map.len(),
  );
  for (&(key, bucket), slice) in hourly_map {
    row_li.push(UsageRow {
      target: UsageTarget::Engine(key.engine),
      key: engine_hourly_key(&key, bucket),
      value: encode_value(slice),
    });
  }
  for (&(key, bucket), slice) in daily_map {
    row_li.push(UsageRow {
      target: UsageTarget::Engine(key.engine),
      key: engine_daily_key(&key, bucket),
      value: encode_value(slice),
    });
  }
  for (&(tenant_id, db_id, role_id, bucket), slice) in tenant_hourly_map {
    row_li.push(UsageRow {
      target: UsageTarget::Sys,
      key: tenant_hourly_key(tenant_id, db_id, role_id, bucket),
      value: encode_value(slice),
    });
  }
  for (&(tenant_id, db_id, role_id, bucket), slice) in tenant_daily_map {
    row_li.push(UsageRow {
      target: UsageTarget::Sys,
      key: tenant_daily_key(tenant_id, db_id, role_id, bucket),
      value: encode_value(slice),
    });
  }
  row_li.sort_unstable_by(|left, right| {
    left
      .target
      .cmp(&right.target)
      .then_with(|| left.key.cmp(&right.key))
  });
  row_li
}

//! Worker-core local usage aggregation table flushed in low-frequency batches.

use core::mem::take;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, UsageSlice, UserId};
use ihash::HashMap;

use crate::{bucket::HOUR_MS, owner::UsageOwner};

/// Default entry threshold triggering an early batch handoff.
pub const LOCAL_USAGE_FLUSH_THRESHOLD: usize = 4_096;
/// Hard cap on distinct keys retained on one worker core during an outage.
pub const LOCAL_USAGE_HARD_CAP: usize = 65_536;

/// Flag marking a non-billable internal slice inside [`LocalUsageKey::flags`].
const INTERNAL_FLAG: u8 = 0x80;
/// Mask extracting the [`EngineKind`] discriminant from [`LocalUsageKey::flags`].
const ENGINE_MASK: u8 = 0x7f;

/// Aggregation key for one worker-core local usage bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LocalUsageKey {
  /// Organization identifier (`0` for internal traffic).
  pub org_id: u64,
  /// Database identifier.
  pub db_id: u64,
  /// Authenticated user identifier (`0` when unattributed).
  pub user_id: u64,
  /// Role identifier preserved for diagnostic rollups (`0` for storage-only deltas).
  pub role_id: u64,
  /// UTC hour bucket (`timestamp_ms / HOUR_MS`).
  pub hour: u64,
  /// Packed engine discriminant and internal traffic flag.
  flags: u8,
}

impl LocalUsageKey {
  /// Builds one key from explicit owner fields.
  #[inline]
  #[must_use]
  pub const fn new(owner: UsageOwner, role_id: u64, hour: u64, internal: bool) -> Self {
    let flags = (owner.engine as u8 & ENGINE_MASK) | if internal { INTERNAL_FLAG } else { 0 };
    let user_id = match owner.user_id {
      Some(id) => id.get(),
      None => 0,
    };
    Self {
      org_id: owner.org_id.get(),
      db_id: owner.db_id.get(),
      user_id,
      role_id,
      hour,
      flags,
    }
  }

  /// Builds a key from one worker [`UsageSlice`].
  #[inline]
  #[must_use]
  pub fn from_slice(slice: &UsageSlice) -> Option<Self> {
    let engine = slice.engine()?;
    let owner = UsageOwner {
      org_id: OrgId::new(slice.org_id),
      engine,
      db_id: DatabaseId::new(slice.db_id),
      user_id: (slice.user_id != 0).then_some(UserId::new(slice.user_id)),
    };
    Some(Self::new(
      owner,
      slice.role_id,
      slice.window_start_ms / HOUR_MS,
      slice.is_internal(),
    ))
  }

  /// Builds a key for one storage occupancy delta.
  #[inline]
  #[must_use]
  pub const fn for_storage(owner: UsageOwner, at_ms: u64) -> Self {
    Self::new(owner, 0, at_ms / HOUR_MS, false)
  }

  /// Engine family encoded in this key.
  #[inline]
  #[must_use]
  pub fn engine_kind(self) -> Option<EngineKind> {
    EngineKind::from_tag(self.flags & ENGINE_MASK)
  }

  /// Whether this key tracks non-billable internal traffic.
  #[inline]
  #[must_use]
  pub const fn is_internal(self) -> bool {
    (self.flags & INTERNAL_FLAG) != 0
  }

  /// Converts this key to a [`UsageOwner`] for storage ledger accounting.
  #[inline]
  #[must_use]
  pub fn owner(self) -> Option<UsageOwner> {
    let engine = self.engine_kind()?;
    Some(UsageOwner {
      org_id: OrgId::new(self.org_id),
      engine,
      db_id: DatabaseId::new(self.db_id),
      user_id: (self.user_id != 0).then_some(UserId::new(self.user_id)),
    })
  }
}

/// Fixed-size scalar deltas accumulated locally on one SQL worker core.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocalUsageValue {
  /// Compute node identifier stamped onto reconstructed slices.
  pub node_id: u64,
  /// Latest window timestamp observed inside the hour.
  pub window_start_ms: u64,
  /// Monotonic thread CPU nanoseconds (billable CPU ledger).
  pub cpu_ns: u64,
  /// SQL execution CPU microseconds (diagnostic rollup).
  pub sql_cpu_us: u64,
  /// TiKV CPU microseconds (diagnostic rollup).
  pub tikv_cpu_us: u64,
  /// Processed key count (diagnostic rollup).
  pub read_op_cnt: u64,
  /// Bytes read from TiKV (diagnostic rollup).
  pub processed_byte_cnt: u64,
  /// Bytes written to TiKV (diagnostic rollup).
  pub write_byte_cnt: u64,
  /// Net storage byte delta inside this hour.
  pub storage_net_byte: i128,
  /// Time-weighted storage occupancy delta inside this hour.
  pub storage_weighted_byte_ms: i128,
  /// Latest storage transition timestamp folded into this bucket.
  pub storage_max_at_ms: u64,
}

impl LocalUsageValue {
  /// Folds one [`UsageSlice`] into this bucket with saturating arithmetic.
  #[inline]
  pub fn add_slice(&mut self, slice: &UsageSlice) {
    self.node_id = slice.node_id;
    self.window_start_ms = self.window_start_ms.max(slice.window_start_ms);
    self.cpu_ns = self.cpu_ns.saturating_add(slice.cpu_ns);
    self.sql_cpu_us = self.sql_cpu_us.saturating_add(slice.sql_cpu_us);
    self.tikv_cpu_us = self.tikv_cpu_us.saturating_add(slice.tikv_cpu_us);
    self.read_op_cnt = self.read_op_cnt.saturating_add(slice.read_op_cnt);
    self.processed_byte_cnt = self
      .processed_byte_cnt
      .saturating_add(slice.processed_byte_cnt);
    self.write_byte_cnt = self.write_byte_cnt.saturating_add(slice.write_byte_cnt);
  }

  /// Folds one storage occupancy delta, returning `false` on `i128` overflow.
  #[inline]
  pub fn add_storage(&mut self, at_ms: u64, net_byte: i128, weighted_byte_ms: i128) -> bool {
    let Some(next_net) = self.storage_net_byte.checked_add(net_byte) else {
      return false;
    };
    let Some(next_weighted) = self.storage_weighted_byte_ms.checked_add(weighted_byte_ms) else {
      return false;
    };
    self.storage_net_byte = next_net;
    self.storage_weighted_byte_ms = next_weighted;
    self.storage_max_at_ms = self.storage_max_at_ms.max(at_ms);
    true
  }

  /// Merges another aggregated bucket into this one.
  #[inline]
  pub fn merge_from(&mut self, other: Self) -> bool {
    if other.node_id != 0 {
      self.node_id = other.node_id;
    }
    self.window_start_ms = self.window_start_ms.max(other.window_start_ms);
    self.cpu_ns = self.cpu_ns.saturating_add(other.cpu_ns);
    self.sql_cpu_us = self.sql_cpu_us.saturating_add(other.sql_cpu_us);
    self.tikv_cpu_us = self.tikv_cpu_us.saturating_add(other.tikv_cpu_us);
    self.read_op_cnt = self.read_op_cnt.saturating_add(other.read_op_cnt);
    self.processed_byte_cnt = self
      .processed_byte_cnt
      .saturating_add(other.processed_byte_cnt);
    self.write_byte_cnt = self.write_byte_cnt.saturating_add(other.write_byte_cnt);
    if other.has_storage() {
      return self.add_storage(
        other.storage_max_at_ms,
        other.storage_net_byte,
        other.storage_weighted_byte_ms,
      );
    }
    true
  }

  /// Whether this bucket carries a non-zero storage delta.
  #[inline]
  #[must_use]
  pub const fn has_storage(self) -> bool {
    self.storage_net_byte != 0 || self.storage_weighted_byte_ms != 0
  }

  /// Converts the CPU and diagnostic counters back into a [`UsageSlice`].
  #[must_use]
  pub fn to_slice(self, key: LocalUsageKey) -> Option<UsageSlice> {
    let engine = key.engine_kind()?;
    if self.cpu_ns == 0
      && self.sql_cpu_us == 0
      && self.tikv_cpu_us == 0
      && self.read_op_cnt == 0
      && self.processed_byte_cnt == 0
      && self.write_byte_cnt == 0
    {
      return None;
    }
    let mut slice = UsageSlice::new(
      engine,
      self.node_id,
      OrgId::new(key.org_id),
      DatabaseId::new(key.db_id),
      RoleId::new(key.role_id),
    );
    slice.user_id = key.user_id;
    slice.cpu_ns = self.cpu_ns;
    slice.sql_cpu_us = self.sql_cpu_us;
    slice.tikv_cpu_us = self.tikv_cpu_us;
    slice.read_op_cnt = self.read_op_cnt;
    slice.processed_byte_cnt = self.processed_byte_cnt;
    slice.write_byte_cnt = self.write_byte_cnt;
    slice.window_start_ms = if self.window_start_ms != 0 {
      self.window_start_ms
    } else {
      key.hour.saturating_mul(HOUR_MS)
    };
    Some(slice.with_internal(key.is_internal()))
  }
}

/// Whole map transferred from one worker core to the Infra core via `mem::take`.
pub type LocalUsageBatch = HashMap<LocalUsageKey, LocalUsageValue>;

/// Single-core, lock-free usage aggregation table.
///
/// Hot paths update scalar fields in place with zero cross-core sends. When
/// the map reaches [`Self::flush_threshold`] or a periodic timer fires,
/// [`Self::take_batch`] swaps out the map in O(1). If the cross-core channel
/// is full, [`Self::restore_batch`] merges the batch back until the next tick;
/// new keys past [`Self::hard_cap`] are dropped and counted rather than
/// failing user SQL.
pub struct LocalUsageMap {
  map: LocalUsageBatch,
  flush_threshold: usize,
  hard_cap: usize,
  dropped_cnt: u64,
}

impl Default for LocalUsageMap {
  fn default() -> Self {
    Self::new()
  }
}

impl LocalUsageMap {
  /// Builds an empty table with default flush and memory-cap thresholds.
  #[must_use]
  pub fn new() -> Self {
    Self::with_limits(LOCAL_USAGE_FLUSH_THRESHOLD, LOCAL_USAGE_HARD_CAP)
  }

  /// Builds an empty table with explicit flush and memory-cap limits.
  #[must_use]
  pub fn with_limits(flush_threshold: usize, hard_cap: usize) -> Self {
    let cap = hard_cap.max(1);
    let threshold = flush_threshold.max(1).min(cap);
    Self {
      map: HashMap::default(),
      flush_threshold: threshold,
      hard_cap: cap,
      dropped_cnt: 0,
    }
  }

  /// Number of distinct aggregated buckets currently buffered.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  /// Whether no usage deltas are currently buffered.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  /// Whether the buffered bucket count reached the batch flush threshold.
  #[inline]
  #[must_use]
  pub fn should_flush(&self) -> bool {
    self.map.len() >= self.flush_threshold
  }

  /// Total deltas dropped because the hard memory cap was reached or overflowed.
  #[inline]
  #[must_use]
  pub const fn dropped_cnt(&self) -> u64 {
    self.dropped_cnt
  }

  /// Folds one [`UsageSlice`] into the local map without cross-core messaging.
  ///
  /// Returns `false` when the delta was dropped because the hard cap was reached.
  pub fn record_slice(&mut self, slice: UsageSlice) -> bool {
    if slice.is_zero() {
      return true;
    }
    let Some(key) = LocalUsageKey::from_slice(&slice) else {
      return true;
    };
    if let Some(entry) = self.map.get_mut(&key) {
      entry.add_slice(&slice);
      return true;
    }
    if self.map.len() >= self.hard_cap {
      self.record_drop();
      return false;
    }
    let mut value = LocalUsageValue::default();
    value.add_slice(&slice);
    self.map.insert(key, value);
    true
  }

  /// Folds one storage occupancy delta directly into the local map.
  ///
  /// Returns `false` when the delta was dropped due to overflow or the hard cap.
  pub fn record_storage_delta(&mut self, owner: UsageOwner, at_ms: u64, net_byte: i128) -> bool {
    if net_byte == 0 || at_ms == u64::MAX {
      return true;
    }
    let Some(weighted) = net_byte.checked_mul(i128::from(HOUR_MS - at_ms % HOUR_MS)) else {
      self.record_drop();
      return false;
    };
    let key = LocalUsageKey::for_storage(owner, at_ms);
    if let Some(entry) = self.map.get_mut(&key) {
      if !entry.add_storage(at_ms, net_byte, weighted) {
        self.record_drop();
        return false;
      }
      return true;
    }
    if self.map.len() >= self.hard_cap {
      self.record_drop();
      return false;
    }
    let mut value = LocalUsageValue::default();
    if !value.add_storage(at_ms, net_byte, weighted) {
      self.record_drop();
      return false;
    }
    self.map.insert(key, value);
    true
  }

  /// Swaps out the current aggregated batch in O(1) via `mem::take`.
  #[inline]
  #[must_use]
  pub fn take_batch(&mut self) -> LocalUsageBatch {
    take(&mut self.map)
  }

  /// Re-absorbs a batch that could not be enqueued onto a full cross-core ring.
  ///
  /// Returns the number of entries dropped due to overflow or the hard cap.
  pub fn restore_batch(&mut self, batch: LocalUsageBatch) -> u64 {
    if batch.is_empty() {
      return 0;
    }
    if self.map.is_empty() && batch.len() <= self.hard_cap {
      self.map = batch;
      return 0;
    }
    let mut dropped = 0_u64;
    for (key, value) in batch {
      if let Some(entry) = self.map.get_mut(&key) {
        if !entry.merge_from(value) {
          self.record_drop();
          dropped = dropped.saturating_add(1);
        }
        continue;
      }
      if self.map.len() >= self.hard_cap {
        self.record_drop();
        dropped = dropped.saturating_add(1);
        continue;
      }
      self.map.insert(key, value);
    }
    dropped
  }

  /// Increments the drop counter when a delta cannot be retained.
  fn record_drop(&mut self) {
    self.dropped_cnt = self.dropped_cnt.saturating_add(1);
  }
}

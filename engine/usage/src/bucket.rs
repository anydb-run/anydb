//! Fixed-size usage bucket keys and persisted row identity.

use core::mem::size_of;

use anydb_base::{DatabaseId, EngineKind, OwnedDatum, RoleId, TenantId, UsageSlice};
use anydb_tuple::KeyBuf;

/// Milliseconds in one hourly billing bucket.
pub const HOUR_MS: u64 = 3_600_000;
/// Milliseconds in one daily billing bucket.
pub const DAY_MS: u64 = 86_400_000;

/// Resolution of one persisted usage bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum BucketKind {
  /// One hour.
  Hourly,
  /// One day.
  Daily,
}

impl BucketKind {
  /// Canonical lowercase label used by JSON and Prometheus output.
  #[inline]
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Hourly => "hourly",
      Self::Daily => "daily",
    }
  }

  /// Bucket width in milliseconds.
  #[inline]
  #[must_use]
  pub const fn width_ms(self) -> u64 {
    match self {
      Self::Hourly => HOUR_MS,
      Self::Daily => DAY_MS,
    }
  }

  /// Bucket identifier of one window start timestamp.
  #[inline]
  #[must_use]
  pub const fn window_id(self, window_start_ms: u64) -> u64 {
    window_start_ms / self.width_ms()
  }

  /// Canonical start timestamp of one bucket.
  #[inline]
  #[must_use]
  pub const fn start_ms(self, window_id: u64) -> u64 {
    window_id.saturating_mul(self.width_ms())
  }
}

/// Identity of one billable counter group inside one engine keyspace.
///
/// The engine and role identify the protocol owner, while the node keeps
/// per-worker counters separable until the Infra core rolls them up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct UsageKey {
  /// Engine that emitted the usage.
  pub engine: EngineKind,
  /// Cluster node identifier.
  pub node_id: u64,
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Database identifier inside the engine.
  pub db_id: u64,
  /// Authenticated role or ACL user identifier.
  pub role_id: u64,
}

impl UsageKey {
  /// Builds a key from a worker slice.
  #[inline]
  #[must_use]
  pub fn from_slice(slice: &UsageSlice) -> Option<Self> {
    Some(Self {
      engine: slice.engine()?,
      node_id: slice.node_id,
      tenant_id: slice.tenant_id,
      db_id: slice.db_id,
      role_id: slice.role_id,
    })
  }

  /// Builds a key from explicit identifiers.
  #[inline]
  #[must_use]
  pub const fn new(
    engine: EngineKind,
    node_id: u64,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> Self {
    Self {
      engine,
      node_id,
      tenant_id: tenant_id.get(),
      db_id: db_id.get(),
      role_id: role_id.get(),
    }
  }
}

/// Keyspace a persisted usage row belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum UsageTarget {
  /// Cross-engine tenant total in `<prefix>_sys`.
  Sys,
  /// Engine-local bucket in `<prefix>_<engine>`.
  Engine(EngineKind),
}

/// Eight billing counters without any identity header.
///
/// Keys carry the identity, so a map value stays exactly 64 bytes instead of
/// repeating the 48-byte `(engine, node, tenant, db, role)` tuple.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UsageCounter {
  /// Worker core CPU time in microseconds.
  pub sql_cpu_us: u64,
  /// TiKV storage/coprocessor CPU time in microseconds.
  pub tikv_cpu_us: u64,
  /// Logical read RPC or KV lookup count.
  pub read_op_cnt: u64,
  /// Logical write/mutation count.
  pub write_op_cnt: u64,
  /// Bytes scanned or read from storage.
  pub processed_byte_cnt: u64,
  /// Bytes written to storage.
  pub write_byte_cnt: u64,
  /// Wire bytes exchanged with the client.
  pub net_byte_cnt: u64,
  /// Net change in logical user storage bytes.
  pub logical_byte_delta: i64,
}

const _: () = assert!(size_of::<UsageCounter>() == 64);

impl UsageCounter {
  /// Copies the counters of one slice.
  #[inline]
  #[must_use]
  pub const fn from_slice(slice: &UsageSlice) -> Self {
    Self {
      sql_cpu_us: slice.sql_cpu_us,
      tikv_cpu_us: slice.tikv_cpu_us,
      read_op_cnt: slice.read_op_cnt,
      write_op_cnt: slice.write_op_cnt,
      processed_byte_cnt: slice.processed_byte_cnt,
      write_byte_cnt: slice.write_byte_cnt,
      net_byte_cnt: slice.net_byte_cnt,
      logical_byte_delta: slice.logical_byte_delta,
    }
  }

  /// Folds another counter with saturating addition.
  #[inline]
  pub fn merge(&mut self, other: Self) {
    self.sql_cpu_us = self.sql_cpu_us.saturating_add(other.sql_cpu_us);
    self.tikv_cpu_us = self.tikv_cpu_us.saturating_add(other.tikv_cpu_us);
    self.read_op_cnt = self.read_op_cnt.saturating_add(other.read_op_cnt);
    self.write_op_cnt = self.write_op_cnt.saturating_add(other.write_op_cnt);
    self.processed_byte_cnt = self
      .processed_byte_cnt
      .saturating_add(other.processed_byte_cnt);
    self.write_byte_cnt = self.write_byte_cnt.saturating_add(other.write_byte_cnt);
    self.net_byte_cnt = self.net_byte_cnt.saturating_add(other.net_byte_cnt);
    self.logical_byte_delta = self
      .logical_byte_delta
      .saturating_add(other.logical_byte_delta);
  }

  /// Writes these counters into one usage slice.
  #[inline]
  pub fn apply(self, slice: &mut UsageSlice) {
    slice.sql_cpu_us = self.sql_cpu_us;
    slice.tikv_cpu_us = self.tikv_cpu_us;
    slice.read_op_cnt = self.read_op_cnt;
    slice.write_op_cnt = self.write_op_cnt;
    slice.processed_byte_cnt = self.processed_byte_cnt;
    slice.write_byte_cnt = self.write_byte_cnt;
    slice.net_byte_cnt = self.net_byte_cnt;
    slice.logical_byte_delta = self.logical_byte_delta;
  }

  /// Whether every billable counter is zero.
  #[inline]
  #[must_use]
  pub const fn is_zero(&self) -> bool {
    self.sql_cpu_us == 0
      && self.tikv_cpu_us == 0
      && self.read_op_cnt == 0
      && self.write_op_cnt == 0
      && self.processed_byte_cnt == 0
      && self.write_byte_cnt == 0
      && self.net_byte_cnt == 0
      && self.logical_byte_delta == 0
  }

  /// Renders the counters in `DBA_ANYDB_USAGE` column order.
  ///
  /// The order is CPU, read/write operations, byte counters and finally the
  /// signed storage delta, matching the Oracle dictionary layout. Callers that
  /// expose a different projection reorder these eight slots.
  #[inline]
  #[must_use]
  pub fn as_datum_array(&self) -> [OwnedDatum; 8] {
    [
      OwnedDatum::Uint8(self.sql_cpu_us),
      OwnedDatum::Uint8(self.tikv_cpu_us),
      OwnedDatum::Uint8(self.read_op_cnt),
      OwnedDatum::Uint8(self.write_op_cnt),
      OwnedDatum::Uint8(self.processed_byte_cnt),
      OwnedDatum::Uint8(self.write_byte_cnt),
      OwnedDatum::Uint8(self.net_byte_cnt),
      OwnedDatum::Int8(self.logical_byte_delta),
    ]
  }
}

/// Cross-engine tenant total row identity plus its counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UsageTotal {
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Cluster node identifier.
  pub node_id: u64,
  /// Canonical bucket start timestamp in Unix milliseconds.
  pub window_start_ms: u64,
  /// Worker core CPU time in microseconds.
  pub sql_cpu_us: u64,
  /// TiKV storage/coprocessor CPU time in microseconds.
  pub tikv_cpu_us: u64,
  /// Logical read RPC or KV lookup count.
  pub read_op_cnt: u64,
  /// Logical write/mutation count.
  pub write_op_cnt: u64,
  /// Bytes scanned or read from storage.
  pub processed_byte_cnt: u64,
  /// Bytes written to storage.
  pub write_byte_cnt: u64,
  /// Wire bytes exchanged with the client.
  pub net_byte_cnt: u64,
  /// Net change in logical user storage bytes.
  pub logical_byte_delta: i64,
}

impl UsageTotal {
  /// Builds one total from a counter and its identity.
  #[inline]
  #[must_use]
  pub fn from_counter(
    tenant_id: u64,
    node_id: u64,
    window_start_ms: u64,
    counter: UsageCounter,
  ) -> Self {
    Self {
      tenant_id,
      node_id,
      window_start_ms,
      sql_cpu_us: counter.sql_cpu_us,
      tikv_cpu_us: counter.tikv_cpu_us,
      read_op_cnt: counter.read_op_cnt,
      write_op_cnt: counter.write_op_cnt,
      processed_byte_cnt: counter.processed_byte_cnt,
      write_byte_cnt: counter.write_byte_cnt,
      net_byte_cnt: counter.net_byte_cnt,
      logical_byte_delta: counter.logical_byte_delta,
    }
  }

  /// Borrows the counters of this total.
  #[inline]
  #[must_use]
  pub fn counter(&self) -> UsageCounter {
    UsageCounter {
      sql_cpu_us: self.sql_cpu_us,
      tikv_cpu_us: self.tikv_cpu_us,
      read_op_cnt: self.read_op_cnt,
      write_op_cnt: self.write_op_cnt,
      processed_byte_cnt: self.processed_byte_cnt,
      write_byte_cnt: self.write_byte_cnt,
      net_byte_cnt: self.net_byte_cnt,
      logical_byte_delta: self.logical_byte_delta,
    }
  }

  /// Folds another total of the same tenant and node.
  #[inline]
  pub fn merge(&mut self, other: Self) {
    self.sql_cpu_us = self.sql_cpu_us.saturating_add(other.sql_cpu_us);
    self.tikv_cpu_us = self.tikv_cpu_us.saturating_add(other.tikv_cpu_us);
    self.read_op_cnt = self.read_op_cnt.saturating_add(other.read_op_cnt);
    self.write_op_cnt = self.write_op_cnt.saturating_add(other.write_op_cnt);
    self.processed_byte_cnt = self
      .processed_byte_cnt
      .saturating_add(other.processed_byte_cnt);
    self.write_byte_cnt = self.write_byte_cnt.saturating_add(other.write_byte_cnt);
    self.net_byte_cnt = self.net_byte_cnt.saturating_add(other.net_byte_cnt);
    self.logical_byte_delta = self
      .logical_byte_delta
      .saturating_add(other.logical_byte_delta);
  }
}

/// One encoded usage row ready for a keyspace write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageRow {
  /// Keyspace the row is written to.
  pub target: UsageTarget,
  /// Logical key inside that keyspace, inline up to 64 bytes.
  pub key: KeyBuf,
  /// Enveloped value encoded from [`UsageSlice`] or [`UsageTotal`].
  ///
  /// The buffer is inline for the 116-byte envelope around the fixed core and
  /// spills only when a forward-compatible TLV trailer grows it.
  pub value: KeyBuf,
}

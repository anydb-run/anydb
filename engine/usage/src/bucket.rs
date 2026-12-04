//! Fixed-size usage bucket keys and persisted row identity.

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, UsageSlice};

use crate::codec::USAGE_VALUE_LEN;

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

/// Identity of one billable counter group.
///
/// The engine and role identify the protocol owner, while the node keeps
/// per-worker counters separable until the Infra core rolls them up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct UsageKey {
  /// Engine that emitted the usage.
  pub engine: EngineKind,
  /// Cluster node identifier.
  pub node_id: u32,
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
    node_id: u32,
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum UsageTarget {
  /// Cross-engine tenant rollup in `<prefix>_sys`.
  Sys,
  /// Engine-local bucket in `<prefix>_<engine>`.
  Engine(EngineKind),
}

/// One encoded usage row ready for a keyspace write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageRow {
  /// Keyspace the row is written to.
  pub target: UsageTarget,
  /// Logical key inside that keyspace.
  pub key: Vec<u8>,
  /// Fixed-size value encoded from [`UsageSlice`].
  pub value: [u8; USAGE_VALUE_LEN],
}

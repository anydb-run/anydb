//! Partition strategies, bounds and directory value objects.

use core::num::NonZeroU32;

use anydb_base::{ColId, TierPolicy};
use anydb_catalog::PartitionMeta as CatalogPartitionMeta;
use hipstr::LocalHipStr;

use crate::{
  error::{Error, Result},
  scheme::PartitionScheme,
  value::{BoundValue, NullRoute, PartValue, ValueKind, contains, hash_remainder_versioned},
};

/// Partitioning strategy of one level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionStrategy {
  /// Ordered, non-overlapping ranges.
  Range,
  /// Explicit value lists.
  List,
  /// Remainder of a canonical tuple hash.
  Hash {
    /// Number of hash buckets.
    modulus: u32,
  },
}

impl PartitionStrategy {
  /// Short name used by diagnostics.
  pub const fn name(self) -> &'static str {
    match self {
      Self::Range => "range",
      Self::List => "list",
      Self::Hash { .. } => "hash",
    }
  }
}

/// One partition bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartBound {
  /// Half-open `[lower, upper)` range over the partition key tuple.
  Range {
    /// Inclusive lower bound.
    lower: Vec<BoundValue>,
    /// Exclusive upper bound.
    upper: Vec<BoundValue>,
  },
  /// Explicit key tuples.
  List {
    /// Every tuple captured by this partition.
    value_li: Vec<Vec<PartValue>>,
  },
  /// Remainder of the tuple hash.
  Hash {
    /// Number of hash buckets.
    modulus: u32,
    /// Remainder captured by this partition.
    remainder: u32,
  },
  /// Every key not captured by another partition.
  Default,
}

impl PartBound {
  /// Whether this is the default bound.
  pub const fn is_default(&self) -> bool {
    matches!(self, Self::Default)
  }

  /// Whether `key` belongs to this bound under the default PG v1 hash binding.
  ///
  /// Retained temporarily for external caller `db/pg/engine/src/partition_host.rs`;
  /// new callers must use [`Self::matches_versioned`] or
  /// [`PartitionScheme::bound_matches`] so invalid bounds propagate errors.
  pub fn matches(&self, key: &[PartValue]) -> bool {
    matches!(
      self.matches_versioned(
        key,
        CatalogPartitionMeta::HASH_ALGO_PG_V1,
        CatalogPartitionMeta::HASH_LAYOUT_PG_V1,
      ),
      Ok(true)
    )
  }

  /// Whether `key` belongs to this bound under one durable hash binding.
  ///
  /// Range, list and default bounds ignore the binding; a hash bound routes
  /// through the versioned hash and rejects an unsupported binding.
  pub fn matches_versioned(
    &self,
    key: &[PartValue],
    algo_version: u16,
    layout_id: u16,
  ) -> Result<bool> {
    match self {
      Self::Range { lower, upper } => {
        // A range never captures SQL NULL: it compares unknown against every
        // concrete bound, so such a row belongs to the default partition.
        Ok(
          lower.len() == key.len()
            && upper.len() == key.len()
            && !key.iter().any(|value| matches!(value, PartValue::Null))
            && contains(lower, upper, key),
        )
      }
      Self::List { value_li } => Ok(value_li.iter().any(|tuple| tuple == key)),
      Self::Hash { modulus, remainder } => {
        let modulus =
          NonZeroU32::new(*modulus).ok_or(Error::InvalidBound("hash modulus must be positive"))?;
        Ok(hash_remainder_versioned(key, modulus, algo_version, layout_id)? == *remainder)
      }
      Self::Default => Ok(true),
    }
  }
}

/// Lifecycle phase of one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PartitionState {
  /// Accepts reads and writes.
  #[default]
  Attached,
  /// Draining: readers may still see it but new writes are rejected.
  PendingDetach {
    /// Timestamp that fences the drain operation.
    fence_ts: u64,
  },
  /// Removed from routing; its range may be destroyed.
  Detached,
}

impl PartitionState {
  /// Whether the partition may still be read.
  pub const fn is_readable(self) -> bool {
    !matches!(self, Self::Detached)
  }

  /// Whether the partition accepts new rows.
  pub const fn accepts_write(self) -> bool {
    matches!(self, Self::Attached)
  }
}

/// Per-partition metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionMeta {
  /// Unqualified partition name.
  pub name: LocalHipStr<'static>,
  /// Logical child-table identifier.
  pub table_id: u64,
  /// Physical table holding this partition's rows.
  pub phys_table_id: i64,
  /// Overrides the root tier policy for this partition.
  pub tier_policy: Option<TierPolicy>,
  /// Detach phase.
  pub state: PartitionState,
}

impl PartitionMeta {
  /// Builds an attached partition descriptor.
  pub fn new(name: impl Into<LocalHipStr<'static>>, table_id: u64, phys_table_id: i64) -> Self {
    Self {
      name: name.into(),
      table_id,
      phys_table_id,
      tier_policy: None,
      state: PartitionState::Attached,
    }
  }

  /// Attaches one tier override.
  pub fn with_tier_policy(mut self, policy: TierPolicy) -> Self {
    self.tier_policy = Some(policy);
    self
  }
}

/// One node of a partition tree.
#[derive(Debug, Clone, PartialEq)]
pub struct Partition {
  /// Partition metadata.
  pub meta: PartitionMeta,
  /// Bound at the parent level.
  pub bound: PartBound,
  /// Optional nested partition scheme.
  pub sub: Option<Box<PartitionScheme>>,
}

impl Partition {
  /// Builds a leaf partition.
  pub fn new(meta: PartitionMeta, bound: PartBound) -> Self {
    Self {
      meta,
      bound,
      sub: None,
    }
  }

  /// Attaches a nested scheme.
  pub fn with_sub(mut self, sub: PartitionScheme) -> Self {
    self.sub = Some(Box::new(sub));
    self
  }
}

/// Configuration of one partitioning level.
#[derive(Debug, Clone)]
pub struct SchemeCfg {
  /// Relation name used by diagnostics.
  pub name: LocalHipStr<'static>,
  /// Org owning the table.
  pub org_id: u64,
  /// Database owning the table.
  pub db_id: u64,
  /// Logical root table identifier.
  pub root_table_id: u64,
  /// Physical root table identifier.
  pub root_phys_table_id: i64,
  /// Partition key columns.
  pub key_col_li: Vec<ColId>,
  /// Declared value family of every key column.
  ///
  /// Supplied via [`SchemeCfg::with_key_kind_li`]; must match
  /// [`SchemeCfg::key_col_li`] in length so even `HASH` and empty schemes know
  /// their key column families.
  pub key_kind_li: Vec<ValueKind>,
  /// Strategy of this level.
  pub strategy: PartitionStrategy,
  /// Durable hash algorithm version bound to hash schemes (`0` for range/list).
  pub hash_algo_version: u16,
  /// Canonical hash input layout identifier (`0` for range/list).
  pub hash_layout_id: u16,
  /// Tier policy inherited by partitions without an override.
  pub root_tier_policy: TierPolicy,
  /// Whether publication events use the root relation identity.
  pub publish_via_partition_root: bool,
  /// Placement of `NULL` keys under a range scheme.
  pub null_route: NullRoute,
}

impl SchemeCfg {
  /// Builds a scheme configuration with empty [`SchemeCfg::key_kind_li`].
  pub fn new(
    name: impl Into<LocalHipStr<'static>>,
    root_table_id: u64,
    root_phys_table_id: i64,
    key_col_li: Vec<ColId>,
    strategy: PartitionStrategy,
  ) -> Self {
    let (hash_algo_version, hash_layout_id) = match strategy {
      PartitionStrategy::Hash { .. } => (
        CatalogPartitionMeta::HASH_ALGO_PG_V1,
        CatalogPartitionMeta::HASH_LAYOUT_PG_V1,
      ),
      PartitionStrategy::Range | PartitionStrategy::List => (
        CatalogPartitionMeta::HASH_ALGO_NONE,
        CatalogPartitionMeta::HASH_LAYOUT_NONE,
      ),
    };
    Self {
      name: name.into(),
      org_id: 0,
      db_id: 0,
      root_table_id,
      root_phys_table_id,
      key_col_li,
      key_kind_li: Vec::new(),
      strategy,
      hash_algo_version,
      hash_layout_id,
      root_tier_policy: TierPolicy::HOT_ONLY,
      publish_via_partition_root: false,
      null_route: NullRoute::Default,
    }
  }

  /// Binds an explicit durable hash algorithm version and input layout.
  #[must_use]
  pub const fn with_hash_algo(mut self, algo_version: u16, layout_id: u16) -> Self {
    self.hash_algo_version = algo_version;
    self.hash_layout_id = layout_id;
    self
  }

  /// Declares the owning org and database.
  #[must_use]
  pub const fn with_owner(mut self, org_id: u64, db_id: u64) -> Self {
    self.org_id = org_id;
    self.db_id = db_id;
    self
  }

  /// Declares the value family of every key column.
  pub fn with_key_kind_li(mut self, key_kind_li: Vec<ValueKind>) -> Self {
    self.key_kind_li = key_kind_li;
    self
  }

  /// Replaces the inherited tier policy.
  pub fn with_tier_policy(mut self, policy: TierPolicy) -> Self {
    self.root_tier_policy = policy;
    self
  }

  /// Enables or disables root-identity publication.
  pub fn with_publish_via_partition_root(mut self, publish: bool) -> Self {
    self.publish_via_partition_root = publish;
    self
  }

  /// Selects where a `NULL` range key is routed.
  pub fn with_null_route(mut self, route: NullRoute) -> Self {
    self.null_route = route;
    self
  }
}

/// One pruning predicate at one partition level.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartPred {
  /// One exact key.
  Point(Vec<PartValue>),
  /// A key interval with explicit endpoint inclusivity.
  Range {
    /// Lower bound.
    lower: Vec<BoundValue>,
    /// Upper bound.
    upper: Vec<BoundValue>,
    /// Whether the lower endpoint is included.
    lower_inclusive: bool,
    /// Whether the upper endpoint is included.
    upper_inclusive: bool,
  },
  /// A set of exact keys, used for `IN (...)` pruning.
  PointList(Vec<Vec<PartValue>>),
  /// Every row.
  All,
}

/// One pruned physical partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrunedPart {
  /// Child indexes from the root to this leaf.
  pub path: Vec<usize>,
  /// Logical table identifier.
  pub table_id: u64,
  /// Physical table identifier.
  pub phys_table_id: i64,
  /// Partition name.
  pub name: LocalHipStr<'static>,
  /// Lifecycle phase observed during pruning.
  pub state: PartitionState,
}

impl PrunedPart {
  /// Whether the partition accepts writes.
  pub const fn accepts_write(&self) -> bool {
    self.state.accepts_write()
  }
}

/// Tier placement requested by a DDL operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TierPlacement {
  /// An explicit whole-table or whole-partition policy.
  Explicit,
  /// A policy derived from range cold watermarks.
  AutoRange,
}

/// Identity used by the publication stream for one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublicationIdentity {
  /// Logical table identity emitted in `Relation` messages.
  pub table_id: u64,
  /// Physical table identity.
  pub phys_table_id: i64,
}

/// Records the value family observed at every bound position.
pub(crate) fn observe_bound(bound: &[BoundValue], kind_li: &mut [Option<ValueKind>]) -> Result<()> {
  for (position, value) in bound.iter().enumerate() {
    if let BoundValue::Value(value) = value {
      observe_kind(position, value, kind_li)?;
    }
  }
  Ok(())
}

/// Records the value family observed in one list tuple.
pub(crate) fn observe_value_li(key: &[PartValue], kind_li: &mut [Option<ValueKind>]) -> Result<()> {
  for (position, value) in key.iter().enumerate() {
    observe_kind(position, value, kind_li)?;
  }
  Ok(())
}

/// Merges one observed value family into a column slot.
///
/// SQL `NULL` never fixes a column type; it is legal in every key column.
pub(crate) fn observe_kind(
  position: usize,
  value: &PartValue,
  kind_li: &mut [Option<ValueKind>],
) -> Result<()> {
  let actual = value.value_kind();
  if actual == ValueKind::Null {
    return Ok(());
  }
  let Some(slot) = kind_li.get_mut(position) else {
    return Err(Error::InvalidBound("partition bound has too many columns"));
  };
  match slot {
    Some(expected) if *expected == actual => Ok(()),
    Some(expected) => Err(Error::PartitionKeyType {
      column: position + 1,
      expected: expected.name(),
      actual: actual.name(),
    }),
    None => Err(Error::InvalidBound(
      "partition bound refers to a key column without a declared value family",
    )),
  }
}

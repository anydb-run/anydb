//! Declarative partition directory, route pruning and attach/detach rules.
//!
//! One [`PartitionScheme`] describes one partitioning level. A partition may
//! own a nested scheme, so a root directory of range partitions can fan out
//! into list or hash sub-partitions without any extra lookup table.
//!
//! Routing is index-driven: range bounds are kept in a sorted order vector and
//! resolved with `partition_point` (`O(log P)`), list tuples live in a hash map
//! (`O(1)`) and hash remainders live in a remainder map (`O(1)`).

use core::{cmp::Ordering, num::NonZeroU32};

use anydb_base::{ColId, TierPolicy};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  host::PartitionHost,
  value::{
    BoundValue, PartValue, ValueKind, cmp_bound_key, cmp_bound_li, contains, encode_key,
    hash_remainder, intersect,
  },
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

  /// Whether `key` belongs to this bound.
  ///
  /// The default bound answers `true`: callers use this only to find rows of a
  /// default partition that a newly attached bound would capture, which is the
  /// opposite direction of normal routing.
  pub fn matches(&self, key: &[PartValue]) -> bool {
    match self {
      Self::Range { lower, upper } => {
        lower.len() == key.len() && upper.len() == key.len() && contains(lower, upper, key)
      }
      Self::List { value_li } => value_li.iter().any(|tuple| tuple == key),
      Self::Hash { modulus, remainder } => {
        NonZeroU32::new(*modulus).is_some_and(|modulus| hash_remainder(key, modulus) == *remainder)
      }
      Self::Default => true,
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
  /// Logical root table identifier.
  pub root_table_id: u64,
  /// Physical root table identifier.
  pub root_phys_table_id: i64,
  /// Partition key columns.
  pub key_col_li: Vec<ColId>,
  /// Strategy of this level.
  pub strategy: PartitionStrategy,
  /// Tier policy inherited by partitions without an override.
  pub root_tier_policy: TierPolicy,
  /// Whether publication events use the root relation identity.
  pub publish_via_partition_root: bool,
}

impl SchemeCfg {
  /// Builds a hot-only scheme with publication disabled.
  pub fn new(
    name: impl Into<LocalHipStr<'static>>,
    root_table_id: u64,
    root_phys_table_id: i64,
    key_col_li: Vec<ColId>,
    strategy: PartitionStrategy,
  ) -> Self {
    Self {
      name: name.into(),
      root_table_id,
      root_phys_table_id,
      key_col_li,
      strategy,
      root_tier_policy: TierPolicy::HOT_ONLY,
      publish_via_partition_root: false,
    }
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
}

/// Precomputed routing indexes of one level.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct SchemeIndex {
  /// Explicit range partitions sorted by lower bound.
  range_order: Vec<usize>,
  /// Canonical list tuple to partition position.
  list_map: HashMap<Vec<u8>, usize>,
  /// Hash remainder to partition position.
  hash_slot: HashMap<u32, usize>,
  /// Position of the default partition.
  default_idx: Option<usize>,
}

/// One partitioning level plus its routing indexes.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionScheme {
  /// Relation name used by diagnostics.
  pub name: LocalHipStr<'static>,
  /// Logical root table identifier.
  pub root_table_id: u64,
  /// Physical root table identifier.
  pub root_phys_table_id: i64,
  /// Partition key columns.
  pub key_col_li: Vec<ColId>,
  /// Observed value family of every key column; `None` until a concrete bound
  /// pins it down.
  pub key_kind_li: Vec<Option<ValueKind>>,
  /// Strategy of this level.
  pub strategy: PartitionStrategy,
  /// Direct children.
  part_li: Vec<Partition>,
  /// Inherited tier policy.
  pub root_tier_policy: TierPolicy,
  /// Whether publication events use the root relation identity.
  pub publish_via_partition_root: bool,
  /// Routing indexes.
  index: SchemeIndex,
}

impl PartitionScheme {
  /// Builds a level, validating bounds and precomputing its routing indexes.
  pub fn new(cfg: SchemeCfg, part_li: Vec<Partition>) -> Result<Self> {
    let mut scheme = Self {
      name: cfg.name,
      root_table_id: cfg.root_table_id,
      root_phys_table_id: cfg.root_phys_table_id,
      key_col_li: cfg.key_col_li,
      key_kind_li: Vec::new(),
      strategy: cfg.strategy,
      part_li,
      root_tier_policy: cfg.root_tier_policy,
      publish_via_partition_root: cfg.publish_via_partition_root,
      index: SchemeIndex::default(),
    };
    scheme.reindex()?;
    Ok(scheme)
  }

  /// Configuration that reproduces this level.
  pub fn cfg(&self) -> SchemeCfg {
    SchemeCfg {
      name: self.name.clone(),
      root_table_id: self.root_table_id,
      root_phys_table_id: self.root_phys_table_id,
      key_col_li: self.key_col_li.clone(),
      strategy: self.strategy,
      root_tier_policy: self.root_tier_policy,
      publish_via_partition_root: self.publish_via_partition_root,
    }
  }

  /// Direct children.
  pub fn part_li(&self) -> &[Partition] {
    &self.part_li
  }

  /// Child indexes in ascending range-bound order.
  pub(crate) fn range_order(&self) -> &[usize] {
    &self.index.range_order
  }

  /// Default partition, when present.
  pub fn default_part(&self) -> Option<&Partition> {
    self
      .index
      .default_idx
      .and_then(|idx| self.part_li.get(idx))
      .filter(|part| part.meta.state.is_readable())
  }

  /// Validates `key` against the width and observed type of every key column.
  pub fn check_key(&self, key: &[PartValue]) -> Result<()> {
    if key.len() != self.key_col_li.len() {
      return Err(Error::InvalidBound(
        "partition key width does not match scheme",
      ));
    }
    for (position, (value, kind)) in key.iter().zip(&self.key_kind_li).enumerate() {
      if let Some(expected) = kind
        && value.value_kind() != *expected
      {
        return Err(Error::PartitionKeyType {
          column: position + 1,
          expected: expected.name(),
          actual: value.kind(),
        });
      }
    }
    Ok(())
  }

  /// Routes one key tuple to a child index, including the default partition.
  fn select_point_idx(&self, key: &[PartValue]) -> Result<Option<usize>> {
    match self.strategy {
      PartitionStrategy::Range => {
        let cnt = self.index.range_order.partition_point(|&idx| {
          match &self.part_li.get(idx).map(|part| &part.bound) {
            Some(PartBound::Range { lower, .. }) => cmp_bound_key(lower, key) != Ordering::Greater,
            _ => false,
          }
        });
        if cnt > 0 {
          let idx = self.index.range_order[cnt - 1];
          if let Some(part) = self.part_li.get(idx)
            && let PartBound::Range { lower, upper } = &part.bound
            && part.meta.state.is_readable()
            && contains(lower, upper, key)
          {
            return Ok(Some(idx));
          }
        }
        Ok(self.readable_default())
      }
      PartitionStrategy::List => {
        if let Some(&idx) = self.index.list_map.get(&encode_key(key))
          && self
            .part_li
            .get(idx)
            .is_some_and(|part| part.meta.state.is_readable())
        {
          return Ok(Some(idx));
        }
        Ok(self.readable_default())
      }
      PartitionStrategy::Hash { modulus } => {
        let modulus =
          NonZeroU32::new(modulus).ok_or(Error::InvalidBound("hash modulus must be positive"))?;
        let remainder = hash_remainder(key, modulus);
        if let Some(&idx) = self.index.hash_slot.get(&remainder)
          && self
            .part_li
            .get(idx)
            .is_some_and(|part| part.meta.state.is_readable())
        {
          return Ok(Some(idx));
        }
        Ok(None)
      }
    }
  }

  /// Index of the default partition when it is still readable.
  fn readable_default(&self) -> Option<usize> {
    self.index.default_idx.filter(|&idx| {
      self
        .part_li
        .get(idx)
        .is_some_and(|part| part.meta.state.is_readable())
    })
  }

  /// Child indexes intersecting one query range.
  fn select_range_li(&self, query_lower: &[BoundValue], query_upper: &[BoundValue]) -> Vec<usize> {
    let mut out = Vec::new();
    match self.strategy {
      PartitionStrategy::Range => {
        // Skip every partition that ends at or before the query start, then
        // stop once a partition begins at or after the query end.
        let start = self.index.range_order.partition_point(|&idx| {
          match self.part_li.get(idx).map(|part| &part.bound) {
            Some(PartBound::Range { upper, .. }) => {
              cmp_bound_li(upper, query_lower) != Ordering::Greater
            }
            _ => false,
          }
        });
        for &idx in &self.index.range_order[start..] {
          let Some(part) = self.part_li.get(idx) else {
            continue;
          };
          let PartBound::Range { lower, upper } = &part.bound else {
            continue;
          };
          if cmp_bound_li(lower, query_upper) != Ordering::Less {
            break;
          }
          if part.meta.state.is_readable() && intersect(lower, upper, query_lower, query_upper) {
            out.push(idx);
          }
        }
        if let Some(idx) = self.readable_default()
          && self.default_gap_intersects(query_lower, query_upper)
        {
          out.push(idx);
        }
      }
      PartitionStrategy::List => {
        for (idx, part) in self.part_li.iter().enumerate() {
          if !part.meta.state.is_readable() {
            continue;
          }
          if let PartBound::List { value_li } = &part.bound
            && value_li
              .iter()
              .any(|tuple| contains(query_lower, query_upper, tuple))
          {
            out.push(idx);
          }
        }
        if let Some(idx) = self.readable_default() {
          out.push(idx);
        }
      }
      PartitionStrategy::Hash { .. } => {
        out.extend(
          self
            .part_li
            .iter()
            .enumerate()
            .filter_map(|(idx, part)| part.meta.state.is_readable().then_some(idx)),
        );
      }
    }
    out
  }

  /// Every readable child in scan order.
  fn select_all_li(&self) -> Vec<usize> {
    let mut out = Vec::with_capacity(self.part_li.len());
    match self.strategy {
      PartitionStrategy::Range => {
        out.extend(self.index.range_order.iter().copied().filter(|&idx| {
          self
            .part_li
            .get(idx)
            .is_some_and(|part| part.meta.state.is_readable())
        }));
        if let Some(idx) = self.readable_default() {
          out.push(idx);
        }
      }
      PartitionStrategy::List | PartitionStrategy::Hash { .. } => {
        out.extend(
          self
            .part_li
            .iter()
            .enumerate()
            .filter_map(|(idx, part)| part.meta.state.is_readable().then_some(idx)),
        );
      }
    }
    out
  }

  /// Whether the default partition can hold a key of the query range.
  ///
  /// Explicit ranges cover everything except their gaps; a key falls into the
  /// default partition only when the query touches one of those gaps. The
  /// search starts at the first range whose upper bound exceeds the query lower
  /// bound (`O(log P)`) and then walks only the ranges intersecting the query
  /// (`O(K)`), instead of scanning every partition.
  fn default_gap_intersects(&self, query_lower: &[BoundValue], query_upper: &[BoundValue]) -> bool {
    let order = &self.index.range_order;
    if order.is_empty() {
      return true;
    }
    let start = order.partition_point(|&idx| match self.part_li.get(idx).map(|part| &part.bound) {
      Some(PartBound::Range { upper, .. }) => cmp_bound_li(upper, query_lower) != Ordering::Greater,
      _ => false,
    });
    // Every explicit range ends at or before the query start, so the whole
    // query lies in default territory.
    if start == order.len() {
      return true;
    }
    let mut covered_until = query_lower;
    for &idx in &order[start..] {
      let Some(part) = self.part_li.get(idx) else {
        return true;
      };
      let PartBound::Range { lower, upper } = &part.bound else {
        return true;
      };
      if cmp_bound_li(lower, query_upper) != Ordering::Less {
        break;
      }
      // A detached range is no longer routed to its physical table, so its
      // keys fall through to the default partition.
      if !part.meta.state.is_readable() {
        return true;
      }
      if cmp_bound_li(covered_until, lower) == Ordering::Less {
        return true;
      }
      if cmp_bound_li(covered_until, upper) == Ordering::Less {
        covered_until = upper;
      }
      if cmp_bound_li(covered_until, query_upper) != Ordering::Less {
        return false;
      }
    }
    // The query extends past the last intersecting range.
    true
  }

  /// Validates the width and observed type of a query bound tuple.
  fn check_bound(&self, bound: &[BoundValue]) -> Result<()> {
    if bound.len() != self.key_col_li.len() {
      return Err(Error::InvalidBound(
        "partition bound width does not match scheme",
      ));
    }
    for (position, (value, kind)) in bound.iter().zip(&self.key_kind_li).enumerate() {
      if let (BoundValue::Value(value), Some(expected)) = (value, kind)
        && value.value_kind() != *expected
      {
        return Err(Error::PartitionKeyType {
          column: position + 1,
          expected: expected.name(),
          actual: value.kind(),
        });
      }
    }
    Ok(())
  }

  /// Recursively prunes one level and every readable leaf below it.
  pub(crate) fn prune_level(
    &self,
    pred_li: &[PartPred],
    level: usize,
    prefix: &mut Vec<usize>,
    out: &mut Vec<PrunedPart>,
  ) -> Result<()> {
    let idx_li = match pred_li.get(level) {
      None | Some(PartPred::All) => self.select_all_li(),
      Some(PartPred::Point(key)) => {
        self.check_key(key)?;
        self.select_point_idx(key)?.into_iter().collect()
      }
      Some(PartPred::Range { lower, upper }) => {
        self.check_bound(lower)?;
        self.check_bound(upper)?;
        if cmp_bound_li(lower, upper) == Ordering::Less {
          self.select_range_li(lower, upper)
        } else {
          Vec::new()
        }
      }
    };
    for idx in idx_li {
      let Some(part) = self.part_li.get(idx) else {
        continue;
      };
      prefix.push(idx);
      match &part.sub {
        Some(sub) => sub.prune_level(pred_li, level + 1, prefix, out)?,
        None => out.push(PrunedPart {
          path: prefix.clone(),
          table_id: part.meta.table_id,
          phys_table_id: part.meta.phys_table_id,
          name: part.meta.name.clone(),
          state: part.meta.state,
        }),
      }
      prefix.pop();
    }
    Ok(())
  }

  /// Rebuilds the routing indexes and rejects overlapping bounds.
  fn reindex(&mut self) -> Result<()> {
    let key_cnt = self.key_col_li.len();
    if key_cnt == 0 {
      return Err(Error::InvalidBound(
        "partition key must have at least one column",
      ));
    }
    let mut kind_li = vec![None; key_cnt];
    let mut name_set = HashSet::with_capacity(self.part_li.len());
    for part in &self.part_li {
      if matches!(part.meta.state, PartitionState::Detached) {
        continue;
      }
      if !name_set.insert(part.meta.name.clone()) {
        return Err(Error::DuplicatePartition(part.meta.name.clone()));
      }
    }
    let mut index = SchemeIndex::default();
    match self.strategy {
      PartitionStrategy::Range => {
        let mut order = Vec::with_capacity(self.part_li.len());
        for (idx, part) in self.part_li.iter().enumerate() {
          if matches!(part.meta.state, PartitionState::Detached) {
            continue;
          }
          match &part.bound {
            PartBound::Range { lower, upper } => {
              if lower.len() != key_cnt || upper.len() != key_cnt {
                return Err(Error::InvalidBound("range bound width does not match key"));
              }
              if cmp_bound_li(lower, upper) != Ordering::Less {
                return Err(Error::InvalidBound(
                  "range lower bound must precede its upper bound",
                ));
              }
              observe_bound(lower, &mut kind_li)?;
              observe_bound(upper, &mut kind_li)?;
              order.push(idx);
            }
            PartBound::Default => set_default(&mut index, idx)?,
            _ => return Err(Error::InvalidBound("range scheme requires range bounds")),
          }
        }
        order.sort_unstable_by(|&left, &right| {
          let left = &self.part_li[left].bound;
          let right = &self.part_li[right].bound;
          match (left, right) {
            (PartBound::Range { lower: left, .. }, PartBound::Range { lower: right, .. }) => {
              cmp_bound_li(left, right)
            }
            _ => Ordering::Equal,
          }
        });
        for window in order.windows(2) {
          let prev = &self.part_li[window[0]];
          let next = &self.part_li[window[1]];
          if let (
            PartBound::Range {
              upper: prev_upper, ..
            },
            PartBound::Range {
              lower: next_lower, ..
            },
          ) = (&prev.bound, &next.bound)
            && cmp_bound_li(prev_upper, next_lower) == Ordering::Greater
          {
            return Err(Error::PartitionOverlap {
              existing: prev.meta.name.clone(),
              incoming: next.meta.name.clone(),
            });
          }
        }
        index.range_order = order;
      }
      PartitionStrategy::List => {
        let mut map = HashMap::with_capacity(self.part_li.len());
        for (idx, part) in self.part_li.iter().enumerate() {
          if matches!(part.meta.state, PartitionState::Detached) {
            continue;
          }
          match &part.bound {
            PartBound::List { value_li } => {
              if value_li.is_empty() {
                return Err(Error::InvalidBound(
                  "list partition requires at least one value",
                ));
              }
              for tuple in value_li {
                if tuple.len() != key_cnt {
                  return Err(Error::InvalidBound("list value width does not match key"));
                }
                observe_value_li(tuple, &mut kind_li)?;
                let key = encode_key(tuple);
                if let Some(previous) = map.insert(key, idx) {
                  return Err(Error::PartitionOverlap {
                    existing: self.part_li[previous].meta.name.clone(),
                    incoming: part.meta.name.clone(),
                  });
                }
              }
            }
            PartBound::Default => set_default(&mut index, idx)?,
            _ => return Err(Error::InvalidBound("list scheme requires list bounds")),
          }
        }
        index.list_map = map;
      }
      PartitionStrategy::Hash { modulus } => {
        if modulus == 0 {
          return Err(Error::InvalidBound("hash modulus must be positive"));
        }
        let mut slot = HashMap::with_capacity(self.part_li.len());
        for (idx, part) in self.part_li.iter().enumerate() {
          if matches!(part.meta.state, PartitionState::Detached) {
            continue;
          }
          match &part.bound {
            PartBound::Hash {
              modulus: declared,
              remainder,
            } => {
              if *declared != modulus {
                return Err(Error::HashModulusMismatch {
                  expected: modulus,
                  actual: *declared,
                });
              }
              if *remainder >= modulus {
                return Err(Error::HashRemainderOutOfRange {
                  modulus,
                  remainder: *remainder,
                });
              }
              if let Some(previous) = slot.insert(*remainder, idx) {
                return Err(Error::PartitionOverlap {
                  existing: self.part_li[previous].meta.name.clone(),
                  incoming: part.meta.name.clone(),
                });
              }
            }
            _ => return Err(Error::InvalidBound("hash scheme requires hash bounds")),
          }
        }
        index.hash_slot = slot;
      }
    }
    self.key_kind_li = kind_li;
    self.index = index;
    Ok(())
  }

  /// Validates a candidate partition against this level without mutating it.
  pub(crate) fn validate_candidate(&self, candidate: &Partition) -> Result<()> {
    let mut part_li = self.part_li.clone();
    part_li.push(candidate.clone());
    PartitionScheme::new(self.cfg(), part_li).map(|_| ())
  }

  /// Appends one partition after validating overlap and default conflicts.
  pub fn add_partition(&mut self, candidate: Partition) -> Result<()> {
    self.validate_candidate(&candidate)?;
    self.part_li.push(candidate);
    if let Err(err) = self.reindex() {
      self.part_li.pop();
      return Err(err);
    }
    Ok(())
  }

  /// Appends a default partition, rejecting a second one.
  pub fn add_default(&mut self, candidate: Partition) -> Result<()> {
    if !candidate.bound.is_default() {
      return Err(Error::InvalidBound(
        "default partition requires a default bound",
      ));
    }
    if let Some(existing) = self.default_part() {
      return Err(Error::DuplicateDefault(existing.meta.name.clone()));
    }
    self.add_partition(candidate)
  }

  /// Marks one child as draining.
  pub fn begin_detach(&mut self, idx: usize, fence_ts: u64) -> Result<()> {
    let part = self
      .part_li
      .get_mut(idx)
      .ok_or_else(|| Error::InvalidBound("partition path does not exist"))?;
    if !matches!(part.meta.state, PartitionState::Attached) {
      return Err(Error::DetachState("partition is not attached"));
    }
    part.meta.state = PartitionState::PendingDetach { fence_ts };
    Ok(())
  }

  /// Finishes a drain and removes the child from routing.
  pub fn finish_detach(&mut self, idx: usize) -> Result<()> {
    let part = self
      .part_li
      .get_mut(idx)
      .ok_or_else(|| Error::InvalidBound("partition path does not exist"))?;
    if !matches!(part.meta.state, PartitionState::PendingDetach { .. }) {
      return Err(Error::DetachState("partition is not draining"));
    }
    part.meta.state = PartitionState::Detached;
    Ok(())
  }

  /// Marks one child and every partition below it detached, returning the
  /// partition's own physical table plus one id per leaf below it.
  ///
  /// A partitioned (non-leaf) partition owns no rows of its own in PostgreSQL,
  /// so intermediate levels contribute no range: their ids are not storage
  /// tables. Collecting the root plus every leaf here means one
  /// `DROP PARTITION` can never leak a leaf range.
  pub(crate) fn take_phys_subtree_on_detach(&mut self, idx: usize) -> Result<Vec<i64>> {
    let part = self
      .part_li
      .get_mut(idx)
      .ok_or_else(|| Error::InvalidBound("partition path does not exist"))?;
    part.meta.state = PartitionState::Detached;
    let mut phys_li = vec![part.meta.phys_table_id];
    if let Some(sub) = part.sub.as_mut() {
      for child in &mut sub.part_li {
        collect_leaf_phys(child, &mut phys_li);
      }
    }
    Ok(phys_li)
  }
}

/// Marks one sub-tree detached and collects every leaf physical id.
fn collect_leaf_phys(part: &mut Partition, phys_li: &mut Vec<i64>) {
  part.meta.state = PartitionState::Detached;
  match part.sub.as_mut() {
    Some(sub) => {
      for child in &mut sub.part_li {
        collect_leaf_phys(child, phys_li);
      }
    }
    None => phys_li.push(part.meta.phys_table_id),
  }
}

/// Collects every leaf physical id below one partition without mutating it.
fn collect_leaf_phys_ref(part: &Partition, phys_li: &mut Vec<i64>) {
  match &part.sub {
    Some(sub) => {
      for child in &sub.part_li {
        collect_leaf_phys_ref(child, phys_li);
      }
    }
    None => phys_li.push(part.meta.phys_table_id),
  }
}

/// One pruning predicate at one partition level.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartPred {
  /// One exact key.
  Point(Vec<PartValue>),
  /// A half-open key interval.
  Range {
    /// Inclusive lower bound.
    lower: Vec<BoundValue>,
    /// Exclusive upper bound.
    upper: Vec<BoundValue>,
  },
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

/// Root of a partition tree.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionDirectory {
  root: PartitionScheme,
}

impl PartitionDirectory {
  /// Builds a directory from a validated root scheme.
  pub fn new(root: PartitionScheme) -> Self {
    Self { root }
  }

  /// Root scheme.
  pub const fn root(&self) -> &PartitionScheme {
    &self.root
  }

  /// Scheme at a parent path; an empty path selects the root.
  pub fn scheme(&self, path: &[usize]) -> Option<&PartitionScheme> {
    let mut scheme = &self.root;
    for &idx in path {
      scheme = scheme.part_li.get(idx)?.sub.as_deref()?;
    }
    Some(scheme)
  }

  /// Mutable scheme at a parent path.
  pub(crate) fn scheme_mut(&mut self, path: &[usize]) -> Option<&mut PartitionScheme> {
    let mut scheme = &mut self.root;
    for &idx in path {
      scheme = scheme.part_li.get_mut(idx)?.sub.as_deref_mut()?;
    }
    Some(scheme)
  }

  /// One partition by path.
  pub fn part(&self, path: &[usize]) -> Option<&Partition> {
    let (&last, parent) = path.split_last()?;
    self.scheme(parent)?.part_li.get(last)
  }

  /// Routes one DML key through every level.
  pub fn route(&self, key_li: &[Vec<PartValue>]) -> Result<PrunedPart> {
    let mut scheme = &self.root;
    let mut path = Vec::with_capacity(key_li.len());
    for (level, key) in key_li.iter().enumerate() {
      scheme.check_key(key)?;
      let Some(idx) = scheme.select_point_idx(key)? else {
        return Err(Error::NoPartitionForRow(scheme.name.clone()));
      };
      let part = scheme
        .part_li
        .get(idx)
        .ok_or_else(|| Error::InvalidBound("partition index is out of range"))?;
      if !part.meta.state.accepts_write() {
        return Err(Error::NotAttached(part.meta.name.clone()));
      }
      path.push(idx);
      match &part.sub {
        Some(sub) => scheme = sub,
        None => {
          if level + 1 != key_li.len() {
            return Err(Error::InvalidBound("too many partition key levels"));
          }
          return Ok(PrunedPart {
            path,
            table_id: part.meta.table_id,
            phys_table_id: part.meta.phys_table_id,
            name: part.meta.name.clone(),
            state: part.meta.state,
          });
        }
      }
    }
    Err(Error::InvalidBound("missing subpartition key"))
  }

  /// Prunes the tree for a read.
  pub fn prune(&self, pred_li: &[PartPred]) -> Result<Vec<PrunedPart>> {
    let mut out = Vec::new();
    self
      .root
      .prune_level(pred_li, 0, &mut Vec::new(), &mut out)?;
    Ok(out)
  }

  /// Effective tier policy of one leaf: the nearest override, else the root.
  pub fn effective_tier(&self, path: &[usize]) -> Result<TierPolicy> {
    if path.is_empty() {
      return Err(Error::InvalidBound("empty partition path"));
    }
    let mut policy = self.root.root_tier_policy;
    let mut scheme = &self.root;
    for (depth, &idx) in path.iter().enumerate() {
      let part = scheme
        .part_li
        .get(idx)
        .ok_or_else(|| Error::InvalidBound("partition path does not exist"))?;
      if let Some(local) = part.meta.tier_policy {
        policy = local;
      }
      if depth + 1 < path.len() {
        scheme = part
          .sub
          .as_deref()
          .ok_or_else(|| Error::InvalidBound("partition path crosses a leaf"))?;
      }
    }
    Ok(policy)
  }

  /// Sets or clears the tier override of one partition.
  pub fn set_tier_policy(
    &mut self,
    path: &[usize],
    policy: Option<TierPolicy>,
    placement: TierPlacement,
  ) -> Result<()> {
    let (&last, parent) = path
      .split_last()
      .ok_or_else(|| Error::InvalidBound("empty partition path"))?;
    let scheme = self
      .scheme_mut(parent)
      .ok_or_else(|| Error::InvalidBound("partition path does not exist"))?;
    let hash = matches!(scheme.strategy, PartitionStrategy::Hash { .. });
    let part = scheme
      .part_li
      .get_mut(last)
      .ok_or_else(|| Error::InvalidBound("partition path does not exist"))?;
    if hash && placement == TierPlacement::AutoRange {
      return Err(Error::HashAutoTierForbidden(part.meta.name.clone()));
    }
    part.meta.tier_policy = policy;
    Ok(())
  }

  /// Publication identity of one leaf, honoring `publish_via_partition_root`.
  pub fn publication_identity(&self, path: &[usize]) -> Result<PublicationIdentity> {
    let part = self
      .part(path)
      .ok_or_else(|| Error::InvalidBound("partition path does not exist"))?;
    Ok(PublicationIdentity {
      table_id: if self.root.publish_via_partition_root {
        self.root.root_table_id
      } else {
        part.meta.table_id
      },
      phys_table_id: part.meta.phys_table_id,
    })
  }

  /// Validates a candidate against a parent level without attaching it.
  pub fn validate_attach(&self, parent: &[usize], candidate: &Partition) -> Result<()> {
    self
      .scheme(parent)
      .ok_or(Error::InvalidPartitionPath)?
      .validate_candidate(candidate)
  }

  /// Validates that a unique index includes every partition key column of every
  /// level leading to `path`.
  pub fn validate_unique_index(
    &self,
    path: &[usize],
    index_id: i64,
    key_col_li: &[ColId],
  ) -> Result<()> {
    let mut scheme = &self.root;
    let mut missing = !covers(&scheme.key_col_li, key_col_li);
    for &idx in path {
      let part = scheme
        .part_li
        .get(idx)
        .ok_or_else(|| Error::InvalidBound("partition path does not exist"))?;
      if let Some(sub) = &part.sub {
        missing |= !covers(&sub.key_col_li, key_col_li);
        scheme = sub;
      }
    }
    if missing {
      Err(Error::PartitionKeyNotInUnique(index_id))
    } else {
      Ok(())
    }
  }

  /// Marks one partition as draining and returns its detach fence timestamp.
  pub fn begin_detach(&mut self, path: &[usize], fence_ts: u64) -> Result<()> {
    let (&last, parent) = path
      .split_last()
      .ok_or_else(|| Error::InvalidBound("empty partition path"))?;
    self
      .scheme_mut(parent)
      .ok_or_else(|| Error::InvalidBound("partition path does not exist"))?
      .begin_detach(last, fence_ts)
  }

  /// Marks one draining partition detached.
  pub fn finish_detach(&mut self, path: &[usize]) -> Result<()> {
    let (&last, parent) = path
      .split_last()
      .ok_or_else(|| Error::InvalidBound("empty partition path"))?;
    self
      .scheme_mut(parent)
      .ok_or_else(|| Error::InvalidBound("partition path does not exist"))?
      .finish_detach(last)
  }

  /// Every physical range of one partition: its own table plus every leaf
  /// below it, without mutating the directory.
  pub(crate) fn phys_subtree(&self, path: &[usize]) -> Result<Vec<i64>> {
    let part = self.part(path).ok_or(Error::InvalidPartitionPath)?;
    let mut phys_li = vec![part.meta.phys_table_id];
    if let Some(sub) = &part.sub {
      for child in &sub.part_li {
        collect_leaf_phys_ref(child, &mut phys_li);
      }
    }
    Ok(phys_li)
  }

  /// Detaches one partition sub-tree and returns every physical range to
  /// destroy, including the partition itself and every leaf below it.
  pub(crate) fn take_phys_subtree_on_detach(&mut self, path: &[usize]) -> Result<Vec<i64>> {
    let (&last, parent) = path
      .split_last()
      .ok_or_else(|| Error::InvalidBound("empty partition path"))?;
    self
      .scheme_mut(parent)
      .ok_or_else(|| Error::InvalidBound("partition path does not exist"))?
      .take_phys_subtree_on_detach(last)
  }

  /// Attaches one partition, first checking a default partition for captured
  /// rows when both exist.
  pub async fn attach<H: PartitionHost>(
    &mut self,
    host: &H,
    parent: &[usize],
    candidate: Partition,
  ) -> Result<()> {
    if candidate.bound.is_default() {
      return self.create_default(host, parent, candidate).await;
    }
    let default = {
      let scheme = self.scheme(parent).ok_or(Error::InvalidPartitionPath)?;
      scheme.validate_candidate(&candidate)?;
      scheme
        .default_part()
        .map(|part| (part.meta.phys_table_id, part.meta.name.clone()))
    };
    if let Some((phys_table_id, name)) = default
      && host.scan_matching(phys_table_id, &candidate.bound).await? != 0
    {
      return Err(Error::PartitionOverlap {
        existing: name,
        incoming: candidate.meta.name.clone(),
      });
    }
    self
      .scheme_mut(parent)
      .ok_or(Error::InvalidPartitionPath)?
      .add_partition(candidate)
  }

  /// Creates one default partition after proving its existing rows do not
  /// belong to any explicit partition.
  pub async fn create_default<H: PartitionHost>(
    &mut self,
    host: &H,
    parent: &[usize],
    candidate: Partition,
  ) -> Result<()> {
    if !candidate.bound.is_default() {
      return Err(Error::InvalidBound(
        "default partition requires a default bound",
      ));
    }
    let explicit_li = {
      let scheme = self.scheme(parent).ok_or(Error::InvalidPartitionPath)?;
      if matches!(scheme.strategy, PartitionStrategy::Hash { .. }) {
        return Err(Error::InvalidBound("hash scheme has no default partition"));
      }
      if let Some(existing) = scheme.default_part() {
        return Err(Error::DuplicateDefault(existing.meta.name.clone()));
      }
      scheme
        .part_li
        .iter()
        .filter(|part| !part.bound.is_default() && part.meta.state.is_readable())
        .map(|part| (part.meta.name.clone(), part.bound.clone()))
        .collect::<Vec<_>>()
    };
    for (existing, bound) in explicit_li {
      if host
        .scan_matching(candidate.meta.phys_table_id, &bound)
        .await?
        != 0
      {
        return Err(Error::PartitionOverlap {
          existing,
          incoming: candidate.meta.name.clone(),
        });
      }
    }
    self
      .scheme_mut(parent)
      .ok_or(Error::InvalidPartitionPath)?
      .add_default(candidate)
  }
}

/// Records the value family observed at every bound position.
fn observe_bound(bound: &[BoundValue], kind_li: &mut [Option<ValueKind>]) -> Result<()> {
  for (position, value) in bound.iter().enumerate() {
    if let BoundValue::Value(value) = value {
      observe_kind(position, value, kind_li)?;
    }
  }
  Ok(())
}

/// Records the value family observed in one list tuple.
fn observe_value_li(key: &[PartValue], kind_li: &mut [Option<ValueKind>]) -> Result<()> {
  for (position, value) in key.iter().enumerate() {
    observe_kind(position, value, kind_li)?;
  }
  Ok(())
}

/// Merges one observed value family into a column slot.
fn observe_kind(
  position: usize,
  value: &PartValue,
  kind_li: &mut [Option<ValueKind>],
) -> Result<()> {
  let actual = value.value_kind();
  let Some(slot) = kind_li.get_mut(position) else {
    return Err(Error::InvalidBound("partition bound has too many columns"));
  };
  match slot {
    None => {
      *slot = Some(actual);
      Ok(())
    }
    Some(expected) if *expected == actual => Ok(()),
    Some(expected) => Err(Error::PartitionKeyType {
      column: position + 1,
      expected: expected.name(),
      actual: actual.name(),
    }),
  }
}

/// Registers one default partition position.
fn set_default(index: &mut SchemeIndex, idx: usize) -> Result<()> {
  if index.default_idx.replace(idx).is_some() {
    Err(Error::InvalidBound(
      "a scheme may declare only one default partition",
    ))
  } else {
    Ok(())
  }
}

/// Whether `wanted` contains every column of `required`.
fn covers(required: &[ColId], wanted: &[ColId]) -> bool {
  required.iter().all(|column| wanted.contains(column))
}

//! Declarative partition directory, route pruning and attach/detach rules.
//!
//! One [`PartitionScheme`] describes one partitioning level. A partition may
//! own a nested scheme, so a root directory of range partitions can fan out
//! into list or hash sub-partitions without any extra lookup table.
//!
//! Routing is index-driven: range bounds are kept in a sorted order vector and
//! resolved with `partition_point` (`O(log P)`), list tuples live in a hash map
//! keyed by `Box<[PartValue]>` (`O(1)`, zero allocation per lookup) and hash
//! remainders live in a remainder map (`O(1)`).

mod bound;
mod directory;
mod index;
mod prune;

use core::cmp::Ordering;

use anydb_base::{ColId, TierPolicy};
pub use bound::{
  PartBound, PartPred, Partition, PartitionMeta, PartitionState, PartitionStrategy, PrunedPart,
  PublicationIdentity, SchemeCfg, TierPlacement,
};
pub use directory::PartitionDirectory;
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt};

use self::{
  bound::{observe_bound, observe_value_li},
  index::{
    SchemeIndex, collect_leaf_phys_ref, insert_hash, insert_list, insert_range, rebuild,
    set_default,
  },
};
use crate::{
  error::{Error, Result},
  value::{BoundValue, NullRoute, PartValue, ValueKind, cmp_bound_li},
};

/// One partitioning level plus its routing indexes.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionScheme {
  /// Relation name used by diagnostics.
  pub name: LocalHipStr<'static>,
  /// Tenant owning the table.
  pub tenant_id: u64,
  /// Database owning the table.
  pub db_id: u64,
  /// Logical root table identifier.
  pub root_table_id: u64,
  /// Physical root table identifier.
  pub root_phys_table_id: i64,
  /// Partition key columns.
  key_col_li: Vec<ColId>,
  /// Observed or declared value family of every key column.
  key_kind_li: Vec<Option<ValueKind>>,
  /// Strategy of this level.
  strategy: PartitionStrategy,
  /// Placement of `NULL` range keys.
  null_route: NullRoute,
  /// Direct children.
  part_li: Vec<Partition>,
  /// Inherited tier policy.
  pub root_tier_policy: TierPolicy,
  /// Whether publication events use the root relation identity.
  pub publish_via_partition_root: bool,
  /// Durable schema epoch last published for this level.
  pub schema_epoch: u64,
  /// Routing indexes.
  index: SchemeIndex,
}

impl PartitionScheme {
  /// Builds a level, validating bounds and precomputing its routing indexes.
  pub fn new(cfg: SchemeCfg, part_li: Vec<Partition>) -> Result<Self> {
    let key_cnt = cfg.key_col_li.len();
    if key_cnt == 0 {
      return Err(Error::InvalidBound(
        "partition key must have at least one column",
      ));
    }
    if !cfg.key_kind_li.is_empty() && cfg.key_kind_li.len() != key_cnt {
      return Err(Error::InvalidBound(
        "declared partition key kinds do not match the key width",
      ));
    }
    let mut kind_li = if cfg.key_kind_li.is_empty() {
      vec![None; key_cnt]
    } else {
      cfg.key_kind_li.iter().copied().map(Some).collect()
    };
    let index = rebuild(&part_li, cfg.strategy, &mut kind_li)?;
    Ok(Self {
      name: cfg.name,
      tenant_id: cfg.tenant_id,
      db_id: cfg.db_id,
      root_table_id: cfg.root_table_id,
      root_phys_table_id: cfg.root_phys_table_id,
      key_col_li: cfg.key_col_li,
      key_kind_li: kind_li,
      strategy: cfg.strategy,
      null_route: cfg.null_route,
      part_li,
      root_tier_policy: cfg.root_tier_policy,
      publish_via_partition_root: cfg.publish_via_partition_root,
      schema_epoch: 0,
      index,
    })
  }

  /// Partition key columns.
  #[inline]
  pub fn key_col_li(&self) -> &[ColId] {
    &self.key_col_li
  }

  /// Observed or declared value family of every key column.
  #[inline]
  pub fn key_kind_li(&self) -> &[Option<ValueKind>] {
    &self.key_kind_li
  }

  /// Strategy of this level.
  #[inline]
  pub const fn strategy(&self) -> PartitionStrategy {
    self.strategy
  }

  /// Placement of `NULL` range keys.
  #[inline]
  pub const fn null_route(&self) -> NullRoute {
    self.null_route
  }

  /// Direct children.
  #[inline]
  pub fn part_li(&self) -> &[Partition] {
    &self.part_li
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
      if matches!(value, PartValue::Null) {
        continue;
      }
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

  /// Validates the width and observed type of a query bound tuple.
  fn check_bound(&self, bound: &[BoundValue]) -> Result<()> {
    if bound.len() != self.key_col_li.len() {
      return Err(Error::InvalidBound(
        "partition bound width does not match scheme",
      ));
    }
    for (position, (value, kind)) in bound.iter().zip(&self.key_kind_li).enumerate() {
      if let (BoundValue::Value(value), Some(expected)) = (value, kind)
        && value.value_kind() != ValueKind::Null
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

  /// Validates a candidate partition without cloning or reindexing the level.
  ///
  /// Every check runs before the durable catalog transition, so a rejected
  /// candidate can never leave a committed but unroutable partition behind.
  pub(crate) fn validate_candidate(&self, candidate: &Partition) -> Result<()> {
    validate_attached_tree(candidate)?;
    if self
      .part_li
      .iter()
      .any(|part| part.meta.name == candidate.meta.name && part.meta.state.is_readable())
    {
      return Err(Error::DuplicatePartition(candidate.meta.name.clone()));
    }
    match (&self.strategy, &candidate.bound) {
      (PartitionStrategy::Range, PartBound::Range { lower, upper }) => {
        if lower.len() != self.key_col_li.len() || upper.len() != self.key_col_li.len() {
          return Err(Error::InvalidBound("range bound width does not match key"));
        }
        if cmp_bound_li(lower, upper) != Ordering::Less {
          return Err(Error::InvalidBound(
            "range lower bound must precede its upper bound",
          ));
        }
        self.check_observed_bound(lower)?;
        self.check_observed_bound(upper)?;
        let position = self.index.range_order.partition_point(|&other| {
          let PartBound::Range { lower: other, .. } = &self.part_li[other].bound else {
            return false;
          };
          cmp_bound_li(other, lower) != Ordering::Greater
        });
        if position > 0 {
          let previous = self.index.range_order[position - 1];
          if let PartBound::Range { upper: prev, .. } = &self.part_li[previous].bound
            && cmp_bound_li(prev, lower) == Ordering::Greater
          {
            return Err(Error::PartitionOverlap {
              existing: self.part_li[previous].meta.name.clone(),
              incoming: candidate.meta.name.clone(),
            });
          }
        }
        if let Some(&next_idx) = self.index.range_order.get(position)
          && let PartBound::Range {
            lower: next_lower, ..
          } = &self.part_li[next_idx].bound
          && cmp_bound_li(upper, next_lower) == Ordering::Greater
        {
          return Err(Error::PartitionOverlap {
            existing: self.part_li[next_idx].meta.name.clone(),
            incoming: candidate.meta.name.clone(),
          });
        }
        Ok(())
      }
      (PartitionStrategy::Range, PartBound::Default) => {
        if self.index.default_idx.is_some() {
          return Err(Error::DuplicateDefault(candidate.meta.name.clone()));
        }
        Ok(())
      }
      (PartitionStrategy::List, PartBound::List { value_li }) => {
        if value_li.is_empty() {
          return Err(Error::InvalidBound(
            "list partition requires at least one value",
          ));
        }
        let mut own_tuple_li: HashSet<&[PartValue]> = HashSet::new();
        for tuple in value_li {
          if tuple.len() != self.key_col_li.len() {
            return Err(Error::InvalidBound("list value width does not match key"));
          }
          self.check_observed(tuple)?;
          if !own_tuple_li.insert(tuple.as_slice()) {
            return Err(Error::InvalidBound("list partition repeats a value"));
          }
          if let Some(&previous) = self.index.list_map.get(tuple.as_slice()) {
            return Err(Error::PartitionOverlap {
              existing: self.part_li[previous].meta.name.clone(),
              incoming: candidate.meta.name.clone(),
            });
          }
        }
        Ok(())
      }
      (PartitionStrategy::List, PartBound::Default) => {
        if self.index.default_idx.is_some() {
          return Err(Error::DuplicateDefault(candidate.meta.name.clone()));
        }
        Ok(())
      }
      (
        PartitionStrategy::Hash { modulus },
        PartBound::Hash {
          modulus: declared,
          remainder,
        },
      ) => {
        if *declared != *modulus {
          return Err(Error::HashModulusMismatch {
            expected: *modulus,
            actual: *declared,
          });
        }
        if *remainder >= *modulus {
          return Err(Error::HashRemainderOutOfRange {
            modulus: *modulus,
            remainder: *remainder,
          });
        }
        if let Some(&previous) = self.index.hash_slot.get(remainder) {
          return Err(Error::PartitionOverlap {
            existing: self.part_li[previous].meta.name.clone(),
            incoming: candidate.meta.name.clone(),
          });
        }
        Ok(())
      }
      (PartitionStrategy::Range, _) => {
        Err(Error::InvalidBound("range scheme requires range bounds"))
      }
      (PartitionStrategy::List, _) => Err(Error::InvalidBound("list scheme requires list bounds")),
      (PartitionStrategy::Hash { .. }, _) => {
        Err(Error::InvalidBound("hash scheme requires hash bounds"))
      }
    }
  }

  /// Checks one observed range bound against the column types.
  fn check_observed_bound(&self, bound: &[BoundValue]) -> Result<()> {
    for (position, (value, kind)) in bound.iter().zip(&self.key_kind_li).enumerate() {
      let BoundValue::Value(value) = value else {
        continue;
      };
      let actual = value.value_kind();
      if actual == ValueKind::Null {
        continue;
      }
      if let Some(expected) = kind
        && *expected != actual
      {
        return Err(Error::PartitionKeyType {
          column: position + 1,
          expected: expected.name(),
          actual: actual.name(),
        });
      }
    }
    Ok(())
  }

  /// Checks one observed tuple against the declared or inferred column types.
  fn check_observed(&self, key: &[PartValue]) -> Result<()> {
    for (position, (value, kind)) in key.iter().zip(&self.key_kind_li).enumerate() {
      let actual = value.value_kind();
      if actual == ValueKind::Null {
        continue;
      }
      if let Some(expected) = kind
        && *expected != actual
      {
        return Err(Error::PartitionKeyType {
          column: position + 1,
          expected: expected.name(),
          actual: actual.name(),
        });
      }
    }
    Ok(())
  }

  /// Appends one partition after validating overlap and default conflicts.
  pub fn add_partition(&mut self, candidate: Partition) -> Result<()> {
    self.validate_candidate(&candidate)?;
    let idx = self.part_li.len();
    self.part_li.push(candidate);
    match self.index_partition(idx) {
      Ok(()) => {
        self.index.attached_order.push(idx);
        Ok(())
      }
      Err(err) => {
        self.part_li.pop();
        self.reindex()?;
        Err(err)
      }
    }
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

  /// Marks one child as draining and propagates the phase into its sub-tree.
  pub fn begin_detach(&mut self, idx: usize, fence_ts: u64) -> Result<()> {
    let part = self
      .part_li
      .get_mut(idx)
      .ok_or(Error::InvalidPartitionPath)?;
    if !matches!(part.meta.state, PartitionState::Attached) {
      return Err(Error::DetachState("partition is not attached"));
    }
    propagate_state(part, PartitionState::PendingDetach { fence_ts });
    Ok(())
  }

  /// Finishes a drain and removes the child from routing.
  pub fn finish_detach(&mut self, idx: usize) -> Result<()> {
    {
      let part = self
        .part_li
        .get_mut(idx)
        .ok_or(Error::InvalidPartitionPath)?;
      if !matches!(part.meta.state, PartitionState::PendingDetach { .. }) {
        return Err(Error::DetachState("partition is not draining"));
      }
      propagate_state(part, PartitionState::Detached);
    }
    // A full rebuild drops the range bound, list tuples, hash slot and any
    // default slot of the retired sub-tree, so the same bound can be attached
    // again later.
    self.reindex()
  }

  /// Collects the storage ranges a sub-tree drop must destroy.
  ///
  /// A previously detached child is a live standalone table and is skipped; a
  /// non-leaf partition owns no storage of its own, so only leaf physical
  /// tables are collected.
  pub(crate) fn phys_subtree_for_drop(&self, idx: usize) -> Result<Vec<i64>> {
    let part = self.part_li.get(idx).ok_or(Error::InvalidPartitionPath)?;
    let mut phys_li = Vec::new();
    collect_leaf_phys_ref(part, &mut phys_li);
    Ok(phys_li)
  }

  /// Marks one sub-tree detached after its ranges were durably enqueued.
  pub(crate) fn mark_subtree_detached(&mut self, idx: usize) -> Result<()> {
    {
      let part = self
        .part_li
        .get_mut(idx)
        .ok_or(Error::InvalidPartitionPath)?;
      propagate_state(part, PartitionState::Detached);
    }
    self.reindex()
  }

  /// Rebuilds the routing indexes and rejects overlapping bounds.
  fn reindex(&mut self) -> Result<()> {
    let key_cnt = self.key_col_li.len();
    if key_cnt == 0 {
      return Err(Error::InvalidBound(
        "partition key must have at least one column",
      ));
    }
    let preserved: Vec<Option<ValueKind>> = self.key_kind_li.clone();
    let mut kind_li = preserved;
    self.index = rebuild(&self.part_li, self.strategy, &mut kind_li)?;
    self.key_kind_li = kind_li;
    Ok(())
  }

  /// Indexes one just-appended partition incrementally.
  fn index_partition(&mut self, idx: usize) -> Result<()> {
    match self.strategy {
      PartitionStrategy::Range => match &self.part_li[idx].bound {
        PartBound::Range { lower, upper } => {
          let (lower, upper) = (lower.clone(), upper.clone());
          observe_bound(&lower, &mut self.key_kind_li)?;
          observe_bound(&upper, &mut self.key_kind_li)?;
          insert_range(&mut self.index, &self.part_li, idx)
        }
        PartBound::Default => set_default(&mut self.index, &self.part_li, idx),
        _ => Err(Error::InvalidBound("range scheme requires range bounds")),
      },
      PartitionStrategy::List => match &self.part_li[idx].bound {
        PartBound::List { value_li } => {
          let value_li = value_li.clone();
          for tuple in &value_li {
            observe_value_li(tuple, &mut self.key_kind_li)?;
          }
          insert_list(&mut self.index, &self.part_li, idx)
        }
        PartBound::Default => set_default(&mut self.index, &self.part_li, idx),
        _ => Err(Error::InvalidBound("list scheme requires list bounds")),
      },
      PartitionStrategy::Hash { modulus } => {
        insert_hash(&mut self.index, &self.part_li, idx, modulus)
      }
    }
  }
}

/// Sets `state` on one partition and every descendant.
fn propagate_state(part: &mut Partition, state: PartitionState) {
  part.meta.state = state;
  if let Some(sub) = part.sub.as_mut() {
    for child in &mut sub.part_li {
      propagate_state(child, state);
    }
  }
}

/// Requires a candidate and every nested partition to be attached.
fn validate_attached_tree(part: &Partition) -> Result<()> {
  if !matches!(part.meta.state, PartitionState::Attached) {
    return Err(Error::NotAttached(part.meta.name.clone()));
  }
  let Some(sub) = part.sub.as_deref() else {
    return Ok(());
  };
  if sub.part_li.is_empty() {
    return Err(Error::InvalidBound("nested scheme has no partitions"));
  }
  for child in &sub.part_li {
    validate_attached_tree(child)?;
  }
  Ok(())
}

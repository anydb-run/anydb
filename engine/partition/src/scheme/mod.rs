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

use core::{cmp::Ordering, num::NonZeroU32};

use anydb_base::{ColId, TierPolicy};
pub use bound::{
  PartBound, PartPred, Partition, PartitionMeta, PartitionState, PartitionStrategy, PrunedPart,
  PublicationIdentity, SchemeCfg, TierPlacement,
};
pub use directory::PartitionDirectory;
use hipstr::LocalHipStr;

use self::{
  bound::{observe_bound, observe_value_li},
  index::{SchemeIndex, insert_hash, insert_list, insert_range, rebuild, set_default},
};
use crate::{
  error::{Error, Result},
  value::{
    BoundValue, PartValue, ValueKind, cmp_bound_key, cmp_bound_li, contains, hash_remainder,
  },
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
            && !matches!(key, [PartValue::Null])
            && contains(lower, upper, key)
          {
            return Ok(Some(idx));
          }
        }
        Ok(self.readable_default())
      }
      PartitionStrategy::List => {
        if let Some(&idx) = self.index.list_map.get(key)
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
  ///
  /// The default-gap decision is folded into the same walk, so the range
  /// binary search and coverage scan run exactly once.
  fn select_range_li(
    &self,
    query_lower: &[BoundValue],
    query_upper: &[BoundValue],
    _lower_inclusive: bool,
    upper_inclusive: bool,
  ) -> Vec<usize> {
    let mut out = Vec::new();
    match self.strategy {
      PartitionStrategy::Range => {
        let start = self.index.range_order.partition_point(|&idx| {
          match self.part_li.get(idx).map(|part| &part.bound) {
            Some(PartBound::Range { upper, .. }) => {
              cmp_bound_li(upper, query_lower) != Ordering::Greater
            }
            _ => false,
          }
        });
        let mut covered_until = query_lower.to_vec();
        let mut default_hit = self.index.default_idx.is_none();
        for &idx in &self.index.range_order[start..] {
          let Some(part) = self.part_li.get(idx) else {
            default_hit = true;
            continue;
          };
          let PartBound::Range { lower, upper } = &part.bound else {
            default_hit = true;
            continue;
          };
          let starts_after_query = if upper_inclusive {
            cmp_bound_li(lower, query_upper) == Ordering::Greater
          } else {
            cmp_bound_li(lower, query_upper) != Ordering::Less
          };
          if starts_after_query {
            break;
          }
          if cmp_bound_li(&covered_until, lower) == Ordering::Less {
            default_hit = true;
          }
          if part.meta.state.is_readable()
            && range_intersects(lower, upper, query_lower, query_upper, upper_inclusive)
          {
            out.push(idx);
          }
          if cmp_bound_li(&covered_until, upper) == Ordering::Less {
            covered_until = upper.clone();
          }
          let covered = if upper_inclusive {
            cmp_bound_li(&covered_until, query_upper) == Ordering::Greater
          } else {
            cmp_bound_li(&covered_until, query_upper) != Ordering::Less
          };
          if covered {
            break;
          }
        }
        if !covered_query(&covered_until, query_upper, upper_inclusive) {
          default_hit = true;
        }
        if default_hit && let Some(idx) = self.readable_default() {
          out.push(idx);
        }
      }
      PartitionStrategy::List => {
        for &idx in &self.index.attached_order {
          let Some(part) = self.part_li.get(idx) else {
            continue;
          };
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
        out.extend(self.index.attached_order.iter().copied().filter(|&idx| {
          self
            .part_li
            .get(idx)
            .is_some_and(|part| part.meta.state.is_readable())
        }));
      }
    }
    out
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
      Some(PartPred::PointList(key_li)) => {
        let mut out_li = Vec::with_capacity(key_li.len());
        for key in key_li {
          self.check_key(key)?;
          if let Some(idx) = self.select_point_idx(key)?
            && !out_li.contains(&idx)
          {
            out_li.push(idx);
          }
        }
        out_li
      }
      Some(PartPred::Range {
        lower,
        upper,
        lower_inclusive,
        upper_inclusive,
      }) => {
        self.check_bound(lower)?;
        self.check_bound(upper)?;
        match cmp_bound_li(lower, upper) {
          Ordering::Less => self.select_range_li(lower, upper, *lower_inclusive, *upper_inclusive),
          Ordering::Equal if *lower_inclusive && *upper_inclusive => {
            self.select_range_li(lower, upper, true, true)
          }
          _ => Vec::new(),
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

  /// Validates a candidate partition without cloning or reindexing the level.
  pub(crate) fn validate_candidate(&self, candidate: &Partition) -> Result<()> {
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
        for tuple in value_li {
          if tuple.len() != self.key_col_li.len() {
            return Err(Error::InvalidBound("list value width does not match key"));
          }
          self.check_observed(tuple)?;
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
    let part = self
      .part_li
      .get_mut(idx)
      .ok_or(Error::InvalidPartitionPath)?;
    if !matches!(part.meta.state, PartitionState::PendingDetach { .. }) {
      return Err(Error::DetachState("partition is not draining"));
    }
    propagate_state(part, PartitionState::Detached);
    detach_indexes(self, idx);
    Ok(())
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
    let part = self
      .part_li
      .get_mut(idx)
      .ok_or(Error::InvalidPartitionPath)?;
    mark_detached(part);
    detach_indexes(self, idx);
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

/// Removes a detached sub-tree from every level's attached order.
fn detach_indexes(scheme: &mut PartitionScheme, idx: usize) {
  scheme.index.attached_order.retain(|entry| *entry != idx);
  let Some(part) = scheme.part_li.get_mut(idx) else {
    return;
  };
  let Some(sub) = part.sub.as_mut() else {
    return;
  };
  let child_li: Vec<usize> = (0..sub.part_li.len()).collect();
  for child in child_li {
    detach_indexes(sub, child);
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

/// Marks one partition and every descendant detached.
fn mark_detached(part: &mut Partition) {
  propagate_state(part, PartitionState::Detached);
}

/// Collects the leaf physical tables below one partition that must be dropped.
fn collect_leaf_phys_ref(part: &Partition, phys_li: &mut Vec<i64>) {
  match &part.sub {
    Some(sub) => {
      for child in &sub.part_li {
        if matches!(child.meta.state, PartitionState::Detached) {
          continue;
        }
        collect_leaf_phys_ref(child, phys_li);
      }
    }
    None => phys_li.push(part.meta.phys_table_id),
  }
}

/// Whether a partition range intersects a query interval with explicit bounds.
fn range_intersects(
  part_lower: &[BoundValue],
  part_upper: &[BoundValue],
  query_lower: &[BoundValue],
  query_upper: &[BoundValue],
  upper_inclusive: bool,
) -> bool {
  let upper_ok = if upper_inclusive {
    cmp_bound_li(part_lower, query_upper) != Ordering::Greater
  } else {
    cmp_bound_li(part_lower, query_upper) == Ordering::Less
  };
  // Partition uppers are exclusive, so a query lower endpoint (inclusive or
  // not) never matches a partition that ends exactly at it.
  let lower_ok = cmp_bound_li(query_lower, part_upper) == Ordering::Less;
  upper_ok && lower_ok
}

/// Whether `covered_until` already reached the query end.
fn covered_query(
  covered_until: &[BoundValue],
  query_upper: &[BoundValue],
  upper_inclusive: bool,
) -> bool {
  if upper_inclusive {
    cmp_bound_li(covered_until, query_upper) == Ordering::Greater
  } else {
    cmp_bound_li(covered_until, query_upper) != Ordering::Less
  }
}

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
use anydb_catalog::PartitionMeta as CatalogPartitionMeta;
pub use bound::{
  PartBound, PartPred, Partition, PartitionMeta, PartitionState, PartitionStrategy, PrunedPart,
  PublicationIdentity, SchemeCfg, TierPlacement,
};
pub use directory::{IndexScope, PartitionDirectory};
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
  /// Org owning the table.
  pub org_id: u64,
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
  /// Durable hash algorithm version bound to this level (`0` for range/list).
  hash_algo_version: u16,
  /// Canonical hash input layout identifier bound to this level (`0` for range/list).
  hash_layout_id: u16,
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
    if cfg.key_kind_li.len() != key_cnt {
      return Err(Error::InvalidBound(
        "declared partition key kinds do not match the key width",
      ));
    }
    validate_scheme_hash_binding(cfg.strategy, cfg.hash_algo_version, cfg.hash_layout_id)?;
    // Validate every attached candidate before indexing, so one malformed
    // scheme can never be built. Detached entries are durable remnants of a
    // retired sub-tree and carry no routing guarantee.
    let mut name_set: HashSet<&str> = HashSet::with_capacity(part_li.len());
    for part in &part_li {
      if matches!(part.meta.state, PartitionState::Detached) {
        continue;
      }
      validate_part_bound(cfg.strategy, key_cnt, &part.bound)?;
      if !name_set.insert(part.meta.name.as_str()) {
        return Err(Error::DuplicatePartition(part.meta.name.clone()));
      }
    }
    drop(name_set);
    let mut kind_li: Vec<Option<ValueKind>> = cfg.key_kind_li.iter().copied().map(Some).collect();
    let index = rebuild(&part_li, cfg.strategy, &mut kind_li)?;
    Ok(Self {
      name: cfg.name,
      org_id: cfg.org_id,
      db_id: cfg.db_id,
      root_table_id: cfg.root_table_id,
      root_phys_table_id: cfg.root_phys_table_id,
      key_col_li: cfg.key_col_li,
      key_kind_li: kind_li,
      strategy: cfg.strategy,
      hash_algo_version: cfg.hash_algo_version,
      hash_layout_id: cfg.hash_layout_id,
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

  /// Durable hash algorithm version bound to this level (`0` for range/list).
  #[inline]
  pub const fn hash_algo_version(&self) -> u16 {
    self.hash_algo_version
  }

  /// Canonical hash input layout identifier bound to this level (`0` for range/list).
  #[inline]
  pub const fn hash_layout_id(&self) -> u16 {
    self.hash_layout_id
  }

  /// Validates that the bound hash algorithm version and layout are supported
  /// by this engine.
  #[inline]
  pub fn validate_hash_binding(&self) -> Result<()> {
    validate_scheme_hash_binding(self.strategy, self.hash_algo_version, self.hash_layout_id)
  }

  /// Whether `bound` matches `key` under this level's durable hash binding.
  #[inline]
  pub fn bound_matches(&self, bound: &PartBound, key: &[PartValue]) -> Result<bool> {
    self.validate_hash_binding()?;
    bound.matches_versioned(key, self.hash_algo_version, self.hash_layout_id)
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
      .default_idx()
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
    self.validate_hash_binding()?;
    validate_attached_tree(candidate)?;
    if self
      .part_li
      .iter()
      .any(|part| part.meta.name == candidate.meta.name && part.meta.state.is_readable())
    {
      return Err(Error::DuplicatePartition(candidate.meta.name.clone()));
    }
    validate_part_bound(self.strategy, self.key_col_li.len(), &candidate.bound)?;
    match (&self.strategy, &candidate.bound) {
      (PartitionStrategy::Range, PartBound::Range { lower, upper }) => {
        self.check_bound(lower)?;
        self.check_bound(upper)?;
        let order = self.index.range_order();
        let position = order.partition_point(|&other| {
          let PartBound::Range { lower: other, .. } = &self.part_li[other].bound else {
            return false;
          };
          cmp_bound_li(other, lower) != Ordering::Greater
        });
        if position > 0 {
          let previous = order[position - 1];
          if let PartBound::Range { upper: prev, .. } = &self.part_li[previous].bound
            && cmp_bound_li(prev, lower) == Ordering::Greater
          {
            return Err(Error::PartitionOverlap {
              existing: self.part_li[previous].meta.name.clone(),
              incoming: candidate.meta.name.clone(),
            });
          }
        }
        if let Some(&next_idx) = order.get(position)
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
        if self.index.default_idx().is_some() {
          return Err(Error::DuplicateDefault(candidate.meta.name.clone()));
        }
        Ok(())
      }
      (PartitionStrategy::List, PartBound::List { value_li }) => {
        let mut own_tuple_li: HashSet<&[PartValue]> = HashSet::with_capacity(value_li.len());
        for tuple in value_li {
          self.check_key(tuple)?;
          if !own_tuple_li.insert(tuple.as_slice()) {
            return Err(Error::InvalidBound("list partition repeats a value"));
          }
          let previous = self
            .index
            .list_map()
            .and_then(|map| map.get(tuple.as_slice()))
            .copied();
          if let Some(previous) = previous {
            return Err(Error::PartitionOverlap {
              existing: self.part_li[previous].meta.name.clone(),
              incoming: candidate.meta.name.clone(),
            });
          }
        }
        Ok(())
      }
      (PartitionStrategy::List, PartBound::Default) => {
        if self.index.default_idx().is_some() {
          return Err(Error::DuplicateDefault(candidate.meta.name.clone()));
        }
        Ok(())
      }
      (PartitionStrategy::Hash { .. }, PartBound::Hash { remainder, .. }) => {
        // The shape check already rejected a mismatched modulus or remainder.
        if let Some(previous) = self.index.hash_slot(*remainder) {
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

  /// Appends one partition after validating overlap and default conflicts.
  pub fn add_partition(&mut self, candidate: Partition) -> Result<()> {
    self.validate_candidate(&candidate)?;
    self.append_validated(candidate)
  }

  /// Appends one candidate the caller already validated against this level.
  ///
  /// The catalog transition uses this after its pre-commit validation, so the
  /// overlap bisect runs once instead of twice.
  pub(crate) fn append_validated(&mut self, candidate: Partition) -> Result<()> {
    let idx = self.part_li.len();
    self.part_li.push(candidate);
    match self.index_partition(idx) {
      Ok(()) => {
        self.index.push_attached(idx);
        Ok(())
      }
      Err(err) => {
        self.part_li.pop();
        self.reindex()?;
        Err(err)
      }
    }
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

  /// Whether a physical table is owned by a durably detached sub-tree.
  ///
  /// The detached phase is part of the published partition metadata, so a
  /// rebuilt directory rejects the same retired ranges as the node that ran
  /// the drop. No volatile side set is involved.
  pub(crate) fn has_detached_phys(&self, phys_table_id: i64) -> bool {
    self
      .part_li
      .iter()
      .any(|part| part_owns_detached_phys(part, phys_table_id))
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

/// Validates the durable hash algorithm version and layout for `strategy`.
fn validate_scheme_hash_binding(
  strategy: PartitionStrategy,
  algo_version: u16,
  layout_id: u16,
) -> Result<()> {
  match strategy {
    PartitionStrategy::Hash { .. } => {
      if CatalogPartitionMeta::validate_hash_spec(algo_version, layout_id).is_err() {
        return Err(Error::UnsupportedHashAlgo {
          algo_version,
          layout_id,
        });
      }
      Ok(())
    }
    PartitionStrategy::Range | PartitionStrategy::List => {
      if algo_version != CatalogPartitionMeta::HASH_ALGO_NONE
        || layout_id != CatalogPartitionMeta::HASH_LAYOUT_NONE
      {
        return Err(Error::UnsupportedHashAlgo {
          algo_version,
          layout_id,
        });
      }
      Ok(())
    }
  }
}

/// Validates the shape of one bound independently of the routing index.
///
/// `PartitionScheme::new` and `PartitionScheme::validate_candidate` share this
/// check, so a scheme constructed from durable metadata enforces exactly the
/// same invariants as one extended by `ALTER TABLE ... ATTACH PARTITION`.
fn validate_part_bound(
  strategy: PartitionStrategy,
  key_cnt: usize,
  bound: &PartBound,
) -> Result<()> {
  match (strategy, bound) {
    (PartitionStrategy::Range, PartBound::Range { lower, upper }) => {
      if lower.len() != key_cnt || upper.len() != key_cnt {
        return Err(Error::InvalidBound("range bound width does not match key"));
      }
      if bound_has_null(lower) || bound_has_null(upper) {
        return Err(Error::InvalidBound("range bound must not contain SQL NULL"));
      }
      if cmp_bound_li(lower, upper) != Ordering::Less {
        return Err(Error::InvalidBound(
          "range lower bound must precede its upper bound",
        ));
      }
      Ok(())
    }
    (PartitionStrategy::Range, PartBound::Default) => Ok(()),
    (PartitionStrategy::Range, _) => Err(Error::InvalidBound("range scheme requires range bounds")),
    (PartitionStrategy::List, PartBound::List { value_li }) => {
      if value_li.is_empty() {
        return Err(Error::InvalidBound(
          "list partition requires at least one value",
        ));
      }
      if value_li.iter().any(|tuple| tuple.len() != key_cnt) {
        return Err(Error::InvalidBound("list value width does not match key"));
      }
      Ok(())
    }
    (PartitionStrategy::List, PartBound::Default) => Ok(()),
    (PartitionStrategy::List, _) => Err(Error::InvalidBound("list scheme requires list bounds")),
    (
      PartitionStrategy::Hash { modulus },
      PartBound::Hash {
        modulus: declared,
        remainder,
      },
    ) => {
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
      Ok(())
    }
    (PartitionStrategy::Hash { .. }, _) => {
      Err(Error::InvalidBound("hash scheme requires hash bounds"))
    }
  }
}

/// Whether one bound tuple carries an explicit SQL `NULL`.
fn bound_has_null(bound: &[BoundValue]) -> bool {
  bound
    .iter()
    .any(|value| matches!(value, BoundValue::Value(PartValue::Null)))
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

/// Whether any node of one sub-tree owns `phys_table_id`.
fn subtree_has_phys(part: &Partition, phys_table_id: i64) -> bool {
  part.meta.phys_table_id == phys_table_id
    || part.sub.as_deref().is_some_and(|sub| {
      sub
        .part_li
        .iter()
        .any(|child| subtree_has_phys(child, phys_table_id))
    })
}

/// Whether one node or a nested node is detached and owns `phys_table_id`.
fn part_owns_detached_phys(part: &Partition, phys_table_id: i64) -> bool {
  (matches!(part.meta.state, PartitionState::Detached) && subtree_has_phys(part, phys_table_id))
    || part.sub.as_deref().is_some_and(|sub| {
      sub
        .part_li
        .iter()
        .any(|child| part_owns_detached_phys(child, phys_table_id))
    })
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

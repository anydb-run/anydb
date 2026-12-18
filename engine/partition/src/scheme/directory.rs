//! Root directory of a partition tree and its durable DDL transitions.

use core::slice;
use std::collections::BTreeMap;

use anydb_base::{ColId, PhysExtent, TierPolicy, TimeoutBudget};
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  host::{PartitionCatalogReq, PartitionHost},
  scheme::{
    PartPred, Partition, PartitionScheme, PartitionState, PartitionStrategy, PrunedPart,
    PublicationIdentity, TierPlacement,
    global::{GlobalIndexCleanup, decode_partition_id, encode_partition_id},
  },
  value::PartValue,
};

/// Ordered physical-table index mapping each physical table to its leaf paths.
type PhysIndex = BTreeMap<i64, Vec<Vec<usize>>>;

/// One physical table entry used while attaching a candidate sub-tree.
type PhysEntry = (i64, Vec<usize>);

/// Partition-key coverage a secondary index requires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexScope {
  /// Unique per leaf partition; no table-wide key coverage is required.
  Leaf,
  /// Unique across the whole table; must include every partition key column.
  Table,
  /// One index table under the root physical table, addressed by partition id.
  Global,
}

/// Root of a partition tree.
///
/// Retired physical ranges are recognized through the durable `Detached` phase
/// of the partition metadata, so a directory rebuilt from the catalog rejects
/// exactly the same destroyed ranges without any node-local side state.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionDirectory {
  root: PartitionScheme,
  /// Ordered `phys_table_id -> leaf paths` mapping.
  ///
  /// A unique path means one readable leaf owns the physical table. More than
  /// one path records a duplicate owner so lookups can reject it explicitly
  /// instead of silently picking one leaf.
  phys_index: PhysIndex,
}

impl PartitionDirectory {
  /// Builds a directory from a validated root scheme.
  pub fn new(root: PartitionScheme) -> Self {
    let phys_index = build_phys_index(&root);
    Self { root, phys_index }
  }

  /// Root scheme.
  #[inline]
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
      let part = scheme.part_li.get(idx).ok_or(Error::InvalidPartitionPath)?;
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
      return Err(Error::InvalidPartitionPath);
    }
    let mut policy = self.root.root_tier_policy;
    let mut scheme = &self.root;
    for (depth, &idx) in path.iter().enumerate() {
      let part = scheme.part_li.get(idx).ok_or(Error::InvalidPartitionPath)?;
      if let Some(local) = part.meta.tier_policy {
        policy = local;
      }
      if depth + 1 < path.len() {
        scheme = part.sub.as_deref().ok_or(Error::PartitionPathTooDeep)?;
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
    let (&last, parent) = path.split_last().ok_or(Error::InvalidPartitionPath)?;
    let scheme = self.scheme_mut(parent).ok_or(Error::InvalidPartitionPath)?;
    let hash = matches!(scheme.strategy, PartitionStrategy::Hash { .. });
    let part = scheme
      .part_li
      .get_mut(last)
      .ok_or(Error::InvalidPartitionPath)?;
    if hash && placement == TierPlacement::AutoRange {
      return Err(Error::HashAutoTierForbidden(part.meta.name.clone()));
    }
    part.meta.tier_policy = policy;
    Ok(())
  }

  /// Publication identity of one leaf, honoring `publish_via_partition_root`.
  pub fn publication_identity(&self, path: &[usize]) -> Result<PublicationIdentity> {
    let part = self.part(path).ok_or(Error::InvalidPartitionPath)?;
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
    self.reject_destroyed(candidate)?;
    self
      .scheme(parent)
      .ok_or(Error::InvalidPartitionPath)?
      .validate_candidate(candidate)
  }

  /// Validates that a table-wide unique index includes every partition key
  /// column of every level leading to `path`.
  ///
  /// A [`IndexScope::Leaf`] index is unique per leaf and a
  /// [`IndexScope::Global`] index resolves rows through the root physical
  /// table, so neither needs a partition key column.
  pub fn validate_index(
    &self,
    path: &[usize],
    index_id: i64,
    key_col_li: &[ColId],
    scope: IndexScope,
  ) -> Result<()> {
    let table_wide = scope == IndexScope::Table;
    let mut scheme = &self.root;
    let mut missing = table_wide && !covers(&scheme.key_col_li, key_col_li);
    for (depth, &idx) in path.iter().enumerate() {
      let part = scheme.part_li.get(idx).ok_or(Error::InvalidPartitionPath)?;
      match &part.sub {
        Some(sub) => {
          if depth + 1 == path.len() {
            return Err(Error::PartitionPathTooDeep);
          }
          missing |= table_wide && !covers(&sub.key_col_li, key_col_li);
          scheme = sub;
        }
        None => {
          if depth + 1 != path.len() {
            return Err(Error::PartitionPathTooDeep);
          }
        }
      }
    }
    if missing {
      Err(Error::PartitionKeyNotInUnique(index_id))
    } else {
      Ok(())
    }
  }

  /// Root physical table that owns every global index entry.
  #[inline]
  pub const fn root_phys_table_id(&self) -> i64 {
    self.root.root_phys_table_id
  }

  /// Leaf partition path that owns one physical table.
  pub fn phys_path(&self, phys_table_id: i64) -> Option<Vec<usize>> {
    let paths = self.phys_index.get(&phys_table_id)?;
    if paths.len() == 1 {
      paths.first().cloned()
    } else {
      None
    }
  }

  /// Resolves one global index value to the leaf partition it addresses.
  ///
  /// This is the single point lookup that replaces a fan-out over every
  /// partition: the value carries the target physical table, and the directory
  /// maps that table back to its leaf path.
  pub fn route_global_index(&self, value: &[u8]) -> Result<PrunedPart> {
    let target = decode_partition_id(value)?;
    let path = self.resolve_phys_path(target)?;
    let part = self.part(&path).ok_or(Error::InvalidPartitionPath)?;
    if !part.meta.state.is_readable() {
      return Err(Error::NotAttached(part.meta.name.clone()));
    }
    Ok(PrunedPart {
      path,
      table_id: part.meta.table_id,
      phys_table_id: target,
      name: part.meta.name.clone(),
      state: part.meta.state,
    })
  }

  /// Verifies that the physical-table index still matches the partition tree.
  pub fn check_phys_index(&self) -> Result<()> {
    let expected = build_phys_index(&self.root);
    for (phys_table_id, paths) in &expected {
      if paths.len() > 1 {
        return Err(Error::DuplicatePhysTable(*phys_table_id));
      }
      match self.phys_index.get(phys_table_id) {
        Some(stored) if stored == paths => {}
        Some(_) => return Err(Error::InvalidPartitionPath),
        None => return Err(Error::GlobalIndexTargetMissing(*phys_table_id)),
      }
    }
    for phys_table_id in self.phys_index.keys() {
      if !expected.contains_key(phys_table_id) {
        return Err(Error::InvalidPartitionPath);
      }
    }
    Ok(())
  }

  /// Resolves a physical table through the ordered index without traversing
  /// the partition tree.
  fn resolve_phys_path(&self, phys_table_id: i64) -> Result<Vec<usize>> {
    let Some(paths) = self.phys_index.get(&phys_table_id) else {
      return Err(Error::GlobalIndexTargetMissing(phys_table_id));
    };
    if paths.len() != 1 {
      return Err(Error::DuplicatePhysTable(phys_table_id));
    }
    let path = paths[0].clone();
    let part = self.part(&path).ok_or(Error::InvalidPartitionPath)?;
    if part.sub.is_some() || part.meta.phys_table_id != phys_table_id {
      return Err(Error::InvalidPartitionPath);
    }
    Ok(path)
  }

  /// Encodes the global index value of one attached leaf.
  pub fn global_index_value(&self, path: &[usize]) -> Result<Vec<u8>> {
    let part = self.part(path).ok_or(Error::InvalidPartitionPath)?;
    if part.sub.is_some() {
      return Err(Error::InvalidPartitionPath);
    }
    if !part.meta.state.accepts_write() {
      return Err(Error::NotAttached(part.meta.name.clone()));
    }
    Ok(encode_partition_id(part.meta.phys_table_id).to_vec())
  }

  /// Global index entries a `DROP PARTITION` must delete.
  pub fn global_index_cleanup(&self, path: &[usize]) -> Result<GlobalIndexCleanup> {
    Ok(GlobalIndexCleanup::new(
      self.root.root_phys_table_id,
      self.phys_subtree(path)?,
    ))
  }

  /// Every attached leaf physical table, including nested sub-partitions.
  pub fn leaf_phys_li(&self) -> Vec<i64> {
    let mut out = Vec::new();
    collect_leaf_phys(&self.root, &mut out);
    out
  }

  /// Verifies every attached leaf owns a distinct physical table inside
  /// `extent`, and that the root physical table is never reused as a leaf.
  pub fn check_phys_extent(&self, extent: PhysExtent) -> Result<()> {
    let leaf_phys_li = self.leaf_phys_li();
    let mut seen: HashSet<i64> = HashSet::with_capacity(leaf_phys_li.len());
    for phys_table_id in leaf_phys_li {
      if !extent.contains(phys_table_id) {
        return Err(Error::PhysOutsideExtent(phys_table_id));
      }
      if phys_table_id == self.root.root_phys_table_id || !seen.insert(phys_table_id) {
        return Err(Error::DuplicatePhysTable(phys_table_id));
      }
    }
    Ok(())
  }

  /// Marks one partition as draining.
  pub(crate) fn begin_detach(&mut self, path: &[usize], fence_ts: u64) -> Result<()> {
    let (&last, parent) = path.split_last().ok_or(Error::InvalidPartitionPath)?;
    self
      .scheme_mut(parent)
      .ok_or(Error::InvalidPartitionPath)?
      .begin_detach(last, fence_ts)
  }

  /// Marks one draining partition detached.
  pub(crate) fn finish_detach(&mut self, path: &[usize]) -> Result<()> {
    let (&last, parent) = path.split_last().ok_or(Error::InvalidPartitionPath)?;
    self
      .scheme_mut(parent)
      .ok_or(Error::InvalidPartitionPath)?
      .finish_detach(last)?;
    self.retire_phys_prefix(path);
    Ok(())
  }

  /// Every leaf physical table of one partition without mutating the directory.
  pub(crate) fn phys_subtree(&self, path: &[usize]) -> Result<Vec<i64>> {
    let (&last, parent) = path.split_last().ok_or(Error::InvalidPartitionPath)?;
    self
      .scheme(parent)
      .ok_or(Error::InvalidPartitionPath)?
      .phys_subtree_for_drop(last)
  }

  /// Marks one partition sub-tree detached after its ranges were enqueued.
  pub(crate) fn mark_subtree_detached(&mut self, path: &[usize]) -> Result<()> {
    let (&last, parent) = path.split_last().ok_or(Error::InvalidPartitionPath)?;
    self
      .scheme_mut(parent)
      .ok_or(Error::InvalidPartitionPath)?
      .mark_subtree_detached(last)?;
    self.retire_phys_prefix(path);
    Ok(())
  }

  /// Drops every indexed leaf path beneath `prefix`.
  fn retire_phys_prefix(&mut self, prefix: &[usize]) {
    self.phys_index.retain(|_, paths| {
      paths.retain(|path| !path.starts_with(prefix));
      !paths.is_empty()
    });
  }

  /// Rejects a candidate whose leaves reuse an indexed or repeated physical
  /// table, returning the conflicting physical table id.
  fn prepare_attach_entries(
    &self,
    parent: &[usize],
    next_idx: usize,
    candidate: &Partition,
  ) -> Result<Vec<PhysEntry>> {
    let mut path = parent.to_vec();
    path.push(next_idx);
    let mut entries = Vec::new();
    collect_part_phys_entries(candidate, &mut path, &mut entries);
    let mut seen: HashSet<i64> = HashSet::with_capacity(entries.len());
    for (phys_table_id, _) in &entries {
      if !seen.insert(*phys_table_id) || self.phys_index.contains_key(phys_table_id) {
        return Err(Error::DuplicatePhysTable(*phys_table_id));
      }
    }
    Ok(entries)
  }

  /// Inserts leaves prepared by [`Self::prepare_attach_entries`].
  fn insert_phys_entries(&mut self, entries: Vec<PhysEntry>) {
    for (phys_table_id, path) in entries {
      self.phys_index.entry(phys_table_id).or_default().push(path);
    }
  }

  /// Rejects a candidate whose physical range was already queued for GC.
  fn reject_destroyed(&self, candidate: &Partition) -> Result<()> {
    reject_destroyed_tree(candidate, &self.root)
  }

  /// Attaches one partition after persisting the catalogue transition.
  pub async fn attach<H: PartitionHost>(
    &mut self,
    host: &mut H,
    parent: &[usize],
    candidate: Partition,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.reject_destroyed(&candidate)?;
    if candidate.bound.is_default() {
      return self.create_default(host, parent, candidate, budget).await;
    }
    let (default, epoch, epoch_before, next_idx, org_id, db_id, root_table_id) = {
      let scheme = self.scheme(parent).ok_or(Error::InvalidPartitionPath)?;
      scheme.validate_candidate(&candidate)?;
      (
        scheme
          .default_part()
          .map(|part| (part.meta.phys_table_id, part.meta.name.clone())),
        scheme.schema_epoch.saturating_add(1),
        scheme.schema_epoch,
        scheme.part_li.len(),
        scheme.org_id,
        scheme.db_id,
        scheme.root_table_id,
      )
    };
    let entries = self.prepare_attach_entries(parent, next_idx, &candidate)?;
    if let Some((phys_table_id, name)) = default
      && host
        .scan_matching_any(phys_table_id, slice::from_ref(&candidate.bound), budget)
        .await?
        != 0
    {
      return Err(Error::PartitionOverlap {
        existing: name,
        incoming: candidate.meta.name.clone(),
      });
    }
    // Persist the new level before exposing it locally, so a concurrent node
    // sees the same schema epoch.
    let mut path = parent.to_vec();
    path.push(next_idx);
    host
      .commit_catalog(
        PartitionCatalogReq {
          path: &path,
          state: PartitionState::Attached,
          org_id,
          db_id,
          root_table_id,
          schema_epoch: epoch,
          expected_schema_epoch: epoch_before,
          partition_meta: Some(candidate.meta.clone()),
          bound: Some(candidate.bound.clone()),
          destroy_phys_li: Vec::new(),
        },
        budget,
      )
      .await?;
    let scheme = self.scheme_mut(parent).ok_or(Error::InvalidPartitionPath)?;
    scheme.append_validated(candidate)?;
    scheme.schema_epoch = epoch;
    self.insert_phys_entries(entries);
    Ok(())
  }

  /// Creates one default partition after one scan proves its rows are not
  /// captured by any explicit partition.
  pub async fn create_default<H: PartitionHost>(
    &mut self,
    host: &mut H,
    parent: &[usize],
    candidate: Partition,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.reject_destroyed(&candidate)?;
    if !candidate.bound.is_default() {
      return Err(Error::InvalidBound(
        "default partition requires a default bound",
      ));
    }
    let (bound_li, first_name, epoch, epoch_before, next_idx, org_id, db_id, root_table_id) = {
      let scheme = self.scheme(parent).ok_or(Error::InvalidPartitionPath)?;
      if matches!(scheme.strategy, PartitionStrategy::Hash { .. }) {
        return Err(Error::InvalidBound("hash scheme has no default partition"));
      }
      if let Some(existing) = scheme.default_part() {
        return Err(Error::DuplicateDefault(existing.meta.name.clone()));
      }
      scheme.validate_candidate(&candidate)?;
      let mut bound_li = Vec::new();
      let mut first_name = None;
      for part in &scheme.part_li {
        if part.bound.is_default() || !part.meta.state.is_readable() {
          continue;
        }
        first_name.get_or_insert_with(|| part.meta.name.clone());
        bound_li.push(part.bound.clone());
      }
      (
        bound_li,
        first_name,
        scheme.schema_epoch.saturating_add(1),
        scheme.schema_epoch,
        scheme.part_li.len(),
        scheme.org_id,
        scheme.db_id,
        scheme.root_table_id,
      )
    };
    let entries = self.prepare_attach_entries(parent, next_idx, &candidate)?;
    if !bound_li.is_empty()
      && host
        .scan_matching_any(candidate.meta.phys_table_id, &bound_li, budget)
        .await?
        != 0
    {
      return Err(Error::PartitionOverlap {
        existing: first_name.unwrap_or_else(|| candidate.meta.name.clone()),
        incoming: candidate.meta.name.clone(),
      });
    }
    let mut path = parent.to_vec();
    path.push(next_idx);
    host
      .commit_catalog(
        PartitionCatalogReq {
          path: &path,
          state: PartitionState::Attached,
          org_id,
          db_id,
          root_table_id,
          schema_epoch: epoch,
          expected_schema_epoch: epoch_before,
          partition_meta: Some(candidate.meta.clone()),
          bound: Some(candidate.bound.clone()),
          destroy_phys_li: Vec::new(),
        },
        budget,
      )
      .await?;
    let scheme = self.scheme_mut(parent).ok_or(Error::InvalidPartitionPath)?;
    scheme.append_validated(candidate)?;
    scheme.schema_epoch = epoch;
    self.insert_phys_entries(entries);
    Ok(())
  }
}

/// Rejects a candidate whose physical range, or any nested leaf range, is
/// owned by a durably detached sub-tree.
fn reject_destroyed_tree(part: &Partition, root: &PartitionScheme) -> Result<()> {
  let phys_table_id = part.meta.phys_table_id;
  if root.has_detached_phys(phys_table_id) {
    return Err(Error::PhysTableDestroyed(phys_table_id));
  }
  if let Some(sub) = &part.sub {
    for child in &sub.part_li {
      reject_destroyed_tree(child, root)?;
    }
  }
  Ok(())
}

/// Whether `wanted` contains every column of `required`.
fn covers(required: &[ColId], wanted: &[ColId]) -> bool {
  required.iter().all(|column| wanted.contains(column))
}

/// Builds the ordered `phys_table_id -> leaf paths` index for one tree.
fn build_phys_index(scheme: &PartitionScheme) -> PhysIndex {
  let mut index = BTreeMap::new();
  let mut path = Vec::new();
  collect_scheme_phys_paths(scheme, &mut path, &mut index);
  index
}

/// Collects readable leaf paths of one scheme level into the index.
fn collect_scheme_phys_paths(
  scheme: &PartitionScheme,
  path: &mut Vec<usize>,
  index: &mut PhysIndex,
) {
  for (idx, part) in scheme.part_li.iter().enumerate() {
    if !part.meta.state.is_readable() {
      continue;
    }
    path.push(idx);
    match part.sub.as_deref() {
      Some(sub) => collect_scheme_phys_paths(sub, path, index),
      None => index
        .entry(part.meta.phys_table_id)
        .or_default()
        .push(path.clone()),
    }
    path.pop();
  }
}

/// Collects readable leaf entries beneath one candidate partition.
fn collect_part_phys_entries(part: &Partition, path: &mut Vec<usize>, out: &mut Vec<PhysEntry>) {
  if !part.meta.state.is_readable() {
    return;
  }
  match part.sub.as_deref() {
    Some(sub) => {
      for (idx, child) in sub.part_li.iter().enumerate() {
        path.push(idx);
        collect_part_phys_entries(child, path, out);
        path.pop();
      }
    }
    None => out.push((part.meta.phys_table_id, path.clone())),
  }
}

/// Collects the physical table of every attached leaf.
fn collect_leaf_phys(scheme: &PartitionScheme, out: &mut Vec<i64>) {
  for part in &scheme.part_li {
    if !part.meta.state.is_readable() {
      continue;
    }
    match part.sub.as_deref() {
      Some(sub) => collect_leaf_phys(sub, out),
      None => out.push(part.meta.phys_table_id),
    }
  }
}

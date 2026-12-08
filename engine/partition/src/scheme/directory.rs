//! Root directory of a partition tree and its durable DDL transitions.

use core::slice;

use anydb_base::{ColId, TierPolicy, TimeoutBudget};
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  host::{PartitionCatalogReq, PartitionHost},
  scheme::{
    PartPred, Partition, PartitionScheme, PartitionState, PartitionStrategy, PrunedPart,
    PublicationIdentity, TierPlacement,
  },
  value::PartValue,
};

/// Root of a partition tree.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionDirectory {
  root: PartitionScheme,
  /// Physical tables whose ranges a `drop_partition` already queued for GC.
  ///
  /// Re-attaching one of them would route rows into a range the safe point is
  /// about to destroy, so the directory rejects that candidate.
  destroyed_phys_li: HashSet<i64>,
}

impl PartitionDirectory {
  /// Builds a directory from a validated root scheme.
  pub fn new(root: PartitionScheme) -> Self {
    Self {
      root,
      destroyed_phys_li: HashSet::new(),
    }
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

  /// Validates that a partitioned unique index includes every partition key
  /// column of every level leading to `path`.
  pub fn validate_unique_index(
    &self,
    path: &[usize],
    index_id: i64,
    key_col_li: &[ColId],
    partitioned: bool,
  ) -> Result<()> {
    let mut scheme = &self.root;
    let mut missing = partitioned && !covers(&scheme.key_col_li, key_col_li);
    for (depth, &idx) in path.iter().enumerate() {
      let part = scheme.part_li.get(idx).ok_or(Error::InvalidPartitionPath)?;
      match &part.sub {
        Some(sub) => {
          if depth + 1 == path.len() {
            return Err(Error::PartitionPathTooDeep);
          }
          missing |= partitioned && !covers(&sub.key_col_li, key_col_li);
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
      .finish_detach(last)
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
    let phys_li = self.phys_subtree(path)?;
    let (&last, parent) = path.split_last().ok_or(Error::InvalidPartitionPath)?;
    self
      .scheme_mut(parent)
      .ok_or(Error::InvalidPartitionPath)?
      .mark_subtree_detached(last)?;
    self.destroyed_phys_li.extend(phys_li);
    Ok(())
  }

  /// Rejects a candidate whose physical range was already queued for GC.
  fn reject_destroyed(&self, candidate: &Partition) -> Result<()> {
    reject_destroyed_tree(candidate, &self.destroyed_phys_li)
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
    let (default, epoch, epoch_before, tenant_id, db_id, root_table_id) = {
      let scheme = self.scheme(parent).ok_or(Error::InvalidPartitionPath)?;
      scheme.validate_candidate(&candidate)?;
      (
        scheme
          .default_part()
          .map(|part| (part.meta.phys_table_id, part.meta.name.clone())),
        scheme.schema_epoch.saturating_add(1),
        scheme.schema_epoch,
        scheme.tenant_id,
        scheme.db_id,
        scheme.root_table_id,
      )
    };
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
    path.push(self.scheme(parent).map_or(0, |scheme| scheme.part_li.len()));
    host
      .commit_catalog(
        PartitionCatalogReq {
          path: &path,
          state: PartitionState::Attached,
          tenant_id,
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
    let (bound_li, first_name, epoch, epoch_before, next_idx, tenant_id, db_id, root_table_id) = {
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
        scheme.tenant_id,
        scheme.db_id,
        scheme.root_table_id,
      )
    };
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
          tenant_id,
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
    Ok(())
  }
}

/// Rejects a candidate whose physical range, or any nested leaf range, was
/// already queued for GC.
fn reject_destroyed_tree(part: &Partition, destroyed: &HashSet<i64>) -> Result<()> {
  let phys_table_id = part.meta.phys_table_id;
  if destroyed.contains(&phys_table_id) {
    return Err(Error::PhysTableDestroyed(phys_table_id));
  }
  if let Some(sub) = &part.sub {
    for child in &sub.part_li {
      reject_destroyed_tree(child, destroyed)?;
    }
  }
  Ok(())
}

/// Whether `wanted` contains every column of `required`.
fn covers(required: &[ColId], wanted: &[ColId]) -> bool {
  required.iter().all(|column| wanted.contains(column))
}

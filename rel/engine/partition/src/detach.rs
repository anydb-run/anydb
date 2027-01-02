//! Two-phase `DETACH ... CONCURRENTLY` lifecycle.
//!
//! Phase one persists `PendingDetach { fence_ts }` to the catalog, so every
//! stateless node rejects new writes to the draining sub-tree. Phase two waits
//! for the F1 schema barrier (all live nodes applied the epoch, or their lease
//! expired) instead of counting cluster-wide active transactions, which no
//! single node can observe. The retired ranges are then enqueued in
//! `SYS_GC_TASK`; no synchronous `unsafe_destroy_range` ever runs.

use anydb_base::TimeoutBudget;
use log::debug;

use crate::{
  error::{Error, Result},
  host::{PartitionCatalogReq, PartitionHost},
  scheme::{PartitionDirectory, PartitionState},
};

/// Phase of a detach operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetachPhase {
  /// The partition still accepts writes.
  Attached,
  /// New writes are rejected while older transactions drain.
  PendingDetach,
  /// The partition is removed from routing.
  Detached,
}

/// Result of one drain poll.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetachPoll {
  /// Live nodes have not applied the schema epoch yet.
  Draining {
    /// Number of live nodes that have not converged.
    pending_node_cnt: u64,
  },
  /// The partition can be destroyed.
  Detached,
}

/// Owned state machine of one detach operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetachFsm {
  /// Child indexes from the root to the detaching partition.
  pub path: Vec<usize>,
  /// Physical table of the detaching partition.
  pub phys_table_id: i64,
  /// Every leaf physical table that must drain.
  phys_li: Vec<i64>,
  phase: DetachPhase,
  fence_ts: u64,
}

impl DetachFsm {
  /// Builds an attached state machine for `path`.
  pub(crate) fn new(path: Vec<usize>, phys_table_id: i64) -> Self {
    Self {
      path,
      phys_li: vec![phys_table_id],
      phys_table_id,
      phase: DetachPhase::Attached,
      fence_ts: 0,
    }
  }

  /// Current phase.
  #[inline]
  pub const fn phase(&self) -> DetachPhase {
    self.phase
  }

  /// Authoritative fence timestamp observed by [`Self::poll`].
  #[inline]
  pub const fn fence_ts(&self) -> u64 {
    self.fence_ts
  }

  /// Moves from attached to pending detach.
  pub(crate) fn begin(&mut self, fence_ts: u64) -> Result<()> {
    if self.phase != DetachPhase::Attached {
      return Err(Error::DetachState("detach already started"));
    }
    self.phase = DetachPhase::PendingDetach;
    self.fence_ts = fence_ts;
    Ok(())
  }

  /// Polls the schema barrier and advances once every live node converged.
  pub async fn poll<H: PartitionHost>(
    &mut self,
    host: &H,
    budget: TimeoutBudget,
  ) -> Result<DetachPoll> {
    match self.phase {
      DetachPhase::Attached => Err(Error::DetachState("detach not started")),
      DetachPhase::Detached => Ok(DetachPoll::Detached),
      DetachPhase::PendingDetach => {
        let pending_node_cnt = host.schema_barrier(self.fence_ts, budget).await?;
        if pending_node_cnt == 0 {
          self.phase = DetachPhase::Detached;
          Ok(DetachPoll::Detached)
        } else {
          Ok(DetachPoll::Draining { pending_node_cnt })
        }
      }
    }
  }
}

/// Starts a detach after persisting the fence in the catalog.
///
/// The commit TSO returned by [`PartitionHost::commit_catalog`] is the single
/// authoritative `PendingDetach` fence timestamp stored in both `dir` and the
/// returned [`DetachFsm`]. Hosts persisting `PartitionState::PendingDetach`
/// must store that same timestamp in the catalog record so crash recovery
/// observes the identical schema barrier.
pub async fn begin_detach<H: PartitionHost>(
  host: &mut H,
  dir: &mut PartitionDirectory,
  path: &[usize],
  fence_ts: u64,
  budget: TimeoutBudget,
) -> Result<DetachFsm> {
  let (&last, parent) = path.split_last().ok_or(Error::InvalidPartitionPath)?;
  let (phys_table_id, epoch, epoch_before, org_id, db_id, root_table_id, partition_meta, bound) = {
    let scheme = dir.scheme(parent).ok_or(Error::InvalidPartitionPath)?;
    let part = scheme
      .part_li()
      .get(last)
      .ok_or(Error::InvalidPartitionPath)?;
    if !matches!(part.meta.state, PartitionState::Attached) {
      return Err(Error::DetachState("partition is not attached"));
    }
    (
      part.meta.phys_table_id,
      scheme.schema_epoch.saturating_add(1),
      scheme.schema_epoch,
      scheme.org_id,
      scheme.db_id,
      scheme.root_table_id,
      part.meta.clone(),
      part.bound.clone(),
    )
  };
  let commit_ts = host
    .commit_catalog(
      PartitionCatalogReq {
        path,
        state: PartitionState::PendingDetach { fence_ts },
        org_id,
        db_id,
        root_table_id,
        schema_epoch: epoch,
        expected_schema_epoch: epoch_before,
        partition_meta: Some(partition_meta),
        bound: Some(bound),
        destroy_phys_li: Vec::new(),
      },
      budget,
    )
    .await?;
  if let Some(scheme) = dir.scheme_mut(parent) {
    scheme.schema_epoch = epoch;
  }
  dir.begin_detach(path, commit_ts)?;
  let mut fsm = DetachFsm::new(path.to_vec(), phys_table_id);
  fsm.phys_li = dir.phys_subtree(path)?;
  fsm.begin(commit_ts)?;
  Ok(fsm)
}

/// Rebuilds a [`DetachFsm`] from a persisted `PendingDetach` directory entry
/// after a restart so subsequent [`poll_detach`] calls reuse the exact same
/// authoritative `fence_ts`.
pub fn resume_detach(dir: &PartitionDirectory, path: &[usize]) -> Result<DetachFsm> {
  let part = dir.part(path).ok_or(Error::InvalidPartitionPath)?;
  let PartitionState::PendingDetach { fence_ts } = part.meta.state else {
    return Err(Error::DetachState("partition is not pending detach"));
  };
  let mut fsm = DetachFsm::new(path.to_vec(), part.meta.phys_table_id);
  fsm.phys_li = dir.phys_subtree(path)?;
  fsm.begin(fence_ts)?;
  Ok(fsm)
}

/// Polls one detach and mirrors its terminal phase into the directory.
pub async fn poll_detach<H: PartitionHost>(
  host: &mut H,
  dir: &mut PartitionDirectory,
  fsm: &mut DetachFsm,
  budget: TimeoutBudget,
) -> Result<DetachPoll> {
  let poll = fsm.poll(host, budget).await?;
  if matches!(poll, DetachPoll::Detached)
    && matches!(
      partition_state(dir, &fsm.path)?,
      PartitionState::PendingDetach { .. }
    )
  {
    let (&last, parent) = fsm.path.split_last().ok_or(Error::InvalidPartitionPath)?;
    let (epoch, org_id, db_id, root_table_id, epoch_before, bound) = {
      let scheme = dir.scheme(parent).ok_or(Error::InvalidPartitionPath)?;
      (
        scheme.schema_epoch.saturating_add(1),
        scheme.org_id,
        scheme.db_id,
        scheme.root_table_id,
        scheme.schema_epoch,
        scheme.part_li().get(last).map(|part| part.bound.clone()),
      )
    };
    host
      .commit_catalog(
        PartitionCatalogReq {
          path: &fsm.path,
          state: PartitionState::Detached,
          org_id,
          db_id,
          root_table_id,
          schema_epoch: epoch,
          expected_schema_epoch: epoch_before,
          partition_meta: None,
          bound,
          destroy_phys_li: Vec::new(),
        },
        budget,
      )
      .await?;
    if let Some(scheme) = dir.scheme_mut(parent) {
      scheme.schema_epoch = epoch;
    }
    dir.finish_detach(&fsm.path)?;
  }
  Ok(poll)
}

/// Drops one partition: enqueues every leaf range in `SYS_GC_TASK` and only
/// then removes the sub-tree from local routing.
///
/// A previously detached partition, or detached child, is a live standalone
/// table and is rejected or skipped; a non-leaf parent owns no storage. A
/// failure while enqueuing leaves the directory untouched, so the caller can
/// retry without a half-destroyed tree.
pub async fn drop_partition<H: PartitionHost>(
  host: &mut H,
  dir: &mut PartitionDirectory,
  path: &[usize],
  budget: TimeoutBudget,
) -> Result<i64> {
  let part = dir.part(path).ok_or(Error::InvalidPartitionPath)?;
  if matches!(part.meta.state, PartitionState::Detached) {
    return Err(Error::DetachState("partition is already detached"));
  }
  let phys_table_id = part.meta.phys_table_id;
  let bound = part.bound.clone();
  let phys_li = dir.phys_subtree(path)?;
  let parent = path.split_last().map_or(&[][..], |(_, parent)| parent);
  let (epoch, org_id, db_id, root_table_id, epoch_before) = {
    let scheme = dir.scheme(parent).ok_or(Error::InvalidPartitionPath)?;
    (
      scheme.schema_epoch.saturating_add(1),
      scheme.org_id,
      scheme.db_id,
      scheme.root_table_id,
      scheme.schema_epoch,
    )
  };
  host
    .commit_catalog(
      PartitionCatalogReq {
        path,
        state: PartitionState::Detached,
        org_id,
        db_id,
        root_table_id,
        schema_epoch: epoch,
        expected_schema_epoch: epoch_before,
        partition_meta: None,
        bound: Some(bound),
        destroy_phys_li: phys_li.clone(),
      },
      budget,
    )
    .await?;
  // The local directory must observe the same epoch the host just published;
  // otherwise a second drop on this node would reuse the stale expectation.
  if let Some(scheme) = dir.scheme_mut(parent) {
    scheme.schema_epoch = epoch;
  }
  for phys in &phys_li {
    debug!("drop partition {path:?}: enqueue phys_table_id {phys}");
  }
  dir.mark_subtree_detached(path)?;
  Ok(phys_table_id)
}

/// Current directory state of one partition.
pub fn partition_state(dir: &PartitionDirectory, path: &[usize]) -> Result<PartitionState> {
  dir
    .part(path)
    .map(|part| part.meta.state)
    .ok_or(Error::InvalidPartitionPath)
}

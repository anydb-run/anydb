//! Two-phase `DETACH ... CONCURRENTLY` lifecycle.
//!
//! Phase one marks the partition `PendingDetach`: rows stay visible to readers
//! but new writes are rejected. Phase two waits until no transaction older than
//! the fence timestamp can still touch the physical table, then marks the
//! partition `Detached` so a `DROP PARTITION` can destroy its range in one
//! `unsafe_destroy_range` call.

use log::debug;

use crate::{
  error::{Error, Result},
  host::PartitionHost,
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
  /// Transactions older than the fence are still running.
  Draining {
    /// Number of transactions that have not drained yet.
    active_txn_cnt: u64,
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
  /// Every physical table that must drain: the partition's own table plus
  /// every leaf below it.
  phys_li: Vec<i64>,
  phase: DetachPhase,
  fence_ts: u64,
}

impl DetachFsm {
  /// Builds an attached state machine for `path`.
  pub fn new(path: Vec<usize>, phys_table_id: i64) -> Self {
    Self {
      path,
      phys_li: vec![phys_table_id],
      phys_table_id,
      phase: DetachPhase::Attached,
      fence_ts: 0,
    }
  }

  /// Current phase.
  pub const fn phase(&self) -> DetachPhase {
    self.phase
  }

  /// Fence timestamp recorded by [`Self::begin`].
  pub const fn fence_ts(&self) -> u64 {
    self.fence_ts
  }

  /// Moves from attached to pending detach.
  pub fn begin(&mut self, fence_ts: u64) -> Result<()> {
    if self.phase != DetachPhase::Attached {
      return Err(Error::DetachState("detach already started"));
    }
    self.phase = DetachPhase::PendingDetach;
    self.fence_ts = fence_ts;
    Ok(())
  }

  /// Polls the host and advances to detached once every old transaction ended.
  pub async fn poll<H: PartitionHost>(&mut self, host: &H) -> Result<DetachPoll> {
    match self.phase {
      DetachPhase::Attached => Err(Error::DetachState("detach not started")),
      DetachPhase::Detached => Ok(DetachPoll::Detached),
      DetachPhase::PendingDetach => {
        let mut active_txn_cnt = 0_u64;
        for &phys_table_id in &self.phys_li {
          active_txn_cnt = active_txn_cnt
            .saturating_add(host.drain_partition(phys_table_id, self.fence_ts).await?);
        }
        if active_txn_cnt == 0 {
          self.phase = DetachPhase::Detached;
          Ok(DetachPoll::Detached)
        } else {
          Ok(DetachPoll::Draining { active_txn_cnt })
        }
      }
    }
  }
}

/// Starts a detach in both the owned FSM and the directory.
pub fn begin_detach(
  dir: &mut PartitionDirectory,
  path: &[usize],
  fence_ts: u64,
) -> Result<DetachFsm> {
  dir.begin_detach(path, fence_ts)?;
  let phys_table_id = dir
    .part(path)
    .ok_or_else(|| Error::InvalidPartitionPath)?
    .meta
    .phys_table_id;
  let mut fsm = DetachFsm::new(path.to_vec(), phys_table_id);
  fsm.phys_li = dir.phys_subtree(path)?;
  fsm.begin(fence_ts)?;
  Ok(fsm)
}

/// Polls one detach and mirrors its terminal phase into the directory.
pub async fn poll_detach<H: PartitionHost>(
  host: &H,
  dir: &mut PartitionDirectory,
  fsm: &mut DetachFsm,
) -> Result<DetachPoll> {
  let poll = fsm.poll(host).await?;
  if matches!(poll, DetachPoll::Detached)
    && matches!(
      partition_state(dir, &fsm.path)?,
      PartitionState::PendingDetach { .. }
    )
  {
    dir.finish_detach(&fsm.path)?;
  }
  Ok(poll)
}

/// Drops one partition: marks its whole sub-tree detached and destroys every
/// physical range it owns.
///
/// A non-leaf partition contributes its own physical table plus one range per
/// leaf below it, so dropping a multi-level sub-tree never leaks a leaf range.
/// The returned id is the dropped partition's own physical table.
pub async fn drop_partition<H: PartitionHost>(
  host: &mut H,
  dir: &mut PartitionDirectory,
  path: &[usize],
) -> Result<i64> {
  let phys_table_id = dir
    .part(path)
    .ok_or(Error::InvalidPartitionPath)?
    .meta
    .phys_table_id;
  for phys in dir.take_phys_subtree_on_detach(path)? {
    debug!("drop partition {path:?}: destroying phys_table_id {phys}");
    host.destroy_range(phys).await?;
  }
  Ok(phys_table_id)
}

/// Current directory state of one partition.
pub fn partition_state(dir: &PartitionDirectory, path: &[usize]) -> Result<PartitionState> {
  dir
    .part(path)
    .map(|part| part.meta.state)
    .ok_or(Error::InvalidPartitionPath)
}

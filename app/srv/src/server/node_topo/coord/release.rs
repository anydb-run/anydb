//! Directed shard release cooldown window tracked on Core 0 for on-demand acquisition.

use core::time::Duration;
use std::time::Instant;

use anydb_cluster_topo::TopoOp;
use anydb_spi_cluster::MemberState;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use ihash::{HashMap, HashMapExt};

use super::super::state::{TopoMut, TopoMutOut, TopoState};
use crate::error::Result;

// A cleared grant alone cannot distinguish an explicit drain from a lost renewal.
// Remember only locally observed transitions, never historical startup tombstones.
pub(super) struct ReleasedGrant {
  pub(super) owner: NodeId,
  pub(super) incarnation: u64,
  pub(super) epoch: Epoch,
  pub(super) observed: Instant,
}

impl ReleasedGrant {
  pub(super) fn still_pending(&self, state: &TopoState, shard: ShardId) -> bool {
    state
      .view
      .match_shard_override(shard, DeadlineMs(0))
      .is_none()
      && state.view.shard_max_epoch(shard) == Some(self.epoch)
      && state
        .view
        .member(self.owner)
        .is_some_and(|m| m.incarnation == self.incarnation && m.state == MemberState::Active)
  }
}

#[derive(Default)]
pub(super) struct ReleaseWindow {
  pub(super) by_shard: HashMap<ShardId, ReleasedGrant>,
  pub(super) renew_step: Duration,
  pub(super) last_sweep: Option<Instant>,
}

impl ReleaseWindow {
  // Sweep at most once per renewal interval. No timer or work on idle coordinators.
  pub(super) fn sweep(&mut self, state: &TopoState) {
    if self.by_shard.is_empty() {
      return;
    }
    let now = Instant::now();
    if self
      .last_sweep
      .is_some_and(|t| now.duration_since(t) < self.renew_step)
    {
      return;
    }
    self.last_sweep = Some(now);
    self.by_shard.retain(|&shard, grant| {
      now.duration_since(grant.observed) < self.renew_step && grant.still_pending(state, shard)
    });
  }

  pub(super) fn exec(&mut self, state: &mut TopoState, cmd: TopoMut) -> Result<TopoMutOut> {
    if self.renew_step.is_zero() {
      return state.exec(cmd);
    }
    let mut pending = Vec::new();
    let mut observe = |shard, expected: Option<NodeId>| {
      if let Some((owner, epoch)) = state.view.match_shard_override(shard, DeadlineMs(0))
        && expected.is_none_or(|id| id == owner)
        && let Some(member) = state.view.member(owner)
        && member.state == MemberState::Active
      {
        pending.push((shard, owner, member.incarnation, epoch));
      }
    };
    match &cmd {
      TopoMut::RemoveGrant { shard, owner, .. } => observe(*shard, Some(*owner)),
      TopoMut::ApplyOps(ops) => {
        for op in ops {
          if let TopoOp::ClearShardOverride { shard } = op {
            observe(*shard, None);
          }
        }
      }
      TopoMut::MergeSnapshot { snap, .. } if snap.ver > state.view.ver() => {
        for &(shard, _, ver) in &snap.shard_tombstone_li {
          if ver > state.view.ver() {
            observe(shard, None);
          }
        }
      }
      _ => {}
    }
    let out = state.exec(cmd)?;
    if matches!(out, TopoMutOut::Changed(true)) {
      for (shard, owner, incarnation, epoch) in pending {
        let grant = ReleasedGrant {
          owner,
          incarnation,
          epoch,
          observed: Instant::now(),
        };
        if grant.still_pending(state, shard) {
          self.by_shard.insert(shard, grant);
        }
      }
    }
    Ok(out)
  }
}

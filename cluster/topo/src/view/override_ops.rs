//! Override mutations, versioned clears, ephemeral hints, and tombstone GC on [`TopoView`].

use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};

use crate::{
  error::{TopoErr, TopoResult},
  types::{OverrideReason, OwnerOverride, TopoDelta, TopoOp},
  view::{TombstoneRecord, TopoView},
};

impl TopoView {
  /// Sets a shard-level owner override at `epoch`.
  pub fn set_shard_override(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    expire_ms: Option<DeadlineMs>,
    reason: OverrideReason,
  ) -> TopoResult<TopoDelta> {
    self.set_shard_override_at_epoch(
      shard,
      OwnerOverride {
        owner,
        epoch,
        expire_ms,
        reason,
      },
    )
  }

  /// Sets a shard-level override enforcing that `entry.epoch` advances past current shard epoch.
  pub fn set_shard_override_at_epoch(
    &mut self,
    shard: ShardId,
    entry: OwnerOverride,
  ) -> TopoResult<TopoDelta> {
    if let Some(cur) = self.shard_current_epoch(shard)
      && entry.epoch <= cur
    {
      return Err(TopoErr::StaleEpoch {
        current: cur,
        incoming: entry.epoch,
      });
    }
    let delta = TopoDelta {
      ver: self.next_ver(),
      op_li: vec![TopoOp::SetShardOverride { shard, entry }],
    };
    self.commit_local_delta(delta)
  }

  /// Clears a shard-level override only when its active epoch matches `expected_epoch`.
  pub fn clear_shard_override(
    &mut self,
    shard: ShardId,
    expected_epoch: Epoch,
  ) -> TopoResult<TopoDelta> {
    match self.shard_override.get(&shard) {
      Some(rec) => {
        if rec.entry.epoch != expected_epoch {
          return Err(TopoErr::StaleEpoch {
            current: rec.entry.epoch,
            incoming: expected_epoch,
          });
        }
      }
      None => {
        if let Some(tb) = self.shard_tombstone.get(&shard) {
          return Err(TopoErr::StaleEpoch {
            current: tb.epoch,
            incoming: expected_epoch,
          });
        }
        return Err(TopoErr::OverrideNotFound);
      }
    }
    let delta = TopoDelta {
      ver: self.next_ver(),
      op_li: vec![TopoOp::ClearShardOverride {
        shard,
        expected_epoch,
      }],
    };
    self.commit_local_delta(delta)
  }

  /// Sets a hot key-prefix owner override routed to `target_shard`.
  pub fn set_prefix_override(
    &mut self,
    prefix: Vec<u8>,
    target_shard: ShardId,
    entry: OwnerOverride,
  ) -> TopoResult<TopoDelta> {
    self.set_prefix_override_at_epoch(prefix, target_shard, entry)
  }

  /// Sets a hot key-prefix override enforcing non-empty prefix and strictly advancing `entry.epoch`.
  pub fn set_prefix_override_at_epoch(
    &mut self,
    prefix: Vec<u8>,
    target_shard: ShardId,
    entry: OwnerOverride,
  ) -> TopoResult<TopoDelta> {
    if prefix.is_empty() {
      return Err(TopoErr::EmptyPrefix);
    }
    if let Some(cur) = self.prefix_current_epoch(&prefix)
      && entry.epoch <= cur
    {
      return Err(TopoErr::StaleEpoch {
        current: cur,
        incoming: entry.epoch,
      });
    }
    let delta = TopoDelta {
      ver: self.next_ver(),
      op_li: vec![TopoOp::SetPrefixOverride {
        prefix,
        target_shard,
        entry,
      }],
    };
    self.commit_local_delta(delta)
  }

  /// Clears a hot key-prefix override only when its active epoch matches `expected_epoch`.
  pub fn clear_prefix_override(
    &mut self,
    prefix: Vec<u8>,
    expected_epoch: Epoch,
  ) -> TopoResult<TopoDelta> {
    if prefix.is_empty() {
      return Err(TopoErr::EmptyPrefix);
    }
    match self.prefix_override.get(&prefix) {
      Some(rec) => {
        if rec.entry.epoch != expected_epoch {
          return Err(TopoErr::StaleEpoch {
            current: rec.entry.epoch,
            incoming: expected_epoch,
          });
        }
      }
      None => {
        if let Some(tb) = self.prefix_tombstone.get(&prefix) {
          return Err(TopoErr::StaleEpoch {
            current: tb.epoch,
            incoming: expected_epoch,
          });
        }
        return Err(TopoErr::OverrideNotFound);
      }
    }
    let delta = TopoDelta {
      ver: self.next_ver(),
      op_li: vec![TopoOp::ClearPrefixOverride {
        prefix,
        expected_epoch,
      }],
    };
    self.commit_local_delta(delta)
  }

  pub(crate) fn shard_current_epoch(&self, shard: ShardId) -> Option<Epoch> {
    let ov = self.shard_override.get(&shard).map(|r| r.entry.epoch);
    let tb = self.shard_tombstone.get(&shard).map(|t| t.epoch);
    match (ov, tb) {
      (Some(a), Some(b)) => Some(a.max(b)),
      (Some(a), None) | (None, Some(a)) => Some(a),
      (None, None) => None,
    }
  }

  pub(crate) fn prefix_current_epoch(&self, prefix: &[u8]) -> Option<Epoch> {
    let ov = self.prefix_override.get(prefix).map(|r| r.entry.epoch);
    let tb = self.prefix_tombstone.get(prefix).map(|t| t.epoch);
    match (ov, tb) {
      (Some(a), Some(b)) => Some(a.max(b)),
      (Some(a), None) | (None, Some(a)) => Some(a),
      (None, None) => None,
    }
  }

  /// Stores an unverified shard override hint in ephemeral cache without touching authoritative state.
  pub fn apply_override_hint(&mut self, shard: ShardId, entry: OwnerOverride) -> bool {
    if self
      .shard_current_epoch(shard)
      .is_some_and(|cur| entry.epoch <= cur)
    {
      return false;
    }
    if self
      .shard_hint
      .get(&shard)
      .is_some_and(|cur| entry.epoch <= cur.epoch)
    {
      return false;
    }
    self.shard_hint.insert(shard, entry);
    true
  }

  /// Returns an active, non-expired ephemeral hint if it supersedes authoritative shard state.
  pub fn match_shard_hint(&self, shard: ShardId, now_ms: DeadlineMs) -> Option<(NodeId, Epoch)> {
    let hint = self.shard_hint.get(&shard)?;
    if hint.is_expired(now_ms) {
      return None;
    }
    if self
      .shard_current_epoch(shard)
      .is_some_and(|cur| hint.epoch <= cur)
    {
      return None;
    }
    Some((hint.owner, hint.epoch))
  }

  /// Applies override entries from an out-of-band delta as ephemeral hints without advancing `ver`.
  pub fn apply_delta_override_hints(&mut self, delta: &TopoDelta) -> bool {
    let mut changed = false;
    for op in &delta.op_li {
      if let TopoOp::SetShardOverride { shard, entry } = op {
        changed |= self.apply_override_hint(*shard, *entry);
      }
    }
    changed
  }

  /// Returns `(target_shard, owner, epoch)` for the longest non-expired prefix override matching `key`.
  pub fn match_prefix_override(
    &self,
    key: &[u8],
    now_ms: DeadlineMs,
  ) -> Option<(ShardId, NodeId, Epoch)> {
    if self.prefix_override.is_empty() {
      return None;
    }
    // Coalesce index rebuilds across snapshot installs and batches.
    let index = self.prefix_index.get_or_init(|| {
      self
        .prefix_override
        .iter()
        .map(|(k, rec)| (k, (rec.target_shard, rec.entry)))
        .collect()
    });
    index
      .matching(key)
      .filter(|(_, (_, entry))| !entry.is_expired(now_ms))
      .last()
      .map(|(_, (target_shard, entry))| (*target_shard, entry.owner, entry.epoch))
  }

  /// Returns `(owner, epoch)` for the active non-expired authoritative override on `shard`.
  pub fn match_shard_override(&self, shard: ShardId, now_ms: DeadlineMs) -> Option<(NodeId, Epoch)> {
    self
      .shard_override
      .get(&shard)
      .filter(|rec| !rec.entry.is_expired(now_ms))
      .map(|rec| (rec.entry.owner, rec.entry.epoch))
  }

  /// Evicts expired overrides and hints, recording tombstones strictly above `tombstone_gc_ver`.
  pub fn gc_expired(&mut self, now_ms: DeadlineMs) -> usize {
    let gc_wm = self.tombstone_gc_ver;
    let before_shard = self.shard_override.len();
    for (shard, rec) in self
      .shard_override
      .extract_if(|_, rec| rec.entry.is_expired(now_ms))
    {
      if rec.ver > gc_wm {
        self.shard_tombstone.insert(
          shard,
          TombstoneRecord {
            epoch: rec.entry.epoch,
            ver: rec.ver,
          },
        );
      }
    }
    let before_prefix = self.prefix_override.len();
    for (prefix, rec) in self
      .prefix_override
      .extract_if(.., |_, rec| rec.entry.is_expired(now_ms))
    {
      if rec.ver > gc_wm {
        self.prefix_tombstone.insert(
          prefix,
          TombstoneRecord {
            epoch: rec.entry.epoch,
            ver: rec.ver,
          },
        );
      }
    }
    self.shard_hint.retain(|_, hint| !hint.is_expired(now_ms));
    let removed_prefix = before_prefix - self.prefix_override.len();
    if removed_prefix != 0 {
      self.prefix_index.take();
    }
    (before_shard - self.shard_override.len()) + removed_prefix
  }

  /// Advances `tombstone_gc_ver` up to `up_to.min(self.ver)` and prunes covered tombstones.
  pub fn compact_tombstones(&mut self, up_to: TopoVer) -> usize {
    let target = up_to.min(self.ver);
    if target <= self.tombstone_gc_ver {
      return 0;
    }
    self.tombstone_gc_ver = target;
    let before_shard = self.shard_tombstone.len();
    self.shard_tombstone.retain(|_, tb| tb.ver > target);
    let before_prefix = self.prefix_tombstone.len();
    self.prefix_tombstone.retain(|_, tb| tb.ver > target);
    (before_shard - self.shard_tombstone.len()) + (before_prefix - self.prefix_tombstone.len())
  }
}

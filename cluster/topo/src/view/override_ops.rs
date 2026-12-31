//! Override mutations, versioned clears, ephemeral hints, and tombstone GC on [`TopoView`].

use std::{cmp::Reverse, collections::BinaryHeap};

use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};

use crate::{
  error::{TopoErr, TopoResult},
  types::{OverrideReason, OwnerOverride, TopoDelta, TopoOp},
  view::{ShardMaxEpochRecord, TombstoneRecord, TopoView},
};

impl TopoView {
  /// Clears any cached non-authoritative failover hint for `shard`, returning `true` if present.
  pub fn clear_shard_hint(&mut self, shard: ShardId) -> bool {
    let removed = self.shard_hint.remove(&shard).is_some();
    if removed && self.shard_hint.is_empty() {
      self.shard_hint_heap.clear();
    }
    removed
  }

  /// Redirects an active shard override from `from_owner` to `to_owner` at `epoch`
  /// using [`OverrideReason::DrainRedirect`] without advancing `shard_max_epoch`.
  pub fn redirect_shard_override_at_ver(
    &mut self,
    shard: ShardId,
    from_owner: NodeId,
    to_owner: NodeId,
    epoch: Epoch,
    expected_ver: TopoVer,
  ) -> TopoResult<TopoDelta> {
    if self.ver != expected_ver {
      return Err(TopoErr::StaleVer {
        current: self.ver,
        incoming: expected_ver,
      });
    }
    let Some(rec) = self.shard_override.get(&shard) else {
      return Err(TopoErr::OverrideNotFound);
    };
    if rec.entry.owner != from_owner || rec.entry.epoch != epoch || from_owner == to_owner {
      return Err(TopoErr::StaleEpoch {
        current: rec.entry.epoch,
        incoming: epoch,
      });
    }
    if let Some(cur) = self.shard_max_epoch_get(shard)
      && epoch < cur
    {
      return Err(TopoErr::StaleEpoch {
        current: cur,
        incoming: epoch,
      });
    }
    let delta = TopoDelta {
      ver: self.next_ver(),
      op_li: vec![TopoOp::SetShardOverride {
        shard,
        entry: OwnerOverride {
          owner: to_owner,
          epoch,
          expire_ms: None,
          reason: OverrideReason::DrainRedirect,
        },
      }],
    };
    self.commit_local_delta(delta)
  }

  /// Sets a shard-level override enforcing that `self.ver == expected_ver` and `entry.epoch` advances past current shard epoch.
  pub fn set_shard_override_at_ver(
    &mut self,
    shard: ShardId,
    entry: OwnerOverride,
    expected_ver: TopoVer,
  ) -> TopoResult<TopoDelta> {
    if self.ver != expected_ver {
      return Err(TopoErr::StaleVer {
        current: self.ver,
        incoming: expected_ver,
      });
    }
    if let Some(cur) = self.shard_max_epoch_get(shard)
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

  /// Clears a shard-level override only when the current topology version matches `expected_ver`.
  pub fn clear_shard_override(
    &mut self,
    shard: ShardId,
    expected_ver: TopoVer,
  ) -> TopoResult<TopoDelta> {
    if self.ver != expected_ver {
      return Err(TopoErr::StaleVer {
        current: self.ver,
        incoming: expected_ver,
      });
    }
    if !self.shard_override.contains_key(&shard) {
      return Err(TopoErr::OverrideNotFound);
    }
    let delta = TopoDelta {
      ver: self.next_ver(),
      op_li: vec![TopoOp::ClearShardOverride { shard }],
    };
    self.commit_local_delta(delta)
  }

  /// Sets a hot key-prefix override enforcing `self.ver == expected_ver` and advancing `target_shard` epoch.
  pub fn set_prefix_override_at_ver(
    &mut self,
    prefix: Vec<u8>,
    target_shard: ShardId,
    entry: OwnerOverride,
    expected_ver: TopoVer,
  ) -> TopoResult<TopoDelta> {
    if prefix.is_empty() {
      return Err(TopoErr::EmptyPrefix);
    }
    if self.ver != expected_ver {
      return Err(TopoErr::StaleVer {
        current: self.ver,
        incoming: expected_ver,
      });
    }
    if let Some(cur) = self.prefix_override_watermark(&prefix, target_shard)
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

  /// Clears a hot key-prefix override only when the current topology version matches `expected_ver`.
  pub fn clear_prefix_override(
    &mut self,
    prefix: Vec<u8>,
    expected_ver: TopoVer,
  ) -> TopoResult<TopoDelta> {
    if prefix.is_empty() {
      return Err(TopoErr::EmptyPrefix);
    }
    if self.ver != expected_ver {
      return Err(TopoErr::StaleVer {
        current: self.ver,
        incoming: expected_ver,
      });
    }
    if !self.prefix_override.contains_key(&prefix) {
      return Err(TopoErr::OverrideNotFound);
    }
    let delta = TopoDelta {
      ver: self.next_ver(),
      op_li: vec![TopoOp::ClearPrefixOverride { prefix }],
    };
    self.commit_local_delta(delta)
  }

  /// Returns the highest known epoch watermark for `shard` across active overrides, tombstones, and GC'd history.
  #[inline]
  pub fn shard_max_epoch(&self, shard: ShardId) -> Option<Epoch> {
    self.shard_max_epoch_get(shard)
  }

  /// Iterates over all configured prefix overrides without cloning the topology snapshot.
  pub fn prefix_override_iter(&self) -> impl Iterator<Item = (&[u8], ShardId, OwnerOverride)> {
    self
      .prefix_override
      .iter()
      .map(|(prefix, rec)| (prefix.as_slice(), rec.target_shard, rec.entry))
  }

  #[inline]
  pub(crate) fn shard_max_epoch_get(&self, shard: ShardId) -> Option<Epoch> {
    self.shard_max_epoch.get(&shard).map(|rec| rec.epoch)
  }

  #[inline]
  pub(crate) fn is_shard_live(&self, shard: ShardId) -> bool {
    self.shard_override.contains_key(&shard)
      || self.shard_tombstone.contains_key(&shard)
      || self.prefix_shard_refs.contains_key(&shard)
  }

  #[inline]
  fn live_shard_bound(&self) -> usize {
    super::MAX_RETIRED_SHARD_EPOCHS
      .saturating_add(self.shard_override.len())
      .saturating_add(self.shard_tombstone.len())
      .saturating_add(self.prefix_shard_refs.len())
  }

  pub(crate) fn inc_prefix_shard_ref(&mut self, shard: ShardId) {
    *self.prefix_shard_refs.entry(shard).or_insert(0) += 1;
  }

  pub(crate) fn dec_prefix_shard_ref(&mut self, shard: ShardId) {
    if let Some(cnt) = self.prefix_shard_refs.get_mut(&shard) {
      if *cnt <= 1 {
        self.prefix_shard_refs.remove(&shard);
        self.mark_shard_retired_if_unreferenced(shard);
      } else {
        *cnt -= 1;
      }
    }
  }

  pub(crate) fn mark_shard_retired_if_unreferenced(&mut self, shard: ShardId) {
    if !self.is_shard_live(shard)
      && let Some(&rec) = self.shard_max_epoch.get(&shard)
    {
      self.retired_epoch_heap.push(Reverse((rec.ver, shard)));
      self.reclaim_retired_shard_max_epochs();
    }
  }

  pub(crate) fn record_shard_max_epoch_at(&mut self, shard: ShardId, epoch: Epoch, ver: TopoVer) {
    let next = match self.shard_max_epoch.get(&shard).copied() {
      Some(prev) => {
        if epoch > prev.epoch {
          ShardMaxEpochRecord { epoch, ver }
        } else {
          ShardMaxEpochRecord {
            epoch: prev.epoch,
            ver: prev.ver.max(ver),
          }
        }
      }
      None => ShardMaxEpochRecord { epoch, ver },
    };
    self.shard_max_epoch.insert(shard, next);
    if !self.is_shard_live(shard) {
      self.retired_epoch_heap.push(Reverse((next.ver, shard)));
      self.reclaim_retired_shard_max_epochs();
    }
  }

  pub(crate) fn reclaim_retired_shard_max_epochs(&mut self) {
    let bound = self.live_shard_bound();
    while self.shard_max_epoch.len() > bound {
      let Some(Reverse((ver, shard))) = self.retired_epoch_heap.pop() else {
        break;
      };
      if !self.is_shard_live(shard)
        && self
          .shard_max_epoch
          .get(&shard)
          .is_some_and(|rec| rec.ver == ver)
      {
        self.shard_max_epoch.remove(&shard);
      }
    }
    let heap_cap = self
      .shard_max_epoch
      .len()
      .saturating_mul(2)
      .max(super::MAX_RETIRED_SHARD_EPOCHS);
    if self.retired_epoch_heap.len() > heap_cap {
      let rebuilt: Vec<Reverse<(TopoVer, ShardId)>> = self
        .shard_max_epoch
        .iter()
        .filter(|(s, _)| !self.is_shard_live(**s))
        .map(|(&s, rec)| Reverse((rec.ver, s)))
        .collect();
      self.retired_epoch_heap = BinaryHeap::from(rebuilt);
    }
  }

  /// Returns the number of bounded non-authoritative shard failover hints currently cached.
  #[inline]
  pub fn shard_hint_len(&self) -> usize {
    self.shard_hint.len()
  }

  /// Applies a non-authoritative shard failover hint if its epoch advances past known state.
  pub fn apply_override_hint(&mut self, shard: ShardId, entry: OwnerOverride) -> bool {
    if self
      .shard_max_epoch_get(shard)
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
    let already_present = self.shard_hint.contains_key(&shard);
    if !already_present && self.shard_hint.len() >= super::MAX_SHARD_HINTS {
      let mut evicted = false;
      while let Some(&Reverse((min_ep, evict_shard))) = self.shard_hint_heap.peek() {
        let is_live_min = self
          .shard_hint
          .get(&evict_shard)
          .is_some_and(|cur| cur.epoch == min_ep);
        if !is_live_min {
          self.shard_hint_heap.pop();
          continue;
        }
        if entry.epoch <= min_ep {
          return false;
        }
        self.shard_hint_heap.pop();
        self.shard_hint.remove(&evict_shard);
        evicted = true;
        break;
      }
      if !evicted {
        return false;
      }
    }
    self.shard_hint.insert(shard, entry);
    self.shard_hint_heap.push(Reverse((entry.epoch, shard)));
    let heap_cap = super::MAX_SHARD_HINTS.saturating_mul(2);
    if self.shard_hint_heap.len() > heap_cap {
      let rebuilt: Vec<Reverse<(Epoch, ShardId)>> = self
        .shard_hint
        .iter()
        .map(|(&s, h)| Reverse((h.epoch, s)))
        .collect();
      self.shard_hint_heap = BinaryHeap::from(rebuilt);
    }
    true
  }

  /// Returns an active, non-expired ephemeral hint if it supersedes authoritative shard state.
  pub fn match_shard_hint(&self, shard: ShardId, now_ms: DeadlineMs) -> Option<(NodeId, Epoch)> {
    let hint = self.shard_hint.get(&shard)?;
    if hint.is_expired(now_ms) {
      return None;
    }
    if self
      .shard_max_epoch_get(shard)
      .is_some_and(|cur| hint.epoch <= cur)
    {
      return None;
    }
    Some((hint.owner, hint.epoch))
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
    let index = self.prefix_index.get_or_init(|| {
      self
        .prefix_override
        .iter()
        .map(|(prefix, rec)| (prefix.as_slice(), (rec.target_shard, rec.entry)))
        .collect()
    });
    let mut best: Option<(ShardId, NodeId, Epoch)> = None;
    // `matching` yields prefixes from shortest to longest, so the last live match wins.
    for (_, &(target_shard, entry)) in index.matching(key) {
      if !entry.is_expired(now_ms) {
        best = Some((target_shard, entry.owner, entry.epoch));
      }
    }
    best
  }

  /// Returns `(owner, epoch)` for the active non-expired authoritative override on `shard`.
  pub fn match_shard_override(
    &self,
    shard: ShardId,
    now_ms: DeadlineMs,
  ) -> Option<(NodeId, Epoch)> {
    self
      .shard_override
      .get(&shard)
      .filter(|rec| !rec.entry.is_expired(now_ms))
      .map(|rec| (rec.entry.owner, rec.entry.epoch))
  }

  /// Evicts expired overrides and hints, recording tombstones strictly above `tombstone_gc_ver`.
  ///
  /// Note: this is a local wall-clock cleanup helper that does not advance [`TopoVer`].
  /// Replicated consensus views must keep `expire_ms: None` and expire entries via deterministic
  /// `ClearShardOverride` deltas rather than interleaving local `gc_expired` with same-epoch
  /// `DrainRedirect`.
  pub fn gc_expired(&mut self, now_ms: DeadlineMs) -> usize {
    let gc_wm = self.tombstone_gc_ver;
    let before_shard = self.shard_override.len();
    let mut retired_shards = Vec::new();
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
      } else {
        retired_shards.push(shard);
      }
    }
    let before_prefix = self.prefix_override.len();
    let mut prefix_retired_shards = Vec::new();
    let mut index = self.prefix_index.get_mut();
    for (prefix, rec) in self
      .prefix_override
      .extract_if(.., |_, rec| rec.entry.is_expired(now_ms))
    {
      if let Some(idx) = index.as_deref_mut() {
        idx.remove(prefix.as_slice());
      }
      prefix_retired_shards.push(rec.target_shard);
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
    if self.prefix_override.len() != before_prefix && self.prefix_override.is_empty() {
      self.prefix_index.take();
    }
    for shard in retired_shards {
      self.mark_shard_retired_if_unreferenced(shard);
    }
    for shard in prefix_retired_shards {
      self.dec_prefix_shard_ref(shard);
    }
    self.shard_hint.retain(|_, hint| !hint.is_expired(now_ms));
    if self.shard_hint.is_empty() {
      self.shard_hint_heap.clear();
    } else if self.shard_hint_heap.len() > super::MAX_SHARD_HINTS.saturating_mul(2) {
      let rebuilt: Vec<Reverse<(Epoch, ShardId)>> = self
        .shard_hint
        .iter()
        .map(|(&s, h)| Reverse((h.epoch, s)))
        .collect();
      self.shard_hint_heap = BinaryHeap::from(rebuilt);
    }
    let removed_prefix = before_prefix - self.prefix_override.len();
    (before_shard - self.shard_override.len()) + removed_prefix
  }

  /// Returns the number of shard tombstones currently retained.
  #[inline]
  pub fn shard_tombstone_len(&self) -> usize {
    self.shard_tombstone.len()
  }

  /// Returns the number of prefix tombstones currently retained.
  #[inline]
  pub fn prefix_tombstone_len(&self) -> usize {
    self.prefix_tombstone.len()
  }

  /// Advances `tombstone_gc_ver` up to `up_to.min(self.ver)` and prunes covered tombstones.
  pub fn compact_tombstones(&mut self, up_to: TopoVer) -> usize {
    let target = up_to.min(self.ver);
    if target <= self.tombstone_gc_ver {
      return 0;
    }
    self.tombstone_gc_ver = target;
    let before_shard = self.shard_tombstone.len();
    let mut compacted_shards = Vec::new();
    for (shard, _) in self.shard_tombstone.extract_if(|_, tb| tb.ver <= target) {
      compacted_shards.push(shard);
    }
    let before_prefix = self.prefix_tombstone.len();
    self.prefix_tombstone.retain(|_, tb| tb.ver > target);
    for shard in compacted_shards {
      self.mark_shard_retired_if_unreferenced(shard);
    }
    (before_shard - self.shard_tombstone.len()) + (before_prefix - self.prefix_tombstone.len())
  }
}

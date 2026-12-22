//! Snapshot export, atomic installation, and peer catch-up for [`TopoView`].

use anydb_obj_api::Epoch;
use ihash::{HashMap, HashMapExt};
use memento_hash::{NodeRing, ShardId};

use crate::{
  error::{TopoErr, TopoResult},
  snapshot::TopoSnapshot,
  types::{MemberInfo, MemberState, OwnerOverride},
  view::{CatchUpOutcome, TopoView},
};

impl TopoView {
  /// Exports a full [`TopoSnapshot`] with slot table, replacement chain, and GC watermark.
  pub fn snapshot(&self) -> TopoSnapshot {
    let mut member_li: Vec<MemberInfo> = self.member_map.values().cloned().collect();
    member_li.sort_unstable_by_key(|m| m.id);

    let mut shard_override_li: Vec<(ShardId, OwnerOverride)> = self
      .shard_override
      .iter()
      .map(|(&s, &o)| (s, o))
      .collect();
    shard_override_li.sort_unstable_by_key(|(s, _)| *s);

    let mut shard_tombstone_li: Vec<(ShardId, Epoch)> = self
      .shard_tombstone
      .iter()
      .filter(|&(_, &ep)| ep > self.tombstone_gc_epoch)
      .map(|(&s, &ep)| (s, ep))
      .collect();
    shard_tombstone_li.sort_unstable_by_key(|(s, _)| *s);

    let prefix_override_li: Vec<(Vec<u8>, OwnerOverride)> = self
      .prefix_override
      .iter()
      .map(|(p, &o)| (p.clone(), o))
      .collect();

    let prefix_tombstone_li: Vec<(Vec<u8>, Epoch)> = self
      .prefix_tombstone
      .iter()
      .filter(|&(_, &ep)| ep > self.tombstone_gc_epoch)
      .map(|(p, &ep)| (p.clone(), ep))
      .collect();

    TopoSnapshot {
      epoch: self.epoch,
      tombstone_gc_epoch: self.tombstone_gc_epoch,
      ring: self.ring.as_ref().map(NodeRing::snapshot),
      member_li,
      shard_override_li,
      shard_tombstone_li,
      prefix_override_li,
      prefix_tombstone_li,
    }
  }

  /// Atomically validates and installs a [`TopoSnapshot`], preserving buffered trailing deltas.
  pub fn install_snapshot(&mut self, snap: &TopoSnapshot, now_ms: u64) -> TopoResult<bool> {
    if snap.epoch < self.epoch {
      return Ok(false);
    }
    if snap.tombstone_gc_epoch > snap.epoch {
      return Err(TopoErr::InvalidSnapshot(
        "tombstone_gc_epoch exceeds snapshot epoch",
      ));
    }

    let mut member_map = HashMap::with_capacity(snap.member_li.len());
    let mut active_ids = Vec::new();
    for member in &snap.member_li {
      if member.addr.is_empty() {
        return Err(TopoErr::EmptyAddr);
      }
      if member_map.insert(member.id, member.clone()).is_some() {
        return Err(TopoErr::InvalidSnapshot("duplicate member in snapshot"));
      }
      if member.state == MemberState::Active {
        active_ids.push(member.id);
      }
    }
    active_ids.sort_unstable();

    let ring = match &snap.ring {
      None => {
        if !active_ids.is_empty() {
          return Err(TopoErr::InvalidSnapshot(
            "snapshot missing ring for active members",
          ));
        }
        None
      }
      Some(ring_snap) => {
        let restored = NodeRing::from_snapshot(ring_snap)?;
        if restored.active_node_li() != active_ids {
          return Err(TopoErr::InvalidSnapshot(
            "ring active set does not match members",
          ));
        }
        Some(restored)
      }
    };

    for (prefix, _) in &snap.prefix_override_li {
      if prefix.is_empty() {
        return Err(TopoErr::EmptyPrefix);
      }
    }
    for (prefix, _) in &snap.prefix_tombstone_li {
      if prefix.is_empty() {
        return Err(TopoErr::EmptyPrefix);
      }
    }

    let gc_wm = self.tombstone_gc_epoch.max(snap.tombstone_gc_epoch);
    self.epoch = snap.epoch;
    self.tombstone_gc_epoch = gc_wm;
    self.ring = ring;
    self.member_map = member_map;
    self.shard_override = snap.shard_override_li.iter().copied().collect();
    self.shard_tombstone = snap
      .shard_tombstone_li
      .iter()
      .copied()
      .filter(|&(_, ep)| ep > gc_wm)
      .collect();
    self.prefix_override = snap
      .prefix_override_li
      .iter()
      .map(|(p, o)| (p.clone(), *o))
      .collect();
    self.prefix_tombstone = snap
      .prefix_tombstone_li
      .iter()
      .filter(|&(_, ep)| *ep > gc_wm)
      .map(|(p, ep)| (p.clone(), *ep))
      .collect();
    self.prefix_index.take();
    self.delta_log.clear();

    self.pending_deltas.retain(|&ep, _| ep > self.epoch);
    while let Some(next) = self
      .pending_deltas
      .remove(&Epoch(self.epoch.0.saturating_add(1)))
    {
      self.apply_delta_ops(&next, now_ms)?;
      self.record_delta(next);
    }
    Ok(true)
  }

  /// Synchronizes from `peer` via contiguous incremental deltas or snapshot fallback.
  pub fn catch_up_from(&mut self, peer: &TopoView, now_ms: u64) -> TopoResult<CatchUpOutcome> {
    if self.epoch == peer.epoch
      && self.tombstone_gc_epoch >= peer.tombstone_gc_epoch
      && self.pending_deltas.is_empty()
    {
      return Ok(CatchUpOutcome::UpToDate);
    }
    match peer.deltas_since(self.epoch) {
      Some(deltas) if !deltas.is_empty() => {
        let applied = self.apply_ordered_batch(deltas, now_ms)?;
        Ok(CatchUpOutcome::AppliedDeltas(applied.len()))
      }
      _ => {
        let snap = peer.snapshot();
        self.install_snapshot(&snap, now_ms)?;
        Ok(CatchUpOutcome::InstalledSnapshot { epoch: snap.epoch })
      }
    }
  }
}

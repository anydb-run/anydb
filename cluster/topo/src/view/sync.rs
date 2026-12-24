//! Snapshot export, atomic installation, and peer catch-up for [`TopoView`].

use anydb_spi_cluster::MemberInfo;
use anydb_spi_type::{Epoch, ShardId, TopoVer};
use ihash::{HashMap, HashMapExt};
use memento_hash::NodeRing;

use crate::{
  error::{TopoErr, TopoResult},
  snapshot::{SnapPrefixOverride, SnapPrefixTombstone, TopoSnapshot},
  types::OwnerOverride,
  view::{
    CatchUpOutcome, PrefixOverrideRecord, ShardOverrideRecord, TombstoneRecord, TopoView,
    is_ring_eligible,
  },
};

impl TopoView {
  /// Exports a full [`TopoSnapshot`] with slot table, replacement chain, and GC watermark.
  pub fn snapshot(&self) -> TopoSnapshot {
    let mut member_li: Vec<MemberInfo> = self.member_map.values().cloned().collect();
    member_li.sort_unstable_by_key(|m| m.id);

    let mut shard_override_li: Vec<(ShardId, OwnerOverride, TopoVer)> = self
      .shard_override
      .iter()
      .map(|(&s, rec)| (s, rec.entry, rec.ver))
      .collect();
    shard_override_li.sort_unstable_by_key(|(s, _, _)| *s);

    let mut shard_tombstone_li: Vec<(ShardId, Epoch, TopoVer)> = self
      .shard_tombstone
      .iter()
      .filter(|&(_, tb)| tb.ver > self.tombstone_gc_ver)
      .map(|(&s, tb)| (s, tb.epoch, tb.ver))
      .collect();
    shard_tombstone_li.sort_unstable_by_key(|(s, _, _)| *s);

    let prefix_override_li: Vec<SnapPrefixOverride> = self
      .prefix_override
      .iter()
      .map(|(p, rec)| (p.clone(), rec.target_shard, rec.entry, rec.ver))
      .collect();

    let prefix_tombstone_li: Vec<SnapPrefixTombstone> = self
      .prefix_tombstone
      .iter()
      .filter(|&(_, tb)| tb.ver > self.tombstone_gc_ver)
      .map(|(p, tb)| (p.clone(), tb.epoch, tb.ver))
      .collect();

    let mut shard_max_epoch_li: Vec<(ShardId, Epoch)> = self
      .shard_max_epoch
      .iter()
      .map(|(&s, &ep)| (s, ep))
      .collect();
    shard_max_epoch_li.sort_unstable_by_key(|(s, _)| *s);

    TopoSnapshot {
      ver: self.ver,
      tombstone_gc_ver: self.tombstone_gc_ver,
      ring: self.ring.as_ref().map(NodeRing::snapshot),
      member_li,
      shard_override_li,
      shard_tombstone_li,
      prefix_override_li,
      prefix_tombstone_li,
      shard_max_epoch_li,
    }
  }

  /// Atomically validates and installs a [`TopoSnapshot`], preserving buffered trailing deltas.
  pub fn install_snapshot(&mut self, snap: &TopoSnapshot) -> TopoResult<bool> {
    if snap.ver < self.ver {
      return Ok(false);
    }
    if snap.tombstone_gc_ver > snap.ver {
      return Err(TopoErr::InvalidSnapshot(
        "tombstone_gc_ver exceeds snapshot ver",
      ));
    }

    let mut member_map = HashMap::with_capacity(snap.member_li.len());
    let mut ring_ids = Vec::new();
    for member in &snap.member_li {
      if member.endpoint_li.validate().is_err() {
        return Err(TopoErr::InvalidEndpoint(
          "snapshot member has invalid endpoint set",
        ));
      }
      if !member.roles.contains(member.ready_roles) {
        return Err(TopoErr::InvalidRole(
          "snapshot member ready_roles exceed configured roles",
        ));
      }
      if member_map.insert(member.id, member.clone()).is_some() {
        return Err(TopoErr::InvalidSnapshot("duplicate member in snapshot"));
      }
      if is_ring_eligible(member) {
        ring_ids.push(memento_hash::NodeId(member.id.0));
      }
    }
    ring_ids.sort_unstable();

    let ring = match &snap.ring {
      None => {
        if !ring_ids.is_empty() {
          return Err(TopoErr::InvalidSnapshot(
            "snapshot missing ring for active data members",
          ));
        }
        None
      }
      Some(ring_snap) => {
        let restored = NodeRing::from_snapshot(ring_snap)?;
        if restored.active_node_li() != ring_ids {
          return Err(TopoErr::InvalidSnapshot(
            "ring active set does not match active data-ready members",
          ));
        }
        Some(restored)
      }
    };

    for (prefix, _, _, _) in &snap.prefix_override_li {
      if prefix.is_empty() {
        return Err(TopoErr::EmptyPrefix);
      }
    }
    for (prefix, _, _) in &snap.prefix_tombstone_li {
      if prefix.is_empty() {
        return Err(TopoErr::EmptyPrefix);
      }
    }

    let gc_wm = self.tombstone_gc_ver.max(snap.tombstone_gc_ver);
    self.ver = snap.ver;
    self.tombstone_gc_ver = gc_wm;
    self.ring = ring;
    self.member_map = member_map;
    self.shard_override = snap
      .shard_override_li
      .iter()
      .map(|&(s, entry, ver)| (s, ShardOverrideRecord { entry, ver }))
      .collect();
    self.shard_tombstone = snap
      .shard_tombstone_li
      .iter()
      .copied()
      .filter(|&(_, _, ver)| ver > gc_wm)
      .map(|(s, epoch, ver)| (s, TombstoneRecord { epoch, ver }))
      .collect();
    self.prefix_override = snap
      .prefix_override_li
      .iter()
      .map(|(p, target_shard, entry, ver)| {
        (
          p.clone(),
          PrefixOverrideRecord {
            target_shard: *target_shard,
            entry: *entry,
            ver: *ver,
          },
        )
      })
      .collect();
    self.prefix_tombstone = snap
      .prefix_tombstone_li
      .iter()
      .filter(|&(_, _, ver)| *ver > gc_wm)
      .map(|(p, epoch, ver)| (p.clone(), TombstoneRecord { epoch: *epoch, ver: *ver }))
      .collect();
    self.shard_max_epoch.clear();
    for &(s, epoch) in &snap.shard_max_epoch_li {
      self.record_shard_max_epoch(s, epoch);
    }
    for &(s, entry, _) in &snap.shard_override_li {
      self.record_shard_max_epoch(s, entry.epoch);
    }
    for &(s, epoch, _) in &snap.shard_tombstone_li {
      self.record_shard_max_epoch(s, epoch);
    }
    for (_, target_shard, entry, _) in &snap.prefix_override_li {
      self.record_shard_max_epoch(*target_shard, entry.epoch);
    }
    let max_epochs = &self.shard_max_epoch;
    let shard_ov = &self.shard_override;
    let shard_tb = &self.shard_tombstone;
    self.shard_hint.retain(|shard, hint| {
      let cur = [
        shard_ov.get(shard).map(|r| r.entry.epoch),
        shard_tb.get(shard).map(|t| t.epoch),
        max_epochs.get(shard).copied(),
      ]
      .into_iter()
      .flatten()
      .max();
      cur.is_none_or(|c| hint.epoch > c)
    });
    self.prefix_index.take();
    self.delta_log.clear();

    self.pending_deltas.retain(|&v, _| v > self.ver);
    while let Some(next) = self
      .pending_deltas
      .remove(&TopoVer(self.ver.0.saturating_add(1)))
    {
      self.apply_delta_ops(&next)?;
      self.record_delta(next);
    }
    self.rebuild_cached_topo();
    Ok(true)
  }

  /// Synchronizes from `peer` via contiguous incremental deltas or snapshot fallback.
  pub fn catch_up_from(&mut self, peer: &TopoView) -> TopoResult<CatchUpOutcome> {
    if self.ver == peer.ver
      && self.tombstone_gc_ver >= peer.tombstone_gc_ver
      && self.pending_deltas.is_empty()
    {
      return Ok(CatchUpOutcome::UpToDate);
    }
    match peer.deltas_since(self.ver) {
      Some(deltas) if !deltas.is_empty() => {
        let applied = self.apply_ordered_batch(deltas)?;
        Ok(CatchUpOutcome::AppliedDeltas(applied.len()))
      }
      _ => {
        let snap = peer.snapshot();
        self.install_snapshot(&snap)?;
        Ok(CatchUpOutcome::InstalledSnapshot { ver: snap.ver })
      }
    }
  }
}

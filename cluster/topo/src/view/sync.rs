//! Snapshot export, atomic installation, and peer catch-up for [`TopoView`].

use std::{
  cell::OnceCell,
  collections::{BTreeMap, VecDeque},
};

use anydb_spi_cluster::MemberInfo;
use anydb_spi_type::{Epoch, ShardId, TopoVer};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use memento_hash::NodeRing;

use crate::{
  error::{TopoErr, TopoResult},
  snapshot::{SnapPrefixOverride, SnapPrefixTombstone, TopoSnapshot},
  types::OwnerOverride,
  view::{
    CatchUpOutcome, PrefixOverrideRecord, ShardOverrideRecord, TombstoneRecord, TopoView,
    delta_byte_len, is_ring_eligible,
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
    shard_override_li.sort_unstable_by_key(|(s, ..)| *s);

    let mut shard_tombstone_li: Vec<(ShardId, Epoch, TopoVer)> = self
      .shard_tombstone
      .iter()
      .filter(|&(_, tb)| tb.ver > self.tombstone_gc_ver)
      .map(|(&s, tb)| (s, tb.epoch, tb.ver))
      .collect();
    shard_tombstone_li.sort_unstable_by_key(|(s, ..)| *s);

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

    let mut shard_override = HashMap::with_capacity(snap.shard_override_li.len());
    for &(s, entry, ver) in &snap.shard_override_li {
      if ver > snap.ver {
        return Err(TopoErr::InvalidSnapshot(
          "shard override version exceeds snapshot ver",
        ));
      }
      if shard_override
        .insert(s, ShardOverrideRecord { entry, ver })
        .is_some()
      {
        return Err(TopoErr::InvalidSnapshot(
          "duplicate shard override in snapshot",
        ));
      }
    }

    let gc_wm = self.tombstone_gc_ver.max(snap.tombstone_gc_ver);
    let mut seen_shard_tb = HashSet::with_capacity(snap.shard_tombstone_li.len());
    let mut shard_tombstone = HashMap::new();
    for &(s, epoch, ver) in &snap.shard_tombstone_li {
      if ver > snap.ver {
        return Err(TopoErr::InvalidSnapshot(
          "shard tombstone version exceeds snapshot ver",
        ));
      }
      if !seen_shard_tb.insert(s) {
        return Err(TopoErr::InvalidSnapshot(
          "duplicate shard tombstone in snapshot",
        ));
      }
      if ver > gc_wm {
        shard_tombstone.insert(s, TombstoneRecord { epoch, ver });
      }
    }

    let mut prefix_override = BTreeMap::new();
    for (p, target_shard, entry, ver) in &snap.prefix_override_li {
      if p.is_empty() {
        return Err(TopoErr::EmptyPrefix);
      }
      if *ver > snap.ver {
        return Err(TopoErr::InvalidSnapshot(
          "prefix override version exceeds snapshot ver",
        ));
      }
      if prefix_override
        .insert(
          p.clone(),
          PrefixOverrideRecord {
            target_shard: *target_shard,
            entry: *entry,
            ver: *ver,
          },
        )
        .is_some()
      {
        return Err(TopoErr::InvalidSnapshot(
          "duplicate prefix override in snapshot",
        ));
      }
    }

    let mut seen_prefix_tb = BTreeMap::new();
    let mut prefix_tombstone = BTreeMap::new();
    for (p, epoch, ver) in &snap.prefix_tombstone_li {
      if p.is_empty() {
        return Err(TopoErr::EmptyPrefix);
      }
      if *ver > snap.ver {
        return Err(TopoErr::InvalidSnapshot(
          "prefix tombstone version exceeds snapshot ver",
        ));
      }
      if seen_prefix_tb.insert(p.clone(), ()).is_some() {
        return Err(TopoErr::InvalidSnapshot(
          "duplicate prefix tombstone in snapshot",
        ));
      }
      if *ver > gc_wm {
        prefix_tombstone.insert(
          p.clone(),
          TombstoneRecord {
            epoch: *epoch,
            ver: *ver,
          },
        );
      }
    }

    let mut seen_max_ep = HashSet::with_capacity(snap.shard_max_epoch_li.len());
    let mut shard_max_epoch = self.shard_max_epoch.clone();
    for &(s, epoch) in &snap.shard_max_epoch_li {
      if !seen_max_ep.insert(s) {
        return Err(TopoErr::InvalidSnapshot(
          "duplicate shard max epoch in snapshot",
        ));
      }
      let next = shard_max_epoch
        .get(&s)
        .copied()
        .map_or(epoch, |prev| prev.max(epoch));
      shard_max_epoch.insert(s, next);
    }
    for &(s, entry, _) in &snap.shard_override_li {
      let next = shard_max_epoch
        .get(&s)
        .copied()
        .map_or(entry.epoch, |prev| prev.max(entry.epoch));
      shard_max_epoch.insert(s, next);
    }
    for &(s, epoch, _) in &snap.shard_tombstone_li {
      let next = shard_max_epoch
        .get(&s)
        .copied()
        .map_or(epoch, |prev| prev.max(epoch));
      shard_max_epoch.insert(s, next);
    }
    for (_, target_shard, entry, _) in &snap.prefix_override_li {
      let next = shard_max_epoch
        .get(target_shard)
        .copied()
        .map_or(entry.epoch, |prev| prev.max(entry.epoch));
      shard_max_epoch.insert(*target_shard, next);
    }

    let mut shard_hint = self.shard_hint.clone();
    shard_hint.retain(|shard, hint| {
      shard_max_epoch
        .get(shard)
        .copied()
        .is_none_or(|c| hint.epoch > c)
    });

    let pending_deltas: BTreeMap<_, _> = self
      .pending_deltas
      .iter()
      .filter(|&(&v, _)| v > snap.ver)
      .map(|(&v, d)| (v, d.clone()))
      .collect();
    let pending_delta_bytes = pending_deltas.values().map(delta_byte_len).sum();

    let mut staged = TopoView {
      ver: snap.ver,
      tombstone_gc_ver: gc_wm,
      ring,
      member_map,
      shard_override,
      shard_tombstone,
      prefix_override,
      prefix_index: OnceCell::new(),
      prefix_tombstone,
      shard_max_epoch,
      shard_hint,
      delta_log: VecDeque::new(),
      pending_deltas,
      pending_delta_bytes,
      max_delta_log: self.max_delta_log,
      members_sorted: OnceCell::new(),
      cached_topo: OnceCell::new(),
    };

    while let Some(next) = staged.remove_pending(TopoVer(staged.ver.0.saturating_add(1))) {
      staged.apply_delta_ops(&next)?;
      staged.record_delta(next);
    }
    staged.invalidate_cached_topo(true);
    *self = staged;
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

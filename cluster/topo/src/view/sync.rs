//! Snapshot export, atomic installation, and peer catch-up for [`TopoView`].

use std::{
  cell::OnceCell,
  cmp::Reverse,
  collections::{BTreeMap, BinaryHeap, VecDeque},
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
    CatchUpOutcome, PrefixOverrideRecord, ShardMaxEpochRecord, ShardOverrideRecord,
    TombstoneRecord, TopoView, delta_byte_len, is_ring_eligible,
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
      .map(|(&s, rec)| (s, rec.epoch))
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
      Self::validate_member_invariants(&member.endpoint_li, member.roles, member.ready_roles)?;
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
    let mut prefix_shard_refs: HashMap<ShardId, usize> = HashMap::new();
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
      *prefix_shard_refs.entry(*target_shard).or_insert(0) += 1;
    }

    let mut seen_prefix_tb = HashSet::with_capacity(snap.prefix_tombstone_li.len());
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
      if !seen_prefix_tb.insert(p.as_slice()) {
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
    let merge_epoch = |map: &mut HashMap<ShardId, ShardMaxEpochRecord>,
                       shard: ShardId,
                       epoch: Epoch,
                       ver: TopoVer| {
      match map.get_mut(&shard) {
        Some(prev) => {
          if epoch > prev.epoch {
            *prev = ShardMaxEpochRecord { epoch, ver };
          } else {
            prev.ver = prev.ver.max(ver);
          }
        }
        None => {
          map.insert(shard, ShardMaxEpochRecord { epoch, ver });
        }
      }
    };
    for &(s, epoch) in &snap.shard_max_epoch_li {
      if !seen_max_ep.insert(s) {
        return Err(TopoErr::InvalidSnapshot(
          "duplicate shard max epoch in snapshot",
        ));
      }
      merge_epoch(&mut shard_max_epoch, s, epoch, gc_wm);
    }
    for &(s, entry, ver) in &snap.shard_override_li {
      merge_epoch(&mut shard_max_epoch, s, entry.epoch, ver);
    }
    for &(s, epoch, ver) in &snap.shard_tombstone_li {
      merge_epoch(&mut shard_max_epoch, s, epoch, ver);
    }
    for (_, target_shard, entry, ver) in &snap.prefix_override_li {
      merge_epoch(&mut shard_max_epoch, *target_shard, entry.epoch, *ver);
    }

    let mut shard_hint = self.shard_hint.clone();
    shard_hint.retain(|shard, hint| {
      shard_max_epoch
        .get(shard)
        .is_none_or(|c| hint.epoch > c.epoch)
    });
    let shard_hint_heap = BinaryHeap::from(
      shard_hint
        .iter()
        .map(|(&s, h)| Reverse((h.epoch, s)))
        .collect::<Vec<_>>(),
    );
    let retired_epoch_heap = BinaryHeap::from(
      shard_max_epoch
        .iter()
        .filter(|&(&s, _)| {
          !shard_override.contains_key(&s)
            && !shard_tombstone.contains_key(&s)
            && !prefix_shard_refs.contains_key(&s)
        })
        .map(|(&s, rec)| Reverse((rec.ver, s)))
        .collect::<Vec<_>>(),
    );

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
      prefix_shard_refs,
      shard_max_epoch,
      retired_epoch_heap,
      shard_hint,
      shard_hint_heap,
      delta_log: VecDeque::new(),
      pending_deltas,
      pending_delta_bytes,
      max_delta_log: self.max_delta_log,
      members_sorted: OnceCell::new(),
      cached_topo: OnceCell::new(),
    };

    staged.reclaim_retired_shard_max_epochs();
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

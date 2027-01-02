//! Ordered incremental delta replay, out-of-order buffering, and ring transitions for [`TopoView`].

use std::iter;

use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
use anydb_spi_type::{NodeId, TopoVer};
use ihash::{HashMap, HashMapExt};
use memento_hash::NodeRing;

use super::{
  ApplyOutcome, MAX_DELTA_BATCH_BYTES, MAX_PENDING_DELTA_BYTES, PrefixOverrideRecord,
  ShardOverrideRecord, TombstoneRecord, TopoView, delta_byte_len, is_ring_eligible, to_ring_node,
};
use crate::{
  error::{TopoErr, TopoResult},
  types::{OverrideReason, TopoDelta, TopoOp, validate_topo_op},
};

fn apply_ring_transition_on(
  ring: &mut Option<NodeRing>,
  ring_order: Vec<NodeId>,
  ring_diff: HashMap<NodeId, bool>,
) -> TopoResult<()> {
  for node in ring_order {
    let Some(&is_add) = ring_diff.get(&node) else {
      continue;
    };
    let ring_id = to_ring_node(node);
    if is_add {
      match ring.as_mut() {
        None => {
          *ring = Some(NodeRing::new(&[ring_id])?);
        }
        Some(r) => {
          if !r.contains(ring_id) {
            r.add_node(ring_id)?;
          }
        }
      }
    } else {
      let remove_last = ring
        .as_ref()
        .is_some_and(|r| r.contains(ring_id) && r.node_count() == 1);
      if remove_last {
        *ring = None;
      } else if let Some(r) = ring.as_mut()
        && r.contains(ring_id)
      {
        r.remove_node(ring_id)?;
      }
    }
  }
  Ok(())
}

impl TopoView {
  pub(crate) fn preflight_delta_chain<'a>(
    &self,
    deltas: impl IntoIterator<Item = &'a TopoDelta>,
  ) -> TopoResult<Option<Option<NodeRing>>> {
    let mut sim_members: HashMap<NodeId, (u64, TopoVer, bool)> = HashMap::new();
    let mut staged_ring: Option<Option<NodeRing>> = None;

    for delta in deltas {
      let mut ring_diff: HashMap<NodeId, bool> = HashMap::new();
      let mut ring_order: Vec<NodeId> = Vec::new();
      for op in &delta.op_li {
        validate_topo_op(op)?;
        if let TopoOp::UpsertMember {
          id,
          incarnation,
          state,
          ready_roles,
          ..
        } = op
        {
          let (cur_inc, cur_ver, was_eligible) = if let Some(&prev) = sim_members.get(id) {
            prev
          } else if let Some(existing) = self.member_map.get(id) {
            (
              existing.incarnation,
              existing.ver,
              is_ring_eligible(existing),
            )
          } else {
            (0, TopoVer(0), false)
          };
          let accept = !sim_members.contains_key(id) && !self.member_map.contains_key(id)
            || *incarnation > cur_inc
            || (*incarnation == cur_inc && delta.ver > cur_ver);
          if accept {
            let now_eligible =
              *state == MemberState::Active && ready_roles.contains(NodeRoleMask::DATA);
            sim_members.insert(*id, (*incarnation, delta.ver, now_eligible));
            if was_eligible != now_eligible {
              let add = !was_eligible && now_eligible;
              if let Some(prev) = ring_diff.get(id).copied() {
                if prev != add {
                  ring_diff.remove(id);
                }
              } else {
                ring_order.push(*id);
                ring_diff.insert(*id, add);
              }
            }
          }
        }
      }
      if !ring_diff.is_empty() {
        let ring = staged_ring.get_or_insert_with(|| self.ring.clone());
        apply_ring_transition_on(ring, ring_order, ring_diff)?;
      }
    }

    Ok(staged_ring)
  }

  pub(crate) fn apply_ops_in_place(&mut self, delta: &TopoDelta) -> (bool, bool) {
    let mut changed = false;
    let mut member_changed = false;

    for op in &delta.op_li {
      match op {
        TopoOp::UpsertMember {
          id,
          incarnation,
          locality,
          endpoint_li,
          state,
          roles,
          ready_roles,
          last_seen_ms,
        } => {
          let accept = self.member_map.get(id).is_none_or(|existing| {
            *incarnation > existing.incarnation
              || (*incarnation == existing.incarnation && delta.ver > existing.ver)
          });
          if accept {
            let next_info = MemberInfo {
              id: *id,
              incarnation: *incarnation,
              locality: *locality,
              endpoint_li: endpoint_li.clone(),
              state: *state,
              roles: *roles,
              ready_roles: *ready_roles,
              ver: delta.ver,
              last_seen_ms: *last_seen_ms,
            };
            self.member_map.insert(*id, next_info);
            changed = true;
            member_changed = true;
          }
        }
        TopoOp::SetShardOverride { shard, entry } => {
          let accept = match self.shard_max_epoch_get(*shard) {
            None => true,
            Some(cur) if entry.epoch > cur => true,
            Some(cur) if entry.epoch == cur && entry.reason == OverrideReason::DrainRedirect => {
              self
                .shard_override
                .get(shard)
                .is_some_and(|rec| rec.entry.epoch == cur && rec.entry.owner != entry.owner)
            }
            Some(_) => false,
          };
          if accept {
            self.shard_tombstone.remove(shard);
            self.shard_override.insert(
              *shard,
              ShardOverrideRecord {
                entry: *entry,
                ver: delta.ver,
              },
            );
            self.record_shard_max_epoch_at(*shard, entry.epoch, delta.ver);
            if !self.shard_hint.is_empty() {
              self.shard_hint.with_mut(|hints| {
                if hints
                  .map
                  .get(shard)
                  .is_some_and(|hint| hint.epoch <= entry.epoch)
                {
                  hints.remove(*shard);
                }
              });
            }
            changed = true;
          }
        }
        TopoOp::ClearShardOverride { shard } => {
          if let Some(rec) = self.shard_override.remove(shard) {
            let prev_epoch = rec.entry.epoch;
            self.shard_tombstone.insert(
              *shard,
              TombstoneRecord {
                epoch: prev_epoch,
                ver: delta.ver,
              },
            );
            self.record_shard_max_epoch_at(*shard, prev_epoch, delta.ver);
            if !self.shard_hint.is_empty() {
              self.shard_hint.with_mut(|hints| {
                if hints
                  .map
                  .get(shard)
                  .is_some_and(|hint| hint.epoch <= prev_epoch)
                {
                  hints.remove(*shard);
                }
              });
            }
            changed = true;
          }
        }
        TopoOp::SetPrefixOverride {
          prefix,
          target_shard,
          entry,
        } => {
          let accept = self
            .prefix_override_watermark(prefix, *target_shard)
            .is_none_or(|cur| entry.epoch > cur);
          if accept {
            self.prefix_tombstone.remove(prefix);
            self.inc_prefix_shard_ref(*target_shard);
            if let Some(prev) = self.prefix_override.insert(
              prefix.clone(),
              PrefixOverrideRecord {
                target_shard: *target_shard,
                entry: *entry,
                ver: delta.ver,
              },
            ) {
              self.dec_prefix_shard_ref(prev.target_shard);
            }
            self.record_shard_max_epoch_at(*target_shard, entry.epoch, delta.ver);
            if let Some(index) = self.prefix_index.get_mut() {
              index.insert(prefix.as_slice(), (*target_shard, *entry));
            }
            changed = true;
          }
        }
        TopoOp::ClearPrefixOverride { prefix } => {
          if let Some(rec) = self.prefix_override.remove(prefix) {
            if self.prefix_override.is_empty() {
              self.prefix_index.take();
            } else if let Some(index) = self.prefix_index.get_mut() {
              index.remove(prefix.as_slice());
            }
            self.prefix_tombstone.insert(
              prefix.clone(),
              TombstoneRecord {
                epoch: rec.entry.epoch,
                ver: delta.ver,
              },
            );
            self.record_shard_max_epoch_at(rec.target_shard, rec.entry.epoch, delta.ver);
            self.dec_prefix_shard_ref(rec.target_shard);
            changed = true;
          }
        }
      }
    }

    (changed, member_changed)
  }

  pub(crate) fn apply_delta_ops(&mut self, delta: &TopoDelta) -> TopoResult<(bool, bool)> {
    let next_ring = self.preflight_delta_chain(iter::once(delta))?;
    let res = self.apply_ops_in_place(delta);
    if let Some(r) = next_ring {
      self.ring = r;
    }
    Ok(res)
  }

  /// Applies a topology delta strictly in contiguous commit order, buffering future gaps within window.
  pub fn apply_ordered(&mut self, delta: TopoDelta) -> TopoResult<ApplyOutcome> {
    let byte_len = delta_byte_len(&delta);
    if byte_len > MAX_DELTA_BATCH_BYTES {
      return Err(TopoErr::BatchTooLarge {
        byte_len,
        max_byte: MAX_DELTA_BATCH_BYTES,
      });
    }
    if delta.ver <= self.ver || delta.ver <= self.tombstone_gc_ver {
      return Ok(ApplyOutcome::IgnoredStale);
    }
    let expected = TopoVer(self.ver.0.saturating_add(1));
    if delta.ver > expected {
      for op in &delta.op_li {
        validate_topo_op(op)?;
      }
      if !self.pending_deltas.contains_key(&delta.ver) {
        let dist = delta.ver.0.saturating_sub(self.ver.0);
        if dist > self.max_delta_log as u64
          || self.pending_deltas.len() >= self.max_delta_log
          || self.pending_delta_bytes.saturating_add(byte_len) > MAX_PENDING_DELTA_BYTES
        {
          return Err(TopoErr::NeedCatchUp {
            current: self.ver,
            incoming: delta.ver,
            window: self.max_delta_log,
          });
        }
        self.insert_pending(delta, byte_len);
      }
      let first_pending = self
        .pending_deltas
        .keys()
        .next()
        .copied()
        .unwrap_or(expected);
      return Ok(ApplyOutcome::BufferedGap {
        missing_from: expected,
        missing_to: TopoVer(first_pending.0.saturating_sub(1)),
      });
    }

    let has_pending_chain = self
      .pending_deltas
      .contains_key(&TopoVer(delta.ver.0.saturating_add(1)));
    let mut applied_li = Vec::new();
    if has_pending_chain {
      // Preflight invariants and ring transitions across the entire contiguous chain first
      // so any failure leaves `self`, `pending_deltas`, and `cached_topo` untorn without cloning `self`.
      let next_ring = {
        let mut next_ver = delta.ver.0.saturating_add(1);
        let mut chain_refs = Vec::new();
        while let Some(pending) = self.pending_deltas.get(&TopoVer(next_ver)) {
          chain_refs.push(pending);
          next_ver = next_ver.saturating_add(1);
        }
        self.preflight_delta_chain(iter::once(&delta).chain(chain_refs))?
      };
      let (_, mut member_changed) = self.apply_ops_in_place(&delta);
      self.record_delta(delta.clone());
      applied_li.push(delta);
      while let Some(next) = self.remove_pending(TopoVer(self.ver.0.saturating_add(1))) {
        let (_, next_member_changed) = self.apply_ops_in_place(&next);
        member_changed |= next_member_changed;
        self.record_delta(next.clone());
        applied_li.push(next);
      }
      if let Some(r) = next_ring {
        self.ring = r;
      }
      self.invalidate_cached_topo(member_changed);
    } else {
      let (_, member_changed) = self.apply_delta_ops(&delta)?;
      self.record_delta(delta.clone());
      applied_li.push(delta);
      self.invalidate_cached_topo(member_changed);
    }
    Ok(ApplyOutcome::Applied(applied_li))
  }

  /// Returns retained incremental deltas newer than `since` within `max_bytes`,
  /// or `None` if a snapshot is needed.
  pub fn deltas_since_bounded(&self, since: TopoVer, max_bytes: usize) -> Option<Vec<TopoDelta>> {
    if since == self.ver {
      return Some(Vec::new());
    }
    if since > self.ver {
      return None;
    }
    let first = self.delta_log.front()?;
    if first.ver.0 > since.0.saturating_add(1) {
      return None;
    }
    let start = self.delta_log.partition_point(|delta| delta.ver <= since);
    let mut out = Vec::with_capacity(self.delta_log.len().saturating_sub(start));
    let mut total_bytes = 0_usize;
    for delta in self.delta_log.range(start..) {
      total_bytes = total_bytes.saturating_add(delta_byte_len(delta));
      if total_bytes > max_bytes {
        return None;
      }
      out.push(delta.clone());
    }
    Some(out)
  }

  /// Returns retained incremental deltas newer than `since`, or `None` if a snapshot is needed.
  pub fn deltas_since(&self, since: TopoVer) -> Option<Vec<TopoDelta>> {
    self.deltas_since_bounded(since, usize::MAX)
  }
}

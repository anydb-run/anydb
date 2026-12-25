//! Ordered incremental delta replay, out-of-order buffering, and ring transitions for [`TopoView`].

use anydb_spi_cluster::MemberInfo;
use anydb_spi_type::{Epoch, NodeId, TopoVer};
use ihash::{HashMap, HashMapExt};

use super::{
  ApplyOutcome, MAX_DELTA_BATCH_BYTES, PrefixOverrideRecord, ShardOverrideRecord,
  TombstoneRecord, TopoView, delta_byte_len, is_ring_eligible,
};
use crate::{
  error::{TopoErr, TopoResult},
  types::{TopoDelta, TopoOp},
};

impl TopoView {
  pub(crate) fn apply_delta_ops(&mut self, delta: &TopoDelta) -> TopoResult<(bool, bool)> {
    let mut changed = false;
    let mut member_changed = false;
    let mut ring_diff: HashMap<NodeId, bool> = HashMap::new();
    let mut ring_order: Vec<NodeId> = Vec::new();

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
          let was_eligible = self.member_map.get(id).is_some_and(is_ring_eligible);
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
            let now_eligible = is_ring_eligible(&next_info);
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
            self.member_map.insert(*id, next_info);
            changed = true;
            member_changed = true;
          }
        }
        TopoOp::SetShardOverride { shard, entry } => {
          let accept = self
            .shard_max_epoch_get(*shard)
            .is_none_or(|cur| entry.epoch > cur);
          if accept {
            self.shard_tombstone.remove(shard);
            self.record_shard_max_epoch(*shard, entry.epoch);
            self.shard_override.insert(
              *shard,
              ShardOverrideRecord {
                entry: *entry,
                ver: delta.ver,
              },
            );
            if self
              .shard_hint
              .get(shard)
              .is_some_and(|hint| hint.epoch <= entry.epoch)
            {
              self.shard_hint.remove(shard);
            }
            changed = true;
          }
        }
        TopoOp::ClearShardOverride { shard } => {
          let prev_epoch = self
            .shard_override
            .remove(shard)
            .map(|rec| rec.entry.epoch)
            .or_else(|| self.shard_max_epoch_get(*shard))
            .unwrap_or(Epoch(0));
          self.record_shard_max_epoch(*shard, prev_epoch);
          self.shard_tombstone.insert(
            *shard,
            TombstoneRecord {
              epoch: prev_epoch,
              ver: delta.ver,
            },
          );
          if self
            .shard_hint
            .get(shard)
            .is_some_and(|hint| hint.epoch <= prev_epoch)
          {
            self.shard_hint.remove(shard);
          }
          changed = true;
        }
        TopoOp::SetPrefixOverride {
          prefix,
          target_shard,
          entry,
        } => {
          let accept = self
            .shard_max_epoch_get(*target_shard)
            .is_none_or(|cur| entry.epoch > cur);
          if accept {
            self.prefix_tombstone.remove(prefix);
            self.record_shard_max_epoch(*target_shard, entry.epoch);
            self.prefix_index.take();
            self.prefix_override.insert(
              prefix.clone(),
              PrefixOverrideRecord {
                target_shard: *target_shard,
                entry: *entry,
                ver: delta.ver,
              },
            );
            changed = true;
          }
        }
        TopoOp::ClearPrefixOverride { prefix } => {
          let prev_epoch = self
            .prefix_override
            .remove(prefix)
            .map(|rec| {
              self.prefix_index.take();
              rec.entry.epoch
            })
            .unwrap_or(Epoch(0));
          self.prefix_tombstone.insert(
            prefix.clone(),
            TombstoneRecord {
              epoch: prev_epoch,
              ver: delta.ver,
            },
          );
          changed = true;
        }
      }
    }

    if !ring_diff.is_empty() {
      self.apply_ring_transition(ring_order, ring_diff)?;
    }
    Ok((changed, member_changed))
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
      if !self.pending_deltas.contains_key(&delta.ver) {
        let dist = delta.ver.0.saturating_sub(self.ver.0);
        if dist > self.max_delta_log as u64 || self.pending_deltas.len() >= self.max_delta_log {
          return Err(TopoErr::NeedCatchUp {
            current: self.ver,
            incoming: delta.ver,
            window: self.max_delta_log,
          });
        }
        self.pending_deltas.insert(delta.ver, delta);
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

    let mut applied_li = Vec::new();
    let (_, mut member_changed) = self.apply_delta_ops(&delta)?;
    self.record_delta(delta.clone());
    applied_li.push(delta);

    while let Some(next) = self
      .pending_deltas
      .remove(&TopoVer(self.ver.0.saturating_add(1)))
    {
      let (_, next_member_changed) = self.apply_delta_ops(&next)?;
      member_changed |= next_member_changed;
      self.record_delta(next.clone());
      applied_li.push(next);
    }
    self.invalidate_cached_topo(member_changed);
    Ok(ApplyOutcome::Applied(applied_li))
  }

  /// Feeds a bounded-byte sequence of deltas through [`Self::apply_ordered`], propagating overflow errors.
  pub fn apply_ordered_batch(
    &mut self,
    deltas: impl IntoIterator<Item = TopoDelta>,
  ) -> TopoResult<Vec<TopoDelta>> {
    let mut applied = Vec::new();
    let mut batch_bytes = 0_usize;
    for delta in deltas {
      batch_bytes = batch_bytes.saturating_add(delta_byte_len(&delta));
      if batch_bytes > MAX_DELTA_BATCH_BYTES {
        return Err(TopoErr::BatchTooLarge {
          byte_len: batch_bytes,
          max_byte: MAX_DELTA_BATCH_BYTES,
        });
      }
      if let ApplyOutcome::Applied(mut batch) = self.apply_ordered(delta)? {
        applied.append(&mut batch);
      }
    }
    Ok(applied)
  }

  /// Returns retained incremental deltas newer than `since`, or `None` if a snapshot is needed.
  pub fn deltas_since(&self, since: TopoVer) -> Option<Vec<TopoDelta>> {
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
    Some(self.delta_log.range(start..).cloned().collect())
  }
}

//! Exact ownership of Tier-2 sidecar rows written through a SQL transaction.
//!
//! GIN posting rows and any other sidecar rows owned by a SQL transaction share
//! the user transaction's atomicity. The transaction registry names the physical
//! sidecar prefixes it writes; commit compares each touched physical key with
//! the committed snapshot once, writes its durable owner record in the same
//! transaction, and emits one exact object transition per key.

use std::mem::take;

use anydb_base::KeyRange;
use anydb_kv::ReadMode;

use super::{SidecarFilter, SqlTxn};
use crate::{
  error::{Error, Result},
  txn::types::{MutationOverlay, UsageDelta, UsageHolder, UsageObject},
  usage::{
    USAGE_OWNER_PREFIX, USAGE_SIDECAR_MARKER_VALUE, decode_usage_owner, encode_usage_owner,
    is_gin_sidecar_key, sidecar_object_byte, usage_owner_key, usage_owner_prefix,
    usage_sidecar_marker_key,
  },
};

impl<B: anydb_kv::KvClient> SqlTxn<B> {
  /// Registers one physical sidecar key prefix for commit-time object owner accounting.
  pub fn track_sidecar_prefix(&mut self, prefix: &[u8]) {
    self.track_sidecar_filtered_prefix(prefix, SidecarFilter::All);
  }

  /// Registers a GIN index prefix, admitting only actual GIN sidecar rows and
  /// excluding the regular secondary-index entries under the same prefix.
  pub fn track_gin_sidecar_prefix(&mut self, prefix: &[u8]) {
    self.track_sidecar_filtered_prefix(prefix, SidecarFilter::Gin);
  }

  fn track_sidecar_filtered_prefix(&mut self, prefix: &[u8], filter: SidecarFilter) {
    if prefix.is_empty() || self.sidecar_prefix_li.iter().any(|item| item.0 == prefix) {
      return;
    }
    self.sidecar_prefix_li.push((prefix.to_vec(), filter));
  }

  /// Preserves sidecar values handed to a pipelined flush chunk.
  pub(super) fn note_flushed_sidecar_overlay(&mut self, overlay: &MutationOverlay) {
    if self.sidecar_prefix_li.is_empty() {
      return;
    }
    for (key, stack) in overlay {
      if !Self::is_sidecar_key(&self.sidecar_prefix_li, key.as_slice()) {
        continue;
      }
      let value = stack.last().and_then(|entry| entry.value.clone());
      self
        .sidecar_flushed_after
        .insert(key.as_slice().to_vec(), value);
    }
  }

  /// Whether `key` lives under one registered Tier-2 sidecar prefix.
  fn is_sidecar_key(tracked: &[(Vec<u8>, SidecarFilter)], key: &[u8]) -> bool {
    tracked.iter().any(|(prefix, filter)| match filter {
      SidecarFilter::All => key.starts_with(prefix),
      SidecarFilter::Gin => is_gin_sidecar_key(prefix, key),
    })
  }

  /// Whether `key` matches one tracked sidecar prefix and its family filter.
  fn matches_filter(filter: SidecarFilter, prefix: &[u8], key: &[u8]) -> bool {
    match filter {
      SidecarFilter::All => key.starts_with(prefix),
      SidecarFilter::Gin => is_gin_sidecar_key(prefix, key),
    }
  }

  /// Writes durable owner records and exact object transitions for every sidecar
  /// row this transaction touched, in the same transaction.
  ///
  /// A tracked prefix without a calibration marker first scans its existing
  /// sidecar rows and owner records so legacy keys missing an owner record are
  /// assigned to the current executor before the incremental keys are billed.
  pub(super) async fn finalize_sidecar_usage(&mut self) -> Result<()> {
    if self.sidecar_prefix_li.is_empty() {
      return Ok(());
    }
    let tracked = take(&mut self.sidecar_prefix_li);
    let mut after_map = take(&mut self.sidecar_flushed_after);
    if let Some(state) = self.write_ref() {
      for (key, stack) in &state.overlay {
        if !Self::is_sidecar_key(&tracked, key.as_slice()) {
          continue;
        }
        let Some(last) = stack.last() else {
          continue;
        };
        after_map.insert(key.as_slice().to_vec(), last.value.clone());
      }
    }
    after_map.retain(|key, _| Self::is_sidecar_key(&tracked, key));
    if after_map.is_empty() {
      return Ok(());
    }

    let ts = self.backend.tso().await?.max(self.start_ts());
    self.observe_clock_ts(ts);
    let marker_key_li: Vec<Vec<u8>> = tracked
      .iter()
      .map(|(prefix, _)| usage_sidecar_marker_key(prefix))
      .collect();
    let marker_raw_li = self
      .snapshot_batch_get(&marker_key_li, ts, ReadMode::Leader)
      .await?;
    let mut calibrate_prefix_li = Vec::new();
    for ((prefix, filter), marker_raw) in tracked.iter().zip(&marker_raw_li) {
      if marker_raw.is_some() {
        continue;
      }
      calibrate_prefix_li.push(prefix.clone());
      let (begin, end) = KeyRange::prefix_range(prefix).to_kv_bounds();
      let pair_li = self.scan_untracked(&begin, &end, 0, false).await?;
      for (key, value) in pair_li {
        if !Self::matches_filter(*filter, prefix, &key) {
          continue;
        }
        after_map.entry(key).or_insert(Some(value));
      }
      let owner_prefix = usage_owner_prefix(prefix);
      let (begin, end) = KeyRange::prefix_range(&owner_prefix).to_kv_bounds();
      let owner_pair_li = self.scan_untracked(&begin, &end, 0, false).await?;
      for (owner_key, _) in owner_pair_li {
        let Some(actual) = owner_key.strip_prefix(&[USAGE_OWNER_PREFIX]) else {
          continue;
        };
        after_map.entry(actual.to_vec()).or_insert(None);
      }
    }
    let key_li: Vec<Vec<u8>> = after_map.keys().cloned().collect();
    let owner_key_li: Vec<Vec<u8>> = key_li.iter().map(|key| usage_owner_key(key)).collect();
    let owner_raw_li = self
      .snapshot_batch_get(&owner_key_li, ts, ReadMode::Leader)
      .await?;
    let mut object_li = Vec::with_capacity(key_li.len());
    for (position, (key, value_opt)) in after_map.iter().enumerate() {
      let before = match owner_raw_li.get(position).and_then(Option::as_deref) {
        Some(raw) => {
          Some(decode_usage_owner(raw).ok_or(Error::CorruptRow("malformed sidecar owner record"))?)
        }
        None => None,
      };
      let after = value_opt.as_ref().map(|value| UsageHolder {
        owner: before.map_or(self.owner, |holder| holder.owner),
        byte: sidecar_object_byte(key, value),
      });
      if before == after {
        continue;
      }
      let owner_key = &owner_key_li[position];
      match after {
        Some(holder) => self.put(owner_key, &encode_usage_owner(holder.owner, holder.byte))?,
        None => self.delete(owner_key)?,
      }
      object_li.push(UsageObject {
        key: key.clone(),
        before,
        after,
      });
    }
    for prefix in calibrate_prefix_li {
      self.put(
        &usage_sidecar_marker_key(&prefix),
        &USAGE_SIDECAR_MARKER_VALUE,
      )?;
    }
    if !object_li.is_empty() {
      self.record_usage(UsageDelta { object_li });
    }
    Ok(())
  }
}

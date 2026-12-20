//! Database-level in-memory byte accounting for Tier-2 sidecar rows.
//!
//! GIN posting rows and other sidecar rows written inside a SQL transaction
//! share the transaction's atomicity. Before commit, the transaction compares
//! each touched physical sidecar key against its `start_ts` snapshot once and
//! emits a database-level (`owner: None`) [`UsageDelta`] without writing any
//! separate owner or marker keys to TiKV.

use std::mem::take;

use anydb_kv::{KvClient, ReadMode};

use super::SqlTxn;
use crate::{
  error::Result,
  txn::types::{MutationOverlay, UsageDelta, UsageHolder, UsageObject},
  usage::sidecar_object_byte,
};

impl<B: KvClient> SqlTxn<B> {
  /// Registers one physical sidecar key prefix for commit-time byte accounting.
  pub fn track_sidecar_prefix(&mut self, prefix: &[u8]) {
    if prefix.is_empty() || self.sidecar_prefix_li.iter().any(|item| item == prefix) {
      return;
    }
    self.sidecar_prefix_li.push(prefix.to_vec());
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
  fn is_sidecar_key(tracked: &[Vec<u8>], key: &[u8]) -> bool {
    tracked.iter().any(|prefix| key.starts_with(prefix))
  }

  /// Emits database-level byte transitions for every sidecar row this
  /// transaction touched without writing any auxiliary KV records.
  ///
  /// The commit path is strictly keyset-bounded: it never scans a prefix and
  /// reads only the touched physical keys at the transaction's `start_ts`,
  /// matching the snapshot its writes commit against.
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

    let start_ts = self.start_ts();
    let key_li: Vec<Vec<u8>> = after_map.keys().cloned().collect();
    let before_raw_li = self
      .snapshot_batch_get(&key_li, start_ts, ReadMode::Leader)
      .await?;
    let mut object_li = Vec::with_capacity(key_li.len());
    for (position, (key, value_opt)) in after_map.iter().enumerate() {
      let before = before_raw_li
        .get(position)
        .and_then(Option::as_deref)
        .map(|raw| UsageHolder {
          owner: None,
          byte: sidecar_object_byte(key, raw),
        });
      let after = value_opt.as_ref().map(|value| UsageHolder {
        owner: None,
        byte: sidecar_object_byte(key, value),
      });
      if before == after {
        continue;
      }
      object_li.push(UsageObject {
        key: key.clone(),
        before,
        after,
      });
    }
    if !object_li.is_empty() {
      self.record_usage(UsageDelta { object_li });
    }
    Ok(())
  }
}

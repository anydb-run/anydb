//! Scalar storage accounting for Tier-2 sidecar rows.
//!
//! GIN and HNSW writers already know the old and new value of every physical
//! key they read, rewrite or delete. They add the scalar byte delta directly
//! to the transaction, so commit performs no extra snapshot read RPC and writes
//! no separate owner keys.

use anydb_kv::KvClient;

use super::SqlTxn;
use crate::usage::sidecar_object_byte;

impl<B: KvClient> SqlTxn<B> {
  /// Registers one physical sidecar key prefix for write-layer accounting.
  pub fn track_sidecar_prefix(&mut self, prefix: &[u8]) {
    if prefix.is_empty() || self.sidecar_prefix_li.iter().any(|item| item == prefix) {
      return;
    }
    self.sidecar_prefix_li.push(prefix.to_vec());
  }

  /// Records an already-computed signed sidecar storage byte delta.
  #[inline]
  pub fn record_sidecar_delta(&mut self, storage_byte_delta: i64) {
    self.record_usage_delta(storage_byte_delta, 0);
  }

  /// Records one sidecar key transition from known old and new values.
  #[inline]
  pub fn record_sidecar_object(&mut self, key: &[u8], before: Option<&[u8]>, after: Option<&[u8]>) {
    let before = before.map_or(0_u64, |value| sidecar_object_byte(key, value));
    let after = after.map_or(0_u64, |value| sidecar_object_byte(key, value));
    let delta = i64::try_from(after)
      .unwrap_or(i64::MAX)
      .saturating_sub(i64::try_from(before).unwrap_or(i64::MAX));
    self.record_sidecar_delta(delta);
  }

  /// Keeps the flush path free of commit-time sidecar reconciliation.
  pub(super) fn note_flushed_sidecar_overlay(&mut self, _overlay: &super::types::MutationOverlay) {}
}

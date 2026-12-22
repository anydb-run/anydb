//! Scalar storage accounting for Tier-2 sidecar rows.
//!
//! GIN and HNSW writers already know the old and new value of every physical
//! key they read, rewrite or delete. They add the scalar byte delta directly
//! to the transaction, so commit performs no extra snapshot read RPC and writes
//! no separate owner keys.

use anydb_kv_spi::KvStore;

use super::SqlTxn;
use crate::usage::sidecar_object_byte;

impl<B: KvStore> SqlTxn<B> {
  /// Legacy sidecar prefix hook retained for callers that still pass a prefix.
  ///
  /// Accounting uses the explicit `record_sidecar_object` byte deltas, so no
  /// prefix state is stored or scanned.
  #[inline]
  pub fn track_sidecar_prefix(&mut self, _prefix: &[u8]) {}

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
}

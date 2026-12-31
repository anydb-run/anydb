//! Scalar storage accounting for physical HNSW graph rows.
//!
//! HNSW graph transactions commit outside the SQL transaction, so every
//! committed mutation under the index prefix reports its exact key+value byte
//! delta here. Write paths record the old width of every affected physical key
//! from the batched reads that prepared the write, so commit performs no
//! snapshot read RPC.

use anydb_catalog::{CatalogMutation, CatalogOp};
use ihash::{HashMap, HashMapExt};

use super::{KvHnswIndex, KvHnswQuery, KvStore, ObservedBytes, RowPair};

/// Encoded physical bytes of one HNSW sidecar key/value pair.
///
/// This mirrors `anydb_store::sidecar_object_byte` without introducing a crate
/// dependency from the index layer back into the table store.
#[inline]
fn hnsw_object_byte(key: &[u8], value: &[u8]) -> u64 {
  let byte = key.len().saturating_add(value.len());
  u64::try_from(byte).unwrap_or(u64::MAX)
}

/// Records the old encoded width of one batched snapshot read.
pub(super) fn observe_get_into(
  observed: &ObservedBytes,
  key_li: &[Vec<u8>],
  value_li: &[Option<Vec<u8>>],
) {
  let mut observed = observed.borrow_mut();
  for (key, value) in key_li.iter().zip(value_li) {
    let width = value.as_deref().map_or(0, |raw| hnsw_object_byte(key, raw));
    observed.insert(key.clone(), width);
  }
}

/// Records the old encoded width of every row observed by a scan.
pub(super) fn observe_pairs_into(observed: &ObservedBytes, pair_li: &[RowPair]) {
  let mut observed = observed.borrow_mut();
  for (key, value) in pair_li {
    observed.insert(key.clone(), hnsw_object_byte(key, value));
  }
}

impl<B: KvStore> KvHnswQuery<B> {
  /// Takes the signed graph byte delta and newest commit timestamp buffered by
  /// this index since the previous take.
  #[must_use]
  pub fn take_usage_delta(&self) -> (i64, u64) {
    let delta = self.usage_delta.replace(0);
    let commit_ts = self.usage_ts.replace(0);
    if delta == 0 {
      (0, 0)
    } else {
      (delta, commit_ts)
    }
  }

  /// Buffers one committed graph byte delta for an explicit caller take.
  pub(super) fn record_committed_usage(&self, delta: i64, commit_ts: u64) {
    if delta == 0 {
      return;
    }
    self
      .usage_delta
      .set(self.usage_delta.get().saturating_add(delta));
    self.usage_ts.set(commit_ts);
  }
}

impl<B: KvStore> KvHnswIndex<B> {
  /// Clears observed old widths before one atomic write attempt.
  pub(super) fn clear_observed(&self) {
    self.observed_byte.borrow_mut().clear();
  }

  /// Records the old encoded width of one point read.
  pub(super) fn observe_one(&self, key: &[u8], value: Option<&[u8]>) {
    let width = value.map_or(0, |raw| hnsw_object_byte(key, raw));
    self.observed_byte.borrow_mut().insert(key.to_vec(), width);
  }

  /// Records the old encoded width of one batched snapshot read.
  pub(super) fn observe_get(&self, key_li: &[Vec<u8>], value_li: &[Option<Vec<u8>>]) {
    observe_get_into(&self.observed_byte, key_li, value_li);
  }

  /// Records one overwritten key whose old value width is already known from
  /// the write path instead of a fresh snapshot read.
  pub(super) fn observe_existing_width(&self, key: &[u8], value_len: usize) {
    let byte = key.len().saturating_add(value_len);
    let width = u64::try_from(byte).unwrap_or(u64::MAX);
    self.observed_byte.borrow_mut().insert(key.to_vec(), width);
  }

  /// Computes the exact key+value byte delta of `mutation_li` under this
  /// index prefix from widths already recorded by the write path.
  pub(super) fn commit_usage_delta(&self, mutation_li: &[CatalogMutation]) -> i64 {
    let observed = self.observed_byte.borrow();
    let mut updated: HashMap<&[u8], u64> = HashMap::with_capacity(mutation_li.len());
    let mut delta = 0_i64;
    for mutation in mutation_li {
      if !mutation.key.starts_with(&self.prefix) {
        continue;
      }
      let after = match &mutation.op {
        CatalogOp::Put(value) => hnsw_object_byte(&mutation.key, value),
        CatalogOp::Delete => 0,
        CatalogOp::Lock | CatalogOp::SharedLock => continue,
      };
      let key = mutation.key.as_slice();
      let before = updated
        .get(key)
        .copied()
        .or_else(|| observed.get(key).copied())
        .unwrap_or(0);
      let after_i = i64::try_from(after).unwrap_or(i64::MAX);
      let before_i = i64::try_from(before).unwrap_or(i64::MAX);
      delta = delta.saturating_add(after_i.saturating_sub(before_i));
      updated.insert(key, after);
    }
    delta
  }
}

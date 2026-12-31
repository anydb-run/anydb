//! Shard fence collection and deduplication helpers shared across protocol engines.

use anydb_spi_type::ShardId;
use ihash::HashSet;

use crate::{KvResult, KvStore, ShardFence};

/// Appends a unique [`ShardFence`] for `key` into a shard-sorted `fence_li`.
pub fn push_unique_fence<K: KvStore>(
  kv: &K,
  fence_li: &mut Vec<ShardFence>,
  key: &[u8],
) -> KvResult<()> {
  let fence = kv.shard_fence(key)?;
  if let Err(pos) = fence_li.binary_search_by_key(&fence.shard, |existing| existing.shard) {
    fence_li.insert(pos, fence);
  }
  Ok(())
}

/// Hash-indexed shard fence collector with O(1) deduplication per touched key.
#[derive(Default)]
pub struct FenceSet {
  fences: Vec<ShardFence>,
  seen: HashSet<ShardId>,
}

impl FenceSet {
  /// Creates an empty fence collector.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Records the unique shard fence authorizing `key`.
  pub fn push<K: KvStore>(&mut self, kv: &K, key: &[u8]) -> KvResult<()> {
    self.push_fence(kv.shard_fence(key)?);
    Ok(())
  }

  /// Records an already-resolved fence when its shard is not yet present.
  pub fn push_fence(&mut self, fence: ShardFence) {
    if self.seen.insert(fence.shard) {
      self.fences.push(fence);
    }
  }

  /// Borrows the collected unique fences for transaction commit or batch write.
  #[must_use]
  pub fn as_slice(&self) -> &[ShardFence] {
    &self.fences
  }

  /// Returns whether no fence has been recorded.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.fences.is_empty()
  }
}

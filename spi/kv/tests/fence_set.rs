//! Shared `FenceSet` shard deduplication tests.

use anydb_spi_kv::{FenceSet, ShardFence};
use anydb_spi_type::{Epoch, NodeId, ShardId};

#[test]
fn fence_set_dedupes_repeated_shards() {
  let mut set = FenceSet::new();
  assert!(set.is_empty());
  for idx in 0..10_000u64 {
    set.push_fence(ShardFence::new(
      ShardId::new(idx % 7),
      NodeId::new(1),
      Epoch::new(1),
    ));
  }
  assert_eq!(set.as_slice().len(), 7);
  assert!(!set.is_empty());
}

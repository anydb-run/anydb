//! Gateway shard fence collector deduplication tests.

use anydb_s3_gateway::meta::FenceSet;
use anydb_spi_kv::ShardFence;
use anydb_spi_type::{Epoch, NodeId, ShardId};

#[test]
fn fence_set_dedupes_by_shard_in_linear_inserts() {
  let mut set = FenceSet::new();
  for idx in 0..10_000u64 {
    set.push_fence(ShardFence::new(
      ShardId::new(idx % 7),
      NodeId::new(1),
      Epoch::new(1),
    ));
  }
  assert_eq!(set.as_slice().len(), 7);
}

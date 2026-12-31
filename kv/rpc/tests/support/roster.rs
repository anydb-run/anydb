//! Test helper for installing or advancing a single-shard coverage roster.

use anydb_kv_shard::{CoverageMember, CoverageRoster, ShardMgr};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::PlatDriver;

/// Installs or advances a single-member coverage roster for `shard` at `epoch`.
/// The coverage version always advances past inherited and active state so the
/// publish passes monotonicity checks on re-owned epochs as well.
pub async fn install_test_roster<O: ObjStore + Clone>(
  mgr: &ShardMgr<O, PlatDriver>,
  shard: ShardId,
  epoch: Epoch,
  nodes: &[u64],
) {
  let inherited_ver = mgr
    .inherited_coverage(shard, epoch)
    .expect("read inherited coverage")
    .map_or(0, |(ver, _)| ver);
  let active_ver = mgr
    .active_coverage(shard, epoch)
    .expect("read active coverage")
    .map_or(0, |(ver, _)| ver);
  let roster = CoverageRoster {
    coverage_ver: inherited_ver.max(active_ver) + 1,
    member_li: nodes
      .iter()
      .map(|&node_id| CoverageMember {
        node_id: NodeId(node_id),
        core_id: 0,
        keyspace_id: 0,
      })
      .collect(),
  };
  mgr
    .set_coverage_roster(shard, epoch, roster)
    .await
    .expect("install test coverage roster");
}

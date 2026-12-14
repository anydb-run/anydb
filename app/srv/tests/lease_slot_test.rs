//! Connection-lease slot isolation across protocol engines and worker cores.

#![cfg(any(feature = "pg", feature = "mariadb", feature = "valkey"))]

use anydb_base::EngineKind;
use anydb_srv::server::lease_core_id;
use anydb_tenant::worker_node_id;

/// Every engine of every worker core derives its own non-zero node identity.
///
/// The fixture covers `node_id = 0` and a non-zero cluster identifier, so a
/// zero node id cannot collapse two engines or two cores onto one
/// `SYS_CONN_LEASE` slice key.
#[test]
fn engine_core_slot_keeps_worker_node_id_distinct() {
  for cluster_node_id in [0_u32, 9] {
    let node_li: Vec<_> = (0..4_u32)
      .flat_map(|core_id| {
        EngineKind::ALL.iter().map(move |engine| {
          let lease_slot = lease_core_id(core_id, *engine).expect("lease slot");
          worker_node_id(cluster_node_id, lease_slot).expect("worker node id")
        })
      })
      .collect();
    for node in &node_li {
      assert_ne!(node.get(), 0, "node id must stay non-zero");
    }
    for (idx, node) in node_li.iter().enumerate() {
      for other in &node_li[idx + 1..] {
        assert_ne!(
          node, other,
          "cluster {cluster_node_id} derived a duplicate worker node id"
        );
      }
    }
  }
}

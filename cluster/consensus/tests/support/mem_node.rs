//! Default-driver `WitnessNode` constructor re-exporting shared config helpers.

#[path = "mem_node_base.rs"]
mod mem_node_base;

use std::net::SocketAddr;

use anydb_cluster_consensus::WitnessNode;
use anydb_mock_cluster::CrashableMemLog;
use hio::PlatDriver;
pub use mem_node_base::{cluster_cfg, net_cfg, start_mem_node_with_driver};
use memento_hash::NodeId;

pub fn loopback() -> SocketAddr {
  mem_node_base::loopback()
}

pub async fn start_mem_node(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  start_mem_node_with_driver(id, members, log, net_cfg(), hio::current_net_core()).await
}

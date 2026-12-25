//! Shared integration test fixtures for `TopoView` snapshot and regression suites.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use anydb_cluster_topo::TopoView;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, NetClass, NodeEndpointSet, NodeId, PlaneMask};

/// Builds a single-endpoint `NodeEndpointSet` on RFC 5737 test-net `192.0.2.<id>:9000`.
pub fn ep(id: NodeId) -> NodeEndpointSet {
  let oct = u8::try_from(id.0).unwrap_or(1);
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, oct)), 9000);
  NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL).unwrap()
}

/// Joins and activates a `DATA`-ready member in `view`.
pub fn add_active_data(view: &mut TopoView, id: NodeId, ts: u64) {
  view
    .join_member(id, 1, ep(id), NodeRoleMask::DATA, DeadlineMs(ts))
    .unwrap();
  view
    .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(ts + 1))
    .unwrap();
}

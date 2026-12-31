//! The coordinator and its router must adopt the same authoritative snapshot.

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::TopoView;
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, NodeId};
use anydb_srv::server::node_topo::NodeTopoCoord;
use hio::Runtime;

use super::support::ep_str;

fn active_member() -> TopoView {
  let mut view = TopoView::default();
  view
    .join_member(
      NodeId(11),
      1,
      ep_str("127.0.0.1:19511"),
      NodeRoleMask::DATA,
      DeadlineMs(1),
    )
    .unwrap();
  view
    .activate_member(NodeId(11), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  view
}

#[test]
fn if143_same_version_witness_snapshot_repairs_coordinator_and_router_together() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let stop = Shutdown::new();
    let coord = NodeTopoCoord::new(8);
    let _actor = coord.spawn_actor(&stop).unwrap();
    let mut witness = active_member();
    let mut local = TopoView::default();
    assert!(local.install_snapshot(&witness.snapshot()).unwrap());
    let ver = local.ver();
    local
      .update_endpoints(NodeId(11), 1, ep_str("127.0.0.1:19611"), ver, DeadlineMs(3))
      .unwrap()
      .unwrap();
    witness.begin_drain(NodeId(11), 1, DeadlineMs(3)).unwrap();
    let committed = witness.snapshot();
    assert_eq!(local.ver(), committed.ver);
    assert_eq!(local.snapshot().member_li[0].state, MemberState::Active);
    assert_eq!(committed.member_li[0].state, MemberState::Draining);
    coord.merge_snapshot(8, local.snapshot()).await;
    let mut router = ClusterRouter::new(NodeId(11), 8, local).unwrap();
    assert_eq!(coord.snapshot().await.unwrap().1, router.snapshot());

    // Match the order used by apply_sync_payload on a witness snapshot.
    coord.merge_snapshot(8, committed.clone()).await;
    assert!(router.install_snapshot(&committed).unwrap());
    assert_eq!(router.snapshot(), committed);
    assert_eq!(coord.snapshot().await.unwrap(), (8, committed));
    stop.trigger();
  }));
}

#[test]
fn if143_stale_snapshot_cannot_resize_the_current_shard_space() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let stop = Shutdown::new();
    let coord = NodeTopoCoord::new(8);
    let _actor = coord.spawn_actor(&stop).unwrap();
    let mut view = active_member();
    let stale = view.snapshot();
    view.begin_drain(NodeId(11), 1, DeadlineMs(3)).unwrap();
    let current = view.snapshot();
    coord.merge_snapshot(8, current.clone()).await;
    coord.merge_snapshot(16, stale).await;
    assert_eq!(coord.snapshot().await.unwrap(), (8, current));
    stop.trigger();
  }));
}

#[test]
fn if143_invalid_newer_snapshot_cannot_partially_resize_the_shard_space() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let stop = Shutdown::new();
    let coord = NodeTopoCoord::new(8);
    let _actor = coord.spawn_actor(&stop).unwrap();
    let mut view = active_member();
    let current = view.snapshot();
    coord.merge_snapshot(8, current.clone()).await;
    view.begin_drain(NodeId(11), 1, DeadlineMs(3)).unwrap();
    let mut invalid = view.snapshot();
    invalid.member_li.push(invalid.member_li[0].clone());
    assert!(TopoView::default().install_snapshot(&invalid).is_err());
    coord.merge_snapshot(16, invalid).await;
    assert_eq!(coord.snapshot().await.unwrap(), (8, current));
    stop.trigger();
  }));
}

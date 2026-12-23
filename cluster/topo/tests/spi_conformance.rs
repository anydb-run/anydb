use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_cluster_topo::{NodeRoleMask, OverrideReason, OwnerOverride, TopoErr, TopoView};
use anydb_mock_cluster::topo_conformance::{
  verify_member_lifecycle, verify_topo_snapshot_and_watch, verify_watch_window_truncation,
};
use anydb_spi_cluster::{MemberState, TopoSpi};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};

fn poll_ready<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("TopoView future unexpectedly returned Pending"),
  }
}

#[test]
fn topo_view_passes_spi_conformance() {
  let mut view = TopoView::default();
  view
    .join_member(
      NodeId(3),
      1,
      "10.0.0.3:9000",
      NodeRoleMask::DATA,
      DeadlineMs(10),
    )
    .unwrap();
  view
    .join_member(
      NodeId(1),
      1,
      "10.0.0.1:9000",
      NodeRoleMask::DATA,
      DeadlineMs(20),
    )
    .unwrap();
  view
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(21))
    .unwrap();
  view
    .join_member(
      NodeId(2),
      1,
      "10.0.0.2:9000",
      NodeRoleMask::DATA,
      DeadlineMs(30),
    )
    .unwrap();
  view
    .activate_member(NodeId(2), 1, NodeRoleMask::DATA, DeadlineMs(31))
    .unwrap();
  view.begin_drain(NodeId(2), 1, DeadlineMs(40)).unwrap();
  view.mark_down(NodeId(3), 1, DeadlineMs(50)).unwrap();

  poll_ready(verify_topo_snapshot_and_watch(
    &mut view,
    NodeId(77),
    NodeId(99),
  ))
  .unwrap();
  poll_ready(verify_member_lifecycle(&mut view, NodeId(88))).unwrap();

  let snap = TopoSpi::snapshot(&view);
  let snap2 = TopoSpi::snapshot(&view);
  assert!(Rc::ptr_eq(&snap, &snap2));
  assert_eq!(snap.ver, TopoSpi::topo_ver(&view));

  let member_one = TopoSpi::member(&view, NodeId(1)).unwrap();
  assert_eq!(member_one.addr.as_ref(), "10.0.0.1:9000");
  assert_eq!(member_one.state, MemberState::Active);
  assert_eq!(member_one.last_seen_ms, DeadlineMs(21));

  let mut small_window = TopoView::new(3);
  poll_ready(verify_watch_window_truncation(&mut small_window, NodeId(50), 4)).unwrap();
}

#[test]
fn set_prefix_override_at_epoch_enforces_validation() {
  let mut view = TopoView::default();
  let empty_err = view
    .set_prefix_override_at_epoch(
      Vec::new(),
      ShardId(9),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(5),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    )
    .unwrap_err();
  assert_eq!(empty_err, TopoErr::EmptyPrefix);

  let d1 = view
    .set_prefix_override_at_epoch(
      b"hot/".to_vec(),
      ShardId(9),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(5),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    )
    .unwrap();
  assert_eq!(d1.ver, TopoVer(1));

  let stale_err = view
    .set_prefix_override_at_epoch(
      b"hot/".to_vec(),
      ShardId(9),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(5),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    )
    .unwrap_err();
  assert_eq!(
    stale_err,
    TopoErr::StaleEpoch {
      current: Epoch(5),
      incoming: Epoch(5),
    }
  );
  assert_eq!(
    view.match_prefix_override(b"hot/key", DeadlineMs(100)),
    Some((ShardId(9), NodeId(2), Epoch(5)))
  );
}

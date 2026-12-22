use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_cluster_topo::{MemberState, OverrideReason, OwnerOverride, TopoErr, TopoView};
use anydb_mock_cluster::conformance::verify_topo_spi;
use anydb_spi_cluster::{MemberState as SpiMemberState, TopoSpi};
use anydb_spi_obj::Epoch;
use anydb_spi_type::{DeadlineMs, Epoch as SpiEpoch, NodeId as SpiNodeId};
use memento_hash::NodeId;

fn poll_ready<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("TopoSpi future unexpectedly returned Pending"),
  }
}

#[test]
fn topo_view_passes_spi_conformance() {
  let mut view = TopoView::default();
  view
    .upsert_member(NodeId(3), "10.0.0.3:9000", MemberState::Joining, 10)
    .unwrap();
  view
    .upsert_member(NodeId(1), "10.0.0.1:9000", MemberState::Active, 20)
    .unwrap();
  view
    .upsert_member(NodeId(2), "10.0.0.2:9000", MemberState::Active, 30)
    .unwrap();
  view
    .transition_member(NodeId(2), MemberState::Draining, 40)
    .unwrap();
  view
    .transition_member(NodeId(3), MemberState::Down, 50)
    .unwrap();

  poll_ready(verify_topo_spi(&view, SpiNodeId(1), SpiNodeId(99))).unwrap();

  let snap = poll_ready(view.get_topo()).unwrap();
  assert_eq!(snap.ver, view.topo_ver());
  assert_eq!(snap.epoch, SpiEpoch(view.epoch().0));
  let id_li: Vec<SpiNodeId> = snap.member_li.iter().map(|m| m.id).collect();
  assert_eq!(id_li, vec![SpiNodeId(1), SpiNodeId(2), SpiNodeId(3)]);
  assert_eq!(snap.member_li[0].state, SpiMemberState::Active);
  assert_eq!(snap.member_li[0].last_seen_ms, DeadlineMs(20));
  assert_eq!(snap.member_li[1].state, SpiMemberState::Draining);
  assert_eq!(snap.member_li[2].state, SpiMemberState::Down);

  let member_one = poll_ready(TopoSpi::member(&view, SpiNodeId(1)))
    .unwrap()
    .unwrap();
  assert_eq!(member_one.addr.as_ref(), "10.0.0.1:9000");
  assert_eq!(member_one.epoch, SpiEpoch(2));
}

#[test]
fn set_prefix_override_at_epoch_enforces_validation() {
  let mut view = TopoView::default();
  let empty_err = view
    .set_prefix_override_at_epoch(
      Vec::new(),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(5),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    )
    .unwrap_err();
  assert_eq!(empty_err, TopoErr::EmptyPrefix);

  view
    .set_prefix_override_at_epoch(
      b"hot/".to_vec(),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(5),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    )
    .unwrap();

  let stale_err = view
    .set_prefix_override_at_epoch(
      b"hot/".to_vec(),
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
    view.match_prefix_override(b"hot/key", 100),
    Some((NodeId(2), Epoch(5)))
  );
}

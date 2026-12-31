use core::mem::discriminant;
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoErr, TopoView};
use anydb_mock_cluster::topo_conformance::{
  verify_member_lifecycle, verify_topo_snapshot, verify_update_endpoints_topo,
};
use anydb_spi_cluster::{MemberCmd, MemberState, NodeRoleMask, TopoMutationSpi, TopoSpi};
use anydb_spi_type::{
  DeadlineMs, Epoch, Locality, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId, TopoVer,
};

fn ep(last_octet: u8, port: u16) -> NodeEndpointSet {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, last_octet)), port);
  NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL).unwrap()
}

#[test]
fn topo_view_passes_spi_conformance() {
  let mut view = TopoView::default();
  view
    .join_member(
      NodeId(3),
      1,
      ep(3, 9000),
      NodeRoleMask::DATA,
      DeadlineMs(10),
    )
    .unwrap();
  view
    .join_member(
      NodeId(1),
      1,
      ep(1, 9000),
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
      ep(2, 9000),
      NodeRoleMask::DATA,
      DeadlineMs(30),
    )
    .unwrap();
  view
    .activate_member(NodeId(2), 1, NodeRoleMask::DATA, DeadlineMs(31))
    .unwrap();
  view.begin_drain(NodeId(2), 1, DeadlineMs(40)).unwrap();
  view.mark_down(NodeId(3), 1, DeadlineMs(50)).unwrap();

  verify_topo_snapshot(&mut view, NodeId(77), NodeId(99)).unwrap();
  verify_member_lifecycle(&mut view, NodeId(88)).unwrap();

  let snap = TopoSpi::snapshot(&view);
  let snap2 = TopoSpi::snapshot(&view);
  assert!(Rc::ptr_eq(&snap, &snap2));
  assert_eq!(snap.ver, TopoSpi::topo_ver(&view));

  let member_one = TopoSpi::member(&view, NodeId(1)).unwrap();
  assert_eq!(
    member_one.endpoint_li.primary_addr(),
    Some(SocketAddr::new(
      IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
      9000
    ))
  );
  assert_eq!(member_one.state, MemberState::Active);
  assert_eq!(member_one.last_seen_ms, DeadlineMs(21));

  // IF53: 1000 heartbeats across 100 members preserve Rc<ClusterTopo> and TopoVer.
  let mut hb_view = TopoView::default();
  for id in 1..=100_u64 {
    let oct = u8::try_from(id).unwrap();
    hb_view
      .apply_member_cmd(MemberCmd::Join {
        node_id: NodeId(id),
        incarnation: 1,
        locality: Locality::default(),
        endpoint_li: ep(oct, 9000),
        roles: NodeRoleMask::DATA,
        now_ms: DeadlineMs(10),
      })
      .unwrap();
    hb_view
      .apply_member_cmd(MemberCmd::Activate {
        node_id: NodeId(id),
        incarnation: 1,
        ready_roles: NodeRoleMask::DATA,
        now_ms: DeadlineMs(20),
      })
      .unwrap();
  }
  let hb_snap = TopoSpi::snapshot(&hb_view);
  let hb_ver = TopoSpi::topo_ver(&hb_view);
  for step in 0..1000_u64 {
    let target = NodeId((step % 100) + 1);
    let ts = DeadlineMs(100 + step);
    hb_view.heartbeat(target, 1, ts).unwrap();
    assert_eq!(TopoSpi::topo_ver(&hb_view), hb_ver);
    assert!(Rc::ptr_eq(&hb_snap, &TopoSpi::snapshot(&hb_view)));
    assert_eq!(TopoSpi::member(&hb_view, target).unwrap().last_seen_ms, ts);
  }
  hb_view
    .apply_member_cmd(MemberCmd::BeginDrain {
      node_id: NodeId(1),
      incarnation: 1,
      now_ms: DeadlineMs(2000),
    })
    .unwrap();
  let post_drain_snap = TopoSpi::snapshot(&hb_view);
  assert!(!Rc::ptr_eq(&hb_snap, &post_drain_snap));
  assert_eq!(post_drain_snap.ver, TopoVer(hb_ver.0 + 1));

  // IF140: shared UpdateEndpoints conformance on TopoView.
  let mut ep_view = TopoView::default();
  verify_update_endpoints_topo(&mut ep_view, NodeId(7)).unwrap();
}

#[test]
fn set_prefix_override_at_ver_enforces_validation() {
  let mut view = TopoView::default();
  let v0 = view.ver();
  let empty_err = view
    .set_prefix_override_at_ver(
      Vec::new(),
      ShardId(9),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(5),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v0,
    )
    .unwrap_err();
  assert_eq!(empty_err, TopoErr::EmptyPrefix);

  let d1 = view
    .set_prefix_override_at_ver(
      b"hot/".to_vec(),
      ShardId(9),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(5),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v0,
    )
    .unwrap();
  assert_eq!(d1.ver, TopoVer(1));

  let stale_err = view
    .set_prefix_override_at_ver(
      b"hot/".to_vec(),
      ShardId(9),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(5),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      d1.ver,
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

#[test]
fn if140_real_topo_view_and_mock_router_parity() {
  use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

  use anydb_mock_cluster::MemTopoRouter;
  use anydb_spi_type::{NetClass as Nc, NodeEndpoint, PlaneMask as Pm};

  let mut real = TopoView::default();
  let mut mock = MemTopoRouter::new(NodeId(1), 64).unwrap();

  let ep_dual = NodeEndpointSet::new([
    NodeEndpoint::new(
      SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 9001),
      Nc::Public,
      Pm::BULK,
      1,
      200,
    )
    .unwrap(),
    NodeEndpoint::new(
      SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 9000),
      Nc::Private,
      Pm::CONTROL | Pm::DATA,
      0,
      100,
    )
    .unwrap(),
  ])
  .unwrap();

  let cmds = vec![
    MemberCmd::Join {
      node_id: NodeId(1),
      incarnation: 3,
      locality: Locality::default(),
      endpoint_li: ep(1, 9000),
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(10),
    },
    // UpdateEndpoints while Joining
    MemberCmd::UpdateEndpoints {
      node_id: NodeId(1),
      incarnation: 3,
      endpoint_li: ep_dual.clone(),
      expected_ver: TopoVer(1),
      now_ms: DeadlineMs(15),
    },
    // Duplicate UpdateEndpoints -> idempotent (no ver bump)
    MemberCmd::UpdateEndpoints {
      node_id: NodeId(1),
      incarnation: 3,
      endpoint_li: ep_dual.clone(),
      expected_ver: TopoVer(2),
      now_ms: DeadlineMs(16),
    },
    MemberCmd::Activate {
      node_id: NodeId(1),
      incarnation: 3,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(20),
    },
    // UpdateEndpoints while Active
    MemberCmd::UpdateEndpoints {
      node_id: NodeId(1),
      incarnation: 3,
      endpoint_li: ep(1, 9005),
      expected_ver: TopoVer(3),
      now_ms: DeadlineMs(25),
    },
    MemberCmd::BeginDrain {
      node_id: NodeId(1),
      incarnation: 3,
      now_ms: DeadlineMs(30),
    },
    // UpdateEndpoints while Draining
    MemberCmd::UpdateEndpoints {
      node_id: NodeId(1),
      incarnation: 3,
      endpoint_li: ep_dual.clone(),
      expected_ver: TopoVer(5),
      now_ms: DeadlineMs(35),
    },
    MemberCmd::MarkDown {
      node_id: NodeId(1),
      incarnation: 3,
      now_ms: DeadlineMs(40),
    },
  ];

  for cmd in cmds {
    let r = real.apply_member_cmd(cmd.clone());
    let m = mock.apply_member_cmd(cmd);
    assert_eq!(r, m);
    assert_eq!(TopoSpi::topo_ver(&real), TopoSpi::topo_ver(&mock));
    assert_eq!(
      TopoSpi::snapshot(&real).as_ref(),
      TopoSpi::snapshot(&mock).as_ref()
    );
  }

  // Error parity on Down, unknown node, stale ver, stale incarnation.
  for bad_cmd in [
    MemberCmd::UpdateEndpoints {
      node_id: NodeId(1),
      incarnation: 3,
      endpoint_li: ep(1, 9009),
      expected_ver: TopoSpi::topo_ver(&real),
      now_ms: DeadlineMs(50),
    },
    MemberCmd::UpdateEndpoints {
      node_id: NodeId(99),
      incarnation: 1,
      endpoint_li: ep(99, 9000),
      expected_ver: TopoSpi::topo_ver(&real),
      now_ms: DeadlineMs(50),
    },
  ] {
    let r_err = real.apply_member_cmd(bad_cmd.clone()).unwrap_err();
    let m_err = mock.apply_member_cmd(bad_cmd).unwrap_err();
    assert_eq!(
      discriminant(&r_err),
      discriminant(&m_err),
      "err mismatch: real={r_err:?} mock={m_err:?}"
    );
  }
}

use core::mem::size_of;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};

use anydb_cluster_topo::{
  ApplyOutcome, OverrideReason, OwnerOverride, TopoDelta, TopoErr, TopoSnapshot, TopoView,
  encode_endpoint_set,
};
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{
  DeadlineMs, Epoch, NetClass, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask, ShardId, TopoVer,
};

fn ep(last_octet: u8, port: u16) -> NodeEndpointSet {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, last_octet)), port);
  NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL).unwrap()
}

#[test]
fn error_size_within_limit() {
  assert!(size_of::<TopoErr>() <= 96);
}

#[test]
fn member_lifecycle_transitions_and_incarnation() {
  let mut view = TopoView::default();

  view
    .join_member(
      NodeId(1),
      1,
      ep(1, 9000),
      NodeRoleMask::DATA,
      DeadlineMs(10),
    )
    .unwrap();
  // Disallowed direct transition Joining -> Draining.
  let err = view.begin_drain(NodeId(1), 1, DeadlineMs(20)).unwrap_err();
  assert_eq!(
    err,
    TopoErr::InvalidTransition {
      from: MemberState::Joining,
      to: MemberState::Draining,
    }
  );

  view
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(30))
    .unwrap();
  assert_eq!(view.active_member_li(), vec![NodeId(1)]);

  view.begin_drain(NodeId(1), 1, DeadlineMs(40)).unwrap();
  assert!(view.active_member_li().is_empty());

  // Draining -> Active is strictly disallowed.
  let drain_act = view
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(45))
    .unwrap_err();
  assert_eq!(
    drain_act,
    TopoErr::InvalidTransition {
      from: MemberState::Draining,
      to: MemberState::Active,
    }
  );

  view.mark_down(NodeId(1), 1, DeadlineMs(50)).unwrap();
  // Down -> Active is disallowed; must rejoin with higher incarnation into Joining.
  assert_eq!(
    view
      .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(55))
      .unwrap_err(),
    TopoErr::InvalidTransition {
      from: MemberState::Down,
      to: MemberState::Active,
    }
  );
  assert_eq!(
    view
      .join_member(
        NodeId(1),
        1,
        ep(1, 9000),
        NodeRoleMask::DATA,
        DeadlineMs(56)
      )
      .unwrap_err(),
    TopoErr::StaleIncarnation {
      current: 1,
      incoming: 1,
    }
  );

  view
    .join_member(
      NodeId(1),
      2,
      ep(1, 9000),
      NodeRoleMask::DATA,
      DeadlineMs(60),
    )
    .unwrap();
  assert_eq!(
    view
      .heartbeat_member(NodeId(1), 1, DeadlineMs(65))
      .unwrap_err(),
    TopoErr::StaleIncarnation {
      current: 2,
      incoming: 1,
    }
  );
  view
    .activate_member(NodeId(1), 2, NodeRoleMask::DATA, DeadlineMs(70))
    .unwrap();
  assert_eq!(view.active_member_li(), vec![NodeId(1)]);
}

#[test]
fn stale_epoch_and_same_epoch_multi_shard_overrides() {
  let mut view = TopoView::default();
  let v = view.ver();
  let d1 = view
    .set_shard_override_at_ver(
      ShardId(7),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(10),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  // IF04: different shard with same lease epoch (10) advances topo_ver by +1 without conflict.
  let v = view.ver();
  let d2 = view
    .set_shard_override_at_ver(
      ShardId(8),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(10),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  assert_eq!(d1.ver, TopoVer(1));
  assert_eq!(d2.ver, TopoVer(2));

  let v = view.ver();
  let err = view
    .set_shard_override_at_ver(
      ShardId(7),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(10),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap_err();
  assert_eq!(
    err,
    TopoErr::StaleEpoch {
      current: Epoch(10),
      incoming: Epoch(10),
    }
  );
  assert_eq!(
    view.match_shard_override(ShardId(7), DeadlineMs(100)),
    Some((NodeId(2), Epoch(10)))
  );

  // Replica replays both same-epoch shard overrides cleanly in contiguous TopoVer order.
  let mut replica = TopoView::default();
  assert!(matches!(
    replica.apply_ordered(d1).unwrap(),
    ApplyOutcome::Applied(_)
  ));
  assert!(matches!(
    replica.apply_ordered(d2).unwrap(),
    ApplyOutcome::Applied(_)
  ));
  assert_eq!(replica.ver(), TopoVer(2));
  assert_eq!(
    replica.match_shard_override(ShardId(8), DeadlineMs(100)),
    Some((NodeId(3), Epoch(10)))
  );
}

#[test]
fn out_of_order_duplicate_and_icode_delta_convergence() {
  let mut origin = TopoView::default();
  let d1 = origin
    .join_member(NodeId(1), 1, ep(1, 9000), NodeRoleMask::DATA, DeadlineMs(1))
    .unwrap();
  let d2 = origin
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  let d3 = origin
    .set_shard_override_at_ver(
      ShardId(1),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(5),
        expire_ms: Some(DeadlineMs(1_000)),
        reason: OverrideReason::Failover,
      },
      d2.ver,
    )
    .unwrap();
  let d4 = origin.clear_shard_override(ShardId(1), d3.ver).unwrap();
  let d5 = origin
    .set_prefix_override_at_ver(
      b"hot/".to_vec(),
      ShardId(9),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(100),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      d4.ver,
    )
    .unwrap();
  // Encode & decode round-trip via icode (IF16).
  let d5_roundtrip = TopoDelta::decode(&d5.encode()).unwrap();
  assert_eq!(d5_roundtrip, d5);

  let mut ordered = TopoView::default();
  for d in [&d1, &d2, &d3, &d4, &d5_roundtrip] {
    assert!(matches!(
      ordered.apply_ordered(d.clone()).unwrap(),
      ApplyOutcome::Applied(li) if li.len() == 1
    ));
  }

  let mut scrambled = TopoView::default();
  // Future deltas are buffered until missing versions arrive; ver never skips gaps.
  assert!(matches!(
    scrambled.apply_ordered(d5_roundtrip).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert_eq!(scrambled.ver(), TopoVer(0));
  assert!(matches!(
    scrambled.apply_ordered(d4.clone()).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert!(matches!(
    scrambled.apply_ordered(d3.clone()).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert!(matches!(
    scrambled.apply_ordered(d1).unwrap(),
    ApplyOutcome::Applied(li) if li.len() == 1
  ));
  assert_eq!(scrambled.ver(), TopoVer(1));
  assert!(matches!(
    scrambled.apply_ordered(d2).unwrap(),
    ApplyOutcome::Applied(li) if li.len() == 4
  ));
  assert_eq!(scrambled.ver(), TopoVer(5));
  // Re-applying duplicates must be a no-op.
  assert_eq!(
    scrambled.apply_ordered(d3).unwrap(),
    ApplyOutcome::IgnoredStale
  );
  assert_eq!(
    scrambled.apply_ordered(d4).unwrap(),
    ApplyOutcome::IgnoredStale
  );

  assert_eq!(ordered.ver(), scrambled.ver());
  assert_eq!(ordered.active_member_li(), scrambled.active_member_li());
  assert_eq!(
    ordered.match_shard_override(ShardId(1), DeadlineMs(500)),
    None
  );
  assert_eq!(
    scrambled.match_shard_override(ShardId(1), DeadlineMs(500)),
    None
  );
  assert_eq!(
    ordered.match_prefix_override(b"hot/tenant/1", DeadlineMs(500)),
    scrambled.match_prefix_override(b"hot/tenant/1", DeadlineMs(500))
  );
}

#[test]
fn longest_prefix_match_and_expiry_gc() {
  let mut view = TopoView::default();
  let v = view.ver();
  view
    .set_prefix_override_at_ver(
      b"t:".to_vec(),
      ShardId(1),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  let v = view.ver();
  view
    .set_prefix_override_at_ver(
      b"t:vip:".to_vec(),
      ShardId(2),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(2),
        expire_ms: Some(DeadlineMs(500)),
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  let v = view.ver();
  view
    .set_shard_override_at_ver(
      ShardId(3),
      OwnerOverride {
        owner: NodeId(4),
        epoch: Epoch(3),
        expire_ms: Some(DeadlineMs(400)),
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();

  // Longer prefix wins before expiry.
  assert_eq!(
    view
      .match_prefix_override(b"t:vip:99", DeadlineMs(200))
      .map(|(s, n, _)| (s, n)),
    Some((ShardId(2), NodeId(2)))
  );
  // After expiry of longer prefix, shorter prefix takes over.
  assert_eq!(
    view
      .match_prefix_override(b"t:vip:99", DeadlineMs(500))
      .map(|(s, n, _)| (s, n)),
    Some((ShardId(1), NodeId(1)))
  );
  assert_eq!(view.gc_expired(DeadlineMs(500)), 2);
  assert_eq!(view.match_shard_override(ShardId(3), DeadlineMs(500)), None);
}

#[test]
fn deltas_since_and_snapshot_fallback() {
  let mut view = TopoView::new(2);
  view
    .join_member(NodeId(1), 1, ep(1, 9000), NodeRoleMask::DATA, DeadlineMs(1))
    .unwrap();
  view
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  view
    .join_member(NodeId(2), 1, ep(2, 9000), NodeRoleMask::DATA, DeadlineMs(3))
    .unwrap();

  // Oldest retained delta is ver 2, so since=0 requires snapshot fallback.
  assert!(view.deltas_since(TopoVer(0)).is_none());
  let inc = view.deltas_since(TopoVer(1)).unwrap();
  assert_eq!(inc.len(), 2);

  let mut clone = TopoView::default();
  let snap = view.snapshot();
  assert!(clone.install_snapshot(&snap).unwrap());
  assert_eq!(clone.active_data_member_li(), vec![NodeId(1)]);
  assert_eq!(clone.ver(), TopoVer(3));
}

#[test]
fn delta_suffix_preserves_order_across_wraparound() {
  let mut view = TopoView::new(4);
  for id in 1..=11u64 {
    let v = view.ver();
    view
      .set_shard_override_at_ver(
        ShardId(id),
        OwnerOverride {
          owner: NodeId(1),
          epoch: Epoch(1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();
  }
  assert!(view.deltas_since(TopoVer(6)).is_none());
  for since in 7..=11u64 {
    let retained = view.deltas_since(TopoVer(since)).unwrap();
    assert!(
      retained
        .iter()
        .map(|delta| delta.ver)
        .eq((since + 1..=11).map(TopoVer))
    );
  }
}

#[test]
fn if140_dual_stack_canonical_icode_and_update_endpoints_replay() {
  let e_v4_priv = NodeEndpoint::new(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 7)), 9000),
    NetClass::Private,
    PlaneMask::CONTROL | PlaneMask::DATA,
    0,
    100,
  )
  .unwrap();
  let e_v6_pub = NodeEndpoint::new(
    SocketAddr::new(
      IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 7)),
      9001,
    ),
    NetClass::Public,
    PlaneMask::BULK,
    1,
    250,
  )
  .unwrap();
  let e_v4_pub = NodeEndpoint::new(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 7)), 9002),
    NetClass::Public,
    PlaneMask::ALL,
    2,
    50,
  )
  .unwrap();

  let set_a = NodeEndpointSet::new([e_v4_priv, e_v6_pub, e_v4_pub]).unwrap();
  let set_b = NodeEndpointSet::new([e_v4_pub, e_v4_priv, e_v6_pub, e_v4_priv]).unwrap();
  assert_eq!(encode_endpoint_set(&set_a), encode_endpoint_set(&set_b));

  let mut origin = TopoView::default();
  let d1 = origin
    .join_member(NodeId(7), 7, ep(7, 9000), NodeRoleMask::DATA, DeadlineMs(1))
    .unwrap();
  let d2 = origin
    .activate_member(NodeId(7), 7, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  let d3 = origin
    .update_endpoints(NodeId(7), 7, set_a.clone(), d2.ver, DeadlineMs(3))
    .unwrap()
    .expect("changed endpoints emit delta");
  assert_eq!(d3.ver, TopoVer(3));

  // Duplicate submission at current ver does not emit a delta or advance TopoVer.
  assert!(
    origin
      .update_endpoints(NodeId(7), 7, set_b, d3.ver, DeadlineMs(4))
      .unwrap()
      .is_none()
  );
  assert_eq!(origin.ver(), TopoVer(3));

  // Snapshot round-trip and ordered delta replay converge identically.
  let snap_bytes = origin.snapshot().encode();
  let decoded_snap = TopoSnapshot::decode(&snap_bytes).unwrap();
  let mut from_snap = TopoView::default();
  assert!(from_snap.install_snapshot(&decoded_snap).unwrap());

  let mut replayed = TopoView::default();
  for d in [d1, d2, d3] {
    let raw = d.encode();
    let dec = TopoDelta::decode(&raw).unwrap();
    replayed.apply_ordered(dec).unwrap();
  }

  assert_eq!(from_snap.snapshot().encode(), replayed.snapshot().encode());
  assert_eq!(replayed.member(NodeId(7)).unwrap().endpoint_li, set_a);
}

#[test]
fn if140_endpoint_codec_rejects_corrupt_wire_and_matches_update_states() {
  use anydb_cluster_topo::decode_endpoint_set;
  use anydb_spi_cluster::{DriverErr, MemberCmd, TopoMutationSpi, TopoSpi};

  // 1. Corrupt / truncated / trailing-byte payloads rejected by decode_endpoint_set.
  assert!(matches!(decode_endpoint_set(&[]), Err(TopoErr::Codec(_))));
  assert!(matches!(
    decode_endpoint_set(&[0xff, 0x00]),
    Err(TopoErr::Codec(_))
  ));
  let valid_bytes = encode_endpoint_set(&ep(1, 9000));
  let mut truncated = valid_bytes.clone();
  truncated.pop();
  assert!(matches!(
    decode_endpoint_set(&truncated),
    Err(TopoErr::Codec(_))
  ));

  // Wire vec with 0 elements rejected (icode encodes empty Vec as [0x00]).
  let empty_vec_bytes = icode::encode(&Vec::<u8>::new());
  assert!(matches!(
    decode_endpoint_set(&empty_vec_bytes),
    Err(TopoErr::Codec(_))
  ));

  // 2. Trailing garbage after valid payload rejected by decode_endpoint_set.
  let mut with_trailing = valid_bytes.clone();
  with_trailing.push(0xAA);
  assert!(matches!(
    decode_endpoint_set(&with_trailing),
    Err(TopoErr::Codec(_))
  ));

  // 3. Deterministic icode roundtrip for 8 dual-stack multi-plane endpoints.
  let mut eight = Vec::with_capacity(8);
  for i in 1..=4_u16 {
    eight.push(
      NodeEndpoint::new(
        SocketAddr::new(
          IpAddr::V4(Ipv4Addr::new(10, 20, 0, u8::try_from(i).unwrap())),
          7000 + i,
        ),
        NetClass::Private,
        PlaneMask::CONTROL | PlaneMask::DATA,
        u8::try_from(i).unwrap(),
        i * 100,
      )
      .unwrap(),
    );
    eight.push(
      NodeEndpoint::new(
        SocketAddr::V6(SocketAddrV6::new(
          Ipv6Addr::new(0x2001, 0xdb8, 1, 0, 0, 0, 0, i),
          8000 + i,
          u32::from(i),
          u32::from(i + 10),
        )),
        NetClass::Public,
        PlaneMask::BULK,
        u8::try_from(i + 10).unwrap(),
        i * 50,
      )
      .unwrap(),
    );
  }
  let s_fwd = NodeEndpointSet::new(eight.clone()).unwrap();
  eight.reverse();
  let s_rev = NodeEndpointSet::new(eight).unwrap();
  let enc_fwd = encode_endpoint_set(&s_fwd);
  let enc_rev = encode_endpoint_set(&s_rev);
  assert_eq!(enc_fwd, enc_rev);
  assert_eq!(decode_endpoint_set(&enc_fwd).unwrap(), s_fwd);

  // 4. UpdateEndpoints works in Joining and Draining states, and rejects Down.
  let mut view = TopoView::default();
  let v1 = view
    .apply_member_cmd(MemberCmd::Join {
      node_id: NodeId(11),
      incarnation: 1,
      locality: anydb_spi_type::Locality::default(),
      endpoint_li: ep(11, 9000),
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(1),
    })
    .unwrap();
  let v2 = view
    .apply_member_cmd(MemberCmd::UpdateEndpoints {
      node_id: NodeId(11),
      incarnation: 1,
      endpoint_li: s_fwd.clone(),
      expected_ver: v1,
      now_ms: DeadlineMs(2),
    })
    .unwrap();
  assert_eq!(v2, TopoVer(v1.0 + 1));
  assert_eq!(
    TopoSpi::member(&view, NodeId(11)).unwrap().endpoint_li,
    s_fwd
  );

  let v3 = view
    .apply_member_cmd(MemberCmd::Activate {
      node_id: NodeId(11),
      incarnation: 1,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(3),
    })
    .unwrap();
  let v4 = view
    .apply_member_cmd(MemberCmd::BeginDrain {
      node_id: NodeId(11),
      incarnation: 1,
      now_ms: DeadlineMs(4),
    })
    .unwrap();
  assert_eq!(v3, TopoVer(3));
  let v5 = view
    .apply_member_cmd(MemberCmd::UpdateEndpoints {
      node_id: NodeId(11),
      incarnation: 1,
      endpoint_li: ep(12, 9000),
      expected_ver: v4,
      now_ms: DeadlineMs(5),
    })
    .unwrap();
  assert_eq!(v5, TopoVer(5));
  let v6 = view
    .apply_member_cmd(MemberCmd::MarkDown {
      node_id: NodeId(11),
      incarnation: 1,
      now_ms: DeadlineMs(6),
    })
    .unwrap();
  let update_res = view.apply_member_cmd(MemberCmd::UpdateEndpoints {
    node_id: NodeId(11),
    incarnation: 1,
    endpoint_li: ep(13, 9000),
    expected_ver: v6,
    now_ms: DeadlineMs(7),
  });
  assert!(
    matches!(
      update_res,
      Err(DriverErr::InvalidInput(ref msg)) if msg.contains("from Down to Down")
    ),
    "updating endpoints on a down member must fail with InvalidInput, got {update_res:?}"
  );
}

#[test]
fn df1_44_wire_icode_default_compat_and_direct_codec() {
  use anydb_cluster_topo::{
    TopoOp, WireEndpoint, WireLocality, WireMember, WireOverride, WirePrefixOverride,
    WirePrefixTombstone, WireShardMaxEpoch, WireShardOverride, WireShardTombstone,
    WireSnapshotMember, WireTopoDelta, WireTopoOp, WireTopoSnapshot, to_wire_endpoint_li,
    to_wire_locality,
  };
  use anydb_spi_cluster::{MemberCmd, TopoMutationSpi};
  use icode::{Decode, Encode};
  use memento_hash::NodeRingSnapshot;

  // Build non-empty snapshot & delta through TopoView so ring + named entries are populated.
  let mut view = TopoView::default();
  let v1 = view
    .apply_member_cmd(MemberCmd::Join {
      node_id: NodeId(7),
      incarnation: 3,
      locality: anydb_spi_type::Locality::default(),
      endpoint_li: ep(7, 9100),
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(10),
    })
    .unwrap();
  let _ = view
    .apply_member_cmd(MemberCmd::Activate {
      node_id: NodeId(7),
      incarnation: 3,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(20),
    })
    .unwrap();
  let snap_v1 = view.snapshot();
  assert_eq!(TopoSnapshot::decode(&snap_v1.encode()).unwrap(), snap_v1);
  let wire_snap = snap_v1.to_wire();
  assert_eq!(TopoSnapshot::from_wire(wire_snap.clone()).unwrap(), snap_v1);

  let delta = TopoDelta {
    ver: v1,
    op_li: vec![TopoOp::SetShardOverride {
      shard: ShardId(3),
      entry: OwnerOverride {
        owner: NodeId(7),
        epoch: Epoch(5),
        expire_ms: Some(DeadlineMs(999)),
        reason: OverrideReason::Failover,
      },
    }],
  };
  assert_eq!(TopoDelta::decode(&delta.encode()).unwrap(), delta);
  assert_eq!(TopoDelta::from_wire(delta.to_wire()).unwrap(), delta);

  // Direct Vec<WireEndpoint> encoding without outer WireEndpointVec wrapper.
  let direct_ep_bytes = icode::encode(&to_wire_endpoint_li(&ep(7, 9100)));
  assert_eq!(encode_endpoint_set(&ep(7, 9100)), direct_ep_bytes);

  // Future schema appends trailing fields to Wire* structs: current Wire* must still decode it.
  #[derive(Encode, Decode, Default)]
  #[icode(default)]
  struct WireShardOverrideVNext {
    shard: u64,
    entry: WireOverride,
    ver: u64,
    tag: u32,
  }

  #[derive(Encode, Decode, Default)]
  #[icode(default)]
  struct WireTopoSnapshotVNext {
    ver: u64,
    tombstone_gc_ver: u64,
    ring: Option<NodeRingSnapshot>,
    member_li: Vec<WireSnapshotMember>,
    shard_override_li: Vec<WireShardOverrideVNext>,
    shard_tombstone_li: Vec<WireShardTombstone>,
    prefix_override_li: Vec<WirePrefixOverride>,
    prefix_tombstone_li: Vec<WirePrefixTombstone>,
    shard_max_epoch_li: Vec<WireShardMaxEpoch>,
    schema_note: String,
  }

  let future_snap = WireTopoSnapshotVNext {
    ver: wire_snap.ver,
    tombstone_gc_ver: wire_snap.tombstone_gc_ver,
    ring: wire_snap.ring.clone(),
    member_li: wire_snap.member_li.clone(),
    shard_override_li: vec![WireShardOverrideVNext {
      shard: 3,
      entry: WireOverride {
        owner: 7,
        epoch: 5,
        expire_ms: None,
        reason: 0,
      },
      ver: 2,
      tag: 42,
    }],
    shard_tombstone_li: vec![WireShardTombstone {
      shard: 4,
      epoch: 1,
      ver: 2,
    }],
    prefix_override_li: Vec::new(),
    prefix_tombstone_li: Vec::new(),
    shard_max_epoch_li: vec![WireShardMaxEpoch { shard: 3, epoch: 5 }],
    schema_note: String::from("future-field"),
  };
  let cur_from_future: WireTopoSnapshot = icode::decode(&icode::encode(&future_snap)).unwrap();
  assert_eq!(cur_from_future.ver, wire_snap.ver);
  assert_eq!(
    cur_from_future.shard_override_li,
    vec![WireShardOverride {
      shard: 3,
      entry: WireOverride {
        owner: 7,
        epoch: 5,
        expire_ms: None,
        reason: 0,
      },
      ver: 2,
    }]
  );
  assert_eq!(cur_from_future.shard_tombstone_li.len(), 1);
  assert_eq!(cur_from_future.shard_max_epoch_li.len(), 1);

  // Older minimal payload (truncated prefix fields): current #[icode(default)] structs fill missing fields.
  #[derive(Encode, Decode)]
  struct WireMemberVPrev {
    id: u64,
    incarnation: u64,
    locality: WireLocality,
    endpoint_li: Vec<WireEndpoint>,
  }

  #[derive(Encode, Decode)]
  struct WireTopoDeltaVPrev {
    ver: u64,
  }

  let old_delta_raw = icode::encode(&WireTopoDeltaVPrev { ver: 9 });
  let cur_delta: WireTopoDelta = icode::decode(&old_delta_raw).unwrap();
  assert_eq!(cur_delta.ver, 9);
  assert!(cur_delta.op_li.is_empty());

  let old_member_raw = icode::encode(&WireMemberVPrev {
    id: 12,
    incarnation: 4,
    locality: to_wire_locality(anydb_spi_type::Locality::default()),
    endpoint_li: to_wire_endpoint_li(&ep(12, 9200)),
  });
  let cur_member: WireMember = icode::decode(&old_member_raw).unwrap();
  assert_eq!(cur_member.id, 12);
  assert_eq!(cur_member.incarnation, 4);
  assert_eq!(cur_member.state, 0);
  assert_eq!(cur_member.roles, 0);
  assert_eq!(cur_member.endpoint_li.len(), 1);

  let _ = WireTopoOp::default();
}

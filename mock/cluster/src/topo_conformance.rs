//! Trait-only conformance suite for topology lifecycle, role filtering, catch-up, and routing contracts.
//!
//! Covers IF02, IF03, IF04, IF05, IF06, IF07, IF31, and IF140 without `assert!` or `panic!`.

use core::result::Result as CoreResult;
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_spi_cluster::{
  DriverErr, MemberCmd, MemberState, NodeRoleMask, OverrideLease, OverrideTarget, RouteDecision,
  RouteOverrideSpi, RoutePriority, RouteSpi, TopoMutationSpi, TopoSpi,
};
use anydb_spi_type::{
  DeadlineMs, Epoch, Locality, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId, TopoVer,
};

pub use crate::topo_conformance_parity::{
  verify_heartbeat_preserves_snapshot, verify_local_remote_route_parity, verify_update_endpoints,
  verify_update_endpoints_topo,
};

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}

fn ep_for(last_octet: u8, port: u16) -> CoreResult<NodeEndpointSet, Box<str>> {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 10, last_octet)), port);
  NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL)
    .map_err(|e| format!("endpoint build failed: {e}").into())
}

/// Fixture describing three active data nodes and routing targets for conformance checks.
#[derive(Debug, Clone, Copy)]
pub struct TopoRouteCase<'a> {
  /// Full routed key bytes.
  pub key: &'a [u8],
  /// Prefix override matching `key`.
  pub prefix: &'a [u8],
  /// Dedicated target shard assigned to the prefix split.
  pub prefix_target_shard: ShardId,
  /// Node owning the local router (`is_local == true` when routed here).
  pub local_node: NodeId,
  /// Peer data node A.
  pub peer_a: NodeId,
  /// Peer data node B.
  pub peer_b: NodeId,
  /// Auxiliary node used to test lifecycle transitions and non-routable rejections.
  pub aux_node: NodeId,
}

/// Verifies IF04: zero-copy `Rc<ClusterTopo>` reuse and contiguous `TopoVer` updates.
pub fn verify_topo_snapshot<T: TopoSpi + TopoMutationSpi>(
  topo: &mut T,
  probe_node: NodeId,
  missing_node: NodeId,
) -> CoreResult<(), Box<str>> {
  let snap_a = topo.snapshot();
  let snap_b = topo.snapshot();
  check(
    Rc::ptr_eq(&snap_a, &snap_b),
    "consecutive TopoSpi::snapshot calls allocated instead of reusing Rc<ClusterTopo>",
  )?;
  check(
    snap_a.ver == topo.topo_ver(),
    "ClusterTopo.ver diverged from TopoSpi::topo_ver",
  )?;
  check(
    topo.member(missing_node).is_none(),
    "member returned Some for missing node",
  )?;

  let base_ver = topo.topo_ver();
  let v1 = topo
    .apply_member_cmd(MemberCmd::Join {
      node_id: probe_node,
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li: ep_for(1, 9000)?,
      roles: NodeRoleMask::WITNESS,
      now_ms: DeadlineMs(10),
    })
    .map_err(|e| format!("probe join failed: {e}"))?;
  check(
    v1 == TopoVer(base_ver.0 + 1),
    "Join did not advance topo_ver by +1",
  )?;

  let snap_c = topo.snapshot();
  check(
    !Rc::ptr_eq(&snap_a, &snap_c),
    "snapshot Rc did not refresh after topology mutation",
  )?;
  check(
    snap_c.ver == v1,
    "refreshed ClusterTopo.ver did not match returned TopoVer",
  )?;
  check(
    topo.member(probe_node).is_some(),
    "member returned None after Join",
  )?;
  Ok(())
}

/// Verifies IF03: strict state machine transitions and stale `incarnation` rejection.
pub fn verify_member_lifecycle<T: TopoSpi + TopoMutationSpi>(
  topo: &mut T,
  node: NodeId,
) -> CoreResult<(), Box<str>> {
  let missing_act = topo.apply_member_cmd(MemberCmd::Activate {
    node_id: node,
    incarnation: 1,
    ready_roles: NodeRoleMask::DATA,
    now_ms: DeadlineMs(10),
  });
  check(
    matches!(missing_act, Err(DriverErr::NotFound(_))),
    "Activate on absent node must fail with NotFound",
  )?;

  topo
    .apply_member_cmd(MemberCmd::Join {
      node_id: node,
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li: ep_for(2, 9000)?,
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(20),
    })
    .map_err(|e| format!("initial join failed: {e}"))?;
  let joined = topo.member(node).ok_or("joined member missing")?;
  check(
    joined.state == MemberState::Joining && joined.ready_roles.is_empty(),
    "new Join must enter Joining with empty ready_roles",
  )?;

  // Wrong ready role (exceeding configured roles) must fail.
  let bad_role = topo.apply_member_cmd(MemberCmd::Activate {
    node_id: node,
    incarnation: 1,
    ready_roles: NodeRoleMask::WITNESS,
    now_ms: DeadlineMs(25),
  });
  check(
    matches!(bad_role, Err(DriverErr::InvalidInput(_))),
    "Activate accepted ready_roles absent from startup roles",
  )?;

  // Joining -> Active.
  topo
    .apply_member_cmd(MemberCmd::Activate {
      node_id: node,
      incarnation: 1,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(30),
    })
    .map_err(|e| format!("activate failed: {e}"))?;

  // Active -> Draining; Draining -> Active must be rejected.
  topo
    .apply_member_cmd(MemberCmd::BeginDrain {
      node_id: node,
      incarnation: 1,
      now_ms: DeadlineMs(40),
    })
    .map_err(|e| format!("begin drain failed: {e}"))?;
  let drain_jump = topo.apply_member_cmd(MemberCmd::Activate {
    node_id: node,
    incarnation: 1,
    ready_roles: NodeRoleMask::DATA,
    now_ms: DeadlineMs(45),
  });
  check(
    matches!(drain_jump, Err(DriverErr::InvalidInput(_))),
    "Draining -> Active direct jump must be rejected",
  )?;

  // Draining -> Down; Down -> Active must be rejected.
  topo
    .apply_member_cmd(MemberCmd::MarkDown {
      node_id: node,
      incarnation: 1,
      now_ms: DeadlineMs(50),
    })
    .map_err(|e| format!("mark down failed: {e}"))?;
  let down_jump = topo.apply_member_cmd(MemberCmd::Activate {
    node_id: node,
    incarnation: 1,
    ready_roles: NodeRoleMask::DATA,
    now_ms: DeadlineMs(55),
  });
  check(
    matches!(down_jump, Err(DriverErr::InvalidInput(_))),
    "Down -> Active direct jump must be rejected",
  )?;

  // Same-incarnation rejoin must fail.
  let same_inc = topo.apply_member_cmd(MemberCmd::Join {
    node_id: node,
    incarnation: 1,
    locality: Locality::default(),
    endpoint_li: ep_for(2, 9000)?,
    roles: NodeRoleMask::DATA,
    now_ms: DeadlineMs(60),
  });
  check(
    matches!(same_inc, Err(DriverErr::InvalidInput(_))),
    "Down rejoin without strictly higher incarnation must be rejected",
  )?;

  // Higher incarnation rejoin succeeds into Joining.
  topo
    .apply_member_cmd(MemberCmd::Join {
      node_id: node,
      incarnation: 2,
      locality: Locality::default(),
      endpoint_li: ep_for(2, 9000)?,
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(70),
    })
    .map_err(|e| format!("higher incarnation rejoin failed: {e}"))?;

  // Stale incarnation 1 commands and heartbeats must all fail without mutating incarnation 2.
  let stale_hb = topo.heartbeat(node, 1, DeadlineMs(80));
  check(
    matches!(stale_hb, Err(DriverErr::InvalidInput(_))),
    "stale incarnation heartbeat was accepted",
  )?;
  let stale_act = topo.apply_member_cmd(MemberCmd::Activate {
    node_id: node,
    incarnation: 1,
    ready_roles: NodeRoleMask::DATA,
    now_ms: DeadlineMs(81),
  });
  check(
    matches!(stale_act, Err(DriverErr::InvalidInput(_))),
    "stale incarnation Activate was accepted",
  )?;
  let stale_down = topo.apply_member_cmd(MemberCmd::MarkDown {
    node_id: node,
    incarnation: 1,
    now_ms: DeadlineMs(82),
  });
  check(
    matches!(stale_down, Err(DriverErr::InvalidInput(_))),
    "stale incarnation MarkDown was accepted",
  )?;

  let after = topo.member(node).ok_or("rejoined member missing")?;
  check(
    after.incarnation == 2
      && after.state == MemberState::Joining
      && after.last_seen_ms == DeadlineMs(70),
    "stale incarnation operations mutated new member instance",
  )?;
  Ok(())
}

/// Verifies IF02: non-data roles and unready data nodes never perturb default hash routing.
pub fn verify_role_filtering<T: TopoSpi + TopoMutationSpi + RouteSpi>(
  cluster: &mut T,
  witness_id: NodeId,
  query_id: NodeId,
  compact_id: NodeId,
  unready_data_id: NodeId,
) -> CoreResult<(), Box<str>> {
  let probe_li = [
    b"role:k0".as_slice(),
    b"role:k1",
    b"role:k2",
    b"role:k3",
    b"role:k4",
    b"role:k5",
  ];
  let mut baseline = Vec::with_capacity(probe_li.len());
  for key in probe_li {
    let (dec, prio) = cluster
      .route_key(key, DeadlineMs(100))
      .map_err(|e| format!("baseline route failed: {e}"))?;
    check(
      prio == RoutePriority::DefaultHash,
      "expected DefaultHash in role filtering baseline",
    )?;
    check(
      dec.shard_epoch.is_none(),
      "DefaultHash route must leave shard_epoch as None",
    )?;
    baseline.push((dec.shard, dec.owner));
  }

  // Admit and activate pure Witness, Query, Compact nodes, plus Joining / unready DATA node.
  for (id, role) in [
    (witness_id, NodeRoleMask::WITNESS),
    (query_id, NodeRoleMask::QUERY),
    (compact_id, NodeRoleMask::COMPACT),
  ] {
    let oct = u8::try_from((id.0 % 200) + 10).unwrap_or(10);
    cluster
      .apply_member_cmd(MemberCmd::Join {
        node_id: id,
        incarnation: 1,
        locality: Locality::default(),
        endpoint_li: ep_for(oct, 9000)?,
        roles: role,
        now_ms: DeadlineMs(110),
      })
      .map_err(|e| format!("non-data join failed: {e}"))?;
    cluster
      .apply_member_cmd(MemberCmd::Activate {
        node_id: id,
        incarnation: 1,
        ready_roles: role,
        now_ms: DeadlineMs(115),
      })
      .map_err(|e| format!("non-data activate failed: {e}"))?;
  }

  // Data node still Joining or Active with ready_roles == EMPTY must stay out of ring.
  cluster
    .apply_member_cmd(MemberCmd::Join {
      node_id: unready_data_id,
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li: ep_for(99, 9000)?,
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(120),
    })
    .map_err(|e| format!("unready data join failed: {e}"))?;
  cluster
    .apply_member_cmd(MemberCmd::Activate {
      node_id: unready_data_id,
      incarnation: 1,
      ready_roles: NodeRoleMask::EMPTY,
      now_ms: DeadlineMs(125),
    })
    .map_err(|e| format!("unready data activate failed: {e}"))?;

  for (idx, key) in probe_li.iter().enumerate() {
    let (dec, _) = cluster
      .route_key(key, DeadlineMs(130))
      .map_err(|e| format!("post-nondata route failed: {e}"))?;
    check(
      (dec.shard, dec.owner) == baseline[idx],
      "non-data or unready node perturbed DefaultHash ring ownership",
    )?;
  }
  Ok(())
}

/// Verifies IF05, IF07, and IF31: full `RouteDecision`, versioned overrides, ABA defense, and colocation keys.
pub fn verify_route_precedence_and_colocation<T: TopoSpi + RouteSpi + RouteOverrideSpi>(
  router: &mut T,
  case: TopoRouteCase<'_>,
) -> CoreResult<(), Box<str>> {
  let (base_dec, base_prio) = router
    .route_key(case.key, DeadlineMs(100))
    .map_err(|e| format!("base route_key failed: {e}"))?;
  check(
    base_prio == RoutePriority::DefaultHash,
    "expected DefaultHash priority with no overrides",
  )?;
  check(
    base_dec.shard_epoch.is_none(),
    "DefaultHash must return shard_epoch == None rather than topo_ver",
  )?;
  check(
    base_dec.route_ver == router.topo_ver(),
    "DefaultHash route_ver did not match current topo_ver",
  )?;
  check(
    base_dec.is_local == (base_dec.owner == case.local_node),
    "DefaultHash is_local flag mismatch",
  )?;

  // Empty prefix override must be rejected with InvalidInput.
  let cur_ver = router.topo_ver();
  let empty_res = router.set_prefix_override(
    b"",
    case.prefix_target_shard,
    OverrideLease::new(case.peer_a, Epoch(1), None),
    cur_ver,
  );
  check(
    matches!(empty_res, Err(DriverErr::InvalidInput(_))),
    "empty prefix override must be rejected with InvalidInput",
  )?;

  // Set shard override at Epoch(1) -> peer_a.
  let base_shard = base_dec.shard;
  let v_shard = router
    .set_shard_override(
      base_shard,
      OverrideLease::new(case.peer_a, Epoch(1), None),
      router.topo_ver(),
    )
    .map_err(|e| format!("set_shard_override failed: {e}"))?;
  let (shard_dec, shard_prio) = router
    .route_key(case.key, DeadlineMs(100))
    .map_err(|e| format!("shard route_key failed: {e}"))?;
  check(
    shard_prio == RoutePriority::ShardOverride,
    "expected ShardOverride priority",
  )?;
  check(
    shard_dec
      == RouteDecision {
        shard: base_shard,
        owner: case.peer_a,
        route_ver: v_shard,
        shard_epoch: Some(Epoch(1)),
        is_local: case.peer_a == case.local_node,
      },
    "ShardOverride returned unexpected RouteDecision fields",
  )?;

  // Set prefix override A at Epoch(9) -> peer_b.
  // Cross-shard move to B with lower Epoch(2) must be rejected as StaleEpoch (expected 9, actual 2).
  let v_pref1 = router
    .set_prefix_override(
      case.prefix,
      case.prefix_target_shard,
      OverrideLease::new(case.peer_b, Epoch(9), None),
      router.topo_ver(),
    )
    .map_err(|e| format!("set_prefix_override v1 failed: {e}"))?;
  let shard_b = ShardId(case.prefix_target_shard.0.saturating_add(1));
  let shard_c = ShardId(case.prefix_target_shard.0.saturating_add(2));
  let stale_cross = router.set_prefix_override(
    case.prefix,
    shard_b,
    OverrideLease::new(case.local_node, Epoch(2), None),
    v_pref1,
  );
  check(
    matches!(
      stale_cross,
      Err(DriverErr::StaleEpoch {
        expected: Epoch(9),
        actual: Epoch(2),
      })
    ),
    format!(
      "cross-shard set_prefix_override A9 -> B2 must return StaleEpoch(9, 2), got: {stale_cross:?}"
    ),
  )?;
  check(
    router.topo_ver() == v_pref1,
    "rejected cross-shard StaleEpoch override mutated topo_ver",
  )?;

  // Legal cross-shard move A9 -> B10 succeeds with strictly higher Epoch(10).
  let v_pref2 = router
    .set_prefix_override(
      case.prefix,
      shard_b,
      OverrideLease::new(case.local_node, Epoch(10), None),
      v_pref1,
    )
    .map_err(|e| format!("cross-shard set_prefix_override A9 -> B10 failed: {e}"))?;
  let (pref_dec, pref_prio) = router
    .route_key(case.key, DeadlineMs(100))
    .map_err(|e| format!("prefix route_key failed: {e}"))?;
  check(
    pref_prio == RoutePriority::PrefixOverride,
    "expected PrefixOverride priority",
  )?;
  check(
    pref_dec
      == RouteDecision {
        shard: shard_b,
        owner: case.local_node,
        route_ver: v_pref2,
        shard_epoch: Some(Epoch(10)),
        is_local: true,
      },
    "PrefixOverride A9 -> B10 returned unexpected RouteDecision fields",
  )?;

  // Cross-shard move B10 -> C11 succeeds with strictly increasing Epoch(11).
  let v_pref3 = router
    .set_prefix_override(
      case.prefix,
      shard_c,
      OverrideLease::new(case.local_node, Epoch(11), None),
      v_pref2,
    )
    .map_err(|e| format!("cross-shard set_prefix_override B10 -> C11 failed: {e}"))?;
  let (pref_c_dec, _) = router
    .route_key(case.key, DeadlineMs(100))
    .map_err(|e| format!("prefix route_key C11 failed: {e}"))?;
  check(
    pref_c_dec.shard == shard_c && pref_c_dec.shard_epoch == Some(Epoch(11)),
    "PrefixOverride B10 -> C11 returned unexpected RouteDecision fields",
  )?;

  // IF07 CAS precondition: stale TopoVer on set or clear must fail with StaleVer and keep state unchanged.
  let stale_set = router.set_prefix_override(
    case.prefix,
    shard_c,
    OverrideLease::new(case.peer_b, Epoch(3), None),
    v_pref1,
  );
  check(
    matches!(stale_set, Err(DriverErr::StaleVer { .. })),
    "stale set_prefix_override(expected_ver) was not rejected with StaleVer",
  )?;
  let stale_clear = router.clear_override(OverrideTarget::Prefix(case.prefix), v_pref1);
  check(
    matches!(stale_clear, Err(DriverErr::StaleVer { .. })),
    "stale clear_override(expected_ver) was not rejected with StaleVer",
  )?;
  check(
    router.topo_ver() == v_pref3,
    "rejected stale override mutation modified topo_ver",
  )?;
  let (still_pref, _) = router
    .route_key(case.key, DeadlineMs(100))
    .map_err(|e| format!("post-stale-clear route_key failed: {e}"))?;
  check(
    still_pref == pref_c_dec,
    "rejected stale clear_override altered prefix route",
  )?;

  // Clear prefix override with matching TopoVer -> falls back to ShardOverride.
  let v_cleared = router
    .clear_override(OverrideTarget::Prefix(case.prefix), v_pref3)
    .map_err(|e| format!("clear prefix override failed: {e}"))?;
  let (after_pref, after_pref_prio) = router
    .route_key(case.key, DeadlineMs(100))
    .map_err(|e| format!("route_key after prefix clear failed: {e}"))?;
  check(
    after_pref_prio == RoutePriority::ShardOverride
      && after_pref.shard == base_shard
      && after_pref.owner == case.peer_a
      && after_pref.shard_epoch == Some(Epoch(1)),
    "clearing prefix override did not restore ShardOverride",
  )?;

  // Delayed write/clear with pre-clear TopoVer must conflict without resurrection or version bump.
  let delayed_write = router.set_prefix_override(
    case.prefix,
    shard_b,
    OverrideLease::new(case.peer_b, Epoch(10), None),
    v_pref2,
  );
  check(
    matches!(delayed_write, Err(DriverErr::StaleVer { .. })),
    "delayed set_prefix_override after clear was not rejected with StaleVer",
  )?;
  let stale_shard_clear = router.clear_override(OverrideTarget::Shard(base_shard), v_pref2);
  check(
    matches!(stale_shard_clear, Err(DriverErr::StaleVer { .. })),
    "stale shard clear_override was not rejected with StaleVer",
  )?;
  check(
    router.topo_ver() == v_cleared,
    "rejected delayed override write/clear mutated topo_ver",
  )?;
  let (post_delayed_dec, post_delayed_prio) = router
    .route_key(case.key, DeadlineMs(100))
    .map_err(|e| format!("route_key after delayed write check failed: {e}"))?;
  check(
    post_delayed_prio == RoutePriority::ShardOverride && post_delayed_dec == after_pref,
    "rejected delayed override write resurrected prefix route",
  )?;

  // Re-inserting on same target shard with stale epoch <= 9 fails with StaleEpoch even at fresh TopoVer.
  let replay_same_shard = router.set_prefix_override(
    case.prefix,
    case.prefix_target_shard,
    OverrideLease::new(case.peer_b, Epoch(9), None),
    router.topo_ver(),
  );
  check(
    matches!(replay_same_shard, Err(DriverErr::StaleEpoch { .. })),
    "re-setting prefix on same target shard at stale epoch must return StaleEpoch",
  )?;

  // Clear shard override with matching TopoVer -> falls back to DefaultHash.
  router
    .clear_override(OverrideTarget::Shard(base_shard), router.topo_ver())
    .map_err(|e| format!("clear shard override failed: {e}"))?;
  let (after_shard, after_shard_prio) = router
    .route_key(case.key, DeadlineMs(100))
    .map_err(|e| format!("route_key after shard clear failed: {e}"))?;
  check(
    after_shard_prio == RoutePriority::DefaultHash
      && after_shard.shard == base_shard
      && after_shard.shard_epoch.is_none(),
    "clearing shard override did not restore DefaultHash with None shard_epoch",
  )?;

  // IF31 colocation keys & malformed b's' key rejection.
  let (plain_dec, _) = router
    .route_key(b"tenant_42", DeadlineMs(100))
    .map_err(|e| format!("plain colocation route failed: {e}"))?;
  let (row_dec, _) = router
    .route_key(b"s\x09tenant_42\x01tbl_orders\x001", DeadlineMs(100))
    .map_err(|e| format!("row colocation route failed: {e}"))?;
  let (idx_dec, _) = router
    .route_key(b"s\x09tenant_42\x02idx_items\x00999", DeadlineMs(100))
    .map_err(|e| format!("index colocation route failed: {e}"))?;
  check(
    row_dec == plain_dec && idx_dec == plain_dec,
    "colocated row/index keys did not route to identical shard and owner",
  )?;

  for bad_key in [b"s".as_slice(), b"s\x00abc", b"s\x08short"] {
    let err = router.route_key(bad_key, DeadlineMs(100));
    check(
      matches!(err, Err(DriverErr::InvalidInput(_))),
      "malformed colocation key was not rejected with InvalidInput",
    )?;
  }
  Ok(())
}

/// Verifies IF06: authoritative overrides pointing to non-Active or unready nodes return `NotRoutable`.
pub fn verify_route_non_routable<T: TopoSpi + TopoMutationSpi + RouteSpi + RouteOverrideSpi>(
  cluster: &mut T,
  key: &[u8],
  unknown_node: NodeId,
  joining_node: NodeId,
  draining_node: NodeId,
) -> CoreResult<(), Box<str>> {
  let (base_dec, _) = cluster
    .route_key(key, DeadlineMs(100))
    .map_err(|e| format!("non-routable baseline route failed: {e}"))?;
  let shard = base_dec.shard;

  // Unknown target node in ShardOverride -> DriverErr::NotRoutable.
  cluster
    .set_shard_override(
      shard,
      OverrideLease::new(unknown_node, Epoch(10), None),
      cluster.topo_ver(),
    )
    .map_err(|e| format!("set unknown shard override failed: {e}"))?;
  check(
    matches!(
      cluster.route_key(key, DeadlineMs(100)),
      Err(DriverErr::NotRoutable(n)) if n == unknown_node
    ),
    "authoritative ShardOverride to unknown node silently fell back instead of NotRoutable",
  )?;

  // Joining target node -> DriverErr::NotRoutable.
  cluster
    .apply_member_cmd(MemberCmd::Join {
      node_id: joining_node,
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li: ep_for(11, 9000)?,
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(100),
    })
    .map_err(|e| format!("joining_node join failed: {e}"))?;
  cluster
    .set_shard_override(
      shard,
      OverrideLease::new(joining_node, Epoch(11), None),
      cluster.topo_ver(),
    )
    .map_err(|e| format!("set joining shard override failed: {e}"))?;
  check(
    matches!(
      cluster.route_key(key, DeadlineMs(100)),
      Err(DriverErr::NotRoutable(n)) if n == joining_node
    ),
    "authoritative ShardOverride to Joining node was not rejected with NotRoutable",
  )?;

  // Draining target node -> DriverErr::NotRoutable; Down target node -> DriverErr::NotRoutable.
  cluster
    .apply_member_cmd(MemberCmd::Join {
      node_id: draining_node,
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li: ep_for(12, 9000)?,
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(100),
    })
    .map_err(|e| format!("draining_node join failed: {e}"))?;
  cluster
    .apply_member_cmd(MemberCmd::Activate {
      node_id: draining_node,
      incarnation: 1,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(105),
    })
    .map_err(|e| format!("draining_node activate failed: {e}"))?;
  cluster
    .apply_member_cmd(MemberCmd::BeginDrain {
      node_id: draining_node,
      incarnation: 1,
      now_ms: DeadlineMs(110),
    })
    .map_err(|e| format!("draining_node begin drain failed: {e}"))?;
  cluster
    .set_shard_override(
      shard,
      OverrideLease::new(draining_node, Epoch(12), None),
      cluster.topo_ver(),
    )
    .map_err(|e| format!("set draining shard override failed: {e}"))?;
  check(
    matches!(
      cluster.route_key(key, DeadlineMs(110)),
      Err(DriverErr::NotRoutable(n)) if n == draining_node
    ),
    "authoritative ShardOverride to Draining node was not rejected with NotRoutable",
  )?;

  cluster
    .apply_member_cmd(MemberCmd::MarkDown {
      node_id: draining_node,
      incarnation: 1,
      now_ms: DeadlineMs(115),
    })
    .map_err(|e| format!("draining_node mark down failed: {e}"))?;
  check(
    matches!(
      cluster.route_key(key, DeadlineMs(115)),
      Err(DriverErr::NotRoutable(n)) if n == draining_node
    ),
    "authoritative ShardOverride to Down node was not rejected with NotRoutable",
  )?;

  // Clean up test override.
  cluster
    .clear_override(OverrideTarget::Shard(shard), cluster.topo_ver())
    .map_err(|e| format!("cleanup shard override failed: {e}"))?;
  Ok(())
}

//! Local-vs-remote router parity and endpoint update conformance checks (IF05, IF140).

use core::result::Result as CoreResult;
use std::{
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  rc::Rc,
};

use anydb_spi_cluster::{
  DriverErr, MemberCmd, MemberState, NodeRoleMask, OverrideLease, RouteOverrideSpi, RoutePriority,
  RouteSpi, TopoMutationSpi, TopoSpi,
};
use anydb_spi_type::{
  DeadlineMs, Epoch, Locality, NetClass, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask, ShardId,
  TopoVer,
};

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}

/// Verifies IF05: identical timed override resolves identically on local vs remote routers except `is_local`.
pub fn verify_local_remote_route_parity<
  L: TopoSpi + RouteSpi + RouteOverrideSpi,
  R: TopoSpi + RouteSpi + RouteOverrideSpi,
>(
  local_router: &mut L,
  remote_router: &mut R,
  key: &[u8],
  prefix: &[u8],
  target_shard: ShardId,
  owner: NodeId,
) -> CoreResult<(), Box<str>> {
  let expire_at = DeadlineMs(500);
  let epoch = Epoch(20);
  let lease = OverrideLease {
    owner,
    epoch,
    expire_ms: Some(expire_at),
  };
  local_router
    .set_prefix_override(prefix, target_shard, lease, local_router.topo_ver())
    .map_err(|e| format!("local set_prefix_override failed: {e}"))?;
  remote_router
    .set_prefix_override(prefix, target_shard, lease, remote_router.topo_ver())
    .map_err(|e| format!("remote set_prefix_override failed: {e}"))?;

  // Before expiry: identical shard, owner, route_ver, shard_epoch, priority; only is_local differs.
  let (l_before, l_prio) = local_router
    .route_key(key, DeadlineMs(499))
    .map_err(|e| format!("local before-expiry route failed: {e}"))?;
  let (r_before, r_prio) = remote_router
    .route_key(key, DeadlineMs(499))
    .map_err(|e| format!("remote before-expiry route failed: {e}"))?;
  check(
    l_prio == RoutePriority::PrefixOverride && r_prio == RoutePriority::PrefixOverride,
    "timed override did not match PrefixOverride before expiry",
  )?;
  check(
    l_before.is_local && !r_before.is_local,
    "local vs remote router did not report opposite is_local flags",
  )?;
  check(
    l_before.shard == r_before.shard
      && l_before.owner == r_before.owner
      && l_before.route_ver == r_before.route_ver
      && l_before.shard_epoch == Some(epoch)
      && r_before.shard_epoch == Some(epoch),
    "local and remote routers diverged on authorization metadata before expiry",
  )?;

  // Exactly at expiry and after expiry: both expire simultaneously to DefaultHash with shard_epoch == None.
  for ts in [DeadlineMs(500), DeadlineMs(501)] {
    let (l_exp, lp) = local_router
      .route_key(key, ts)
      .map_err(|e| format!("local expired route failed: {e}"))?;
    let (r_exp, rp) = remote_router
      .route_key(key, ts)
      .map_err(|e| format!("remote expired route failed: {e}"))?;
    check(
      lp == RoutePriority::DefaultHash && rp == RoutePriority::DefaultHash,
      "timed override did not expire at deadline",
    )?;
    check(
      l_exp.shard_epoch.is_none()
        && r_exp.shard_epoch.is_none()
        && l_exp.shard == r_exp.shard
        && l_exp.owner == r_exp.owner,
      "local and remote routers diverged after override expiry",
    )?;
  }
  Ok(())
}

/// Verifies IF140 on `TopoSpi + TopoMutationSpi`: same-incarnation `UpdateEndpoints` advances
/// `TopoVer + 1` while preserving `incarnation`, `state`, `ready_roles`, and `locality`,
/// suppresses duplicate submissions, and rejects stale incarnations or stale `expected_ver`.
pub fn verify_update_endpoints_topo<T: TopoSpi + TopoMutationSpi>(
  topo: &mut T,
  node: NodeId,
) -> CoreResult<(), Box<str>> {
  let init_ep = NodeEndpointSet::from_addr(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 9, 0, 1)), 9000),
    NetClass::Private,
    PlaneMask::ALL,
  )
  .map_err(|e| format!("init ep error: {e}"))?;
  topo
    .apply_member_cmd(MemberCmd::Join {
      node_id: node,
      incarnation: 7,
      locality: Locality::default(),
      endpoint_li: init_ep,
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(10),
    })
    .map_err(|e| format!("inc 7 join failed: {e}"))?;
  topo
    .apply_member_cmd(MemberCmd::Activate {
      node_id: node,
      incarnation: 7,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(20),
    })
    .map_err(|e| format!("inc 7 activate failed: {e}"))?;

  let (before_ready_roles, before_locality) = {
    let before = topo.member(node).ok_or("member missing before update")?;
    (before.ready_roles, before.locality)
  };
  let v_before = topo.topo_ver();

  let ep_v4 = NodeEndpoint::new(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 9, 0, 2)), 9000),
    NetClass::Private,
    PlaneMask::CONTROL | PlaneMask::DATA,
    0,
    100,
  )
  .map_err(|e| format!("ep_v4 failed: {e}"))?;
  let ep_v6 = NodeEndpoint::new(
    SocketAddr::new(
      IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 2)),
      9001,
    ),
    NetClass::Public,
    PlaneMask::BULK,
    1,
    200,
  )
  .map_err(|e| format!("ep_v6 failed: {e}"))?;
  let new_ep_set =
    NodeEndpointSet::new([ep_v6, ep_v4]).map_err(|e| format!("new_ep_set failed: {e}"))?;

  let v_after = topo
    .apply_member_cmd(MemberCmd::UpdateEndpoints {
      node_id: node,
      incarnation: 7,
      endpoint_li: new_ep_set.clone(),
      expected_ver: v_before,
      now_ms: DeadlineMs(40),
    })
    .map_err(|e| format!("UpdateEndpoints failed: {e}"))?;
  check(
    v_after == TopoVer(v_before.0 + 1),
    "UpdateEndpoints did not advance TopoVer by +1",
  )?;

  let after = topo.member(node).ok_or("member missing after update")?;
  check(
    after.incarnation == 7
      && after.state == MemberState::Active
      && after.ready_roles == before_ready_roles
      && after.locality == before_locality
      && after.endpoint_li == new_ep_set,
    "UpdateEndpoints mutated incarnation/state/ready_roles/locality unexpectedly",
  )?;

  let v_dup = topo
    .apply_member_cmd(MemberCmd::UpdateEndpoints {
      node_id: node,
      incarnation: 7,
      endpoint_li: new_ep_set.clone(),
      expected_ver: v_after,
      now_ms: DeadlineMs(60),
    })
    .map_err(|e| format!("duplicate UpdateEndpoints failed: {e}"))?;
  check(
    v_dup == v_after && topo.topo_ver() == v_after,
    "duplicate UpdateEndpoints advanced TopoVer a second time",
  )?;

  let other_set = NodeEndpointSet::from_addr(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 9, 0, 99)), 9000),
    NetClass::Private,
    PlaneMask::ALL,
  )
  .map_err(|e| format!("other_set failed: {e}"))?;
  let stale_ver_res = topo.apply_member_cmd(MemberCmd::UpdateEndpoints {
    node_id: node,
    incarnation: 7,
    endpoint_li: other_set.clone(),
    expected_ver: v_before,
    now_ms: DeadlineMs(70),
  });
  check(
    matches!(stale_ver_res, Err(DriverErr::StaleVer { .. })),
    "stale expected_ver was not rejected with StaleVer",
  )?;

  let stale_inc_res = topo.apply_member_cmd(MemberCmd::UpdateEndpoints {
    node_id: node,
    incarnation: 6,
    endpoint_li: other_set,
    expected_ver: v_after,
    now_ms: DeadlineMs(80),
  });
  check(
    matches!(stale_inc_res, Err(DriverErr::InvalidInput(_))),
    "stale incarnation 6 UpdateEndpoints was accepted",
  )?;

  let final_info = topo.member(node).ok_or("member missing at end")?;
  check(
    topo.topo_ver() == v_after && final_info.endpoint_li == new_ep_set,
    "rejected UpdateEndpoints mutated cluster state",
  )?;
  Ok(())
}

/// Verifies IF140: same-incarnation `UpdateEndpoints` advances `TopoVer + 1` while keeping
/// `incarnation`, `state`, `ready_roles`, and hash ring slots unchanged, suppresses duplicate
/// submissions, and rejects stale incarnations or stale `expected_ver` with zero changes.
pub fn verify_update_endpoints<T: TopoSpi + TopoMutationSpi + RouteSpi>(
  cluster: &mut T,
  node: NodeId,
) -> CoreResult<(), Box<str>> {
  let init_ep = NodeEndpointSet::from_addr(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 9, 0, 1)), 9000),
    NetClass::Private,
    PlaneMask::ALL,
  )
  .map_err(|e| format!("init ep error: {e}"))?;
  cluster
    .apply_member_cmd(MemberCmd::Join {
      node_id: node,
      incarnation: 7,
      locality: Locality::default(),
      endpoint_li: init_ep,
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(10),
    })
    .map_err(|e| format!("inc 7 join failed: {e}"))?;
  cluster
    .apply_member_cmd(MemberCmd::Activate {
      node_id: node,
      incarnation: 7,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(20),
    })
    .map_err(|e| format!("inc 7 activate failed: {e}"))?;

  let mut baseline = Vec::with_capacity(32);
  for i in 0..32_u32 {
    let key = format!("if140:ring:{i}");
    let (dec, _) = cluster
      .route_key(key.as_bytes(), DeadlineMs(30))
      .map_err(|e| format!("baseline route failed: {e}"))?;
    baseline.push((dec.shard, dec.owner));
  }

  let (before_ready_roles, before_locality) = {
    let before = cluster.member(node).ok_or("member missing before update")?;
    (before.ready_roles, before.locality)
  };
  let v_before = cluster.topo_ver();

  let ep_v4 = NodeEndpoint::new(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 9, 0, 2)), 9000),
    NetClass::Private,
    PlaneMask::CONTROL | PlaneMask::DATA,
    0,
    100,
  )
  .map_err(|e| format!("ep_v4 failed: {e}"))?;
  let ep_v6 = NodeEndpoint::new(
    SocketAddr::new(
      IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 2)),
      9001,
    ),
    NetClass::Public,
    PlaneMask::BULK,
    1,
    200,
  )
  .map_err(|e| format!("ep_v6 failed: {e}"))?;
  let new_ep_set =
    NodeEndpointSet::new([ep_v6, ep_v4]).map_err(|e| format!("new_ep_set failed: {e}"))?;

  let v_after = cluster
    .apply_member_cmd(MemberCmd::UpdateEndpoints {
      node_id: node,
      incarnation: 7,
      endpoint_li: new_ep_set.clone(),
      expected_ver: v_before,
      now_ms: DeadlineMs(40),
    })
    .map_err(|e| format!("UpdateEndpoints failed: {e}"))?;
  check(
    v_after == TopoVer(v_before.0 + 1),
    "UpdateEndpoints did not advance TopoVer by +1",
  )?;

  let after = cluster.member(node).ok_or("member missing after update")?;
  check(
    after.incarnation == 7
      && after.state == MemberState::Active
      && after.ready_roles == before_ready_roles
      && after.locality == before_locality
      && after.endpoint_li == new_ep_set,
    "UpdateEndpoints mutated incarnation/state/ready_roles/locality unexpectedly",
  )?;

  for (idx, expected) in baseline.iter().enumerate() {
    let key = format!("if140:ring:{idx}");
    let (dec, _) = cluster
      .route_key(key.as_bytes(), DeadlineMs(50))
      .map_err(|e| format!("post-update route failed: {e}"))?;
    check(
      (dec.shard, dec.owner) == *expected,
      "UpdateEndpoints perturbed hash ring ownership",
    )?;
  }

  // Idempotent duplicate submission at current expected_ver must NOT bump TopoVer.
  let v_dup = cluster
    .apply_member_cmd(MemberCmd::UpdateEndpoints {
      node_id: node,
      incarnation: 7,
      endpoint_li: new_ep_set.clone(),
      expected_ver: v_after,
      now_ms: DeadlineMs(60),
    })
    .map_err(|e| format!("duplicate UpdateEndpoints failed: {e}"))?;
  check(
    v_dup == v_after && cluster.topo_ver() == v_after,
    "duplicate UpdateEndpoints advanced TopoVer a second time",
  )?;

  // Stale expected_ver must be rejected with StaleVer and 0 mutations.
  let other_set = NodeEndpointSet::from_addr(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 9, 0, 99)), 9000),
    NetClass::Private,
    PlaneMask::ALL,
  )
  .map_err(|e| format!("other_set failed: {e}"))?;
  let stale_ver_res = cluster.apply_member_cmd(MemberCmd::UpdateEndpoints {
    node_id: node,
    incarnation: 7,
    endpoint_li: other_set.clone(),
    expected_ver: v_before,
    now_ms: DeadlineMs(70),
  });
  check(
    matches!(stale_ver_res, Err(DriverErr::StaleVer { .. })),
    "stale expected_ver was not rejected with StaleVer",
  )?;

  // Stale incarnation 6 must be rejected with InvalidInput and 0 mutations.
  let stale_inc_res = cluster.apply_member_cmd(MemberCmd::UpdateEndpoints {
    node_id: node,
    incarnation: 6,
    endpoint_li: other_set,
    expected_ver: v_after,
    now_ms: DeadlineMs(80),
  });
  check(
    matches!(stale_inc_res, Err(DriverErr::InvalidInput(_))),
    "stale incarnation 6 UpdateEndpoints was accepted",
  )?;

  let final_info = cluster.member(node).ok_or("member missing at end")?;
  check(
    cluster.topo_ver() == v_after && final_info.endpoint_li == new_ep_set,
    "rejected UpdateEndpoints mutated cluster state",
  )?;
  Ok(())
}

/// Verifies IF53: 1000 heartbeats across 100 members preserve `Rc<ClusterTopo>` and `TopoVer`,
/// while transitioning a member to `Draining` emits a new snapshot and stops routing to it.
pub fn verify_heartbeat_preserves_snapshot<T: TopoSpi + TopoMutationSpi + RouteSpi>(
  cluster: &mut T,
  start_node_id: u64,
) -> CoreResult<(), Box<str>> {
  for offset in 0..100_u64 {
    let node_id = NodeId(start_node_id + offset);
    let ip_last = u8::try_from((offset % 250) + 1).unwrap_or(1);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 10, ip_last)), 9000);
    let ep_li = NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL)
      .map_err(|e| format!("endpoint build failed: {e}"))?;
    cluster
      .apply_member_cmd(MemberCmd::Join {
        node_id,
        incarnation: 1,
        locality: Locality::default(),
        endpoint_li: ep_li,
        roles: NodeRoleMask::DATA,
        now_ms: DeadlineMs(10),
      })
      .map_err(|e| format!("heartbeat test join failed: {e}"))?;
    cluster
      .apply_member_cmd(MemberCmd::Activate {
        node_id,
        incarnation: 1,
        ready_roles: NodeRoleMask::DATA,
        now_ms: DeadlineMs(20),
      })
      .map_err(|e| format!("heartbeat test activate failed: {e}"))?;
  }

  let snap_before = cluster.snapshot();
  let ver_before = cluster.topo_ver();
  for step in 0..1000_u64 {
    let target = NodeId(start_node_id + (step % 100));
    let ts = DeadlineMs(100 + step);
    cluster
      .heartbeat(target, 1, ts)
      .map_err(|e| format!("heartbeat {step} failed: {e}"))?;
    let info = cluster
      .member(target)
      .ok_or("member missing after heartbeat")?;
    check(
      info.last_seen_ms == ts,
      "member().last_seen_ms did not reflect latest heartbeat timestamp",
    )?;
    check(
      cluster.topo_ver() == ver_before,
      "heartbeat mutated versioned topo_ver",
    )?;
    check(
      Rc::ptr_eq(&snap_before, &cluster.snapshot()),
      "heartbeat rebuilt ClusterTopo snapshot instead of reusing Rc",
    )?;
  }

  let (probe_dec, _) = cluster
    .route_key(b"if53:drain:probe", DeadlineMs(2000))
    .map_err(|e| format!("pre-drain route_key failed: {e}"))?;
  let victim = probe_dec.owner;
  let drain_ver = cluster
    .apply_member_cmd(MemberCmd::BeginDrain {
      node_id: victim,
      incarnation: 1,
      now_ms: DeadlineMs(2000),
    })
    .map_err(|e| format!("BeginDrain failed: {e}"))?;
  check(
    drain_ver == TopoVer(ver_before.0 + 1),
    "BeginDrain did not advance topo_ver by +1",
  )?;
  let snap_after = cluster.snapshot();
  check(
    !Rc::ptr_eq(&snap_before, &snap_after),
    "BeginDrain did not emit a new ClusterTopo snapshot",
  )?;
  check(
    snap_after.ver == drain_ver,
    "post-drain snapshot ver mismatch",
  )?;

  for i in 0..256_u64 {
    let key = format!("if53:key:{i}");
    let (dec, _) = cluster
      .route_key(key.as_bytes(), DeadlineMs(2001))
      .map_err(|e| format!("post-drain route_key failed: {e}"))?;
    check(
      dec.owner != victim,
      "router still selected draining member after BeginDrain",
    )?;
  }
  Ok(())
}

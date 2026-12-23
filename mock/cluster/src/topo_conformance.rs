//! Trait-only conformance suite for topology lifecycle, role filtering, catch-up, and routing contracts.
//!
//! Covers IF02, IF03, IF04, IF05, IF06, IF07, and IF31 without `assert!` or `panic!`.

use core::result::Result as CoreResult;
use std::rc::Rc;

use anydb_spi_cluster::{
  DriverErr, MemberCmd, MemberState, NodeRoleMask, OverrideTarget, RouteDecision, RouteOverrideSpi,
  RoutePriority, RouteSpi, TopoMutationSpi, TopoSpi, TopoWatch,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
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

/// Verifies IF04: zero-copy `Rc<ClusterTopo>` reuse, contiguous `TopoVer`, and `watch` history/fallback.
pub async fn verify_topo_snapshot_and_watch<T: TopoSpi + TopoMutationSpi>(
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
    matches!(topo.watch(snap_a.ver), Ok(TopoWatch::UpToDate(v)) if v == snap_a.ver),
    "watch at current version did not return UpToDate",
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
      addr: "10.0.9.1:9000".into(),
      roles: NodeRoleMask::WITNESS,
      now_ms: DeadlineMs(10),
    })
    .await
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
    topo.member(probe_node).is_some(),
    "member returned None after Join",
  )?;
  check(
    matches!(
      topo.watch(base_ver),
      Ok(TopoWatch::Delta { latest, ref delta_li }) if latest == v1 && delta_li.len() == 1
    ),
    "watch(base_ver) did not return single contiguous delta",
  )?;
  Ok(())
}

/// Verifies IF04: exceeding retained delta history returns `TopoWatch::SnapshotRequired`.
pub async fn verify_watch_window_truncation<T: TopoSpi + TopoMutationSpi>(
  topo: &mut T,
  node: NodeId,
  churn_cnt: usize,
) -> CoreResult<(), Box<str>> {
  let start_ver = topo.topo_ver();
  for idx in 1..=churn_cnt {
    let inc = u64::try_from(idx).unwrap_or(u64::MAX);
    let ts = DeadlineMs(1_000 + inc * 10);
    topo
      .apply_member_cmd(MemberCmd::Join {
        node_id: node,
        incarnation: inc,
        addr: "10.0.9.9:9000".into(),
        roles: NodeRoleMask::WITNESS,
        now_ms: ts,
      })
      .await
      .map_err(|e| format!("truncation join failed: {e}"))?;
    topo
      .apply_member_cmd(MemberCmd::MarkDown {
        node_id: node,
        incarnation: inc,
        now_ms: DeadlineMs(ts.0 + 1),
      })
      .await
      .map_err(|e| format!("truncation markdown failed: {e}"))?;
  }
  check(
    matches!(
      topo.watch(start_ver),
      Ok(TopoWatch::SnapshotRequired { ver, .. }) if ver == topo.topo_ver()
    ),
    "watch beyond retained window did not return SnapshotRequired",
  )?;
  Ok(())
}

/// Verifies IF03: strict state machine transitions and stale `incarnation` rejection.
pub async fn verify_member_lifecycle<T: TopoSpi + TopoMutationSpi>(
  topo: &mut T,
  node: NodeId,
) -> CoreResult<(), Box<str>> {
  let missing_act = topo
    .apply_member_cmd(MemberCmd::Activate {
      node_id: node,
      incarnation: 1,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(10),
    })
    .await;
  check(
    matches!(missing_act, Err(DriverErr::NotFound(_))),
    "Activate on absent node must fail with NotFound",
  )?;

  topo
    .apply_member_cmd(MemberCmd::Join {
      node_id: node,
      incarnation: 1,
      addr: "10.0.8.1:9000".into(),
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(20),
    })
    .await
    .map_err(|e| format!("initial join failed: {e}"))?;
  let joined = topo.member(node).ok_or("joined member missing")?;
  check(
    joined.state == MemberState::Joining && joined.ready_roles.is_empty(),
    "new Join must enter Joining with empty ready_roles",
  )?;

  // Wrong ready role (exceeding configured roles) must fail.
  let bad_role = topo
    .apply_member_cmd(MemberCmd::Activate {
      node_id: node,
      incarnation: 1,
      ready_roles: NodeRoleMask::WITNESS,
      now_ms: DeadlineMs(25),
    })
    .await;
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
    .await
    .map_err(|e| format!("activate failed: {e}"))?;

  // Active -> Draining; Draining -> Active must be rejected.
  topo
    .apply_member_cmd(MemberCmd::BeginDrain {
      node_id: node,
      incarnation: 1,
      now_ms: DeadlineMs(40),
    })
    .await
    .map_err(|e| format!("begin drain failed: {e}"))?;
  let drain_jump = topo
    .apply_member_cmd(MemberCmd::Activate {
      node_id: node,
      incarnation: 1,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(45),
    })
    .await;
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
    .await
    .map_err(|e| format!("mark down failed: {e}"))?;
  let down_jump = topo
    .apply_member_cmd(MemberCmd::Activate {
      node_id: node,
      incarnation: 1,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(55),
    })
    .await;
  check(
    matches!(down_jump, Err(DriverErr::InvalidInput(_))),
    "Down -> Active direct jump must be rejected",
  )?;

  // Same-incarnation rejoin must fail.
  let same_inc = topo
    .apply_member_cmd(MemberCmd::Join {
      node_id: node,
      incarnation: 1,
      addr: "10.0.8.1:9000".into(),
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(60),
    })
    .await;
  check(
    matches!(same_inc, Err(DriverErr::InvalidInput(_))),
    "Down rejoin without strictly higher incarnation must be rejected",
  )?;

  // Higher incarnation rejoin succeeds into Joining.
  topo
    .apply_member_cmd(MemberCmd::Join {
      node_id: node,
      incarnation: 2,
      addr: "10.0.8.1:9000".into(),
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(70),
    })
    .await
    .map_err(|e| format!("higher incarnation rejoin failed: {e}"))?;

  // Stale incarnation 1 commands and heartbeats must all fail without mutating incarnation 2.
  let stale_hb = topo.heartbeat(node, 1, DeadlineMs(80)).await;
  check(
    matches!(stale_hb, Err(DriverErr::InvalidInput(_))),
    "stale incarnation heartbeat was accepted",
  )?;
  let stale_act = topo
    .apply_member_cmd(MemberCmd::Activate {
      node_id: node,
      incarnation: 1,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(81),
    })
    .await;
  check(
    matches!(stale_act, Err(DriverErr::InvalidInput(_))),
    "stale incarnation Activate was accepted",
  )?;
  let stale_down = topo
    .apply_member_cmd(MemberCmd::MarkDown {
      node_id: node,
      incarnation: 1,
      now_ms: DeadlineMs(82),
    })
    .await;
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
pub async fn verify_role_filtering<T: TopoSpi + TopoMutationSpi + RouteSpi>(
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
    cluster
      .apply_member_cmd(MemberCmd::Join {
        node_id: id,
        incarnation: 1,
        addr: format!("10.0.10.{}:9000", id.0).into(),
        roles: role,
        now_ms: DeadlineMs(110),
      })
      .await
      .map_err(|e| format!("non-data join failed: {e}"))?;
    cluster
      .apply_member_cmd(MemberCmd::Activate {
        node_id: id,
        incarnation: 1,
        ready_roles: role,
        now_ms: DeadlineMs(115),
      })
      .await
      .map_err(|e| format!("non-data activate failed: {e}"))?;
  }

  // Data node still Joining or Active with ready_roles == EMPTY must stay out of ring.
  cluster
    .apply_member_cmd(MemberCmd::Join {
      node_id: unready_data_id,
      incarnation: 1,
      addr: "10.0.10.99:9000".into(),
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(120),
    })
    .await
    .map_err(|e| format!("unready data join failed: {e}"))?;
  cluster
    .apply_member_cmd(MemberCmd::Activate {
      node_id: unready_data_id,
      incarnation: 1,
      ready_roles: NodeRoleMask::EMPTY,
      now_ms: DeadlineMs(125),
    })
    .await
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
pub async fn verify_route_precedence_and_colocation<T: TopoSpi + RouteSpi + RouteOverrideSpi>(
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
  let empty_res = router
    .set_prefix_override(
      b"",
      case.prefix_target_shard,
      case.peer_a,
      Epoch(1),
      None,
    )
    .await;
  check(
    matches!(empty_res, Err(DriverErr::InvalidInput(_))),
    "empty prefix override must be rejected with InvalidInput",
  )?;

  // Set shard override at Epoch(1) -> peer_a.
  let base_shard = base_dec.shard;
  let v_shard = router
    .set_shard_override(base_shard, case.peer_a, Epoch(1), None)
    .await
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

  // Set prefix override A at Epoch(1) -> peer_b, then advance to Epoch(2) -> local_node.
  router
    .set_prefix_override(
      case.prefix,
      case.prefix_target_shard,
      case.peer_b,
      Epoch(1),
      None,
    )
    .await
    .map_err(|e| format!("set_prefix_override v1 failed: {e}"))?;
  let v_pref2 = router
    .set_prefix_override(
      case.prefix,
      case.prefix_target_shard,
      case.local_node,
      Epoch(2),
      None,
    )
    .await
    .map_err(|e| format!("set_prefix_override v2 failed: {e}"))?;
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
        shard: case.prefix_target_shard,
        owner: case.local_node,
        route_ver: v_pref2,
        shard_epoch: Some(Epoch(2)),
        is_local: true,
      },
    "PrefixOverride returned unexpected RouteDecision fields",
  )?;

  // IF07 ABA defense: replaying clear with stale Epoch(1) must fail and leave topo_ver unchanged.
  let stale_clear = router
    .clear_override(OverrideTarget::Prefix(case.prefix), Epoch(1))
    .await;
  check(
    matches!(stale_clear, Err(DriverErr::StaleEpoch { .. })),
    "stale clear_override(Epoch(1)) was not rejected with StaleEpoch",
  )?;
  check(
    router.topo_ver() == v_pref2,
    "rejected stale clear_override mutated topo_ver",
  )?;
  let (still_pref, _) = router
    .route_key(case.key, DeadlineMs(100))
    .map_err(|e| format!("post-stale-clear route_key failed: {e}"))?;
  check(
    still_pref == pref_dec,
    "rejected stale clear_override altered prefix route",
  )?;

  // Clear prefix override with matching Epoch(2) -> falls back to ShardOverride.
  router
    .clear_override(OverrideTarget::Prefix(case.prefix), Epoch(2))
    .await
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

  // Re-inserting or re-clearing cleared prefix at Epoch(2) must fail.
  let replay_set = router
    .set_prefix_override(
      case.prefix,
      case.prefix_target_shard,
      case.peer_b,
      Epoch(2),
      None,
    )
    .await;
  check(
    matches!(replay_set, Err(DriverErr::StaleEpoch { .. })),
    "re-setting cleared prefix at old epoch must return StaleEpoch",
  )?;

  // Clear shard override with matching Epoch(1) -> falls back to DefaultHash.
  router
    .clear_override(OverrideTarget::Shard(base_shard), Epoch(1))
    .await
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
pub async fn verify_route_non_routable<
  T: TopoSpi + TopoMutationSpi + RouteSpi + RouteOverrideSpi,
>(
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
    .set_shard_override(shard, unknown_node, Epoch(10), None)
    .await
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
      addr: "10.0.11.1:9000".into(),
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(100),
    })
    .await
    .map_err(|e| format!("joining_node join failed: {e}"))?;
  cluster
    .set_shard_override(shard, joining_node, Epoch(11), None)
    .await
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
      addr: "10.0.11.2:9000".into(),
      roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(100),
    })
    .await
    .map_err(|e| format!("draining_node join failed: {e}"))?;
  cluster
    .apply_member_cmd(MemberCmd::Activate {
      node_id: draining_node,
      incarnation: 1,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(105),
    })
    .await
    .map_err(|e| format!("draining_node activate failed: {e}"))?;
  cluster
    .apply_member_cmd(MemberCmd::BeginDrain {
      node_id: draining_node,
      incarnation: 1,
      now_ms: DeadlineMs(110),
    })
    .await
    .map_err(|e| format!("draining_node begin drain failed: {e}"))?;
  cluster
    .set_shard_override(shard, draining_node, Epoch(12), None)
    .await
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
    .await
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
    .clear_override(OverrideTarget::Shard(shard), Epoch(12))
    .await
    .map_err(|e| format!("cleanup shard override failed: {e}"))?;
  Ok(())
}

/// Verifies IF05: identical timed override resolves identically on local vs remote routers except `is_local`.
pub async fn verify_local_remote_route_parity<
  L: RouteSpi + RouteOverrideSpi,
  R: RouteSpi + RouteOverrideSpi,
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
  local_router
    .set_prefix_override(prefix, target_shard, owner, epoch, Some(expire_at))
    .await
    .map_err(|e| format!("local set_prefix_override failed: {e}"))?;
  remote_router
    .set_prefix_override(prefix, target_shard, owner, epoch, Some(expire_at))
    .await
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

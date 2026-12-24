//! Local-vs-remote router parity conformance check (IF05).

use core::result::Result as CoreResult;

use anydb_spi_cluster::{OverrideLease, RouteOverrideSpi, RoutePriority, RouteSpi, TopoSpi};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}

/// Verifies IF05: identical timed override resolves identically on local vs remote routers except `is_local`.
pub async fn verify_local_remote_route_parity<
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
    .await
    .map_err(|e| format!("local set_prefix_override failed: {e}"))?;
  remote_router
    .set_prefix_override(prefix, target_shard, lease, remote_router.topo_ver())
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

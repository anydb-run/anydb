//! Trait-only async conformance checks for `anydb_spi_cluster` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::result::Result as CoreResult;

use anydb_spi_cluster::{
  ConsensusDriver, DriverErr, DurableLog, LeaseSpi, LogFrame, RoutePriority, RouteSpi, TopoSpi,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}

/// Verifies epoch monotonicity, append/load round-trip, and checkpoint truncation on [`DurableLog`].
pub async fn verify_durable_log<L: DurableLog>(
  log: &mut L,
  frame_li: &[LogFrame],
  checkpoint: &[u8],
) -> CoreResult<(), Box<str>> {
  let initial = log
    .load()
    .await
    .map_err(|err| format!("initial load failed: {err}"))?;
  let target_epoch = Epoch(
    frame_li
      .iter()
      .map(|f| f.epoch.0)
      .max()
      .unwrap_or(initial.epoch.0)
      .max(initial.epoch.0.saturating_add(1)),
  );
  log
    .sync_epoch(target_epoch)
    .await
    .map_err(|err| format!("sync_epoch failed: {err}"))?;

  if target_epoch.0 > 0 {
    let stale = log.sync_epoch(Epoch(target_epoch.0 - 1)).await;
    check(
      matches!(stale, Err(DriverErr::StaleEpoch { .. })),
      "sync_epoch accepted a regressed epoch",
    )?;
  }

  let promoted_li: Vec<LogFrame> = frame_li
    .iter()
    .cloned()
    .map(|mut frame| {
      frame.epoch = target_epoch;
      frame.checksum = 0;
      frame
    })
    .collect();
  let _len = log
    .append_batch(&promoted_li)
    .await
    .map_err(|err| format!("append_batch failed: {err}"))?;
  let loaded = log
    .load()
    .await
    .map_err(|err| format!("load after append failed: {err}"))?;
  check(
    loaded.frame_li.len() >= promoted_li.len(),
    "load returned fewer frames than appended",
  )?;

  let cp_idx = loaded.frame_li.last().map_or(loaded.checkpoint_index, |f| f.index);
  log
    .replace_checkpoint(target_epoch, cp_idx, checkpoint)
    .await
    .map_err(|err| format!("replace_checkpoint failed: {err}"))?;
  let recovered = log
    .load()
    .await
    .map_err(|err| format!("load after checkpoint failed: {err}"))?;
  check(
    recovered.checkpoint == checkpoint && recovered.frame_li.is_empty(),
    "checkpoint recovery did not preserve image and truncate WAL",
  )?;
  Ok(())
}

/// Verifies propose, epoch step-down, and fail-stop fencing on [`ConsensusDriver`].
pub async fn verify_consensus_driver<D: ConsensusDriver>(
  driver: &mut D,
  peer: NodeId,
  payload: &[u8],
) -> CoreResult<(), Box<str>> {
  let prev_commit = driver.commit_index();
  let prev_epoch = driver.epoch();
  let prop = driver
    .propose(payload)
    .await
    .map_err(|err| format!("propose failed: {err}"))?;
  check(
    prop.index > prev_commit && driver.commit_index() == prop.index,
    "propose did not advance commit_index",
  )?;
  check(
    prop.epoch == prev_epoch,
    "propose stamped unexpected epoch",
  )?;

  let next_epoch = Epoch(prev_epoch.0.saturating_add(1));
  let _reply_li = driver
    .step(peer, next_epoch, payload)
    .await
    .map_err(|err| format!("step with higher epoch failed: {err}"))?;
  check(
    driver.epoch() >= next_epoch,
    "step with higher epoch did not advance driver epoch",
  )?;

  let stale = driver.step(peer, prev_epoch, payload).await;
  check(
    matches!(stale, Err(DriverErr::StaleEpoch { .. })),
    "step accepted a stale epoch",
  )?;

  driver.fence();
  check(driver.is_fenced(), "fence did not set is_fenced")?;
  check(
    matches!(driver.propose(payload).await, Err(DriverErr::Fenced)),
    "fenced driver did not reject propose",
  )?;
  check(
    matches!(driver.step(peer, next_epoch, payload).await, Err(DriverErr::Fenced)),
    "fenced driver did not reject step",
  )?;
  Ok(())
}

/// Verifies acquire, mutual exclusion, renew, stale-epoch rejection, and revoke on [`LeaseSpi`].
pub async fn verify_lease_spi<L: LeaseSpi>(
  mgr: &mut L,
  shard: ShardId,
  owner_a: NodeId,
  owner_b: NodeId,
) -> CoreResult<(), Box<str>> {
  let info = mgr
    .acquire(shard, owner_a, DeadlineMs(100), 500)
    .await
    .map_err(|err| format!("acquire failed: {err}"))?;
  check(info.owner == owner_a, "acquire returned wrong owner")?;

  let checked = mgr
    .check_epoch(shard, info.epoch, DeadlineMs(200))
    .await
    .map_err(|err| format!("check_epoch failed: {err}"))?;
  check(checked.epoch == info.epoch, "check_epoch mismatch")?;

  let contend = mgr.acquire(shard, owner_b, DeadlineMs(200), 500).await;
  check(
    matches!(contend, Err(DriverErr::NotLeader { .. })),
    "competing owner acquired active lease before expiry",
  )?;

  let renewed = mgr
    .renew(shard, owner_a, info.epoch, DeadlineMs(200), 800)
    .await
    .map_err(|err| format!("renew failed: {err}"))?;
  check(
    renewed.expire_ms.0 >= 1_000,
    "renew did not extend lease deadline",
  )?;

  let stale_epoch = Epoch(info.epoch.0.saturating_add(99));
  check(
    matches!(mgr.revoke(shard, stale_epoch).await, Err(DriverErr::StaleEpoch { .. })),
    "revoke accepted a mismatched epoch",
  )?;

  mgr
    .revoke(shard, info.epoch)
    .await
    .map_err(|err| format!("revoke failed: {err}"))?;
  check(
    mgr.check_epoch(shard, info.epoch, DeadlineMs(250)).await.is_err(),
    "revoked lease still passed check_epoch",
  )?;
  Ok(())
}

/// Verifies snapshot consistency and member lookup on [`TopoSpi`].
pub async fn verify_topo_spi<T: TopoSpi>(
  topo: &T,
  present_id: NodeId,
  missing_id: NodeId,
) -> CoreResult<(), Box<str>> {
  let snap = topo
    .get_topo()
    .await
    .map_err(|err| format!("get_topo failed: {err}"))?;
  check(
    snap.ver == topo.topo_ver(),
    "get_topo version diverged from topo_ver",
  )?;
  check(
    snap.member_li.iter().any(|m| m.id == present_id),
    "get_topo did not include expected member",
  )?;
  let present = topo
    .member(present_id)
    .await
    .map_err(|err| format!("member lookup failed: {err}"))?;
  check(present.is_some(), "member returned None for present node")?;
  let missing = topo
    .member(missing_id)
    .await
    .map_err(|err| format!("missing member lookup failed: {err}"))?;
  check(missing.is_none(), "member returned Some for missing node")?;
  Ok(())
}

/// Input fixture for [`verify_route_spi`].
#[derive(Debug, Clone, Copy)]
pub struct RouteCase<'a> {
  /// Full routed key bytes.
  pub key: &'a [u8],
  /// Prefix override matching `key`.
  pub prefix: &'a [u8],
  /// Shard identifier owning `key`.
  pub shard: ShardId,
  /// Leader assigned to the shard override.
  pub leader_a: NodeId,
  /// Leader assigned to the prefix override.
  pub leader_b: NodeId,
  /// Fencing epoch stamped onto both overrides.
  pub epoch: Epoch,
}

/// Verifies three-tier routing precedence (`PrefixOverride -> ShardOverride -> DefaultHash`).
pub async fn verify_route_spi<R: RouteSpi>(
  router: &mut R,
  case: RouteCase<'_>,
) -> CoreResult<(), Box<str>> {
  let (_, base_prio) = router
    .route_key(case.key)
    .await
    .map_err(|err| format!("base route_key failed: {err}"))?;
  check(
    base_prio == RoutePriority::DefaultHash,
    "expected DefaultHash priority with no overrides",
  )?;

  router
    .set_shard_override(case.shard, case.leader_a, case.epoch)
    .await
    .map_err(|err| format!("set_shard_override failed: {err}"))?;
  let (_, shard_prio) = router
    .route_key(case.key)
    .await
    .map_err(|err| format!("shard route_key failed: {err}"))?;
  check(
    shard_prio == RoutePriority::ShardOverride,
    "expected ShardOverride priority",
  )?;

  router
    .set_prefix_override(case.prefix, case.leader_b, case.epoch)
    .await
    .map_err(|err| format!("set_prefix_override failed: {err}"))?;
  let (_, pref_prio) = router
    .route_key(case.key)
    .await
    .map_err(|err| format!("prefix route_key failed: {err}"))?;
  check(
    pref_prio == RoutePriority::PrefixOverride,
    "expected PrefixOverride priority",
  )?;

  router
    .clear_override(Some(case.prefix), None)
    .await
    .map_err(|err| format!("clear prefix override failed: {err}"))?;
  let (_, after_pref) = router
    .route_key(case.key)
    .await
    .map_err(|err| format!("route_key after prefix clear failed: {err}"))?;
  check(
    after_pref == RoutePriority::ShardOverride,
    "clearing prefix override did not fall back to ShardOverride",
  )?;

  router
    .clear_override(None, Some(case.shard))
    .await
    .map_err(|err| format!("clear shard override failed: {err}"))?;
  let (_, after_shard) = router
    .route_key(case.key)
    .await
    .map_err(|err| format!("route_key after shard clear failed: {err}"))?;
  check(
    after_shard == RoutePriority::DefaultHash,
    "clearing shard override did not fall back to DefaultHash",
  )?;
  Ok(())
}

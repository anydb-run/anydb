use anydb_srv::server::node_kv::safepoint::{
  PURE_KV_GC_LIFE_TIME_MS, SafepointFloorMode, drive_query_safepoint_round_with_mode,
  drive_safepoint_round_with_mode,
};
use hio::debug_cold_pin;

use super::*;

#[test]
fn sy1_11_pure_kv_unconfigured_uses_bounded_window_and_blocks_on_declared_sql_state() -> TestResult
{
  assert_eq!(
    SafepointFloorMode::from_sql_enabled(true),
    SafepointFloorMode::SqlRequired
  );
  assert_eq!(
    SafepointFloorMode::from_sql_enabled(false),
    SafepointFloorMode::PureKvFallback
  );

  Runtime::new()?.block_on(Box::pin(async {
    let (_cluster, ks, kv) = mock_kv("pure_kv")?;
    let (obj, mgr, epoch) = held_mgr(SHARD).await?;
    install_roster(&mgr, SHARD, epoch, 1, vec![member_for(1)]).await?;

    let engine = mgr.engine_live(SHARD)?;
    let expected_floor_ms = WALL_NOW_MS.saturating_sub(PURE_KV_GC_LIFE_TIME_MS);
    let expected_floor_ts = expected_floor_ms << TSO_LOGICAL_BIT;
    for (ms, val) in [
      (expected_floor_ms - 400_000, &b"old"[..]),
      (expected_floor_ms, &b"anchor"[..]),
      (expected_floor_ms + 400_000, &b"latest"[..]),
    ] {
      engine
        .put(
          encode_mvcc_key(USER_KEY, HlcTs::new(ms, 0)),
          encode_mvcc_put_owned(val.to_vec(), 0),
        )
        .await?;
    }
    if engine.flush().await?.is_none() {
      return Err("expected one flushed pure-KV SST".into());
    }

    // Empty `SYS_GC_LEASE`: SQL mode stays fail-closed; pure-KV stays fail-closed at <= 10 min.
    let sql_empty =
      drive_safepoint_round_with_mode(&mgr, &kv, SafepointFloorMode::SqlRequired, WALL_NOW_MS)
        .await?;
    assert_eq!(
      (sql_empty.lease_floor_ts, sql_empty.advanced_shard_cnt),
      (0, 0)
    );
    let early_pure_kv = drive_safepoint_round_with_mode(
      &mgr,
      &kv,
      SafepointFloorMode::PureKvFallback,
      PURE_KV_GC_LIFE_TIME_MS,
    )
    .await?;
    assert_eq!(
      (
        early_pure_kv.lease_floor_ts,
        early_pure_kv.advanced_shard_cnt
      ),
      (0, 0)
    );
    assert_eq!(mgr.read_floor(SHARD, epoch)?, HlcTs::ZERO);
    assert_eq!(authorized_gc_safe_point(&mgr, SHARD, epoch), None);

    // Node generation rows and expired barriers leave `SYS_GC_LEASE` `Unconfigured`.
    seed_node_generation(&kv, 1, 3).await?;
    seed_barrier(&kv, ks, "expired", 1_000 << TSO_LOGICAL_BIT, WALL_NOW_MS).await?;
    let sql_still_blocked =
      drive_safepoint_round_with_mode(&mgr, &kv, SafepointFloorMode::SqlRequired, WALL_NOW_MS)
        .await?;
    assert_eq!(
      (
        sql_still_blocked.lease_floor_ts,
        sql_still_blocked.advanced_shard_cnt
      ),
      (0, 0)
    );

    let pure_kv =
      drive_safepoint_round_with_mode(&mgr, &kv, SafepointFloorMode::PureKvFallback, WALL_NOW_MS)
        .await?;
    assert_eq!(pure_kv.lease_floor_ts, expected_floor_ts);
    assert_eq!(pure_kv.advanced_shard_cnt, 1);
    assert_eq!(
      mgr.read_floor(SHARD, epoch)?,
      HlcTs::new(expected_floor_ms, 0)
    );
    assert_eq!(
      authorized_gc_safe_point(&mgr, SHARD, epoch),
      Some(expected_floor_ts)
    );

    // Compaction reclaims versions below the pure-KV 10-minute safe window while keeping the anchor.
    assert_eq!(compact_once(&obj, &mgr, SHARD, epoch, 1_000).await?, 2);
    assert_eq!(
      engine
        .get(&encode_mvcc_key(
          USER_KEY,
          HlcTs::new(expected_floor_ms - 400_000, 0)
        ))
        .await?,
      None
    );
    assert_eq!(
      engine
        .get(&encode_mvcc_key(USER_KEY, HlcTs::new(expected_floor_ms, 0)))
        .await?,
      Some(encode_mvcc_put_owned(b"anchor".to_vec(), 0))
    );
    assert_eq!(
      engine
        .get(&encode_mvcc_key(
          USER_KEY,
          HlcTs::new(expected_floor_ms + 400_000, 0)
        ))
        .await?,
      Some(encode_mvcc_put_owned(b"latest".to_vec(), 0))
    );

    // On a fresh shard, `Blocked` (declared lease or live barrier without watermark) must never
    // fall back, and a stale SQL watermark older than `now - 10 min` must not be bypassed.
    let (_cluster2, ks2, kv2) = mock_kv("sql_declared")?;
    let shard2 = ShardId(93);
    let (_obj2, mgr2, epoch2) = held_mgr(shard2).await?;
    install_roster(&mgr2, shard2, epoch2, 1, vec![member_for(1)]).await?;

    write_op(
      &kv2,
      lease_row_key(GC_LEASE_TAG_LEASE, ks2, &[]),
      WriteOp::Put(vec![0_u8; 32]),
    )
    .await?;
    let blocked_lease =
      drive_safepoint_round_with_mode(&mgr2, &kv2, SafepointFloorMode::PureKvFallback, WALL_NOW_MS)
        .await?;
    assert_eq!(
      (
        blocked_lease.lease_floor_ts,
        blocked_lease.advanced_shard_cnt
      ),
      (0, 0)
    );
    assert_eq!(mgr2.read_floor(shard2, epoch2)?, HlcTs::ZERO);

    let stale_sql_ms = 500_000_u64;
    let stale_sql_ts = stale_sql_ms << TSO_LOGICAL_BIT;
    seed_watermark(&kv2, ks2, stale_sql_ts).await?;
    let honored_stale =
      drive_safepoint_round_with_mode(&mgr2, &kv2, SafepointFloorMode::PureKvFallback, WALL_NOW_MS)
        .await?;
    assert_eq!(honored_stale.lease_floor_ts, stale_sql_ts);
    assert_eq!(honored_stale.advanced_shard_cnt, 1);
    assert_eq!(
      mgr2.read_floor(shard2, epoch2)?,
      HlcTs::new(stale_sql_ms, 0)
    );
    Ok(())
  }))
}

async fn verify_pure_kv_query_gateway_round() -> TestResult {
  let rig = debug_cold_pin(|| QueryGatewayRig::start("pure-kv-query")).await?;
  let wall_now_ms = try_wall_clock_ms()?;
  let expected_floor_ms = wall_now_ms.saturating_sub(PURE_KV_GC_LIFE_TIME_MS);
  let expected_floor_ts = expected_floor_ms << TSO_LOGICAL_BIT;
  let pin_ms = expected_floor_ms.saturating_sub(50_000);
  let mut cache = HashMap::new();
  let (b, r) = (&rig.query_backend, &rig.query_remote);

  // SQL mode remains fail-closed when `SYS_GC_LEASE` is `Unconfigured`.
  let sql_empty = drive_query_safepoint_round_with_mode(
    b,
    r,
    SafepointFloorMode::SqlRequired,
    wall_now_ms,
    None,
    &mut cache,
  )
  .await?;
  assert_eq!(
    (sql_empty.lease_floor_ts, sql_empty.accepted_shard_cnt),
    (0, 0)
  );

  // Pure-KV mode reports the bounded 10-minute safe window clamped by `oldest_active_ts`.
  let pinned = drive_query_safepoint_round_with_mode(
    b,
    r,
    SafepointFloorMode::PureKvFallback,
    wall_now_ms,
    Some(HlcTs::new(pin_ms, 0)),
    &mut cache,
  )
  .await?;
  assert_eq!(pinned.lease_floor_ts, expected_floor_ts);
  assert_eq!(pinned.reported_bound, HlcTs::new(pin_ms, 0));
  assert_eq!(pinned.accepted_shard_cnt, 1);

  let adv_pin =
    drive_safepoint_round_with_mode(&rig.mgr, b, SafepointFloorMode::PureKvFallback, wall_now_ms)
      .await?;
  assert_eq!(adv_pin.advanced_shard_cnt, 1);
  assert_eq!(
    authorized_gc_safe_point(&rig.mgr, ShardId(0), rig.epoch),
    Some(pin_ms << TSO_LOGICAL_BIT)
  );

  // Releasing the active pin allows advancing up to `wall_now_ms - PURE_KV_GC_LIFE_TIME_MS`.
  let unpinned = drive_query_safepoint_round_with_mode(
    b,
    r,
    SafepointFloorMode::PureKvFallback,
    wall_now_ms,
    None,
    &mut cache,
  )
  .await?;
  assert_eq!(unpinned.lease_floor_ts, expected_floor_ts);
  assert_eq!(unpinned.reported_bound, HlcTs::new(expected_floor_ms, 0));
  assert_eq!(unpinned.accepted_shard_cnt, 1);

  let adv_full =
    drive_safepoint_round_with_mode(&rig.mgr, b, SafepointFloorMode::PureKvFallback, wall_now_ms)
      .await?;
  assert_eq!(adv_full.advanced_shard_cnt, 1);
  assert_eq!(
    authorized_gc_safe_point(&rig.mgr, ShardId(0), rig.epoch),
    Some(expected_floor_ts)
  );
  Ok(())
}

async fn verify_pure_kv_query_gateway_blocked() -> TestResult {
  // A declared `SYS_GC_LEASE` barrier without watermark (`Blocked`) must fail-closed even under
  // `PureKvFallback` on both query gateway and shard owner.
  let wall_now_ms = try_wall_clock_ms()?;
  let blocked_rig = debug_cold_pin(|| QueryGatewayRig::start("pure-kv-blocked")).await?;
  let mut blocked_cache = HashMap::new();
  let (bb, br) = (&blocked_rig.query_backend, &blocked_rig.query_remote);
  seed_barrier(
    bb,
    1,
    "unwatermarked",
    1_000 << TSO_LOGICAL_BIT,
    wall_now_ms.saturating_add(60_000),
  )
  .await?;
  let q_blocked = drive_query_safepoint_round_with_mode(
    bb,
    br,
    SafepointFloorMode::PureKvFallback,
    wall_now_ms,
    None,
    &mut blocked_cache,
  )
  .await?;
  assert_eq!(
    (q_blocked.lease_floor_ts, q_blocked.accepted_shard_cnt),
    (0, 0)
  );
  let s_blocked = drive_safepoint_round_with_mode(
    &blocked_rig.mgr,
    bb,
    SafepointFloorMode::PureKvFallback,
    wall_now_ms,
  )
  .await?;
  assert_eq!(
    (s_blocked.lease_floor_ts, s_blocked.advanced_shard_cnt),
    (0, 0)
  );
  assert_eq!(
    authorized_gc_safe_point(&blocked_rig.mgr, ShardId(0), blocked_rig.epoch),
    None
  );
  Ok(())
}

#[test]
fn sy1_11_pure_kv_query_gateway_safepoint_respects_sql_vs_pure_kv_and_blocked() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    debug_cold_pin(verify_pure_kv_query_gateway_round).await?;
    debug_cold_pin(verify_pure_kv_query_gateway_blocked).await
  }))
}

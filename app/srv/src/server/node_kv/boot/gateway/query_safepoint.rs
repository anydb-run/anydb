//! Remote safe-point reporting loop for standalone gateways compiled without `role-kv`.

use core::time::Duration;
use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_kv_rpc::{KvCoverageMember, KvMemberSafeReportReq, KvRpcErr};
use anydb_net::Shutdown;
use anydb_spi_kv::{GcLeaseFloorState, scan_gc_lease_floor_state};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, ShardId, compose_tso_u64, tso_to_hlc_u64};
use hio_exec::{Either, cold_pin, select, sleep, try_spawn_local_in, try_wall_clock_ms};
use ihash::{HashMap, HashMapExt};

use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::{
    bootstrap::ListenerHandle,
    kv_adapter::{NodeKvBackend, RemoteKvStore},
    sched::BACKGROUND_GROUP,
  },
};

/// Bounded MVCC history retention window (10 minutes) used only when `!roles.sql`
/// and `SYS_GC_LEASE` reports `GcLeaseFloorState::Unconfigured`.
const PURE_KV_GC_LIFE_TIME_MS: u64 = 600_000;

async fn resolve_floor_ts(
  backend: &NodeKvBackend,
  sql_enabled: bool,
  now_wall_ms: u64,
  deadline: DeadlineMs,
) -> Result<Option<u64>> {
  match scan_gc_lease_floor_state(backend, now_wall_ms, deadline)
    .await
    .map_err(|err| Error::Server(format!("SYS_GC_LEASE floor read failed: {err}")))?
  {
    GcLeaseFloorState::Floor(ts) => {
      let ceiling = tso_to_hlc_u64(ts);
      Ok((ts > 0 && ceiling > HlcTs::ZERO).then_some(ts))
    }
    GcLeaseFloorState::Blocked => Ok(None),
    GcLeaseFloorState::Unconfigured => {
      if sql_enabled {
        return Ok(None);
      }
      let floor_ms = now_wall_ms.saturating_sub(PURE_KV_GC_LIFE_TIME_MS);
      if floor_ms == 0 {
        return Ok(None);
      }
      let ts = compose_tso_u64(floor_ms, 0)
        .map_err(|err| Error::Server(format!("pure-KV safe-point floor overflow: {err}")))?;
      Ok(Some(ts))
    }
  }
}

async fn drive_round(
  backend: &NodeKvBackend,
  remote: &RemoteKvStore,
  sql_enabled: bool,
  now_wall_ms: u64,
  cache: &mut HashMap<(ShardId, Epoch), u64>,
) -> Result<()> {
  let deadline = TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(5_000)),
    None,
    None,
  )
  .effective_deadline_checked()
  .map(|dl| dl.unwrap_or(DeadlineMs(u64::MAX)))
  .map_err(|err| Error::Server(format!("safe-point round deadline unavailable: {err}")))?;
  let now_ms = remote
    .refresh_now()
    .map_err(|err| Error::Server(format!("safe-point monotonic clock unavailable: {err}")))?;
  let (self_node, cnt) = (remote.client.self_node(), remote.client.shard_count());
  let mut has_live = false;
  for sid in 0..cnt {
    let Ok(t) = remote.client.route_shard(ShardId(u64::from(sid)), now_ms) else {
      return Ok(());
    };
    if t.shard_epoch.is_none() {
      return Ok(());
    }
    has_live |= !t.is_local && t.owner != self_node && remote.client.has_live_peer(t.owner);
  }
  if cnt == 0 || !has_live {
    return Ok(());
  }
  let budget = remote
    .client
    .call_budget(Some(deadline))
    .map_err(|err| Error::Server(format!("safe-point call budget unavailable: {err}")))?;
  let Some(ts) = resolve_floor_ts(backend, sql_enabled, now_wall_ms, deadline).await? else {
    return Ok(());
  };
  let ceiling = tso_to_hlc_u64(ts);
  if ts == 0 || ceiling == HlcTs::ZERO {
    return Ok(());
  }
  let member = KvCoverageMember {
    node_id: self_node.0,
    core_id: 0,
    keyspace_id: 0,
  };
  for sid in 0..cnt {
    if budget.is_expired() {
      break;
    }
    let shard = ShardId(u64::from(sid));
    let Ok(target) = remote.client.route_shard(shard, now_ms) else {
      continue;
    };
    if target.is_local || target.owner == self_node || !remote.client.has_live_peer(target.owner) {
      continue;
    }
    let Some(epoch) = target.shard_epoch else {
      continue;
    };
    let key = (shard, epoch);
    let mut req = KvMemberSafeReportReq {
      wire_ver: 0,
      shard_id: shard.0,
      epoch: Some(epoch.0),
      member,
      coverage_ver: cache.get(&key).copied().unwrap_or(1),
      has_oldest_active: false,
      oldest_active_ms: 0,
      oldest_active_log: 0,
      safe_upper_ms: ceiling.physical_ms,
      safe_upper_log: ceiling.logical,
      ttl_ms: 60_000,
    };
    for attempt in 0..2 {
      let res = remote
        .client
        .reader_report_safe_with_budget(target, req, budget)
        .await;
      match res {
        Ok(r) if r.accepted => {
          if r.coverage_ver > 0 {
            cache.retain(|(s, e), _| *s != shard || *e == epoch);
            cache.insert(key, r.coverage_ver);
          }
          break;
        }
        Ok(r) if r.coverage_ver > 0 && r.coverage_ver != req.coverage_ver => {
          cache.retain(|(s, e), _| *s != shard || *e == epoch);
          cache.insert(key, r.coverage_ver);
          if attempt == 0 && !budget.is_expired() {
            req.coverage_ver = r.coverage_ver;
            continue;
          }
          break;
        }
        Ok(_) => break,
        Err(err) => {
          if matches!(err, KvRpcErr::StaleEpoch { .. } | KvRpcErr::NotHeld(_)) {
            cache.remove(&key);
          }
          break;
        }
      }
    }
  }
  Ok(())
}

pub(in crate::server::node_kv::boot) fn spawn_query_safepoint_loop(
  cfg: &DaemonCfg,
  backend: NodeKvBackend,
  remote: RemoteKvStore,
  sql_enabled: bool,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let poll = Duration::from_millis(cfg.node.compact_poll_ms.max(15_000));
  let stop_wait = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let mut cache = HashMap::new();
      while !stop_wait.hit() {
        if let Ok(now_wall_ms) = try_wall_clock_ms() {
          let round = drive_round(&backend, &remote, sql_enabled, now_wall_ms, &mut cache);
          match select(stop_wait.wait(), round).await {
            Either::Left(()) => break,
            Either::Right(Err(err)) if !stop_wait.hit() => {
              log::warn!("anydbd: query safe-point coordinator failed: {err}");
            }
            Either::Right(_) => {}
          }
        }
        if matches!(
          select(stop_wait.wait(), sleep(poll)).await,
          Either::Left(())
        ) {
          break;
        }
      }
      Ok(())
    }),
  )
  .map_err(|err| {
    Error::Server(format!(
      "failed to spawn query safe-point coordinator: {err}"
    ))
  })
}

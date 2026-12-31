//! Per-core stat publication shared by every daemon topology.
//!
//! Each SQL worker samples its own [`RuntimeMetric`] and listener counters and
//! pushes one [`CoreStatReport`] to the admin core, so `/metrics` aggregates
//! live per-core state instead of a disconnected snapshot. Sampling is driven
//! by the core's own wakeups: an idle core publishes nothing, and a busy core
//! coalesces its counters to at most one report per second.

use core::{cell::RefCell, time::Duration};
#[cfg(feature = "role-obj")]
use std::path::PathBuf;
use std::{rc::Rc, sync::Mutex};

#[cfg(feature = "role-kv")]
use anydb_kv_txn::CommitUsageMeter;
use anydb_net::Shutdown;
#[cfg(feature = "role-obj")]
use anydb_obj_pool::{PoolCluster, PoolStorageStats};
#[cfg(feature = "role-sql")]
use anydb_pg_proto::point_stat::{
  PointStageSnapshot as ProtoPointStageSnapshot, point_stage_total, snapshot_point_stage,
};
#[cfg(feature = "worker_workerd")]
use anydb_worker_trigger::KvTriggerOutbox;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_conn::CoreStat as ServerStat;
use hio_exec::{Either, select, sleep, try_spawn_local_in, wall_clock_us};

#[cfg(any(feature = "role-kv", feature = "role-obj"))]
use super::bootstrap::ListenerHandle;
#[cfg(feature = "role-obj")]
use super::node_obj::{PoolControlPlane, RemoteExpandCfg};
#[cfg(feature = "role-obj")]
use super::obj_adapter::{NodeObjDrive, NodePoolMetaStore};
use super::{hook::WakeTap, sched::BACKGROUND_GROUP};
#[cfg(any(feature = "role-kv", feature = "role-obj"))]
use crate::error::{Error, Result};
#[cfg(feature = "worker_workerd")]
use crate::server::kv_adapter::NodeKvBackend;
use crate::{
  RuntimeMetric,
  admin::{CoreStatReport, KvCommitUsageSnapshot, ObjPoolUsageSnapshot, PointStageSnapshot},
};

/// Shortest spacing between two changed-sample publications.
const CORE_STAT_MIN_INTERVAL_US: u64 = 1_000_000;

/// Spacing between changed KV commit usage publications.
#[cfg(feature = "role-kv")]
const KV_COMMIT_REPORT_INTERVAL: Duration = Duration::from_millis(200);

/// Spacing between changed object-pool storage telemetry publications.
#[cfg(feature = "role-obj")]
const OBJ_POOL_STATS_INTERVAL: Duration = Duration::from_millis(200);

/// Per-core KV commit usage report published to the admin core.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KvCoreUsageReport {
  /// Node identifier owning the reporting core.
  pub node_id: u32,
  /// Dense KV core index within the node.
  pub core_idx: usize,
  /// Aggregated commit-boundary usage of the reporting core.
  pub usage: KvCommitUsageSnapshot,
}

/// Bounded subscriber senders drained by the admin core's KV usage bus.
static KV_USAGE_TX_LI: Mutex<Vec<MAsyncTx<mpmc::Ring<KvCoreUsageReport>>>> = Mutex::new(Vec::new());

/// Subscribes one bounded receiver to the KV commit usage publication bus.
#[must_use]
pub fn subscribe_kv_usage() -> MAsyncRx<mpmc::Ring<KvCoreUsageReport>> {
  let (tx, rx) = mpmc::bounded_async(64);
  if let Ok(mut tx_li) = KV_USAGE_TX_LI.lock() {
    tx_li.push(tx);
  }
  rx
}

/// Publishes one core's KV commit usage report and prunes closed subscribers.
pub fn publish_kv_usage_report(report: KvCoreUsageReport) {
  if let Ok(mut tx_li) = KV_USAGE_TX_LI.lock() {
    tx_li.retain(|tx| match tx.try_send(report) {
      Ok(()) => true,
      Err(err) => !err.is_closed(),
    });
  }
}

#[cfg(feature = "role-kv")]
thread_local! {
  /// Thread-local meters registered on this core for synchronous scrape reads.
  static LOCAL_KV_METERS: RefCell<Vec<(u32, usize, Rc<CommitUsageMeter>)>> =
    const { RefCell::new(Vec::new()) };
}

#[cfg(feature = "role-kv")]
fn usage_from_meter(meter: &CommitUsageMeter) -> KvCommitUsageSnapshot {
  let delta = meter.snapshot();
  KvCommitUsageSnapshot {
    data_bytes: delta.data_bytes,
    catalog_meta_bytes: delta.catalog_meta_bytes,
    obj_meta_bytes: delta.obj_meta_bytes,
    write_rows: delta.write_rows,
    commit_cnt: meter.commit_cnt(),
  }
}

/// Spawns the periodic KV commit usage reporter for one core.
#[cfg(feature = "role-kv")]
pub fn spawn_kv_commit_reporter(
  node_id: u32,
  core_idx: usize,
  meter: Rc<CommitUsageMeter>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  LOCAL_KV_METERS.with(|meters| {
    let mut meters = meters.borrow_mut();
    meters.retain(|(nid, cidx, _)| *nid != node_id || *cidx != core_idx);
    meters.push((node_id, core_idx, Rc::clone(&meter)));
  });
  let mut last = usage_from_meter(&meter);
  publish_kv_usage_report(KvCoreUsageReport {
    node_id,
    core_idx,
    usage: last,
  });
  let task_stop = stop.clone();
  let task_meter = Rc::clone(&meter);
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop {
      match select(task_stop.wait(), sleep(KV_COMMIT_REPORT_INTERVAL)).await {
        Either::Left(()) => break,
        Either::Right(()) => {
          let next = usage_from_meter(&task_meter);
          if next != last {
            last = next;
            publish_kv_usage_report(KvCoreUsageReport {
              node_id,
              core_idx,
              usage: last,
            });
          }
        }
      }
    }
    let final_usage = usage_from_meter(&task_meter);
    publish_kv_usage_report(KvCoreUsageReport {
      node_id,
      core_idx,
      usage: final_usage,
    });
    LOCAL_KV_METERS.with(|meters| {
      meters
        .borrow_mut()
        .retain(|(nid, cidx, _)| *nid != node_id || *cidx != core_idx);
    });
    Ok::<(), Error>(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn kv commit usage reporter: {err}")))
}

/// Copies this core's thread-local KV meter into the aggregated scrape slots.
pub fn sync_local_kv_usage(node_id: u32, slot_li: &mut Vec<Option<KvCommitUsageSnapshot>>) {
  #[cfg(feature = "role-kv")]
  {
    LOCAL_KV_METERS.with(|meters| {
      for (nid, core_idx, meter) in meters.borrow().iter() {
        if *nid == node_id {
          if *core_idx >= slot_li.len() {
            slot_li.resize(*core_idx + 1, None);
          }
          slot_li[*core_idx] = Some(usage_from_meter(meter));
        }
      }
    });
  }
  #[cfg(not(feature = "role-kv"))]
  let _ = (node_id, slot_li);
}

/// Node-level object-pool storage telemetry report published to the admin core.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjPoolStatsReport {
  /// Node identifier owning the reporting object pool (`0` when unset).
  pub node_id: u32,
  /// Dual-view logical-vs-physical pool storage telemetry.
  pub stats: ObjPoolUsageSnapshot,
}

/// Bounded subscriber senders drained by the admin core's object-pool telemetry bus.
static OBJ_POOL_STATS_TX_LI: Mutex<Vec<MAsyncTx<mpmc::Ring<ObjPoolStatsReport>>>> =
  Mutex::new(Vec::new());

/// Subscribes one bounded receiver to the object-pool telemetry publication bus.
#[must_use]
pub fn subscribe_obj_pool_stats() -> MAsyncRx<mpmc::Ring<ObjPoolStatsReport>> {
  let (tx, rx) = mpmc::bounded_async(64);
  if let Ok(mut tx_li) = OBJ_POOL_STATS_TX_LI.lock() {
    tx_li.push(tx);
  }
  rx
}

/// Publishes one node's object-pool telemetry report and prunes closed subscribers.
pub fn publish_obj_pool_stats(report: ObjPoolStatsReport) {
  if let Ok(mut tx_li) = OBJ_POOL_STATS_TX_LI.lock() {
    tx_li.retain(|tx| match tx.try_send(report) {
      Ok(()) => true,
      Err(err) => !err.is_closed(),
    });
  }
}

#[cfg(feature = "role-obj")]
/// One registered local object pool with its owning node and expansion context.
struct LocalObjPoolEntry {
  node_id: u32,
  pool: PoolCluster<NodeObjDrive, NodePoolMetaStore>,
  allowed_root_li: Vec<PathBuf>,
  remote_cfg: Option<RemoteExpandCfg>,
}

#[cfg(feature = "role-obj")]
thread_local! {
  /// Thread-local object-pool handles registered on this core for synchronous scrape reads.
  static LOCAL_OBJ_POOLS: RefCell<Vec<LocalObjPoolEntry>> = const { RefCell::new(Vec::new()) };
}

#[cfg(feature = "role-obj")]
fn obj_pool_snapshot(pool: &PoolCluster<NodeObjDrive, NodePoolMetaStore>) -> ObjPoolUsageSnapshot {
  let stats: PoolStorageStats = pool.storage_stats();
  ObjPoolUsageSnapshot {
    live_obj_cnt: stats.live_obj_cnt,
    logical_bytes: stats.logical_bytes,
    stored_bytes: stats.stored_bytes,
    physical_shard_bytes: stats.physical_shard_bytes,
    pack_total_bytes: stats.pack_total_bytes,
    pack_live_bytes: stats.pack_live_bytes,
    dedup_logical_bytes: stats.dedup_logical_bytes,
    dedup_unique_bytes: stats.dedup_unique_bytes,
  }
}

/// Spawns the periodic object-pool storage telemetry reporter for one authoritative pool host.
#[cfg(feature = "role-obj")]
pub fn spawn_obj_pool_stats_reporter(
  node_id: u32,
  pool: PoolCluster<NodeObjDrive, NodePoolMetaStore>,
  allowed_root_li: Vec<PathBuf>,
  remote_cfg: Option<RemoteExpandCfg>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  LOCAL_OBJ_POOLS.with(|pools| {
    let mut pools = pools.borrow_mut();
    pools.retain(|entry| entry.node_id != node_id);
    pools.push(LocalObjPoolEntry {
      node_id,
      pool: pool.clone(),
      allowed_root_li,
      remote_cfg,
    });
  });
  let mut last = obj_pool_snapshot(&pool);
  publish_obj_pool_stats(ObjPoolStatsReport {
    node_id,
    stats: last,
  });
  let task_stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop {
      match select(task_stop.wait(), sleep(OBJ_POOL_STATS_INTERVAL)).await {
        Either::Left(()) => break,
        Either::Right(()) => {
          let next = obj_pool_snapshot(&pool);
          if next != last {
            last = next;
            publish_obj_pool_stats(ObjPoolStatsReport {
              node_id,
              stats: last,
            });
          }
        }
      }
    }
    let final_stats = obj_pool_snapshot(&pool);
    publish_obj_pool_stats(ObjPoolStatsReport {
      node_id,
      stats: final_stats,
    });
    LOCAL_OBJ_POOLS.with(|pools| {
      pools.borrow_mut().retain(|entry| entry.node_id != node_id);
    });
    Ok::<(), Error>(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn object pool stats reporter: {err}")))
}

/// Reads this core's registered local object-pool telemetry snapshot if present.
#[must_use]
pub fn sync_local_obj_pool_usage(node_id: u32) -> Option<ObjPoolUsageSnapshot> {
  #[cfg(feature = "role-obj")]
  {
    LOCAL_OBJ_POOLS.with(|pools| {
      pools
        .borrow()
        .iter()
        .find(|entry| entry.node_id == node_id || entry.node_id == 0)
        .map(|entry| obj_pool_snapshot(&entry.pool))
    })
  }
  #[cfg(not(feature = "role-obj"))]
  {
    let _ = node_id;
    None
  }
}

/// Builds the admin control-plane adapter for this core's local object pool.
#[cfg(feature = "role-obj")]
#[must_use]
pub fn local_obj_pool_control(node_id: u32) -> Option<PoolControlPlane> {
  LOCAL_OBJ_POOLS.with(|pools| {
    pools
      .borrow()
      .iter()
      .find(|entry| entry.node_id == node_id || entry.node_id == 0)
      .map(|entry| {
        let control = PoolControlPlane::new(entry.pool.clone(), entry.allowed_root_li.clone());
        match entry.remote_cfg.clone() {
          Some(remote_cfg) => control.with_remote_cfg(remote_cfg),
          None => control,
        }
      })
  })
}

/// Per-core optional trigger outbox handle sampled alongside runtime metrics.
#[cfg(feature = "worker_workerd")]
pub(crate) type OutboxProbeSlot = Rc<RefCell<Option<KvTriggerOutbox<NodeKvBackend>>>>;

#[cfg(feature = "role-sql")]
fn convert_point_stage_snapshot(src: &ProtoPointStageSnapshot) -> PointStageSnapshot {
  let mut out = PointStageSnapshot::default();
  for (kind_idx, kind_src) in src.bucket_li.iter().enumerate() {
    let Some(kind_dst) = out.bucket_li.get_mut(kind_idx) else {
      continue;
    };
    for (stage_idx, stage_src) in kind_src.iter().enumerate() {
      let Some(stage_dst) = kind_dst.get_mut(stage_idx) else {
        continue;
      };
      for (bucket_idx, &count) in stage_src.iter().enumerate() {
        if let Some(slot) = stage_dst.get_mut(bucket_idx) {
          *slot = count;
        }
      }
    }
  }
  out
}

/// Snapshots this core's point-lookup stage histogram for admin publication.
#[must_use]
pub fn local_point_stage_snapshot() -> PointStageSnapshot {
  #[cfg(feature = "role-sql")]
  {
    let src = snapshot_point_stage();
    convert_point_stage_snapshot(&src)
  }
  #[cfg(not(feature = "role-sql"))]
  {
    PointStageSnapshot::default()
  }
}

/// Total point-lookup stage samples recorded on this core.
#[inline]
#[must_use]
pub fn local_point_stage_total() -> u64 {
  #[cfg(feature = "role-sql")]
  {
    point_stage_total()
  }
  #[cfg(not(feature = "role-sql"))]
  {
    0
  }
}

fn attach_point_stage(mut report: CoreStatReport) -> CoreStatReport {
  if local_point_stage_total() > 0 {
    report.point_stage = Some(Box::new(local_point_stage_snapshot()));
  }
  report
}

fn build_sample(
  worker_idx: usize,
  ready: bool,
  metrics: &RuntimeMetric,
  stat_li: &[ServerStat],
  #[cfg(feature = "worker_workerd")] outbox_probe: Option<&OutboxProbeSlot>,
) -> CoreStatReport {
  let report = CoreStatReport::from_worker(worker_idx, ready, metrics, stat_li);
  #[cfg(feature = "worker_workerd")]
  {
    let cnt = outbox_probe
      .and_then(|slot| {
        slot
          .borrow()
          .as_ref()
          .map(KvTriggerOutbox::full_discovery_cnt)
      })
      .unwrap_or(0);
    report.with_outbox_full_discovery_cnt(cnt)
  }
  #[cfg(not(feature = "worker_workerd"))]
  report
}

/// Spawns the wake-driven per-core stat reporter.
pub fn spawn_stat_reporter(
  worker_idx: usize,
  metrics: &Rc<RuntimeMetric>,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
  stat_tx: MAsyncTx<mpmc::Ring<CoreStatReport>>,
  stop: &Shutdown,
) {
  spawn_stat_reporter_inner(
    worker_idx,
    metrics,
    stat_li,
    stat_tx,
    stop,
    #[cfg(feature = "worker_workerd")]
    None,
  );
}

/// Spawns the wake-driven per-core stat reporter with a per-core worker outbox probe.
#[cfg(feature = "worker_workerd")]
pub(crate) fn spawn_stat_reporter_with_outbox(
  worker_idx: usize,
  metrics: &Rc<RuntimeMetric>,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
  stat_tx: MAsyncTx<mpmc::Ring<CoreStatReport>>,
  stop: &Shutdown,
  outbox_probe: OutboxProbeSlot,
) {
  spawn_stat_reporter_inner(
    worker_idx,
    metrics,
    stat_li,
    stat_tx,
    stop,
    Some(outbox_probe),
  );
}

fn spawn_stat_reporter_inner(
  worker_idx: usize,
  metrics: &Rc<RuntimeMetric>,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
  stat_tx: MAsyncTx<mpmc::Ring<CoreStatReport>>,
  stop: &Shutdown,
  #[cfg(feature = "worker_workerd")] outbox_probe: Option<OutboxProbeSlot>,
) {
  let report_metric = Rc::clone(metrics);
  let report_stat = Rc::clone(stat_li);
  let report_stop = stop.clone();
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let mut tap: Option<WakeTap> = None;
    let mut last_report: Option<CoreStatReport> = None;
    let mut last_point_total = 0_u64;
    let mut last_send_us = 0_u64;
    loop {
      let probe = build_sample(
        worker_idx,
        !report_stop.hit(),
        &report_metric,
        &report_stat.borrow(),
        #[cfg(feature = "worker_workerd")]
        outbox_probe.as_ref(),
      );
      let point_total = local_point_stage_total();
      let point_changed = point_total != last_point_total;
      let now_us = wall_clock_us();
      let elapsed = now_us.saturating_sub(last_send_us);
      let changed = last_report.as_ref() != Some(&probe) || point_changed;
      if changed && (last_send_us == 0 || elapsed >= CORE_STAT_MIN_INTERVAL_US) {
        last_report = Some(probe.clone());
        last_point_total = point_total;
        last_send_us = now_us;
        let mut sample = probe;
        if point_total > 0 {
          sample.point_stage = Some(Box::new(local_point_stage_snapshot()));
        }
        let _ = stat_tx.try_send(sample);
      }
      if report_stop.hit() {
        let final_sample = attach_point_stage(build_sample(
          worker_idx,
          false,
          &report_metric,
          &report_stat.borrow(),
          #[cfg(feature = "worker_workerd")]
          outbox_probe.as_ref(),
        ));
        let _ = stat_tx.try_send(final_sample);
        #[cfg(feature = "worker_workerd")]
        if let Some(slot) = &outbox_probe {
          *slot.borrow_mut() = None;
        }
        break;
      }
      // A changed sample that was rate-limited still needs one wake after the
      // window closes; drop the wake tap first so core wakes do not spin here.
      let pending = changed && elapsed < CORE_STAT_MIN_INTERVAL_US && last_send_us != 0;
      let stop_hit = if pending {
        tap = None;
        let remaining = CORE_STAT_MIN_INTERVAL_US.saturating_sub(elapsed);
        matches!(
          select(report_stop.wait(), sleep(Duration::from_micros(remaining))).await,
          Either::Left(())
        )
      } else {
        let idle_tap = tap.get_or_insert_with(WakeTap::register);
        matches!(
          select(report_stop.wait(), idle_tap.wait()).await,
          Either::Left(())
        )
      };
      if stop_hit {
        let final_sample = attach_point_stage(build_sample(
          worker_idx,
          false,
          &report_metric,
          &report_stat.borrow(),
          #[cfg(feature = "worker_workerd")]
          outbox_probe.as_ref(),
        ));
        let _ = stat_tx.try_send(final_sample);
        #[cfg(feature = "worker_workerd")]
        if let Some(slot) = &outbox_probe {
          *slot.borrow_mut() = None;
        }
        break;
      }
    }
  }) {
    log::debug!("anydbd: failed to spawn stat reporter for worker {worker_idx}: {err}");
  }
}

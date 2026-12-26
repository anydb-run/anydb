//! Background erasure-coded shard healer and incremental cursor scrubber (`SY1_43`).

use core::time::Duration;

use anydb_net::Shutdown;
use anydb_obj_heal::{BitrotHealer, HealCfg, HealDeduplicator, WindowHealCfg, WindowHealReq};
use anydb_obj_pool::PoolCluster;
use anydb_spi_obj::{ListCursor, ListPageReq, ObjKey, ObjStore, ObjStreamStore};
use hio::{Either, select, time::sleep, try_spawn_local_in};

use super::super::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP};
use crate::error::{Error, Result};

const DEFAULT_SCRUB_INTERVAL: Duration = Duration::from_secs(60);
const DEFAULT_DRAIN_BATCH: usize = 32;
const DEFAULT_SCRUB_BATCH: usize = 32;
const DEFAULT_DEDUP_CAP: usize = 4096;

/// Scheduling and budget knobs for [`spawn_ec_heal_loop_with_cfg`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjHealLoopCfg {
  /// Idle interval between incremental cursor scrub batches.
  pub scrub_interval: Duration,
  /// Maximum repair-queue keys drained in one burst before yielding.
  pub drain_batch: usize,
  /// Maximum live objects inspected per incremental scrub batch.
  pub scrub_batch: usize,
  /// Maximum recent `(shard_key, generation)` pairs deduplicated in memory.
  pub dedup_cap: usize,
  /// Single-object rate limits forwarded to `BitrotHealer`.
  pub heal: HealCfg,
  /// Windowed stripe concurrency and I/O limits forwarded to `BitrotHealer`.
  pub window: WindowHealCfg,
}

impl Default for ObjHealLoopCfg {
  fn default() -> Self {
    Self {
      scrub_interval: DEFAULT_SCRUB_INTERVAL,
      drain_batch: DEFAULT_DRAIN_BATCH,
      scrub_batch: DEFAULT_SCRUB_BATCH,
      dedup_cap: DEFAULT_DEDUP_CAP,
      heal: HealCfg::default(),
      window: WindowHealCfg::default(),
    }
  }
}

async fn heal_object_by_key<B, M>(
  pool: &PoolCluster<B, M>,
  key: &ObjKey,
  dedup: &mut HealDeduplicator,
  cfg: ObjHealLoopCfg,
) -> Result<()>
where
  B: ObjStore + ObjStreamStore + Clone,
  M: ObjStore + Clone,
{
  let Some(plan) = pool.inspect_ec_heal_plan(key).await.map_err(|err| {
    Error::Server(format!(
      "inspect heal plan `{}` failed: {err}",
      key.as_str()
    ))
  })?
  else {
    return Ok(());
  };
  if !plan.all_online || !plan.all_healthy {
    return Ok(());
  }
  let healer = BitrotHealer::from_profile(plan.profile, cfg.heal).map_err(|err| {
    Error::Server(format!(
      "init BitrotHealer `{}` failed: {err}",
      key.as_str()
    ))
  })?;
  for chunk in &plan.chunks {
    let mut req = WindowHealReq {
      drive_li: &plan.drive_li,
      shard_key_li: &chunk.shard_key_li,
      orig_len: chunk.stored_len as u64,
      generation: plan.version,
      resume_shard_off: 0,
    };
    let _ = healer
      .heal_object_windowed(&mut req, cfg.window, dedup)
      .await
      .map_err(|err| {
        Error::Server(format!(
          "ec heal `{}` chunk {} failed: {err}",
          key.as_str(),
          chunk.chunk_idx
        ))
      })?;
  }
  Ok(())
}

async fn drain_repair_queue<B, M>(
  pool: &PoolCluster<B, M>,
  dedup: &mut HealDeduplicator,
  cfg: ObjHealLoopCfg,
  stop: &Shutdown,
) where
  B: ObjStore + ObjStreamStore + Clone,
  M: ObjStore + Clone,
{
  let batch_limit = cfg.drain_batch.max(1);
  while !stop.hit() {
    let keys = pool.drain_repair_keys(batch_limit);
    if keys.is_empty() {
      break;
    }
    for key in &keys {
      if stop.hit() {
        return;
      }
      if let Err(err) = heal_object_by_key(pool, key, dedup, cfg).await {
        log::warn!("{err}");
      }
    }
  }
}

/// Spawns the background EC healer and incremental cursor scrubber with default cadence.
pub(super) fn spawn_ec_heal_loop<B, M>(
  pool: PoolCluster<B, M>,
  stop: &Shutdown,
) -> Result<ListenerHandle>
where
  B: ObjStore + ObjStreamStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
  spawn_ec_heal_loop_with_cfg(pool, stop, ObjHealLoopCfg::default())
}

/// Spawns the background EC healer and incremental cursor scrubber with explicit [`ObjHealLoopCfg`].
pub fn spawn_ec_heal_loop_with_cfg<B, M>(
  pool: PoolCluster<B, M>,
  stop: &Shutdown,
  cfg: ObjHealLoopCfg,
) -> Result<ListenerHandle>
where
  B: ObjStore + ObjStreamStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
  let task_stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let dedup_cap = cfg.dedup_cap.max(1);
    let mut signal_dedup = HealDeduplicator::new(dedup_cap);
    let mut scrub_dedup = HealDeduplicator::new(dedup_cap);
    let mut scrub_cursor: Option<ListCursor> = None;

    while !task_stop.hit() {
      drain_repair_queue(&pool, &mut signal_dedup, cfg, &task_stop).await;
      if task_stop.hit() {
        break;
      }

      if pool.take_recovery_sweep() {
        scrub_cursor = None;
        scrub_dedup = HealDeduplicator::new(dedup_cap);
      }

      let do_scrub = match select(
        task_stop.wait(),
        select(pool.wait_repair_or_sweep(), sleep(cfg.scrub_interval)),
      )
      .await
      {
        Either::Left(()) => break,
        Either::Right(Either::Left(())) => {
          drain_repair_queue(&pool, &mut signal_dedup, cfg, &task_stop).await;
          if pool.take_recovery_sweep() {
            scrub_cursor = None;
            scrub_dedup = HealDeduplicator::new(dedup_cap);
            true
          } else {
            false
          }
        }
        Either::Right(Either::Right(())) => true,
      };

      if !do_scrub || task_stop.hit() {
        continue;
      }

      match pool
        .list_page_ec(&ListPageReq {
          prefix: "".into(),
          start_after: scrub_cursor.clone(),
          limit: cfg.scrub_batch.max(1),
        })
        .await
      {
        Ok(page) => {
          for meta in &page.item_li {
            if task_stop.hit() {
              return Ok(());
            }
            drain_repair_queue(&pool, &mut signal_dedup, cfg, &task_stop).await;
            if let Err(err) = heal_object_by_key(&pool, &meta.key, &mut scrub_dedup, cfg).await {
              log::warn!("{err}");
            }
          }
          if page.truncated && page.next_cursor.is_some() {
            scrub_cursor = page.next_cursor;
          } else {
            scrub_cursor = None;
            scrub_dedup = HealDeduplicator::new(dedup_cap);
          }
        }
        Err(err) => {
          log::warn!("ec scrub list_page failed: {err}");
        }
      }
    }
    Ok(())
  })
  .map_err(|err| Error::Server(format!("spawn ec heal loop failed: {err}")))
}

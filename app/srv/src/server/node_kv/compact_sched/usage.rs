//! Bottommost compaction stock reconciliation helpers gated on `role-compact` + `role-sql`/`role-s3`.

use core::{cell::OnceCell, time::Duration};
use std::{collections::BTreeMap, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv_compact_spi::map_obj_err;
use anydb_kv_shard::ShardMgr;
use anydb_net::Shutdown;
use anydb_spi_cache::BlockCache;
use anydb_spi_compact::CompactionJob;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{DeleteCond, ObjErr, ObjStore};
use anydb_spi_type::{EngineId, OrgId, ShardId};
use anydb_usage::{
  BottommostStockEntry, BottommostStockReport, KvUsageStore, UsageCtx, UsageTarget,
};
use hio_exec::{cold_pin, try_spawn_local_in};
use hio_sync::{AbortSource, AbortToken};

use super::{
  super::super::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP},
  CompactRoundCtx, CompactRoundReport, ShardCompactPolicy, drive_shard_compaction_once_inner,
  held_shard_compaction_ctx, map_compact_err, run_shard_compact_poller, scope_for_shard,
  spawn_coordinator_err,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

/// Usage store and deadline context for reconciling committed bottommost compaction stock.
pub struct BottommostUsageReconcileCtx<'a, B: KvStore + 'static> {
  pub usage_store: &'a KvUsageStore<B>,
  pub budget: TimeoutBudget,
  pub abort: &'a AbortToken,
}

pub(super) struct CompactRoundUsageReq<'a, B: KvStore + 'static> {
  pub(super) policy: ShardCompactPolicy,
  pub(super) now_ms: u64,
  pub(super) allow_gc_sweep: bool,
  pub(super) usage: Option<BottommostUsageReconcileCtx<'a, B>>,
}

pub(super) async fn drive_held_shard_compaction_round_with_usage<O, D, C, B>(
  obj: &O,
  mgr: &ShardMgr<O, D, C>,
  shard_id: ShardId,
  req: CompactRoundUsageReq<'_, B>,
) -> Result<Option<(CompactRoundReport, bool, bool)>>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore + 'static,
{
  let Some((engine, authorized_floor)) = held_shard_compaction_ctx(mgr, shard_id) else {
    return Ok(None);
  };
  let ctx = CompactRoundCtx {
    policy: req.policy,
    now_ms: req.now_ms,
    authorized_gc_floor: authorized_floor,
    allow_gc_sweep: req.allow_gc_sweep,
  };
  let (mut report, committed, active_jobs, gc_swept) =
    drive_shard_compaction_once_inner(obj, shard_id, &engine, ctx).await?;
  if report.committed_jobs > 0
    && let Some(usage) = req.usage
  {
    report.reconciled_reports = reconcile_committed_bottommost_usage(
      obj,
      &scope_for_shard(shard_id),
      &committed,
      req.now_ms / anydb_usage::HOUR_MS,
      usage,
    )
    .await?;
  }
  Ok(Some((report, active_jobs, gc_swept)))
}

pub async fn drive_held_shard_compaction_once_with_usage<O, D, C, B>(
  obj: &O,
  mgr: &ShardMgr<O, D, C>,
  shard_id: ShardId,
  policy: ShardCompactPolicy,
  now_ms: u64,
  usage: Option<BottommostUsageReconcileCtx<'_, B>>,
) -> Result<Option<CompactRoundReport>>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore + 'static,
{
  let req = CompactRoundUsageReq {
    policy,
    now_ms,
    allow_gc_sweep: true,
    usage,
  };
  drive_held_shard_compaction_round_with_usage(obj, mgr, shard_id, req)
    .await
    .map(|opt| opt.map(|(report, ..)| report))
}

pub async fn reconcile_committed_bottommost_usage<O, B>(
  obj: &O,
  scope: &str,
  committed_li: &[CompactionJob],
  as_of_hour: u64,
  usage: BottommostUsageReconcileCtx<'_, B>,
) -> Result<usize>
where
  O: ObjStore,
  B: KvStore + 'static,
{
  let mut reconciled = 0_usize;
  for job in committed_li {
    let usage_key = anydb_kv_compact_worker::bottommost_usage_key(scope, job.id)
      .map_err(|err| map_compact_err(job.shard, "load_usage_report", err))?;
    let raw = match obj.get(&usage_key).await {
      Ok(raw) => raw,
      Err(ObjErr::NotFound) => continue,
      Err(err) => {
        return Err(map_compact_err(
          job.shard,
          "load_usage_report",
          map_obj_err(err),
        ));
      }
    };
    let (report_job_id, delta_li) =
      anydb_kv_compact_worker::decode_bottommost_usage_report(&raw.data)
        .map_err(|err| map_compact_err(job.shard, "decode_usage_report", err))?;
    let mut group_li =
      BTreeMap::<(EngineId, OrgId), BTreeMap<u64, BottommostStockEntry>>::default();
    for delta in delta_li {
      let engine = match delta.space.space_kind {
        1 => EngineId::PG,
        2 => EngineId::S3,
        // System spaces and non-tenant `b'x'` keyspace prefixes carry no metered tenant stock.
        _ => continue,
      };
      if delta.space.org_id == 0 {
        continue;
      }
      let org_id = OrgId::new(delta.space.org_id);
      let db_map = group_li.entry((engine, org_id)).or_default();
      let entry = db_map
        .entry(delta.space.space_id)
        .or_insert(BottommostStockEntry {
          db_id: delta.space.space_id,
          data_byte: 0,
          meta_byte: 0,
          obj_cnt: 0,
        });
      entry.data_byte = entry.data_byte.saturating_add(delta.data_byte);
      entry.meta_byte = entry.meta_byte.saturating_add(delta.meta_byte);
      entry.obj_cnt = entry.obj_cnt.saturating_add(delta.obj_cnt);
    }
    for ((engine, org_id), db_map) in group_li {
      if db_map.is_empty() {
        continue;
      }
      let mut entries: Vec<BottommostStockEntry> = db_map.into_values().collect();
      entries.sort_unstable_by_key(|entry| entry.db_id);
      let ctx = UsageCtx {
        target: UsageTarget::Engine(engine),
        org_id,
        budget: usage.budget,
        abort: usage.abort,
      };
      let report = BottommostStockReport {
        job_id: report_job_id.get(),
        full_bottommost_coverage: true,
        as_of_hour,
        entries: &entries,
        org_meta_byte: None,
      };
      usage
        .usage_store
        .reconcile_bottommost_stock(ctx, report)
        .await
        .map_err(|err| Error::Server(format!("reconcile bottommost usage failed: {err}")))?;
    }
    if obj
      .delete(&usage_key, DeleteCond::if_version(raw.meta.version))
      .await
      .map_err(|err| map_compact_err(job.shard, "delete_usage_report", map_obj_err(err)))?
    {
      reconciled = reconciled.saturating_add(1);
    }
  }
  Ok(reconciled)
}

pub fn spawn_shard_compact_loop_with_usage<O, D, C, B>(
  cfg: &DaemonCfg,
  obj: O,
  mgr: Rc<ShardMgr<O, D, C>>,
  usage_store: Option<Rc<OnceCell<KvUsageStore<B>>>>,
  stop: &Shutdown,
) -> Result<ListenerHandle>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore + 'static,
{
  let policy = ShardCompactPolicy::from_cfg(cfg);
  let (stop_wait, drive_mgr, drive_stop) = (stop.clone(), Rc::clone(&mgr), stop.clone());
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      run_shard_compact_poller(mgr, policy, stop_wait, move |shard_id, now_ms, allow_gc| {
        let (obj, mgr) = (obj.clone(), Rc::clone(&drive_mgr));
        let (stop, usage_store) = (drive_stop.clone(), usage_store.clone());
        async move {
          let dl = Instant::now() + Duration::from_secs(30);
          let budget = TimeoutBudget::new(Some(dl), None, None);
          let abort_src = AbortSource::new();
          if stop.hit() {
            abort_src.abort();
          }
          let abort = abort_src.token();
          let usage = usage_store
            .as_deref()
            .and_then(OnceCell::get)
            .map(|usage_store| BottommostUsageReconcileCtx {
              usage_store,
              budget,
              abort: &abort,
            });
          let req = CompactRoundUsageReq {
            policy,
            now_ms,
            allow_gc_sweep: allow_gc,
            usage,
          };
          drive_held_shard_compaction_round_with_usage(&obj, &mgr, shard_id, req).await
        }
      })
      .await;
      Ok(())
    }),
  )
  .map_err(spawn_coordinator_err)
}

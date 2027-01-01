//! Usage store wiring and held-shard compaction loop coverage for stock reconciliation (`M07`).
use core::cell::OnceCell;
use std::time::Duration;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  CompactionWorker, SpaceEntryKind, WorkerCfg, WorkerOutcome, encode_ord_space_key,
};
use anydb_kv_txn::LsmKvStore;
use anydb_mock_kv::{MockKvCluster, ScopedMemKvStore};
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::{EngineId, compose_tso_u64};
use anydb_srv::{
  config::{self, FileCfg},
  server::node_kv::{
    compact_sched::{
      BottommostUsageReconcileCtx, drive_held_shard_compaction_once_with_usage,
      spawn_shard_compact_loop_with_usage,
    },
    drive_shard_compaction_once_with_gc_floor,
  },
};
use anydb_usage::{
  KvUsageStore, SUBJECT_DB, UsageRow, UsageStore, UsageTarget, delta_to_usage_row,
  encode_usage_delta_row, encode_usage_meta_delta_row, meta_delta_to_row,
  namespace_bytes_to_usage_deltas, usage_delta_key, usage_meta_delta_key,
};
use hio::time::sleep;
use hio_buf::io_align;
use hio_cache::RegionCfg;
use hio_sync::AbortSource;
use hlc_clock::{HlcClock, WallClock};

use super::*;

struct SharedWallClock(Rc<Cell<u64>>);

impl WallClock for SharedWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

fn mvcc_key_ms(key: &[u8]) -> Result<u64, Box<dyn Error>> {
  let ts_off = key
    .len()
    .checked_sub(13)
    .ok_or("mvcc key shorter than trailer")?;
  let ms = <[u8; 8]>::try_from(&key[ts_off..ts_off + 8])?;
  Ok(!u64::from_be_bytes(ms))
}

pub(super) type UsageStoreMock = KvUsageStore<ScopedMemKvStore>;
pub(super) const ORG_ID: u64 = 10;
pub(super) const DB_ID: u64 = 100;
const EXPECTED_DATA_BYTE: u64 = 26;
pub(super) fn usage_store(cluster: &MockKvCluster) -> Result<UsageStoreMock, Box<dyn Error>> {
  let sys = cluster.scoped_by_name("anydb")?;
  let pg = cluster.scoped_by_name("anydb_pg")?;
  Ok(KvUsageStore::new(sys).with_engine(EngineId::PG, pg))
}
pub(super) async fn db_summary(
  store: &UsageStoreMock,
  org: OrgId,
  budget: TimeoutBudget,
  abort: &hio_sync::AbortToken,
) -> Result<anydb_usage::DbSummary, Box<dyn Error>> {
  let target = UsageTarget::Engine(EngineId::PG);
  store
    .read_db_summary(target, org, DatabaseId::new(DB_ID), budget, abort)
    .await?
    .ok_or_else(|| "missing db summary".into())
}
pub(super) async fn seed_drift(
  store: &UsageStoreMock,
  org: OrgId,
  seed_hour: u64,
  budget: TimeoutBudget,
  abort: &hio_sync::AbortToken,
) -> Result<(), Box<dyn Error>> {
  let target = UsageTarget::Engine(EngineId::PG);
  let (delta, meta) = namespace_bytes_to_usage_deltas(9_999, 0, 0, 7);
  let drifted = delta_to_usage_row(org.get(), SUBJECT_DB, DB_ID, EngineId::PG, seed_hour, delta);
  let row = UsageRow {
    target,
    key: usage_delta_key(org.get(), SUBJECT_DB, DB_ID, EngineId::PG.get(), seed_hour),
    value: encode_usage_delta_row(&drifted)?,
  };
  let stock = UsageRow {
    target,
    key: usage_meta_delta_key(org.get(), DB_ID, 1, 1, seed_hour),
    value: encode_usage_meta_delta_row(&meta_delta_to_row(
      org.get(),
      DB_ID,
      1,
      1,
      seed_hour,
      meta,
    ))?,
  };
  store
    .write_target(target, &[row, stock], budget, abort)
    .await?;
  store
    .fold_sealed_hours([target], seed_hour + 1, budget, abort)
    .await?;
  Ok(())
}
async fn compacted_held_shard(
  shard_id: ShardId,
) -> Result<(MemObjStore, Rc<HeldMgr>, JobId), Box<dyn Error>> {
  let (obj, mgr, epoch) = held_shard_manager(shard_id, &Rc::new(Cell::new(1_000_u64))).await?;
  let engine = mgr.engine_live(shard_id)?;
  let key = encode_ord_space_key(1, ORG_ID, DB_ID, SpaceEntryKind::Data, b"r:0001");
  engine.put(key, vec![b'v'; 2]).await?;
  engine.flush().await?.ok_or("missing input SST")?;
  let mut policy = test_policy();
  policy.sched.l0_trigger_cnt = 1;
  let sched = drive_held_shard_compaction_once(&obj, &mgr, shard_id, policy, 1_000)
    .await?
    .ok_or("expected scheduled round")?;
  assert!(sched.scheduled_job);
  let _ = run_held_worker(&obj, shard_id, epoch, 1_010, "usage-wire").await?;
  let store = held_compaction_store(&obj, shard_id, epoch);
  let state = store.load_latest().await?;
  let job_id = state.job_li.first().ok_or("scheduled job")?.id;
  Ok((obj, mgr, job_id))
}
#[test]
fn held_and_loop_usage_reconcile_converges_drifted_stock() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let shard_id = ShardId(61);
    let (obj, mgr, job_id) = compacted_held_shard(shard_id).await?;
    let cluster = MockKvCluster::new();
    let store = usage_store(&cluster)?;
    let (budget, abort_src) = (TimeoutBudget::empty(), AbortSource::new());
    let (abort, org) = (abort_src.token(), OrgId::new(ORG_ID));
    seed_drift(&store, org, 30, budget, &abort).await?;
    let report = drive_held_shard_compaction_once_with_usage(
      &obj,
      &mgr,
      shard_id,
      test_policy(),
      40 * anydb_usage::HOUR_MS,
      Some(BottommostUsageReconcileCtx {
        usage_store: &store,
        budget,
        abort: &abort,
      }),
    )
    .await?
    .ok_or("expected commit round")?;
    assert_eq!((report.committed_jobs, report.reconciled_reports), (1, 1));
    let summary = db_summary(&store, org, budget, &abort).await?;
    let metrics = (summary.data_byte, summary.meta_byte, summary.obj_cnt);
    assert_eq!(metrics, (EXPECTED_DATA_BYTE, 0, 1));
    let usage_key = bottommost_usage_key(&scope_for_shard(shard_id), job_id)?;
    assert!(matches!(obj.get(&usage_key).await, Err(ObjErr::NotFound)));
    let shard_id = ShardId(62);
    let (obj, mgr, job_id) = compacted_held_shard(shard_id).await?;
    let cluster = MockKvCluster::new();
    let store = usage_store(&cluster)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
    let hour = (now.as_millis() as u64) / anydb_usage::HOUR_MS;
    seed_drift(&store, org, hour.saturating_sub(2), budget, &abort).await?;
    let checker = usage_store(&cluster)?;
    let cell = Rc::new(OnceCell::new());
    let _ = cell.set(store);
    let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
    let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
    cfg.node.compact_poll_ms = 10;
    let stop = Shutdown::new();
    let handle = spawn_shard_compact_loop_with_usage(
      &cfg,
      obj.clone(),
      Rc::clone(&mgr),
      Some(Rc::clone(&cell)),
      &stop,
    )?;
    let mut converged = None;
    for _ in 0..400 {
      let row = db_summary(&checker, org, budget, &abort).await?;
      if row.data_byte == EXPECTED_DATA_BYTE {
        converged = Some(row);
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    stop.trigger();
    let _ = handle.await;
    let summary = converged.ok_or("usage stock did not converge")?;
    assert_eq!((summary.meta_byte, summary.obj_cnt), (0, 1));
    let usage_key = bottommost_usage_key(&scope_for_shard(shard_id), job_id)?;
    assert!(matches!(obj.get(&usage_key).await, Err(ObjErr::NotFound)));
    Ok(())
  }))
}

#[test]
fn sy1_11_delete_range_tombstone_lifecycle_with_gc_floor() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let dir = unique_dir("sy1-11-del-range")?;
    let obj = MemObjStore::new();
    let shard_id = ShardId(63);
    let scope = scope_for_shard(shard_id);
    let driver = hio::try_current_driver().ok_or("active hio driver")?;
    let region = open_region_cache(
      driver,
      RegionCfg::new(&dir, 2, (4 * io_align() as u64).max(256 * 1024)),
    )
    .await?;
    let cache = HybridCache::new(512 * 1024, region);
    let engine = LsmEngine::open(LsmCfg::mvcc(shard_id.0, Epoch(1)), obj.clone(), cache).await?;
    let clock_ms = Rc::new(Cell::new(1_000_u64));
    let kv = LsmKvStore::new(
      HlcClock::new(SharedWallClock(Rc::clone(&clock_ms)), 500)?,
      vec![engine.clone()],
      1,
    )?;
    let fence = [kv.shard_fence(b"a_anchor")?];

    // Keep 5 live keys alongside the 2 tombstones so out1 stays at 28% (< 30% tombstone_pct)
    // until Step 2 advances the GC floor to 4500.
    clock_ms.set(1_000);
    let mut txn = kv.begin(None).await?;
    txn.put(b"a_anchor".to_vec(), b"v_anchor".to_vec())?;
    txn.put(b"b_del1".to_vec(), b"v1_old".to_vec())?;
    txn.put(b"c_del2".to_vec(), b"v2_old".to_vec())?;
    txn.put(b"y_anchor".to_vec(), b"v_y".to_vec())?;
    txn.put(b"z_anchor".to_vec(), b"v_z".to_vec())?;
    txn.commit(&fence, None).await?;

    clock_ms.set(2_000);
    let mut txn = kv.begin(None).await?;
    txn.put(b"b_del1".to_vec(), b"v1_new".to_vec())?;
    txn.put(b"c_del2".to_vec(), b"v2_new".to_vec())?;
    let snap_before_del = txn.commit(&fence, None).await?.commit_ts;
    let _ = engine.flush().await?.ok_or("missing put SST")?;

    clock_ms.set(3_000);
    let deleted = kv.delete_range(&fence, b"b_del1", b"d", None).await?;
    assert_eq!(deleted, 2);
    assert_eq!(
      kv.get(b"b_del1", Some(snap_before_del), None).await?,
      Some(b"v1_new".to_vec())
    );
    assert_eq!(kv.get(b"b_del1", None, None).await?, None);
    assert_eq!(kv.get(b"c_del2", None, None).await?, None);
    let _ = engine.flush().await?.ok_or("missing delete_range SST")?;

    // Logical 0x00 delete_range tombstones are Put entries, so tombstone_cnt stays 0 and
    // the L0 trigger count is what pulls both L0 SSTs into one bottommost compaction.
    let early_floor = compose_tso_u64(2_500, 0)?;
    let mut policy = test_policy();
    policy.sched.l0_trigger_cnt = 2;
    policy.sched.max_level = 1;
    let report = drive_shard_compaction_once_with_gc_floor(
      &obj,
      shard_id,
      &engine,
      policy,
      4_000,
      Some(early_floor),
    )
    .await?;
    assert!(report.scheduled_job);
    let mut worker = CompactionWorker::new(
      CompactionsStore::new(obj.clone(), scope.clone())
        .with_shard(shard_id)
        .with_epoch(Epoch(1)),
      WorkerCfg {
        worker_id: "sy1-11-del-range-early".into(),
        bottommost_level: 1,
        next_output_sst_id: 1_000,
      },
    );
    let WorkerOutcome::Compacted {
      output_sst_id: out1,
      ..
    } = worker.run_once(4_010).await?
    else {
      return Err("expected compacted delete_range output SST".into());
    };
    let commit = drive_shard_compaction_once_with_gc_floor(
      &obj,
      shard_id,
      &engine,
      policy,
      4_020,
      Some(early_floor),
    )
    .await?;
    assert_eq!(commit.committed_jobs, 1);

    let keys1 = super::sst_entry_keys(&obj, &scope, out1).await?;
    let b_ms1 = keys1
      .iter()
      .filter(|key| key.starts_with(b"b_del1"))
      .map(|key| mvcc_key_ms(key.as_slice()))
      .collect::<Result<Vec<u64>, Box<dyn Error>>>()?;
    let c_ms1 = keys1
      .iter()
      .filter(|key| key.starts_with(b"c_del2"))
      .map(|key| mvcc_key_ms(key.as_slice()))
      .collect::<Result<Vec<u64>, Box<dyn Error>>>()?;
    // Early floor 2500 keeps the 3000ms tombstone plus the 2000ms version and folds 1000ms.
    assert_eq!(b_ms1, vec![3_000, 2_000]);
    assert_eq!(c_ms1, vec![3_000, 2_000]);
    assert_eq!(
      kv.get(b"b_del1", Some(snap_before_del), None).await?,
      Some(b"v1_new".to_vec())
    );
    assert_eq!(kv.get(b"b_del1", None, None).await?, None);
    assert_eq!(kv.get(b"c_del2", None, None).await?, None);

    clock_ms.set(4_000);
    let mut txn = kv.begin(None).await?;
    txn.put(b"d_after".to_vec(), b"v_after".to_vec())?;
    txn.commit(&fence, None).await?;
    let _ = engine.flush().await?.ok_or("missing after SST")?;

    let late_floor = compose_tso_u64(4_500, 0)?;
    policy.sched.l0_trigger_cnt = 1;
    let report = drive_shard_compaction_once_with_gc_floor(
      &obj,
      shard_id,
      &engine,
      policy,
      5_000,
      Some(late_floor),
    )
    .await?;
    assert!(report.scheduled_job);
    let mut worker = CompactionWorker::new(
      CompactionsStore::new(obj.clone(), scope.clone())
        .with_shard(shard_id)
        .with_epoch(Epoch(1)),
      WorkerCfg {
        worker_id: "sy1-11-del-range-late".into(),
        bottommost_level: 1,
        next_output_sst_id: 2_000,
      },
    );
    let WorkerOutcome::Compacted {
      output_sst_id: out2,
      ..
    } = worker.run_once(5_010).await?
    else {
      return Err("expected compacted late-floor output SST".into());
    };
    let commit = drive_shard_compaction_once_with_gc_floor(
      &obj,
      shard_id,
      &engine,
      policy,
      5_020,
      Some(late_floor),
    )
    .await?;
    assert_eq!(commit.committed_jobs, 1);

    let keys2 = super::sst_entry_keys(&obj, &scope, out2).await?;
    let b_left = keys2
      .iter()
      .filter(|key| key.starts_with(b"b_del1"))
      .count();
    let c_left = keys2
      .iter()
      .filter(|key| key.starts_with(b"c_del2"))
      .count();
    // Late floor 4500 reclaims both tombstones and every shadowed version.
    assert_eq!((b_left, c_left), (0, 0));
    let anchors: [&[u8]; 4] = [b"a_anchor", b"d_after", b"y_anchor", b"z_anchor"];
    for anchor in anchors {
      assert_eq!(
        keys2.iter().filter(|key| key.starts_with(anchor)).count(),
        1
      );
    }
    assert_eq!(keys2.len(), 4);
    assert_eq!(kv.get(b"b_del1", None, None).await?, None);
    assert_eq!(kv.get(b"b_del1", Some(snap_before_del), None).await?, None);
    assert_eq!(kv.get(b"c_del2", None, None).await?, None);
    assert_eq!(
      kv.get(b"a_anchor", None, None).await?,
      Some(b"v_anchor".to_vec())
    );
    assert_eq!(
      kv.get(b"d_after", None, None).await?,
      Some(b"v_after".to_vec())
    );
    assert_eq!(
      kv.get(b"y_anchor", None, None).await?,
      Some(b"v_y".to_vec())
    );
    assert_eq!(
      kv.get(b"z_anchor", None, None).await?,
      Some(b"v_z".to_vec())
    );

    engine.mark_closed();
    let _ = fs::remove_dir_all(&dir);
    Ok(())
  }))
}

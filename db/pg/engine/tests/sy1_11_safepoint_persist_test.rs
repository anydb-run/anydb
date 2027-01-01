//! Regression tests for SY1_11 persistent cross-core/cross-node safe-point barriers.

mod support;

use std::{
  error::Error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{LeaseOwnerId, TimeoutBudget, Tso, hlc_to_tso_u64, tso_to_hlc_u64};
use anydb_catalog::{Catalog, FIRST_USER_PHYS_TABLE_ID};
use anydb_ddl::{
  GC_LIFE_TIME_MS, GcAdvance, GcLeaseStamp, GcQueue, GcRun, GcTask, SafePointPlane,
  kv_delete_barrier, kv_gc_bound, kv_set_barrier, table_range,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{AnyDbBuilder, AnyDbConfig, EngineCtx, cdc_feed::BackgroundCdcFeed};
use anydb_pg_repl::{ReplBackend, service_id};
use anydb_spi_kv::{
  GC_LEASE_TAG_LEASE, GC_LEASE_TAG_NODE_GENERATION, GC_LEASE_TAG_WATERMARK, GcLeaseFloorState,
  KvStore, KvTxn, SYS_GC_LEASE_PREFIX, WriteCond, WriteItem, WriteOp, scan_gc_lease_floor,
  scan_gc_lease_floor_state,
};
use anydb_spi_type::{DeadlineMs, KeyspaceCodec, KeyspaceId, TSO_LOGICAL_BIT};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn Error>>;

const fn ts_ms(ms: u64) -> u64 {
  ms << TSO_LOGICAL_BIT
}

#[test]
fn sy1_11_dual_node_kv_barrier_blocks_and_releases_gc_advance() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())?;
    let keyspace_id = codec.id().get();
    let cfg = AnyDbConfig::default();

    // Seed the physical row before `drop_ts` so MVCC scans at `gc_safe_point` observe it,
    // then advance the cluster clock to 2_000_000 ms (10-minute GC horizon = 1_400_000 ms).
    let barrier_ts = ts_ms(100_000);
    let drop_ts = ts_ms(200_000);
    cluster.store().set_clock(HlcTs::new(50_000, 0));

    let store_a = cluster.scoped(codec.clone());
    let store_b = cluster.scoped(codec.clone());
    let phys_id = FIRST_USER_PHYS_TABLE_ID + 10;
    let (tbl_start, tbl_end) = table_range(phys_id);
    let mut seed_txn = store_a.begin(None).await?;
    seed_txn.put(tbl_start.clone(), b"protected_row".to_vec())?;
    let fence = store_a.shard_fence(&tbl_start)?;
    seed_txn.commit(&[fence], None).await?;

    cluster.store().set_clock(HlcTs::new(2_000_000, 0));
    let plane = Rc::new(MockTenantPlane::new());
    let engine_a =
      EngineCtx::from_backend_for_core_with_plane(store_a.clone(), Rc::clone(&plane), &cfg, 1, 0)?;
    let engine_b = EngineCtx::from_backend_for_core_with_plane(store_b.clone(), plane, &cfg, 2, 0)?;

    // Node B registers a durable safe-point barrier via EmbedReplBackend at 100_000 ms.
    let repl_b = engine_b.repl_backend_with::<BackgroundCdcFeed>(1, 1);
    let svc_id = service_id(keyspace_id, 1, 1, 1, 7);
    repl_b
      .update_service_safe_point(&svc_id, barrier_ts, 600)
      .await?;

    // Enqueue a finalised SYS_GC_TASK dropped after barrier_ts.

    let mut task = GcTask::new(
      1,
      1,
      drop_ts - 1,
      phys_id,
      vec![(tbl_start.clone(), tbl_end)],
    );
    task.drop_ts = drop_ts;
    let mut queue = GcQueue::new();
    queue
      .persist(&codec, &store_a, &task, TimeoutBudget::empty())
      .await?;

    // Node A wins SYS_GC_LEASE and runs advance_and_drain_routed on a fresh SafePointSet.
    let catalog_a = Catalog::new(store_a.clone())?;
    let owner_a = LeaseOwnerId::new([11; 16]);
    let lease = catalog_a
      .acquire_gc_lease(keyspace_id, owner_a, 0, 600_000, TimeoutBudget::empty())
      .await?
      .ok_or("node A failed to acquire SYS_GC_LEASE")?;
    let stamp = GcLeaseStamp {
      keyspace_id,
      owner_id: lease.owner_id.get(),
      lease_epoch: lease.lease_epoch,
    };
    let abort = AbortSource::new();
    let drained_blocked = queue
      .advance_and_drain_routed(
        &[],
        &codec,
        engine_a.safe_point().as_ref(),
        &store_a,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 0,
            ttl: 600,
          },
          budget: TimeoutBudget::empty(),
          abort: &abort.token(),
        },
      )
      .await?;
    assert_eq!(drained_blocked, 0);

    let bound_blocked = engine_a
      .safe_point()
      .kv_gc_bound(&store_a, keyspace_id, TimeoutBudget::empty())
      .await?;
    assert!(bound_blocked.gc_safe_point <= barrier_ts);
    assert_eq!(
      queue
        .pending_li(&store_a, TimeoutBudget::empty())
        .await?
        .len(),
      1
    );
    assert_eq!(
      store_a.get(&tbl_start, None, None).await?,
      Some(b"protected_row".to_vec())
    );

    // Node B releases its durable barrier; Node A now advances past drop_ts and drains the task.
    repl_b.delete_service_safe_point(&svc_id).await?;
    let drained_after = queue
      .advance_and_drain_routed(
        &[],
        &codec,
        engine_a.safe_point().as_ref(),
        &store_a,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 0,
            ttl: 600,
          },
          budget: TimeoutBudget::empty(),
          abort: &abort.token(),
        },
      )
      .await?;
    assert_eq!(drained_after, 1);

    let bound_after = engine_a
      .safe_point()
      .kv_gc_bound(&store_a, keyspace_id, TimeoutBudget::empty())
      .await?;
    assert!(bound_after.gc_safe_point > drop_ts);
    assert!(
      queue
        .pending_li(&store_a, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    assert!(store_a.get(&tbl_start, None, None).await?.is_none());
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn sy1_11_dual_core_floor_hook_and_expired_kv_barrier_prune() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())?;
    let keyspace_id = codec.id().get();
    let cfg = AnyDbConfig::default();

    let t0_ms = 1_000_000_u64;
    cluster.store().set_clock(HlcTs::new(t0_ms, 0));
    let store = cluster.scoped(codec.clone());
    let plane = MockTenantPlane::new();
    let engine_core1 =
      EngineCtx::from_backend_for_core_with_plane(store.clone(), Rc::new(plane), &cfg, 1, 1)?;
    assert_eq!(engine_core1.oldest_active_start_ts(), 0);

    // Core 1 local barrier updates NodeLease oldest_active_start_ts floor via SafePointFloorHook.
    let now = Instant::now();
    let ts_100 = ts_ms(100_000);
    let ts_50 = ts_ms(50_000);
    let id_a = service_id(keyspace_id, 1, 1, 1, 101);
    let id_b = service_id(keyspace_id, 1, 1, 1, 102);
    let id_short = service_id(keyspace_id, 1, 1, 1, 103);
    engine_core1
      .safe_point()
      .set_barrier(keyspace_id, &id_a, ts_100, 600, now)?;
    assert_eq!(engine_core1.oldest_active_start_ts(), ts_100);

    engine_core1
      .safe_point()
      .set_barrier(keyspace_id, &id_b, ts_50, 600, now)?;
    assert_eq!(engine_core1.oldest_active_start_ts(), ts_50);

    engine_core1
      .safe_point()
      .delete_barrier(keyspace_id, &id_b, now)?;
    assert_eq!(engine_core1.oldest_active_start_ts(), ts_100);

    engine_core1
      .safe_point()
      .delete_barrier(keyspace_id, &id_a, now)?;
    assert_eq!(engine_core1.oldest_active_start_ts(), 0);

    // Install a short-lived KV barrier (ttl = 10s), then advance TSO past its expiry + GC lifetime.
    let sp_floor = engine_core1
      .safe_point()
      .set_kv_barrier(
        &store,
        (keyspace_id, &id_short),
        ts_100,
        10,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(sp_floor, ts_100);
    assert_eq!(
      engine_core1
        .safe_point()
        .get(keyspace_id)
        .and_then(|mut sp| sp.barrier_floor(now))
        .map(hlc_to_tso_u64)
        .transpose()?,
      Some(ts_100)
    );

    let future_ms = t0_ms + GC_LIFE_TIME_MS + 60_000;
    cluster.store().set_clock(HlcTs::new(future_ms, 0));
    engine_core1
      .safe_point()
      .sync_expired(now + Duration::from_secs(601));

    let catalog = Catalog::new(store.clone())?;
    let lease = catalog
      .acquire_gc_lease(
        keyspace_id,
        LeaseOwnerId::new([12; 16]),
        0,
        600_000,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("failed to acquire SYS_GC_LEASE")?;
    let stamp = GcLeaseStamp {
      keyspace_id,
      owner_id: lease.owner_id.get(),
      lease_epoch: lease.lease_epoch,
    };
    let abort = AbortSource::new();
    let mut queue = GcQueue::new();
    queue
      .advance_and_drain_routed(
        &[],
        &codec,
        engine_core1.safe_point().as_ref(),
        &store,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 0,
            ttl: 600,
          },
          budget: TimeoutBudget::empty(),
          abort: &abort.token(),
        },
      )
      .await?;

    let probe_txn = store.begin(None).await?;
    let cur_ts = hlc_to_tso_u64(probe_txn.start_ts())?;
    let _ = probe_txn.rollback().await;
    assert_eq!(tso_to_hlc_u64(cur_ts).physical_ms, future_ms);
    assert_eq!(
      engine_core1
        .safe_point()
        .delete_kv_barrier(&store, keyspace_id, &id_short, TimeoutBudget::empty())
        .await?,
      None
    );
    let bound = engine_core1
      .safe_point()
      .kv_gc_bound(&store, keyspace_id, TimeoutBudget::empty())
      .await?;
    assert!(bound.gc_safe_point > ts_100);
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn sy1_11_split_system_infra_tick_advances_sys_keyspace_and_respects_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let now_ms = 2_000_000_u64;
    cluster.store().set_clock(HlcTs::new(now_ms, 0));
    let raw_store = cluster.store().clone();
    let cfg = AnyDbConfig::default();
    let budget = TimeoutBudget::empty();

    let sys_ks = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb_sys");
    let pg_ks = KeyspaceCodec::new(KeyspaceId::new(2)?, "anydb_pg");
    let sys_ks_id = sys_ks.id().get();
    let pg_ks_id = pg_ks.id().get();

    // Install a durable barrier on `sys_keyspace_id` before any watermark is written.
    let barrier_ts = ts_ms(500_000);
    let sys_barrier_id = service_id(sys_ks_id, 1, 1, 1, 201);
    kv_set_barrier(
      &raw_store,
      (sys_ks_id, &sys_barrier_id),
      barrier_ts,
      600,
      budget,
    )
    .await?;
    assert_eq!(
      scan_gc_lease_floor(&raw_store, now_ms, DeadlineMs(u64::MAX)).await?,
      None,
      "unexpired sys_keyspace barrier without watermark must fail closed"
    );

    let plane = Rc::new(MockTenantPlane::new());
    let engine = EngineCtx::from_backends_with_keyspace_and_plane(
      raw_store.clone(),
      pg_ks.clone(),
      raw_store.clone(),
      sys_ks.clone(),
      Rc::clone(&plane),
      &cfg,
    )?;
    let mut instance = AnyDbBuilder::new(cfg.clone())
      .with_seed(false)
      .build_with_engine::<_, MockTenantPlane, BackgroundCdcFeed>(engine, Tso::ZERO)
      .await?;
    let _ = instance.infra_tick().await?;

    let expected_horizon = ts_ms(now_ms - GC_LIFE_TIME_MS);
    let expected_horizon_upper = ts_ms(now_ms - GC_LIFE_TIME_MS + 1);
    let pg_bound = kv_gc_bound(&raw_store, pg_ks_id, budget).await?;
    assert_eq!(
      tso_to_hlc_u64(pg_bound.gc_safe_point).physical_ms,
      now_ms - GC_LIFE_TIME_MS
    );
    assert!(pg_bound.gc_safe_point >= expected_horizon);
    assert!(pg_bound.gc_safe_point < expected_horizon_upper);
    let sys_bound = kv_gc_bound(&raw_store, sys_ks_id, budget).await?;
    assert_eq!(sys_bound.gc_safe_point, barrier_ts);
    assert_eq!(
      scan_gc_lease_floor(&raw_store, now_ms, DeadlineMs(u64::MAX)).await?,
      Some(barrier_ts),
      "split_system infra_tick must advance sys_keyspace watermark clamped by its barrier"
    );
    instance.shutdown().await?;

    // Release the sys_keyspace barrier and verify the next infra tick advances sys_keyspace.
    assert_eq!(
      kv_delete_barrier(&raw_store, sys_ks_id, &sys_barrier_id, budget).await?,
      None
    );
    let engine2 = EngineCtx::from_backends_with_keyspace_and_plane(
      raw_store.clone(),
      pg_ks,
      raw_store.clone(),
      sys_ks,
      plane,
      &cfg,
    )?;
    let mut instance2 = AnyDbBuilder::new(cfg)
      .with_seed(false)
      .build_with_engine::<_, MockTenantPlane, BackgroundCdcFeed>(engine2, Tso::ZERO)
      .await?;
    let _ = instance2.infra_tick().await?;
    let sys_bound2 = kv_gc_bound(&raw_store, sys_ks_id, budget).await?;
    assert_eq!(
      tso_to_hlc_u64(sys_bound2.gc_safe_point).physical_ms,
      now_ms - GC_LIFE_TIME_MS
    );
    assert!(sys_bound2.gc_safe_point > barrier_ts);
    assert!(sys_bound2.gc_safe_point < expected_horizon_upper);
    assert_eq!(
      scan_gc_lease_floor(&raw_store, now_ms, DeadlineMs(u64::MAX)).await?,
      Some(sys_bound2.gc_safe_point)
    );
    instance2.shutdown().await?;
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn sy1_11_pure_kv_keyspace_floor_state_distinguishes_unconfigured_blocked_and_floor() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.register_keyspace("pure_kv")?;
    let ks = codec.id().get();
    let kv = cluster.scoped(codec);
    let budget = TimeoutBudget::empty();
    let now_ms = 2_000_000_u64;
    cluster.store().set_clock(HlcTs::new(now_ms, 0));

    // Empty `SYS_GC_LEASE` reports `Unconfigured` while `scan_gc_lease_floor` stays fail-closed.
    assert_eq!(
      scan_gc_lease_floor_state(&kv, now_ms, DeadlineMs(u64::MAX)).await?,
      GcLeaseFloorState::Unconfigured
    );
    assert_eq!(
      scan_gc_lease_floor(&kv, now_ms, DeadlineMs(u64::MAX)).await?,
      None
    );

    // Node-generation rows (`b'g'`) alone keep the state `Unconfigured`.
    let mut gen_key = SYS_GC_LEASE_PREFIX.to_vec();
    gen_key.push(GC_LEASE_TAG_NODE_GENERATION);
    gen_key.extend_from_slice(&1_u64.to_be_bytes());
    let fence = kv.shard_fence(&gen_key)?;
    kv.write_batch(
      &[fence],
      &[WriteItem {
        key: gen_key,
        op: WriteOp::Put(7_u64.to_be_bytes().to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;
    assert_eq!(
      scan_gc_lease_floor_state(&kv, now_ms, DeadlineMs(u64::MAX)).await?,
      GcLeaseFloorState::Unconfigured
    );
    assert_eq!(
      scan_gc_lease_floor(&kv, now_ms, DeadlineMs(u64::MAX)).await?,
      None
    );

    // Installing an unexpired barrier without a durable watermark reports `Blocked`.
    let barrier_id = service_id(ks, 1, 1, 1, 301);
    kv_set_barrier(&kv, (ks, &barrier_id), ts_ms(300_000), 60, budget).await?;
    assert_eq!(
      scan_gc_lease_floor_state(&kv, now_ms, DeadlineMs(u64::MAX)).await?,
      GcLeaseFloorState::Blocked
    );
    assert_eq!(
      scan_gc_lease_floor(&kv, now_ms, DeadlineMs(u64::MAX)).await?,
      None
    );

    // Once that barrier expires with no SQL/DDL lease or watermark rows, state returns to `Unconfigured`.
    let after_expiry_ms = now_ms + 61_000;
    cluster.store().set_clock(HlcTs::new(after_expiry_ms, 0));
    assert_eq!(
      scan_gc_lease_floor_state(&kv, after_expiry_ms, DeadlineMs(u64::MAX)).await?,
      GcLeaseFloorState::Unconfigured
    );
    assert_eq!(
      scan_gc_lease_floor(&kv, after_expiry_ms, DeadlineMs(u64::MAX)).await?,
      None
    );

    // A declared SQL lease row without a durable watermark must report `Blocked`.
    let mut lease_key = SYS_GC_LEASE_PREFIX.to_vec();
    lease_key.push(GC_LEASE_TAG_LEASE);
    lease_key.extend_from_slice(&ks.to_be_bytes());
    let fence = kv.shard_fence(&lease_key)?;
    kv.write_batch(
      &[fence],
      &[WriteItem {
        key: lease_key,
        op: WriteOp::Put(vec![0_u8; 32]),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;
    assert_eq!(
      scan_gc_lease_floor_state(&kv, after_expiry_ms, DeadlineMs(u64::MAX)).await?,
      GcLeaseFloorState::Blocked
    );
    assert_eq!(
      scan_gc_lease_floor(&kv, after_expiry_ms, DeadlineMs(u64::MAX)).await?,
      None
    );

    // Persisting a positive watermark row transitions the state to `Floor(ts)`.
    let wm_ts = ts_ms(1_400_000);
    let mut wm_key = SYS_GC_LEASE_PREFIX.to_vec();
    wm_key.push(GC_LEASE_TAG_WATERMARK);
    wm_key.extend_from_slice(&ks.to_be_bytes());
    let mut wm_val = Vec::with_capacity(16);
    wm_val.extend_from_slice(&wm_ts.to_be_bytes());
    wm_val.extend_from_slice(&wm_ts.to_be_bytes());
    let fence = kv.shard_fence(&wm_key)?;
    kv.write_batch(
      &[fence],
      &[WriteItem {
        key: wm_key,
        op: WriteOp::Put(wm_val),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;
    assert_eq!(
      scan_gc_lease_floor_state(&kv, after_expiry_ms, DeadlineMs(u64::MAX)).await?,
      GcLeaseFloorState::Floor(wm_ts)
    );
    assert_eq!(
      scan_gc_lease_floor(&kv, after_expiry_ms, DeadlineMs(u64::MAX)).await?,
      Some(wm_ts)
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

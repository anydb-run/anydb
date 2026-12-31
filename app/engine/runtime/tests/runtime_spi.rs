//! Runtime assembly, safe-point barriers, `delete_range`, and CDC over `KvStore`.

use std::{
  cell::RefCell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{LeaseOwnerId, TimeoutBudget, Tso};
use anydb_catalog::db_key;
use anydb_ddl::{
  GC_LIFE_TIME_MS, GcAdvance, GcBound, GcLeaseStamp, GcQueue, GcRun, GcTarget, SafePointPlane,
  SafePointSet,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_runtime::{
  BackgroundCdcFeed, CoreClusterRuntime, CoreKeyspaceSet, Error as RuntimeError,
  runtime::{advance_gc, advance_gc_routed, slot_li},
};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::{EngineId, KeyspaceLayout, KeyspaceSlot};
use hio::Runtime;
use hio_exec::timeout;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type TestRuntime = CoreClusterRuntime<ScopedMemKvStore, BackgroundCdcFeed>;

fn build_runtime(cluster: &MockKvCluster) -> TestResult<TestRuntime> {
  let layout = KeyspaceLayout::new("anydb")?;
  let mut views = Vec::new();
  for slot in slot_li(&[EngineId::PG]) {
    let store = cluster.scoped_slot(&layout, slot)?;
    let codec = store.codec().clone();
    views.push((slot, codec, store));
  }
  let keyspace_set = CoreKeyspaceSet::from_view_li(layout, views)?;
  Ok(CoreClusterRuntime::from_part(
    7,
    keyspace_set,
    Rc::new(SafePointSet::new()),
  )?)
}

#[test]
fn runtime_assembles_keyspaces_stores_and_safe_points() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let rt = build_runtime(&cluster)?;
    assert_eq!(rt.node_id(), 7);
    assert!(rt.engine_enabled(EngineId::PG));
    assert!(!rt.engine_enabled(EngineId::VALKEY));
    assert_eq!(rt.enabled_engine_set().len(), 1);
    assert_eq!(rt.sys_keyspace_name(), "anydb_sys");
    let _tenant_plane = rt.tenant_plane()?;
    let _usage_store = rt.usage_store()?;
    let (_tx, _rx) = rt.open_usage_channel(8);
    let (_hub, _port_li) = rt.cancel_hub(2)?;
    let _reg = rt.cancel_registry()?;

    let budget = TimeoutBudget::empty();
    let sys_id = rt
      .keyspace()
      .keyspace_id(KeyspaceSlot::Sys)
      .ok_or("missing sys id")?
      .get();
    let kv_plane = rt.kv_safe_point(KeyspaceSlot::Sys)?;
    let reg = rt
      .register_kv_barrier(KeyspaceSlot::Sys, (1, 9), Tso::new(100), 60, budget)
      .await?;
    assert_eq!(reg.keyspace_id(), sys_id);
    let manual_barrier = format!("anydb_ks{sys_id}_manual");
    rt.set_kv_barrier(
      KeyspaceSlot::Sys,
      &manual_barrier,
      Tso::new(120),
      60,
      budget,
    )
    .await?;

    // Barrier at 100 clamps safe-point advancement until unregistered.
    let now = Instant::now();
    assert_eq!(kv_plane.advance_txn_safe_point(sys_id, 200, now)?, 100);
    assert_eq!(reg.unregister(budget).await?, Some(Tso::new(120)));
    assert_eq!(kv_plane.advance_txn_safe_point(sys_id, 200, now)?, 120);
    assert!(
      rt.delete_kv_barrier(KeyspaceSlot::Sys, &manual_barrier, budget)
        .await?
        .is_none()
    );
    assert_eq!(kv_plane.advance_txn_safe_point(sys_id, 200, now)?, 200);
    let bound = kv_plane.gc_bound(sys_id)?;
    assert_eq!(bound.txn_safe_point, 200);

    let queue = RefCell::new(GcQueue::new());
    let abort = AbortSource::new();
    let token = abort.token();
    let res = advance_gc(
      &queue,
      rt.keyspace().sys_codec(),
      &kv_plane,
      rt.keyspace().sys(),
      GcRun {
        policy: GcAdvance {
          stamp: GcLeaseStamp {
            keyspace_id: sys_id,
            owner_id: [1; 16],
            lease_epoch: 1,
          },
          candidate: 50,
          ttl: 0,
        },
        budget: TimeoutBudget::empty(),
        abort: &token,
      },
    )
    .await;
    assert!(
      matches!(res, Err(RuntimeError::Config(ref msg)) if msg.contains("gc ttl")),
      "non-positive gc ttl must be rejected with Config error, got {res:?}"
    );
    Ok(())
  }))
}

#[test]
fn delete_keyspace_range_is_isolated_to_slot_and_bounds() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let rt = build_runtime(&cluster)?;
    let pg = rt
      .keyspace()
      .engine(EngineId::PG)
      .ok_or("missing pg store")?;
    let fence = pg.shard_fence(b"a_in_1")?;
    let mut txn = pg.begin(None).await?;
    txn.put(b"a_in_1".to_vec(), b"v1".to_vec())?;
    txn.put(b"a_in_2".to_vec(), b"v2".to_vec())?;
    txn.put(b"b_keep".to_vec(), b"v3".to_vec())?;
    txn.commit(&[fence], None).await?;

    let sys_fence = rt.keyspace().sys().shard_fence(b"a_in_1")?;
    let mut sys_txn = rt.keyspace().sys().begin(None).await?;
    sys_txn.put(b"a_in_1".to_vec(), b"sys_keep".to_vec())?;
    sys_txn.commit(&[sys_fence], None).await?;

    let deleted = rt
      .delete_keyspace_range(KeyspaceSlot::Engine(EngineId::PG), b"a_", b"b_", None)
      .await?;
    assert_eq!(deleted, 2);
    assert!(pg.get(b"a_in_1", None, None).await?.is_none());
    assert!(pg.get(b"a_in_2", None, None).await?.is_none());
    assert_eq!(pg.get(b"b_keep", None, None).await?, Some(b"v3".to_vec()));
    assert_eq!(
      rt.keyspace().sys().get(b"a_in_1", None, None).await?,
      Some(b"sys_keep".to_vec())
    );
    Ok(())
  }))
}

#[test]
fn runtime_cdc_streams_sys_and_engine_events() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let rt = build_runtime(&cluster)?;

    let meta_key = db_key(1, 2);
    let sys_fence = rt.keyspace().sys().shard_fence(&meta_key)?;
    let mut sys_txn = rt.keyspace().sys().begin(None).await?;
    sys_txn.put(meta_key.clone(), vec![1])?;
    sys_txn.commit(&[sys_fence], None).await?;

    let pg_store = rt
      .keyspace()
      .engine(EngineId::PG)
      .ok_or("missing pg store")?;
    let pg_fence = pg_store.shard_fence(b"row_1")?;
    let mut pg_txn = pg_store.begin(None).await?;
    pg_txn.put(b"row_1".to_vec(), b"val".to_vec())?;
    pg_txn.commit(&[pg_fence], None).await?;

    let mut sys_feed = rt.open_sys_meta_cdc(Tso::ZERO)?;
    let mut pg_feed =
      rt.open_key_range_cdc(EngineId::PG, Tso::ZERO, b"row_".to_vec(), b"row_z".to_vec())?;

    let sys_batch = timeout(Duration::from_secs(1), async {
      loop {
        if let Some(batch) = sys_feed.next().await?
          && !batch.is_empty()
        {
          return Ok::<_, anydb_cdc::Error>(batch);
        }
      }
    })
    .await
    .map_err(|_| "sys cdc timed out")??;
    assert!(sys_batch.change_li.iter().any(|ch| ch.key == meta_key));

    let pg_batch = timeout(Duration::from_secs(1), async {
      loop {
        if let Some(batch) = pg_feed.next().await?
          && !batch.is_empty()
        {
          return Ok::<_, anydb_cdc::Error>(batch);
        }
      }
    })
    .await
    .map_err(|_| "pg cdc timed out")??;
    assert!(
      pg_batch
        .change_li
        .iter()
        .any(|ch| ch.key == b"row_1" && ch.value() == Some(b"val"))
    );

    sys_feed.abort();
    pg_feed.abort();
    Ok(())
  }))
}

#[test]
fn kv_safe_point_persists_across_independent_node_runtimes() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    // Advance physical clock past GC_LIFE_TIME_MS so GcAdvance horizon > 0.
    cluster
      .store()
      .set_clock(HlcTs::new(GC_LIFE_TIME_MS + 10_000, 0));
    let rt_node_a = build_runtime(&cluster)?;
    let rt_node_b = build_runtime(&cluster)?;
    let budget = TimeoutBudget::empty();
    let sys_id = rt_node_a
      .keyspace()
      .keyspace_id(KeyspaceSlot::Sys)
      .ok_or("missing sys id")?
      .get();

    // Node B registers a durable KV safe-point barrier at ts = 100 in `SYS_GC_LEASE`.
    let reg_b = rt_node_b
      .register_kv_barrier(KeyspaceSlot::Sys, (1, 9), Tso::new(100), 60, budget)
      .await?;

    // Node A acquires `SYS_GC_LEASE` and runs `advance_gc` using its own isolated runtime plane.
    let owner_a = LeaseOwnerId::new([0x11_u8; 16]);
    let lease_a = rt_node_a
      .catalog()
      .acquire_gc_lease(sys_id, owner_a, 0, 60_000, budget)
      .await?
      .ok_or("node A gc lease")?;
    let stamp_a = GcLeaseStamp {
      keyspace_id: sys_id,
      owner_id: owner_a.get(),
      lease_epoch: lease_a.lease_epoch,
    };
    let queue_a = RefCell::new(GcQueue::new());
    let abort = AbortSource::new();
    let token = abort.token();
    let plane_a = rt_node_a.kv_safe_point(KeyspaceSlot::Sys)?;
    let _ = advance_gc(
      &queue_a,
      rt_node_a.keyspace().sys_codec(),
      &plane_a,
      rt_node_a.keyspace().sys(),
      GcRun {
        policy: GcAdvance {
          stamp: stamp_a,
          candidate: 500,
          ttl: 60,
        },
        budget,
        abort: &token,
      },
    )
    .await?;
    let bound_clamped = rt_node_a.kv_gc_bound(KeyspaceSlot::Sys, budget).await?;
    assert_eq!(bound_clamped.gc_safe_point, 100);
    assert_eq!(bound_clamped.txn_safe_point, 100);

    // After Node B unregisters its KV barrier, Node A advances the persisted watermark to 500.
    assert!(reg_b.unregister(budget).await?.is_none());
    let _ = advance_gc(
      &queue_a,
      rt_node_a.keyspace().sys_codec(),
      &plane_a,
      rt_node_a.keyspace().sys(),
      GcRun {
        policy: GcAdvance {
          stamp: stamp_a,
          candidate: 500,
          ttl: 60,
        },
        budget,
        abort: &token,
      },
    )
    .await?;
    let bound_after = rt_node_b.kv_gc_bound(KeyspaceSlot::Sys, budget).await?;
    assert_eq!(bound_after.gc_safe_point, 500);
    assert_eq!(bound_after.txn_safe_point, 500);
    Ok(())
  }))
}

#[test]
fn runtime_kv_safe_point_plane_and_routed_gc_persist_across_nodes() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    cluster
      .store()
      .set_clock(HlcTs::new(GC_LIFE_TIME_MS + 10_000, 0));
    let rt_node_a = build_runtime(&cluster)?;
    let rt_node_b = build_runtime(&cluster)?;
    let budget = TimeoutBudget::empty();

    let sys_codec = rt_node_a.keyspace().sys_codec();
    let sys_id = sys_codec.id().get();
    let pg_codec = rt_node_a
      .keyspace()
      .codec(KeyspaceSlot::Engine(EngineId::PG))
      .ok_or("PG keyspace codec")?;
    let pg_store_a = rt_node_a
      .keyspace()
      .engine(EngineId::PG)
      .ok_or("PG keyspace store")?;

    // Node B installs a durable KV barrier on Engine(PG) through KvSafePointRegistration.
    let reg_pg = rt_node_b
      .register_kv_barrier(
        KeyspaceSlot::Engine(EngineId::PG),
        (1, 99),
        Tso::new(150),
        60,
        budget,
      )
      .await?;

    let owner_a = LeaseOwnerId::new([0x21_u8; 16]);
    let lease_a = rt_node_a
      .catalog()
      .acquire_gc_lease(sys_id, owner_a, 0, 5_000, budget)
      .await?
      .ok_or("node A gc lease")?;
    let stamp_a = GcLeaseStamp {
      keyspace_id: sys_id,
      owner_id: owner_a.get(),
      lease_epoch: lease_a.lease_epoch,
    };
    let queue_a = RefCell::new(GcQueue::new());
    let abort = AbortSource::new();
    let token = abort.token();
    let plane_a = rt_node_a.kv_safe_point(KeyspaceSlot::Sys)?;
    let target_li = [
      GcTarget::new(
        KeyspaceSlot::Sys,
        sys_codec.clone(),
        rt_node_a.keyspace().sys(),
      ),
      GcTarget::new(
        KeyspaceSlot::Engine(EngineId::PG),
        pg_codec.clone(),
        pg_store_a,
      ),
    ];

    let _ = advance_gc_routed(
      &queue_a,
      &target_li,
      sys_codec,
      &plane_a,
      rt_node_a.keyspace().sys(),
      GcRun {
        policy: GcAdvance {
          stamp: stamp_a,
          candidate: 500,
          ttl: 60,
        },
        budget,
        abort: &token,
      },
    )
    .await?;

    assert_eq!(
      rt_node_b.kv_gc_bound(KeyspaceSlot::Sys, budget).await?,
      GcBound {
        txn_safe_point: 500,
        gc_safe_point: 500,
      }
    );
    assert_eq!(
      reg_pg.gc_bound(budget).await?,
      GcBound {
        txn_safe_point: 150,
        gc_safe_point: 150,
      }
    );

    // Renewing above 500 and releasing lets PG catch up to 500 across both nodes.
    assert_eq!(
      reg_pg.update(Tso::new(600), 60, budget).await?,
      Tso::new(600)
    );
    assert!(reg_pg.unregister(budget).await?.is_none());
    let _ = advance_gc_routed(
      &queue_a,
      &target_li,
      sys_codec,
      &plane_a,
      rt_node_a.keyspace().sys(),
      GcRun {
        policy: GcAdvance {
          stamp: stamp_a,
          candidate: 500,
          ttl: 60,
        },
        budget,
        abort: &token,
      },
    )
    .await?;

    assert_eq!(
      reg_pg.gc_bound(budget).await?,
      GcBound {
        txn_safe_point: 500,
        gc_safe_point: 500,
      }
    );
    assert_eq!(
      rt_node_a
        .kv_gc_bound(KeyspaceSlot::Engine(EngineId::PG), budget)
        .await?,
      GcBound {
        txn_safe_point: 500,
        gc_safe_point: 500,
      }
    );
    Ok(())
  }))
}

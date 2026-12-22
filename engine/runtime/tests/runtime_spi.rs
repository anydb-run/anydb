//! Runtime assembly, safe-point barriers, `delete_range`, and CDC over `KvStore`.

use std::{
  cell::RefCell,
  error,
  time::{Duration, Instant},
};

use anydb_base::{EngineKind, KeyspaceLayout, KeyspaceSlot, TimeoutBudget, Tso};
use anydb_catalog::db_key;
use anydb_ddl::{GcAdvance, GcLeaseStamp, GcQueue, GcRun, SafePointPlane};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_runtime::{
  BackgroundCdcFeed, CoreClusterRuntime, CoreKeyspaceSet,
  runtime::{advance_gc, delete_gc_barrier, set_gc_barrier, slot_li},
};
use hio::Runtime;
use hio_exec::timeout;
use hio_sync::AbortSource;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type TestRuntime = CoreClusterRuntime<ScopedMemKvStore, BackgroundCdcFeed>;

fn build_runtime(cluster: &MockKvCluster) -> TestResult<TestRuntime> {
  let layout = KeyspaceLayout::new("anydb")?;
  let mut views = Vec::new();
  for slot in slot_li(&[EngineKind::Pg]) {
    let store = cluster.scoped_slot(&layout, slot)?;
    let codec = store.codec().clone();
    views.push((slot, codec, store));
  }
  let keyspace_set = CoreKeyspaceSet::from_view_li(layout, views)?;
  Ok(CoreClusterRuntime::new(7, keyspace_set)?)
}

#[test]
fn runtime_assembles_keyspaces_stores_and_safe_points() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let rt = build_runtime(&cluster)?;
    assert_eq!(rt.node_id(), 7);
    assert!(rt.engine_enabled(EngineKind::Pg));
    assert!(!rt.engine_enabled(EngineKind::Valkey));
    assert_eq!(rt.enabled_engine_set().len(), 1);
    assert_eq!(rt.sys_keyspace_name(), "anydb_sys");
    let _org_store = rt.sys_org_store()?;
    let _usage_store = rt.usage_store()?;
    let _org_plane = rt.open_org_plane(16, 0)?;
    let (_tx, _rx) = rt.open_usage_channel(8);
    let (_hub, _port_li) = rt.cancel_hub(2)?;
    let _reg = rt.cancel_registry()?;

    let sys_id = rt
      .keyspace()
      .keyspace_id(KeyspaceSlot::Sys)
      .ok_or("missing sys id")?
      .get();
    let reg = rt.register_safe_point(KeyspaceSlot::Sys, 1, 9, Tso::new(100), 60)?;
    assert_eq!(reg.keyspace_id(), sys_id);
    let manual_barrier = format!("anydb_ks{sys_id}_manual");
    set_gc_barrier(
      rt.safe_point().as_ref(),
      sys_id,
      &manual_barrier,
      Tso::new(120),
      60,
    )?;

    // Barrier at 100 clamps safe-point advancement until unregistered.
    let now = Instant::now();
    assert_eq!(
      rt.safe_point().advance_txn_safe_point(sys_id, 200, now)?,
      100
    );
    assert_eq!(reg.unregister()?, Tso::new(120));
    assert_eq!(
      rt.safe_point().advance_txn_safe_point(sys_id, 200, now)?,
      120
    );
    assert!(delete_gc_barrier(rt.safe_point().as_ref(), sys_id, &manual_barrier)?.is_none());
    assert_eq!(
      rt.safe_point().advance_txn_safe_point(sys_id, 200, now)?,
      200
    );
    let bound = rt.safe_point().gc_bound(sys_id)?;
    assert_eq!(bound.txn_safe_point, 200);

    let queue = RefCell::new(GcQueue::new());
    let abort = AbortSource::new();
    let token = abort.token();
    let res = advance_gc(
      &queue,
      rt.keyspace().sys_codec(),
      rt.safe_point().as_ref(),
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
    assert!(res.is_err(), "non-positive gc ttl must be rejected");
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
      .engine(EngineKind::Pg)
      .ok_or("missing pg store")?;
    let mut txn = pg.begin(None).await?;
    txn.put(b"a_in_1".to_vec(), b"v1".to_vec())?;
    txn.put(b"a_in_2".to_vec(), b"v2".to_vec())?;
    txn.put(b"b_keep".to_vec(), b"v3".to_vec())?;
    txn.commit(None).await?;

    let mut sys_txn = rt.keyspace().sys().begin(None).await?;
    sys_txn.put(b"a_in_1".to_vec(), b"sys_keep".to_vec())?;
    sys_txn.commit(None).await?;

    let deleted = rt
      .delete_keyspace_range(KeyspaceSlot::Engine(EngineKind::Pg), b"a_", b"b_", None)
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

    let mut sys_txn = rt.keyspace().sys().begin(None).await?;
    let meta_key = db_key(1, 2);
    sys_txn.put(meta_key.clone(), vec![1])?;
    sys_txn.commit(None).await?;

    let mut pg_txn = rt
      .keyspace()
      .engine(EngineKind::Pg)
      .ok_or("missing pg store")?
      .begin(None)
      .await?;
    pg_txn.put(b"row_1".to_vec(), b"val".to_vec())?;
    pg_txn.commit(None).await?;

    let mut sys_feed = rt.open_sys_meta_cdc(Tso::ZERO)?;
    let mut pg_feed = rt.open_key_range_cdc(
      EngineKind::Pg,
      Tso::ZERO,
      b"row_".to_vec(),
      b"row_z".to_vec(),
    )?;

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
        .any(|ch| ch.key == b"row_1" && ch.value.as_deref() == Some(b"val"))
    );

    sys_feed.abort();
    pg_feed.abort();
    Ok(())
  }))
}

//! Integration tests for deterministic EC GC cluster owner coordination and stale failover.

#![cfg(feature = "role-obj")]

use core::{error::Error, time::Duration};

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, GcPassBudget, PoolCfg, PoolCluster, single_drive_profile,
};
use anydb_spi_obj::{CodecKind, ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use anydb_srv::server::node_obj::{
  EcGcObs, GcClusterCoord, ObjGcLoopCfg, spawn_ec_gc_loop_with_coord,
};
use hio::{Runtime, time::sleep};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn key(raw: &str) -> TestResult<ObjKey> {
  let parsed = ObjKey::parse(raw).map_err(|err| format!("invalid test key `{raw}`: {err}"))?;
  Ok(parsed)
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn make_pool_cfg(drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("coord-d{i}"), d.clone()))
    .collect();
  let mut profile = single_drive_profile(4 * 4096);
  profile.data_cnt = 4;
  profile.parity_cnt = 2;
  PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

async fn gc_intent_cnt(meta: &MemObjStore) -> TestResult<usize> {
  let page = meta
    .list_page(&ListPageReq::prefix("sys/pool/gc/", 128))
    .await
    .map_err(|err| format!("list gc intents: {err}"))?;
  Ok(page.item_li.len())
}

#[test]
fn gc_cluster_coord_single_owner_and_stale_failover() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let stale = Duration::from_millis(80);
    let stagger = Duration::from_millis(20);
    let mut n0 =
      GcClusterCoord::new(meta.clone(), String::from("n1-r0"), 0).with_timeouts(stale, stagger);
    let mut n1 =
      GcClusterCoord::new(meta.clone(), String::from("n2-r1"), 1).with_timeouts(stale, stagger);

    assert!(n0.try_acquire_or_renew().await?);
    assert!(!n1.try_acquire_or_renew().await?);
    assert!(n0.try_acquire_or_renew().await?);
    assert!(!n1.try_acquire_or_renew().await?);

    // Wait past `stale + initial_stagger` without owner heartbeat to trigger takeover.
    sleep(Duration::from_millis(120)).await;
    assert!(n1.try_acquire_or_renew().await?);
    assert!(!n0.try_acquire_or_renew().await?);
    assert!(n1.try_acquire_or_renew().await?);
    Ok(())
  }))
}

#[test]
fn ec_gc_loop_coord_avoids_multi_node_contention_and_fails_over() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let drives: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
    let pool_cfg = make_pool_cfg(&drives);
    let cfg = ClusterCfg {
      gc_grace: Duration::ZERO,
      ..ClusterCfg::default()
    };
    let pool0 = PoolCluster::open(meta.clone(), cfg, vec![pool_cfg.clone()]).await?;
    let pool1 = PoolCluster::open_existing(meta.clone(), cfg, vec![pool_cfg]).await?;

    let k1 = key("ec-gc-coord/obj-1")?;
    pool0
      .put_ec(&k1, &vec![0x11_u8; 16 * 1024], raw_absent())
      .await?;
    assert!(pool0.delete_ec(&k1).await?);
    assert_eq!(gc_intent_cnt(&meta).await?, 1);

    let obs0 = EcGcObs::new();
    let obs1 = EcGcObs::new();
    let stop0 = Shutdown::new();
    let stop1 = Shutdown::new();
    let stale = Duration::from_millis(80);
    let stagger = Duration::from_millis(20);
    let loop_cfg = |obs: EcGcObs| ObjGcLoopCfg {
      initial_delay: Duration::ZERO,
      idle_interval: Duration::from_millis(10),
      active_pause: Duration::from_millis(2),
      retry_backoff: Duration::from_millis(5),
      max_backoff: Duration::from_millis(20),
      budget: GcPassBudget::default(),
      obs: Some(obs),
    };

    let h0 = spawn_ec_gc_loop_with_coord(
      pool0.clone(),
      &stop0,
      loop_cfg(obs0.clone()),
      GcClusterCoord::new(meta.clone(), String::from("n1-r0"), 0).with_timeouts(stale, stagger),
    )?;
    let h1 = spawn_ec_gc_loop_with_coord(
      pool1.clone(),
      &stop1,
      loop_cfg(obs1.clone()),
      GcClusterCoord::new(meta.clone(), String::from("n2-r1"), 1).with_timeouts(stale, stagger),
    )?;

    let s0 = obs0
      .wait_until(|s| s.passes >= 3 && s.reclaimed_intents >= 1)
      .await;
    assert_eq!(s0.errors, 0);
    assert_eq!(obs1.snapshot().passes, 0);
    assert_eq!(gc_intent_cnt(&meta).await?, 0);

    // Stop rank 0 and verify rank 1 takes over cleanly once the lease goes stale.
    stop0.trigger();
    h0.await.map_err(|err| format!("gc0 join: {err}"))??;

    let k2 = key("ec-gc-coord/obj-2")?;
    pool1
      .put_ec(&k2, &vec![0x22_u8; 16 * 1024], raw_absent())
      .await?;
    assert!(pool1.delete_ec(&k2).await?);
    assert_eq!(gc_intent_cnt(&meta).await?, 1);

    let s1 = obs1
      .wait_until(|s| s.passes >= 1 && s.reclaimed_intents >= 1)
      .await;
    assert_eq!(s1.errors, 0);
    assert_eq!(gc_intent_cnt(&meta).await?, 0);

    stop1.trigger();
    h1.await.map_err(|err| format!("gc1 join: {err}"))??;
    Ok(())
  }))
}

//! PF2_08: EC GC lease renewal throttling and bounded active-pause backoff tests.

#![cfg(feature = "role-obj")]

use core::{cell::Cell, error::Error, time::Duration};
use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, GcPassBudget, PoolCfg, PoolCluster, single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use anydb_srv::server::node_obj::{
  EcGcObs, GcClusterCoord, ObjGcLoopCfg, spawn_ec_gc_loop_with_cfg, spawn_ec_gc_loop_with_coord,
};
use hio::{Runtime, time::sleep};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const GC_LEASE_KEY: &str = "sys/pool/gc_lease";

#[derive(Clone)]
struct CountingMeta {
  inner: MemObjStore,
  lease_puts: Rc<Cell<usize>>,
}

impl CountingMeta {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      lease_puts: Rc::new(Cell::new(0)),
    }
  }

  fn lease_puts(&self) -> usize {
    self.lease_puts.get()
  }
}

impl ObjStore for CountingMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str() == GC_LEASE_KEY {
      self.lease_puts.set(self.lease_puts.get() + 1);
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn key(raw: &str) -> TestResult<ObjKey> {
  ObjKey::parse(raw).map_err(|err| format!("invalid test key `{raw}`: {err}").into())
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn make_pool_cfg(drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("pf2-08-d{i}"), d.clone()))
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

#[test]
fn gc_lease_renew_skips_put_within_window_and_renews_after_window() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = CountingMeta::new();
    let stale = Duration::from_millis(120);
    let stagger = Duration::from_millis(30);
    let mut coord =
      GcClusterCoord::new(meta.clone(), String::from("n1-r0"), 0).with_timeouts(stale, stagger);

    assert!(coord.try_acquire_or_renew().await?);
    assert_eq!(meta.lease_puts(), 1);

    // Repeated checks inside stale_timeout / 3 must skip redundant lease writes.
    for _ in 0..5 {
      assert!(coord.try_acquire_or_renew().await?);
    }
    assert_eq!(
      meta.lease_puts(),
      1,
      "lease must not be rewritten inside the renew window"
    );

    // Once the window elapses the holder must renew the lease normally.
    sleep(Duration::from_millis(55)).await;
    assert!(coord.try_acquire_or_renew().await?);
    assert_eq!(meta.lease_puts(), 2, "lease must renew after renew window");
    assert!(coord.try_acquire_or_renew().await?);
    assert_eq!(meta.lease_puts(), 2, "post-renew check is throttled again");
    Ok(())
  }))
}

#[test]
fn gc_lease_stale_owner_is_taken_over_by_other_host() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = CountingMeta::new();
    let stale = Duration::from_millis(80);
    let stagger = Duration::from_millis(20);
    let mut n0 =
      GcClusterCoord::new(meta.clone(), String::from("n1-r0"), 0).with_timeouts(stale, stagger);
    let mut n1 =
      GcClusterCoord::new(meta.clone(), String::from("n2-r1"), 1).with_timeouts(stale, stagger);

    assert!(n0.try_acquire_or_renew().await?);
    assert_eq!(meta.lease_puts(), 1);
    assert!(!n1.try_acquire_or_renew().await?);
    assert_eq!(meta.lease_puts(), 1);

    // Owner stops heartbeating; after stale + stagger the peer takes over.
    sleep(Duration::from_millis(120)).await;
    assert!(n1.try_acquire_or_renew().await?);
    assert_eq!(meta.lease_puts(), 2);
    assert!(!n0.try_acquire_or_renew().await?);

    // New owner also throttles redundant renewals inside its window.
    assert!(n1.try_acquire_or_renew().await?);
    assert_eq!(meta.lease_puts(), 2);
    Ok(())
  }))
}

#[test]
fn ec_gc_loop_active_pause_backs_off_for_repeated_active_batches() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = CountingMeta::new();
    let drives: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
    let pool_cfg = make_pool_cfg(&drives);
    let cluster_cfg = ClusterCfg {
      gc_grace: Duration::ZERO,
      ..ClusterCfg::default()
    };
    let pool = PoolCluster::open(meta.inner.clone(), cluster_cfg, vec![pool_cfg]).await?;

    for idx in 0..12 {
      let obj_key = key(&format!("pf2-08/obj-{idx}"))?;
      pool
        .put_ec(&obj_key, &vec![u8::try_from(idx).unwrap_or(0); 16 * 1024], raw_absent())
        .await?;
      assert!(pool.delete_ec(&obj_key).await?);
    }

    let obs = EcGcObs::new();
    let stop = Shutdown::new();
    let loop_cfg = ObjGcLoopCfg {
      initial_delay: Duration::ZERO,
      idle_interval: Duration::from_millis(10),
      active_pause: Duration::from_millis(1),
      retry_backoff: Duration::from_millis(50),
      max_backoff: Duration::from_millis(100),
      budget: GcPassBudget {
        max_intents: 1,
        max_deleted_shards: Some(256),
        max_duration: None,
      },
      obs: Some(obs.clone()),
    };
    let handle = spawn_ec_gc_loop_with_cfg(pool, &stop, loop_cfg)?;
    sleep(Duration::from_millis(80)).await;
    let snapshot = obs.snapshot();
    stop.trigger();
    handle
      .await
      .map_err(|err| format!("gc loop join failed: {err}"))??;

    assert!(
      snapshot.passes < 12,
      "repeated active batches must back off instead of spinning at active_pause: passes={}, reclaimed={}",
      snapshot.passes,
      snapshot.reclaimed_intents
    );
    assert!(
      snapshot.passes >= 2,
      "gc loop should still make progress under backoff: passes={}",
      snapshot.passes
    );
    Ok(())
  }))
}

#[test]
fn ec_gc_coord_idle_zero_lease_puts_and_grace_preserved() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = CountingMeta::new();
    let drives: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
    let pool_cfg = make_pool_cfg(&drives);
    let cluster_cfg = ClusterCfg {
      gc_grace: Duration::from_millis(80),
      ..ClusterCfg::default()
    };
    let pool0 = PoolCluster::open(meta.clone(), cluster_cfg, vec![pool_cfg.clone()]).await?;
    let pool1 = PoolCluster::open_existing(meta.clone(), cluster_cfg, vec![pool_cfg]).await?;

    let obs0 = EcGcObs::new();
    let obs1 = EcGcObs::new();
    let stop0 = Shutdown::new();
    let stop1 = Shutdown::new();
    let stale = Duration::from_millis(90);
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

    // Stay idle across > 4x stale_timeout (and > 13x stale/3 renew windows).
    obs0.wait_passes(5).await;
    sleep(Duration::from_millis(360)).await;
    let idle_puts = meta.lease_puts();
    assert_eq!(
      idle_puts, 1,
      "idle GC coordinator must not rewrite gc_lease every stale/3 window: puts={idle_puts}"
    );
    assert_eq!(
      obs1.snapshot().passes,
      0,
      "standby must not preempt an idle owner when sys/pool/gc/ is empty"
    );

    // Enqueue work with gc_grace > 0: owner promotes to active, preserves gc_seen_at,
    // reclaims after grace, then returns to idle zero-write mode.
    let obj_key = key("pf2-08/idle-wake-obj")?;
    pool0
      .put_ec(&obj_key, &vec![0x5A_u8; 16 * 1024], raw_absent())
      .await?;
    assert!(pool0.delete_ec(&obj_key).await?);

    let after_reclaim = obs0.wait_until(|s| s.reclaimed_intents >= 1).await;
    assert_eq!(after_reclaim.errors, 0);
    assert_eq!(
      obs1.snapshot().passes,
      0,
      "standby must not preempt while primary is actively holding gc_seen_at"
    );

    // Wait past idle transition (2 empty rounds) and verify lease puts stop growing again.
    sleep(Duration::from_millis(80)).await;
    let settled_puts = meta.lease_puts();
    sleep(Duration::from_millis(300)).await;
    assert_eq!(
      meta.lease_puts(),
      settled_puts,
      "gc_lease puts must return to zero once queue drains back to idle"
    );
    assert_eq!(obs1.snapshot().passes, 0);

    stop0.trigger();
    stop1.trigger();
    h0.await
      .map_err(|err| format!("gc0 join failed: {err}"))??;
    h1.await
      .map_err(|err| format!("gc1 join failed: {err}"))??;
    Ok(())
  }))
}

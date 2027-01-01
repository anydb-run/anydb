//! Regression tests for `OB1_01`: per-drive `AdaptiveHedgeWindow`, adaptive write tail
//! window, bounded async tail completion, and multi-pool latency isolation.

use std::{
  cell::Cell,
  io::{Error as StdIoError, ErrorKind},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveHealth, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::{time::sleep, yield_now};

#[derive(Clone)]
struct TimedFaultDrive {
  inner: MemObjStore,
  put_delay_ms: Rc<Cell<u64>>,
  get_delay_ms: Rc<Cell<u64>>,
  fail_put: Rc<Cell<bool>>,
  get_cnt: Rc<Cell<usize>>,
}

impl TimedFaultDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      put_delay_ms: Rc::new(Cell::new(0)),
      get_delay_ms: Rc::new(Cell::new(0)),
      fail_put: Rc::new(Cell::new(false)),
      get_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn clear_counts(&self) {
    self.get_cnt.set(0);
  }
}

impl ObjStore for TimedFaultDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let ms = self.put_delay_ms.get();
    if ms > 0 {
      sleep(Duration::from_millis(ms)).await;
    }
    if self.fail_put.get() {
      return Err(ObjErr::Io(Box::new(StdIoError::new(
        ErrorKind::TimedOut,
        "injected drive put error",
      ))));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    let ms = self.get_delay_ms.get();
    if ms > 0 {
      sleep(Duration::from_millis(ms)).await;
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let ms = self.get_delay_ms.get();
    if ms > 0 {
      sleep(Duration::from_millis(ms)).await;
    }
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

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_4p2_pool(
  pool_id: u32,
  prefix: &str,
  tier: &str,
) -> (PoolCfg<TimedFaultDrive>, Vec<TimedFaultDrive>) {
  let drives: Vec<TimedFaultDrive> = (0..6).map(|_| TimedFaultDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, drv)| DriveSpec::new(format!("{prefix}-d{i}"), drv.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(pool_id),
    EcProfile::new(4, 2, 256).unwrap(),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
  .with_tier(tier);
  (cfg, drives)
}

#[hio::test]
async fn ob1_01_single_slow_drive_bypasses_800ms_cliff_and_completes_tail_without_repair() {
  let (pool_cfg, drives) = make_4p2_pool(1, "ob1-slow", "standard");
  let cfg = ClusterCfg {
    read_timeout: Duration::from_millis(1_500),
    health: HealthCfg {
      slow_threshold: Duration::from_millis(500),
      degraded_threshold: 3,
      trip_threshold: 6,
      cooldown: Duration::from_secs(10),
    },
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(MemObjStore::new(), cfg, vec![pool_cfg])
    .await
    .unwrap();
  let payload: Vec<u8> = (0_usize..2048)
    .map(|i| ((i * 29 + 7) & 0xff) as u8)
    .collect();

  // Warm up per-drive latency windows so the adaptive write tail converges to its floor.
  for i in 0..10_u32 {
    let key = ObjKey::parse(&format!("ob1/warm-{i}")).unwrap();
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
  }

  // Inject 350ms (< slow_threshold, < hard ceiling) on d5: must return fast and land all shards.
  drives[5].put_delay_ms.set(350);
  let mut keys_350 = Vec::new();
  for i in 0..4_u32 {
    let key = ObjKey::parse(&format!("ob1/tail-350-{i}")).unwrap();
    let t0 = Instant::now();
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(
      t0.elapsed() < Duration::from_millis(120),
      "put_ec stalled at {:?} instead of returning at adaptive tail window",
      t0.elapsed()
    );
    keys_350.push(key);
  }
  assert!(cluster.inflight_write_tail_cnt() >= 1);
  assert_eq!(cluster.pending_repair_cnt(), 0);

  cluster.drain_write_tails().await;
  assert_eq!(cluster.inflight_write_tail_cnt(), 0);
  assert_eq!(
    cluster.pending_repair_cnt(),
    0,
    "slow tail completing before hard ceiling must trigger 0 repairs"
  );
  assert_eq!(cluster.drive_health("ob1-slow-d5"), DriveHealth::Healthy);
  let d5_items = drives[5]
    .inner
    .list_page(&ListPageReq::prefix("", 64))
    .await
    .unwrap();
  assert_eq!(d5_items.item_li.len(), 14);
  for key in &keys_350 {
    assert_eq!(cluster.get_ec(key).await.unwrap(), payload);
  }

  // Inject 900ms (>= 800ms legacy cliff, < 1500ms hard ceiling): still finishes before ceiling with 0 repairs.
  drives[5].put_delay_ms.set(900);
  let k_900 = ObjKey::parse("ob1/tail-900").unwrap();
  let t1 = Instant::now();
  cluster
    .put_ec(
      &k_900,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  assert!(
    t1.elapsed() < Duration::from_millis(120),
    "900ms slow drive stalled put_ec for {:?}",
    t1.elapsed()
  );
  assert!(cluster.inflight_write_tail_cnt() >= 1);
  cluster.drain_write_tails().await;
  assert_eq!(cluster.pending_repair_cnt(), 0);
  assert_eq!(cluster.get_ec(&k_900).await.unwrap(), payload);
  let d5_after_900 = drives[5]
    .inner
    .list_page(&ListPageReq::prefix("", 64))
    .await
    .unwrap();
  assert_eq!(d5_after_900.item_li.len(), 15);
}

#[hio::test]
async fn ob1_01_hard_timeout_drive_err_gc_guard_and_clean_shutdown() {
  let (pool_cfg, drives) = make_4p2_pool(1, "ob1-to", "standard");
  let cfg = ClusterCfg {
    read_timeout: Duration::from_millis(120),
    gc_grace: Duration::ZERO,
    health: HealthCfg {
      slow_threshold: Duration::from_millis(25),
      degraded_threshold: 2,
      trip_threshold: 3,
      cooldown: Duration::from_secs(10),
    },
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(MemObjStore::new(), cfg, vec![pool_cfg])
    .await
    .unwrap();
  let payload: Vec<u8> = (0_usize..2048).map(|i| (i & 0xff) as u8).collect();

  for i in 0..8_u32 {
    let key = ObjKey::parse(&format!("ob1/to-warm-{i}")).unwrap();
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
  }

  // 1. Hard timeout (5s stall vs 120ms read_timeout) triggers slow accounting + repair.
  drives[5].put_delay_ms.set(5_000);
  let mut to_keys = Vec::new();
  for i in 0..3_u32 {
    let key = ObjKey::parse(&format!("ob1/hard-to-{i}")).unwrap();
    let t0 = Instant::now();
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(t0.elapsed() < Duration::from_millis(80));
    to_keys.push(key);
  }
  cluster.drain_write_tails().await;
  assert_eq!(cluster.drive_health("ob1-to-d5"), DriveHealth::CircuitOpen);
  let drained = cluster.drain_repair_keys(16);
  assert_eq!(drained.len(), 3);
  for k in &to_keys {
    assert!(drained.contains(k));
  }

  // 2. Delayed drive error inside async tail task triggers repair on a healthy cluster.
  let (pool_err, drives_err) = make_4p2_pool(1, "ob1-err", "standard");
  let cluster_err = PoolCluster::open(
    MemObjStore::new(),
    ClusterCfg {
      read_timeout: Duration::from_millis(500),
      ..ClusterCfg::default()
    },
    vec![pool_err],
  )
  .await
  .unwrap();
  for i in 0..8_u32 {
    let k = ObjKey::parse(&format!("ob1/err-warm-{i}")).unwrap();
    cluster_err
      .put_ec(
        &k,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
  }
  drives_err[4].put_delay_ms.set(45);
  drives_err[4].fail_put.set(true);
  let k_err = ObjKey::parse("ob1/tail-err").unwrap();
  cluster_err
    .put_ec(
      &k_err,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  assert_eq!(cluster_err.pending_repair_cnt(), 0);
  cluster_err.drain_write_tails().await;
  assert_eq!(cluster_err.drain_repair_keys(8), vec![k_err]);
  assert_eq!(
    drives_err[4]
      .inner
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .unwrap()
      .item_li
      .len(),
    8
  );

  // 3. Version/GC guard pins overwritten v1 until its in-flight tail completes, then cleans up.
  let (pool_gc, drives_gc) = make_4p2_pool(1, "ob1-gc", "standard");
  let cluster_gc = PoolCluster::open(
    MemObjStore::new(),
    ClusterCfg {
      read_timeout: Duration::from_millis(1_000),
      gc_grace: Duration::ZERO,
      ..ClusterCfg::default()
    },
    vec![pool_gc],
  )
  .await
  .unwrap();
  for i in 0..8_u32 {
    let k = ObjKey::parse(&format!("ob1/gc-warm-{i}")).unwrap();
    cluster_gc
      .put_ec(
        &k,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
  }
  let k_ver = ObjKey::parse("ob1/gc-pin").unwrap();
  drives_gc[4].put_delay_ms.set(160);
  cluster_gc
    .put_ec(&k_ver, b"v1-data-payload-0123456789", PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(cluster_gc.inflight_write_tail_cnt(), 1);
  drives_gc[4].put_delay_ms.set(0);
  cluster_gc
    .put_ec(&k_ver, b"v2-data-payload-9876543210", PutCond::overwrite())
    .await
    .unwrap();
  // While v1 tail is still running, GC must defer reclaiming v1 instead of leaving leaked shards.
  let gc_mid = cluster_gc.run_gc_pass(64).await.unwrap();
  assert_eq!(gc_mid.scanned, 1);
  assert_eq!(gc_mid.retry_later, 1);
  assert_eq!(gc_mid.reclaimed_intents, 0);

  cluster_gc.drain_write_tails().await;
  let gc_done = cluster_gc.run_gc_pass(64).await.unwrap();
  assert_eq!(gc_done.reclaimed_intents, 1);
  assert_eq!(
    cluster_gc.get_ec(&k_ver).await.unwrap(),
    b"v2-data-payload-9876543210"
  );
  let d4_pages = drives_gc[4]
    .inner
    .list_page(&ListPageReq::prefix("", 64))
    .await
    .unwrap();
  // 8 warm keys + v2 only (v1 shard was cleaned after tail landed).
  assert_eq!(d4_pages.item_li.len(), 9);

  // 4. Dropping PoolCluster cancels active tail tasks promptly without orphan hangs.
  drives_gc[4].put_delay_ms.set(5_000);
  let k_drop = ObjKey::parse("ob1/shutdown-drop").unwrap();
  cluster_gc
    .put_ec(&k_drop, &payload, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(cluster_gc.inflight_write_tail_cnt(), 1);
  drop(cluster_gc);
  yield_now().await;
}

#[hio::test]
async fn ob1_01_multipool_slow_pool_a_does_not_raise_hedge_threshold_on_fast_pool_b() {
  let (pool_a, drives_a) = make_4p2_pool(1, "mp-a", "slow");
  let (pool_b, drives_b) = make_4p2_pool(2, "mp-b", "fast");
  let cfg = ClusterCfg {
    read_timeout: Duration::from_millis(1_500),
    hedge_delay: Some(Duration::from_millis(80)),
    health: HealthCfg {
      slow_threshold: Duration::from_millis(12),
      degraded_threshold: 100,
      trip_threshold: 100,
      cooldown: Duration::from_secs(10),
    },
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(MemObjStore::new(), cfg, vec![pool_a, pool_b])
    .await
    .unwrap();

  let payload: Vec<u8> = (0_usize..1024)
    .map(|i| ((i * 17 + 3) & 0xff) as u8)
    .collect();
  let key_a = ObjKey::parse("mp/pool-a-obj").unwrap();
  let key_b = ObjKey::parse("mp/pool-b-obj").unwrap();
  cluster
    .put_ec_in_tier(
      &key_a,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
      "slow",
    )
    .await
    .unwrap();
  cluster
    .put_ec_in_tier(
      &key_b,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
      "fast",
    )
    .await
    .unwrap();

  // Warm up Pool A drives at 35ms (2 * P95 = 70ms) and Pool B drives at 0ms (clamped to 12ms).
  for d in &drives_a {
    d.get_delay_ms.set(35);
    d.put_delay_ms.set(35);
  }
  for _ in 0..10 {
    assert_eq!(cluster.get_ec(&key_a).await.unwrap(), payload);
    assert_eq!(cluster.get_ec(&key_b).await.unwrap(), payload);
  }
  for i in 0..10_u32 {
    let ka = ObjKey::parse(&format!("mp/wa-{i}")).unwrap();
    let kb = ObjKey::parse(&format!("mp/wb-{i}")).unwrap();
    cluster
      .put_ec_in_tier(
        &ka,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
        "slow",
      )
      .await
      .unwrap();
    cluster
      .put_ec_in_tier(
        &kb,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
        "fast",
      )
      .await
      .unwrap();
  }

  // Run another wave of slow Pool A reads right before reading Pool B.
  for _ in 0..4 {
    assert_eq!(cluster.get_ec(&key_a).await.unwrap(), payload);
  }
  for d in &drives_a {
    d.clear_counts();
  }
  for d in &drives_b {
    d.clear_counts();
  }

  // Pool B's d0 stalls 45ms: fast Pool B must hedge at ~12ms (< 28ms), proving Pool A's 70ms did not leak.
  drives_b[0].get_delay_ms.set(45);
  let t_b = Instant::now();
  assert_eq!(cluster.get_ec(&key_b).await.unwrap(), payload);
  assert!(
    t_b.elapsed() < Duration::from_millis(32),
    "Pool B hedged read took {:?}; Pool A slow samples polluted Pool B hedge delay",
    t_b.elapsed()
  );
  assert_eq!(
    drives_b[4].get_cnt.get(),
    1,
    "Pool B must hedge parity d4 at ~12ms instead of waiting for Pool A's 70ms window"
  );
  drives_b[0].get_delay_ms.set(0);

  // Meanwhile Pool A's own 70ms hedge delay still avoids premature hedging on a 45ms read in Pool A.
  drives_a[0].get_delay_ms.set(45);
  assert_eq!(cluster.get_ec(&key_a).await.unwrap(), payload);
  assert_eq!(
    drives_a[4].get_cnt.get(),
    0,
    "Pool A's own 70ms hedge window must not prematurely hedge a 45ms read"
  );
  drives_a[0].get_delay_ms.set(0);

  // Write tail window isolation: single 40ms drive in fast Pool B returns at ~15ms (< 32ms),
  // rather than Pool A's 70ms write tail window.
  drives_b[5].put_delay_ms.set(40);
  let k_wb_tail = ObjKey::parse("mp/wb-tail").unwrap();
  let t_w = Instant::now();
  cluster
    .put_ec_in_tier(
      &k_wb_tail,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
      "fast",
    )
    .await
    .unwrap();
  assert!(
    t_w.elapsed() < Duration::from_millis(32),
    "Pool B write stalled {:?}; Pool A slow drives raised Pool B write tail window",
    t_w.elapsed()
  );
  cluster.drain_write_tails().await;
}

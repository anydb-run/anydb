//! Verifies that `PoolCluster::put` falls back to probing online `CircuitOpen` drives
//! instead of failing `WriteQuorumFailed` when skipping them would leave `< write_quorum` drives.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveHealth, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::time::sleep;

#[derive(Clone)]
struct SlowWriteDrive {
  inner: MemObjStore,
  put_delay_ms: Rc<Cell<u64>>,
  put_cnt: Rc<Cell<usize>>,
}

impl SlowWriteDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      put_delay_ms: Rc::new(Cell::new(0)),
      put_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for SlowWriteDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.put_cnt.set(self.put_cnt.get() + 1);
    let ms = self.put_delay_ms.get();
    if ms > 0 {
      sleep(Duration::from_millis(ms)).await;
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

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn make_4_plus_2_cluster() -> (
  PoolCluster<SlowWriteDrive, MemObjStore>,
  Vec<SlowWriteDrive>,
) {
  let meta = MemObjStore::new();
  let drives: Vec<SlowWriteDrive> = (0..6).map(|_| SlowWriteDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("wcf-d{i}"), s.clone()))
    .collect();
  let pool_cfg = PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 256).unwrap(),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let cluster_cfg = ClusterCfg {
    health: HealthCfg {
      slow_threshold: Duration::from_millis(15),
      degraded_threshold: 2,
      trip_threshold: 3,
      cooldown: Duration::from_secs(30),
    },
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::with_meta_store(meta, cluster_cfg);
  let ticket = cluster.preflight_expand(pool_cfg).unwrap();
  cluster.commit_expand_persisted(ticket).await.unwrap();
  (cluster, drives)
}

#[hio::test]
async fn put_probes_online_circuit_open_drives_when_remaining_below_quorum() {
  let (cluster, drives) = make_4_plus_2_cluster().await;

  // Simulate 4 remote drives experiencing slow writes >= slow_threshold (15ms).
  for d in &drives[2..] {
    d.put_delay_ms.set(30);
  }
  for idx in 0..3 {
    let key = ObjKey::parse(&format!("wcf/trip-{idx}")).unwrap();
    let payload = vec![0x10_u8 + idx as u8; 1024];
    cluster
      .put_ec(&key, &payload, PutCond::if_absent())
      .await
      .unwrap();
  }

  for idx in 0..2 {
    assert_eq!(
      cluster.drive_health(&format!("wcf-d{idx}")),
      DriveHealth::Healthy
    );
  }
  for idx in 2..6 {
    assert_eq!(
      cluster.drive_health(&format!("wcf-d{idx}")),
      DriveHealth::CircuitOpen
    );
  }

  // Within cooldown, skipping 4 CircuitOpen drives would leave only 2 (< write_quorum 4).
  // Put must fall back to probing online CircuitOpen drives and succeed.
  let put_cnts_before: Vec<usize> = drives.iter().map(|d| d.put_cnt.get()).collect();
  let key4 = ObjKey::parse("wcf/fallback-while-slow").unwrap();
  let payload4 = vec![0x44_u8; 1024];
  cluster
    .put_ec(&key4, &payload4, PutCond::if_absent())
    .await
    .expect("put must probe online CircuitOpen drives instead of WriteQuorumFailed");
  for (idx, drive) in drives.iter().enumerate() {
    assert_eq!(
      drive.put_cnt.get(),
      put_cnts_before[idx] + 1,
      "drive wcf-d{idx} must be probed in write fallback"
    );
  }
  assert_eq!(
    cluster.head_ec(&key4).await.unwrap().size_byte,
    payload4.len() as u64
  );

  // Once latency normalizes, CircuitOpen moves to Returning and graduates to Healthy after 3 fast probes.
  for d in &drives[2..] {
    d.put_delay_ms.set(0);
  }
  let key5 = ObjKey::parse("wcf/recover-1").unwrap();
  let payload5 = vec![0x55_u8; 1024];
  cluster
    .put_ec(&key5, &payload5, PutCond::if_absent())
    .await
    .unwrap();
  for idx in 2..6 {
    assert_eq!(
      cluster.drive_health(&format!("wcf-d{idx}")),
      DriveHealth::Returning
    );
  }
  for step in 2..=3_u32 {
    let key_step = ObjKey::parse(&format!("wcf/recover-{step}")).unwrap();
    cluster
      .put_ec(&key_step, &payload5, PutCond::if_absent())
      .await
      .unwrap();
  }
  for idx in 0..6 {
    assert_eq!(
      cluster.drive_health(&format!("wcf-d{idx}")),
      DriveHealth::Healthy
    );
  }
  assert_eq!(cluster.get(&key4).await.unwrap().data, payload4);
  assert_eq!(cluster.get(&key5).await.unwrap().data, payload5);
}

#[hio::test]
async fn put_still_skips_circuit_open_when_quorum_remains_and_respects_offline() {
  let (cluster, drives) = make_4_plus_2_cluster().await;

  // Trip only 2 drives (d4, d5) -> 4 healthy drives remain (>= write_quorum 4).
  for d in &drives[4..] {
    d.put_delay_ms.set(30);
  }
  for idx in 0..3 {
    let key = ObjKey::parse(&format!("wcf/partial-{idx}")).unwrap();
    cluster
      .put_ec(&key, &vec![0x20_u8; 1024], PutCond::if_absent())
      .await
      .unwrap();
  }
  assert_eq!(cluster.drive_health("wcf-d4"), DriveHealth::CircuitOpen);
  assert_eq!(cluster.drive_health("wcf-d5"), DriveHealth::CircuitOpen);

  let d4_before = drives[4].put_cnt.get();
  let d5_before = drives[5].put_cnt.get();
  let key_ok = ObjKey::parse("wcf/partial-skip").unwrap();
  let payload_ok = vec![0x21_u8; 1024];
  cluster
    .put_ec(&key_ok, &payload_ok, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(drives[4].put_cnt.get(), d4_before);
  assert_eq!(drives[5].put_cnt.get(), d5_before);

  // Marking 3 drives offline leaves only 3 online (< write_quorum 4): offline drives are never probed.
  for idx in 3..6 {
    assert!(cluster.set_drive_online(&format!("wcf-d{idx}"), false));
  }
  let res = cluster
    .put_ec(
      &ObjKey::parse("wcf/offline-fail").unwrap(),
      &vec![0x22_u8; 1024],
      PutCond::if_absent(),
    )
    .await;
  assert!(matches!(
    res,
    Err(PoolErr::WriteQuorumFailed {
      needed: 4,
      succeeded: 3,
    })
  ));
}

#[hio::test]
async fn put_degraded_with_stalled_5s_drives_completes_within_tail_window_and_trips_stalled_drives()
{
  let (cluster, drives) = make_4_plus_2_cluster().await;
  // Simulate 2 stalled/unreachable drives (e.g. downed peer timing out after 5s).
  drives[4].put_delay_ms.set(5_000);
  drives[5].put_delay_ms.set(5_000);

  let payload: Vec<u8> = (0_usize..2048)
    .map(|i| ((i * 13 + 7) % 251) as u8)
    .collect();
  for round in 0..3_u32 {
    let key = ObjKey::parse(&format!("wcf/degraded-{round}")).unwrap();
    let t0 = Instant::now();
    let meta = cluster
      .put_ec(&key, &payload, PutCond::if_absent())
      .await
      .expect("4 healthy drives reach write quorum without waiting 5s for stalled parity");
    assert!(
      t0.elapsed() < Duration::from_millis(1_800),
      "degraded write took {:?}, stalled on hung drives",
      t0.elapsed()
    );
    assert_eq!(meta.size_byte, payload.len() as u64);
    assert_eq!(cluster.get(&key).await.unwrap().data, payload);
  }

  // Bounded async tail tasks finish at hard tail timeout and trip stalled drives after trip_threshold (3).
  cluster.drain_write_tails().await;
  assert_eq!(cluster.drive_health("wcf-d4"), DriveHealth::CircuitOpen);
  assert_eq!(cluster.drive_health("wcf-d5"), DriveHealth::CircuitOpen);

  // Subsequent write skips the tripped stalled drives immediately (< 50ms) and still succeeds.
  let d4_puts = drives[4].put_cnt.get();
  let d5_puts = drives[5].put_cnt.get();
  let t1 = Instant::now();
  let key4 = ObjKey::parse("wcf/degraded-after-trip").unwrap();
  cluster
    .put_ec(&key4, &payload, PutCond::if_absent())
    .await
    .unwrap();
  assert!(t1.elapsed() < Duration::from_millis(100));
  assert_eq!(drives[4].put_cnt.get(), d4_puts);
  assert_eq!(drives[5].put_cnt.get(), d5_puts);
  assert_eq!(cluster.get(&key4).await.unwrap().data, payload);
}

#[hio::test]
async fn put_aborts_immediately_when_remaining_drives_cannot_reach_quorum() {
  let (cluster, drives) = make_4_plus_2_cluster().await;
  // With only 2 online drives (one fast, one stalled 5s) vs write_quorum 4, abort immediately.
  for idx in 2..6 {
    assert!(cluster.set_drive_online(&format!("wcf-d{idx}"), false));
  }
  drives[1].put_delay_ms.set(5_000);
  let t0 = Instant::now();
  let res = cluster
    .put_ec(
      &ObjKey::parse("wcf/impossible-fast").unwrap(),
      b"impossible",
      PutCond::if_absent(),
    )
    .await;
  assert!(
    t0.elapsed() < Duration::from_millis(1_800),
    "impossible quorum waited {:?} instead of bounding 5s stall by adaptive write tail window",
    t0.elapsed()
  );
  assert!(matches!(
    res,
    Err(PoolErr::WriteQuorumFailed { needed: 4, .. })
  ));
}

#[hio::test]
async fn wan_250ms_burst_lands_all_6_shards_without_false_circuit_trip() {
  let meta = MemObjStore::new();
  let drives: Vec<SlowWriteDrive> = (0..6).map(|_| SlowWriteDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("wan-d{i}"), s.clone()))
    .collect();
  let pool_cfg = PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 256).unwrap(),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let cluster = PoolCluster::with_meta_store(
    meta,
    ClusterCfg {
      health: HealthCfg {
        slow_threshold: Duration::from_millis(300),
        degraded_threshold: 2,
        trip_threshold: 3,
        cooldown: Duration::from_secs(30),
      },
      ..ClusterCfg::default()
    },
  );
  let ticket = cluster.preflight_expand(pool_cfg).unwrap();
  cluster.commit_expand_persisted(ticket).await.unwrap();

  // Simulate WAN fsync bursts (250ms < 300ms slow_threshold, < hard tail ceiling).
  drives[4].put_delay_ms.set(250);
  drives[5].put_delay_ms.set(250);

  for round in 0..4_u32 {
    let key = ObjKey::parse(&format!("wcf/wan-burst-{round}")).unwrap();
    let payload: Vec<u8> = (0_usize..1536)
      .map(|i| ((i * 19 + round as usize * 7) % 251) as u8)
      .collect();
    cluster
      .put_ec(&key, &payload, PutCond::if_absent())
      .await
      .unwrap();
    assert_eq!(cluster.get(&key).await.unwrap().data, payload);
  }
  cluster.drain_write_tails().await;

  for (idx, d) in drives.iter().enumerate() {
    assert_eq!(
      cluster.drive_health(&format!("wan-d{idx}")),
      DriveHealth::Healthy,
      "250ms WAN write within tail window must not false-trip wan-d{idx}"
    );
    let page = d
      .inner
      .list_page(&ListPageReq::prefix("", 64))
      .await
      .unwrap();
    assert_eq!(
      page.item_li.len(),
      4,
      "wan-d{idx} must retain all 4 shards instead of dropping tail writes"
    );
  }
}

#[hio::test]
async fn read_falls_back_to_circuit_open_drives_when_active_drives_lack_shards() {
  let (cluster, drives) = make_4_plus_2_cluster().await;
  let key1 = ObjKey::parse("wcf/read-fallback-get").unwrap();
  let key2 = ObjKey::parse("wcf/read-fallback-range").unwrap();
  let payload1: Vec<u8> = (0_usize..2048)
    .map(|i| ((i * 11 + 3) % 251) as u8)
    .collect();
  let payload2: Vec<u8> = (0_usize..2048)
    .map(|i| ((i * 17 + 5) % 251) as u8)
    .collect();
  cluster
    .put_ec(&key1, &payload1, PutCond::if_absent())
    .await
    .unwrap();
  cluster
    .put_ec(&key2, &payload2, PutCond::if_absent())
    .await
    .unwrap();

  // Delete both objects' shards from d3 to simulate under-written/missing shards on an active drive.
  let d3_entries = drives[3]
    .inner
    .list_page(&ListPageReq::prefix("", 64))
    .await
    .unwrap()
    .item_li;
  assert_eq!(d3_entries.len(), 2);
  for e in d3_entries {
    assert!(
      drives[3]
        .inner
        .delete(&e.key, DeleteCond::any())
        .await
        .unwrap()
    );
  }

  // Trip d4 and d5 into CircuitOpen while leaving d0..d3 Healthy (4 >= k).
  drives[4].put_delay_ms.set(30);
  drives[5].put_delay_ms.set(30);
  for round in 0..3_u32 {
    let k = ObjKey::parse(&format!("wcf/trip-for-read-{round}")).unwrap();
    cluster
      .put_ec(&k, b"trip-slow", PutCond::if_absent())
      .await
      .unwrap();
  }
  cluster.drain_write_tails().await;
  drives[4].put_delay_ms.set(0);
  drives[5].put_delay_ms.set(0);
  assert_eq!(cluster.drive_health("wcf-d4"), DriveHealth::CircuitOpen);
  assert_eq!(cluster.drive_health("wcf-d5"), DriveHealth::CircuitOpen);

  // Active d0..d3 only hold 3 shards (< k=4) because d3's shard is missing;
  // get must fall back to probing online CircuitOpen drives (d4/d5) rather than TooManyMissing.
  assert_eq!(cluster.get(&key1).await.unwrap().data, payload1);

  // Re-trip d4/d5, then verify range_read also falls back onto online CircuitOpen drives.
  drives[4].put_delay_ms.set(30);
  drives[5].put_delay_ms.set(30);
  for round in 0..3_u32 {
    let k = ObjKey::parse(&format!("wcf/trip-for-range-{round}")).unwrap();
    cluster
      .put_ec(&k, b"trip-slow", PutCond::if_absent())
      .await
      .unwrap();
  }
  cluster.drain_write_tails().await;
  drives[4].put_delay_ms.set(0);
  drives[5].put_delay_ms.set(0);
  assert_eq!(cluster.drive_health("wcf-d4"), DriveHealth::CircuitOpen);
  assert_eq!(cluster.drive_health("wcf-d5"), DriveHealth::CircuitOpen);
  let slice = cluster
    .range_read(&key2, RangeSpec { off: 128, len: 640 })
    .await
    .unwrap();
  assert_eq!(slice, payload2[128..768]);

  // Also test active_cnt < k (trip d3, d4, d5 so only d0..d2 = 3 < k=4 are Healthy).
  for d in &drives[3..6] {
    d.put_delay_ms.set(30);
  }
  for round in 0..3_u32 {
    let k = ObjKey::parse(&format!("wcf/trip-three-{round}")).unwrap();
    cluster
      .put_ec(&k, b"trip-three", PutCond::if_absent())
      .await
      .unwrap();
  }
  cluster.drain_write_tails().await;
  for d in &drives[3..6] {
    d.put_delay_ms.set(0);
  }
  assert_eq!(cluster.drive_health("wcf-d3"), DriveHealth::CircuitOpen);
  assert_eq!(cluster.drive_health("wcf-d4"), DriveHealth::CircuitOpen);
  assert_eq!(cluster.drive_health("wcf-d5"), DriveHealth::CircuitOpen);
  assert_eq!(cluster.get(&key2).await.unwrap().data, payload2);
}

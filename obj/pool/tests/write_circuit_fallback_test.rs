//! Verifies that `PoolCluster::put` falls back to probing online `CircuitOpen` drives
//! instead of failing `WriteQuorumFailed` when skipping them would leave `< write_quorum` drives.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DriveHealth, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_4_plus_2_cluster() -> (PoolCluster<SlowWriteDrive, MemObjStore>, Vec<SlowWriteDrive>) {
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
  cluster.commit_expand(ticket).unwrap();
  (cluster, drives)
}

#[hio::test]
async fn put_probes_online_circuit_open_drives_when_remaining_below_quorum() {
  let (cluster, drives) = make_4_plus_2_cluster();

  // Simulate 4 remote drives experiencing slow writes >= slow_threshold (15ms).
  for d in &drives[2..] {
    d.put_delay_ms.set(30);
  }
  for idx in 0..3 {
    let key = ObjKey::parse(&format!("wcf/trip-{idx}")).unwrap();
    let payload = vec![0x10_u8 + idx as u8; 1024];
    cluster
      .put(&key, &payload, PutCond::if_absent())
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
    .put(&key4, &payload4, PutCond::if_absent())
    .await
    .expect("put must probe online CircuitOpen drives instead of WriteQuorumFailed");
  for (idx, drive) in drives.iter().enumerate() {
    assert_eq!(
      drive.put_cnt.get(),
      put_cnts_before[idx] + 1,
      "drive wcf-d{idx} must be probed in write fallback"
    );
  }
  assert_eq!(cluster.head_ec(&key4).await.unwrap().size_byte, payload4.len() as u64);

  // Once latency normalizes, probing restores CircuitOpen drives back to Healthy.
  for d in &drives[2..] {
    d.put_delay_ms.set(0);
  }
  let key5 = ObjKey::parse("wcf/recover").unwrap();
  let payload5 = vec![0x55_u8; 1024];
  cluster
    .put(&key5, &payload5, PutCond::if_absent())
    .await
    .unwrap();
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
  let (cluster, drives) = make_4_plus_2_cluster();

  // Trip only 2 drives (d4, d5) -> 4 healthy drives remain (>= write_quorum 4).
  for d in &drives[4..] {
    d.put_delay_ms.set(30);
  }
  for idx in 0..3 {
    let key = ObjKey::parse(&format!("wcf/partial-{idx}")).unwrap();
    cluster
      .put(&key, &vec![0x20_u8; 1024], PutCond::if_absent())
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
    .put(&key_ok, &payload_ok, PutCond::if_absent())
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
async fn put_degraded_with_stalled_5s_drives_completes_within_tail_window_and_trips_stalled_drives() {
  let (cluster, drives) = make_4_plus_2_cluster();
  // Simulate 2 stalled/unreachable drives (e.g. downed peer timing out after 5s).
  drives[4].put_delay_ms.set(5_000);
  drives[5].put_delay_ms.set(5_000);

  let payload: Vec<u8> = (0_usize..2048).map(|i| ((i * 13 + 7) % 251) as u8).collect();
  for round in 0..3_u32 {
    let key = ObjKey::parse(&format!("wcf/degraded-{round}")).unwrap();
    let t0 = Instant::now();
    let meta = cluster
      .put(&key, &payload, PutCond::if_absent())
      .await
      .expect("4 healthy drives reach write quorum without waiting 5s for stalled parity");
    assert!(
      t0.elapsed() < Duration::from_millis(800),
      "degraded write took {:?}, stalled on hung drives",
      t0.elapsed()
    );
    assert_eq!(meta.size_byte, payload.len() as u64);
    assert_eq!(cluster.get(&key).await.unwrap().data, payload);
  }

  // Tail timeout recorded drive errors and tripped stalled drives after trip_threshold (3).
  assert_eq!(cluster.drive_health("wcf-d4"), DriveHealth::CircuitOpen);
  assert_eq!(cluster.drive_health("wcf-d5"), DriveHealth::CircuitOpen);

  // Subsequent write skips the tripped stalled drives immediately (< 50ms) and still succeeds.
  let d4_puts = drives[4].put_cnt.get();
  let d5_puts = drives[5].put_cnt.get();
  let t1 = Instant::now();
  let key4 = ObjKey::parse("wcf/degraded-after-trip").unwrap();
  cluster
    .put(&key4, &payload, PutCond::if_absent())
    .await
    .unwrap();
  assert!(t1.elapsed() < Duration::from_millis(100));
  assert_eq!(drives[4].put_cnt.get(), d4_puts);
  assert_eq!(drives[5].put_cnt.get(), d5_puts);
  assert_eq!(cluster.get(&key4).await.unwrap().data, payload);
}

#[hio::test]
async fn put_aborts_immediately_when_remaining_drives_cannot_reach_quorum() {
  let (cluster, drives) = make_4_plus_2_cluster();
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
    t0.elapsed() < Duration::from_millis(500),
    "impossible quorum waited {:?}",
    t0.elapsed()
  );
  assert!(matches!(
    res,
    Err(PoolErr::WriteQuorumFailed { needed: 4, .. })
  ));
}

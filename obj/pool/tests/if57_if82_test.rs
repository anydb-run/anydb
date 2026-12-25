//! IF57 & IF82 acceptance suite for `PoolCluster`: atomic `ObjData` reads without
//! double-read `head + get`, zero unlaunched shard requests, and bounded concurrent slots.

use std::{
  cell::{Cell, RefCell},
  future::poll_fn,
  rc::Rc,
  task::Poll,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DriveHealth, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster, PutEcOpts,
};
use anydb_spi_obj::{
  Checksum, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use hio::time::sleep;

async fn yield_once() {
  let mut yielded = false;
  poll_fn(|cx| {
    if yielded {
      Poll::Ready(())
    } else {
      yielded = true;
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  })
  .await;
}

type CallbackSlot = Rc<RefCell<Option<Box<dyn FnMut()>>>>;

#[derive(Clone)]
struct HookMeta {
  inner: MemObjStore,
  head_calls: Rc<Cell<usize>>,
  on_entry_get: CallbackSlot,
}

impl HookMeta {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      head_calls: Rc::new(Cell::new(0)),
      on_entry_get: Rc::new(RefCell::new(None)),
    }
  }
}

impl ObjStore for HookMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("sys/pool/obj/") {
      let cb = self.on_entry_get.borrow_mut().take();
      if let Some(mut f) = cb {
        f();
      }
      yield_once().await;
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.head_calls.set(self.head_calls.get() + 1);
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone)]
struct TrackedDrive {
  inner: MemObjStore,
  get_cnt: Rc<Cell<usize>>,
  range_cnt: Rc<Cell<usize>>,
  inflight: Rc<Cell<usize>>,
  peak_inflight: Rc<Cell<usize>>,
  delay_ms: Rc<Cell<u64>>,
  fail_reads: Rc<Cell<bool>>,
}

impl TrackedDrive {
  fn new(inflight: Rc<Cell<usize>>, peak_inflight: Rc<Cell<usize>>) -> Self {
    Self {
      inner: MemObjStore::new(),
      get_cnt: Rc::new(Cell::new(0)),
      range_cnt: Rc::new(Cell::new(0)),
      inflight,
      peak_inflight,
      delay_ms: Rc::new(Cell::new(0)),
      fail_reads: Rc::new(Cell::new(false)),
    }
  }

  fn enter(&self) -> InflightGuard {
    let cur = self.inflight.get() + 1;
    self.inflight.set(cur);
    if cur > self.peak_inflight.get() {
      self.peak_inflight.set(cur);
    }
    InflightGuard(Rc::clone(&self.inflight))
  }
}

struct InflightGuard(Rc<Cell<usize>>);

impl Drop for InflightGuard {
  fn drop(&mut self) {
    self.0.set(self.0.get().saturating_sub(1));
  }
}

impl ObjStore for TrackedDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let _guard = self.enter();
    self.get_cnt.set(self.get_cnt.get() + 1);
    let ms = self.delay_ms.get();
    if ms > 0 {
      sleep(Duration::from_millis(ms)).await;
    }
    if self.fail_reads.get() {
      return Err(ObjErr::Backend("drive read failure".into()));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let _guard = self.enter();
    self.range_cnt.set(self.range_cnt.get() + 1);
    let ms = self.delay_ms.get();
    if ms > 0 {
      sleep(Duration::from_millis(ms)).await;
    }
    if self.fail_reads.get() {
      return Err(ObjErr::Backend("drive range failure".into()));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

struct TrackedPool {
  cluster: PoolCluster<TrackedDrive, HookMeta>,
  drives: Vec<TrackedDrive>,
  peak_inflight: Rc<Cell<usize>>,
}

fn make_tracked_pool() -> TrackedPool {
  let meta = HookMeta::new();
  let inflight = Rc::new(Cell::new(0));
  let peak_inflight = Rc::new(Cell::new(0));
  let drives: Vec<TrackedDrive> = (0..6)
    .map(|_| TrackedDrive::new(Rc::clone(&inflight), Rc::clone(&peak_inflight)))
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("if82-d{i}"), s.clone()))
    .collect();
  let cfg = PoolCfg::new(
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
      slow_threshold: Duration::from_millis(12),
      degraded_threshold: 2,
      trip_threshold: 3,
      cooldown: Duration::from_secs(30),
    },
    read_timeout: Duration::from_millis(80),
    hedge_delay: Some(Duration::from_millis(12)),
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::with_meta_store(meta, cluster_cfg);
  let ticket = cluster.preflight_expand(cfg).unwrap();
  cluster.commit_expand(ticket).unwrap();
  TrackedPool {
    cluster,
    drives,
    peak_inflight,
  }
}

#[hio::test]
async fn if57_pool_atomic_get_zero_meta_head_calls_and_no_version_mixing_100_rounds() {
  let meta = HookMeta::new();
  let inflight = Rc::new(Cell::new(0));
  let peak_inflight = Rc::new(Cell::new(0));
  let drives: Vec<TrackedDrive> = (0..6)
    .map(|_| TrackedDrive::new(Rc::clone(&inflight), Rc::clone(&peak_inflight)))
    .collect();
  let pool = PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 256).unwrap(),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li: drives
        .iter()
        .enumerate()
        .map(|(i, s)| DriveSpec::new(format!("if57-d{i}"), s.clone()))
        .collect(),
    }],
  );
  let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool])
    .await
    .unwrap();
  let key = ObjKey::parse("if57/pool-atomic").unwrap();
  let same_payload = vec![0x5Au8; 640];

  for round in 0..100_u32 {
    let mode = round % 3;
    let payload_a = if mode == 2 {
      same_payload.clone()
    } else {
      vec![(round & 0xff) as u8; 512 + (round as usize % 128)]
    };
    let payload_b = if mode == 2 {
      same_payload.clone()
    } else {
      vec![((round + 17) & 0xff) as u8; 768 + (round as usize % 64)]
    };

    let ma = cluster
      .put(&key, &payload_a, PutCond::overwrite())
      .await
      .unwrap();

    // Verify load_latest_entry_with_meta_ver inside put_ec_cas issues zero meta.head calls.
    let head_before_cas = meta.head_calls.get();
    let ma2 = cluster
      .put_ec_cas(
        &key,
        &payload_a,
        PutEcOpts {
          cond: PutCond::if_version(ma.version),
          checksum: Checksum::crc32c(&payload_a),
          tier: None,
        },
      )
      .await
      .unwrap();
    assert_eq!(
      meta.head_calls.get(),
      head_before_cas,
      "put_ec_cas must not split head + get on meta_store"
    );

    // Switch generation while get() yields after reading entry.
    let bg_cluster = cluster.clone();
    let bg_key = key.clone();
    let bg_bytes = payload_b.clone();
    let next_meta = Rc::new(RefCell::new(None::<ObjMeta>));
    let nm_clone = Rc::clone(&next_meta);
    *meta.on_entry_get.borrow_mut() = Some(Box::new(move || {
      let c = bg_cluster.clone();
      let k = bg_key.clone();
      let b = bg_bytes.clone();
      let nm = Rc::clone(&nm_clone);
      hio::spawn_local(async move {
        if mode == 1 {
          let _ = c.delete(&k).await;
        }
        if let Ok(m) = c.put(&k, &b, PutCond::overwrite()).await {
          *nm.borrow_mut() = Some(m);
        }
      });
    }));

    let head_before_get = meta.head_calls.get();
    let got = cluster.get(&key).await.unwrap();
    assert_eq!(
      meta.head_calls.get(),
      head_before_get,
      "ObjStore::get must not call meta.head"
    );
    assert_eq!(got.meta.size_byte, got.data.len() as u64);
    assert_eq!(
      got.meta.checksum,
      Checksum::compute(got.meta.checksum.alg, &got.data)
    );

    if got.meta.version == ma2.version {
      assert_eq!(got.data, payload_a);
      assert_eq!(got.meta.etag, ma2.etag);
    } else if let Some(mb) = next_meta.borrow().as_ref() {
      assert_eq!(got.meta.version, mb.version);
      assert_eq!(got.data, payload_b);
      assert_eq!(got.meta.etag, mb.etag);
    } else {
      panic!("unexpected version {} in round {round}", got.meta.version);
    }
  }
}

#[hio::test]
async fn if82_zero_unlaunched_parity_bounded_slots_slow_and_failed_drive() {
  let TrackedPool {
    cluster,
    drives,
    peak_inflight,
  } = make_tracked_pool();
  let key = ObjKey::parse("if82/blob").unwrap();
  // Spans multiple 256-byte stripes on 4+2.
  let payload: Vec<u8> = (0_usize..1024)
    .map(|i| ((i * 37 + 11) & 0xff) as u8)
    .collect();
  cluster
    .put(&key, &payload, PutCond::if_absent())
    .await
    .unwrap();

  // 1. Healthy 4+2 full get: parity drives d4, d5 must never be requested (0 unlaunched calls).
  peak_inflight.set(0);
  let got = cluster.get(&key).await.unwrap();
  assert_eq!(got.data, payload);
  assert!(peak_inflight.get() <= 4);
  for d in &drives[..4] {
    assert_eq!(d.get_cnt.get(), 1);
  }
  for d in &drives[4..] {
    assert_eq!(
      d.get_cnt.get(),
      0,
      "unlaunched parity drive must receive 0 requests"
    );
  }

  // 2. Cross-stripe range read across stripes 0..2: parity drives receive 0 range requests.
  let range = RangeSpec { off: 100, len: 300 };
  let slice = cluster.range_read(&key, range).await.unwrap();
  assert_eq!(slice, payload[100..400]);
  for d in &drives[4..] {
    assert_eq!(d.range_cnt.get(), 0);
  }

  // 3. One failed drive + one slow drive -> reconstructs cleanly within bounded slots and updates health.
  drives[1].fail_reads.set(true);
  drives[0].delay_ms.set(40);
  for round in 0..3 {
    let g = cluster.get(&key).await.unwrap();
    assert_eq!(g.data, payload, "round {round} byte mismatch");
    assert!(peak_inflight.get() <= 6);
  }
  assert_eq!(cluster.drive_health("if82-d1"), DriveHealth::CircuitOpen);
  assert_eq!(cluster.drive_health("if82-d0"), DriveHealth::CircuitOpen);

  // Cross-stripe range read with both d0 and d1 circuit-open reconstructs via d2, d3, d4, d5.
  let d0_range_before = drives[0].range_cnt.get();
  let d1_range_before = drives[1].range_cnt.get();
  let rebuilt_slice = cluster
    .range_read(&key, RangeSpec { off: 180, len: 220 })
    .await
    .unwrap();
  assert_eq!(rebuilt_slice, payload[180..400]);
  assert_eq!(drives[0].range_cnt.get(), d0_range_before);
  assert_eq!(drives[1].range_cnt.get(), d1_range_before);
}

//! O08 acceptance tests: concurrent bounded-window stripe healing, generation deduplication,
//! resumable cursor/stream migration, foreground yielding, budget error enforcement, and
//! online pool decommissioning (`Draining -> Rebalance -> Verify Zero -> Decommissioned`).

use core::future::Future;
use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::{EcCodec, EcProfile};
use anydb_obj_heal::{
  BitrotHealer, ConditionalDeleteStore, HealCfg, HealDeduplicator, HealErr, PoolRebalancer,
  PoolTopologyDrain, RebalanceCfg, RebalanceCheckpoint, SeenGenerations, StoreLocatorSwitch,
  WindowHealCfg, WindowHealReq,
};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;

#[derive(Clone)]
struct MemCondStore {
  inner: MemObjStore,
}

impl MemCondStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
    }
  }
}

impl ObjStore for MemCondStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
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

impl ObjStreamStore for MemCondStore {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ConditionalDeleteStore for MemCondStore {
  async fn delete_if_match(&self, key: &ObjKey, expected: &ObjMeta) -> ObjResult<bool> {
    let cur = match self.inner.head(key).await {
      Ok(m) => m,
      Err(ObjErr::NotFound) => return Ok(false),
      Err(err) => return Err(err),
    };
    if cur.version != expected.version
      || cur.epoch != expected.epoch
      || cur.etag != expected.etag
      || cur.checksum != expected.checksum
      || cur.size_byte != expected.size_byte
    {
      return Ok(false);
    }
    self.inner.delete(key).await
  }
}

struct MockTopology {
  draining: Cell<bool>,
  decommissioned: Cell<bool>,
}

impl MockTopology {
  fn new() -> Self {
    Self {
      draining: Cell::new(false),
      decommissioned: Cell::new(false),
    }
  }
}

impl PoolTopologyDrain for MockTopology {
  async fn enter_draining(&self) -> anydb_obj_heal::HealResult<()> {
    self.draining.set(true);
    Ok(())
  }

  async fn complete_decommission(&self) -> anydb_obj_heal::HealResult<()> {
    assert!(self.draining.get());
    self.decommissioned.set(true);
    Ok(())
  }
}

#[derive(Clone)]
struct InflightTrackDrive {
  inner: MemObjStore,
  cur_inflight: Rc<Cell<usize>>,
  max_inflight: Rc<Cell<usize>>,
}

impl InflightTrackDrive {
  fn new(cur_inflight: Rc<Cell<usize>>, max_inflight: Rc<Cell<usize>>) -> Self {
    Self {
      inner: MemObjStore::new(),
      cur_inflight,
      max_inflight,
    }
  }
}

impl ObjStore for InflightTrackDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let cur = self.cur_inflight.get() + 1;
    self.cur_inflight.set(cur);
    if cur > self.max_inflight.get() {
      self.max_inflight.set(cur);
    }
    hio::yield_now().await;
    let res = self.inner.range_read(key, range).await;
    self.cur_inflight.set(self.cur_inflight.get() - 1);
    res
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

#[hio::test]
async fn o08_windowed_heal_respects_inflight_window_dedup_and_budget() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let payload: Vec<u8> = (0_usize..8192).map(|i| (i % 251) as u8).collect();
  let shards = codec.encode(&payload).unwrap();

  let cur_inflight = Rc::new(Cell::new(0));
  let max_inflight = Rc::new(Cell::new(0));
  let drives: Vec<InflightTrackDrive> = (0..6)
    .map(|_| InflightTrackDrive::new(Rc::clone(&cur_inflight), Rc::clone(&max_inflight)))
    .collect();
  let keys: Vec<ObjKey> = (0..6)
    .map(|i| ObjKey::parse(&format!("o08/win/s{i}")).unwrap())
    .collect();
  for i in 0..6 {
    drives[i]
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  // Drop shard 2 to simulate a lost drive.
  drives[2].delete(&keys[2]).await.unwrap();

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 2,
    max_byte_per_pass: 1024,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    generation: 7,
    resume_shard_off: 0,
  };

  // Pass 1 pauses cleanly when byte budget (1024 B = 2 windows of 512 B) is reached.
  let s1 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(max_inflight.get() <= 2, "inflight exceeded window 2: {}", max_inflight.get());
  assert!(s1.paused_for_budget);
  assert_eq!(s1.rebuilt_shard, 2);
  assert_eq!(s1.bytes_rebuilt, 1024);

  // Repeating same generation while cached deduplicates to 0 work.
  let dup = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(dup.deduplicated);

  // Next generation resumes from `resume_shard_off` and finishes remaining windows.
  req.generation = 8;
  let s2 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(!s2.paused_for_budget);
  assert_eq!(s2.rebuilt_shard, 2);
  assert_eq!(req.resume_shard_off, 2048);

  // Budget too small even for a single shard repair returns HealErr::BudgetExceeded.
  let tight_healer = BitrotHealer::new(
    EcCodec::new(profile).unwrap(),
    HealCfg {
      max_obj_per_pass: 1,
      max_byte_per_pass: 64,
    },
  );
  let err = tight_healer
    .heal_object(&drives, &keys, payload.len())
    .await
    .unwrap_err();
  assert!(matches!(err, HealErr::BudgetExceeded { .. }));
}

#[hio::test]
async fn o08_rebalance_budget_resumable_and_pool_decommission_closure() {
  let src = MemCondStore::new();
  let dst = MemCondStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());

  // 1. Oversized first object exceeds max_byte_per_pass -> explicit BudgetExceeded error.
  let k_big = ObjKey::parse("mig/big").unwrap();
  src
    .put(&k_big, &vec![0xaa; 2048], PutCond::if_absent())
    .await
    .unwrap();
  let tiny_reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 4,
    max_byte_per_pass: 512,
  });
  let err = tiny_reb
    .rebalance_prefix_checked(&src, &dst, &switch, "mig/")
    .await
    .unwrap_err();
  assert!(matches!(
    err,
    HealErr::BudgetExceeded {
      limit: 512,
      actual: 2048
    }
  ));
  assert_eq!(src.get(&k_big).await.unwrap().data.len(), 2048);

  // 2. Resumable streamed migration + online decommission across multiple batches.
  let mut expected = Vec::new();
  for i in 0..5_u32 {
    let k = ObjKey::parse(&format!("pool0/obj_{i:02}")).unwrap();
    let val: Vec<u8> = (0..12_000).map(|j| ((i as usize + j) % 251) as u8).collect();
    src.put(&k, &val, PutCond::if_absent()).await.unwrap();
    expected.push((k, val));
  }

  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 2,
    max_byte_per_pass: 16 * 1024,
  });
  let topo = MockTopology::new();
  let report = reb
    .decommission_pool(&src, &dst, &switch, &topo, "pool0/")
    .await
    .unwrap();
  assert!(topo.draining.get());
  assert!(topo.decommissioned.get());
  assert_eq!(report.remaining_objects, 0);
  assert_eq!(report.stats.migrated, 5);
  assert!(report.batches >= 3);

  for (k, val) in expected {
    assert!(matches!(src.head(&k).await, Err(ObjErr::NotFound)));
    assert_eq!(dst.get(&k).await.unwrap().data, val);
  }

  // Standalone checkpoint test with RebalanceCheckpoint::default().
  let mut ckpt = RebalanceCheckpoint::default();
  let s_empty = reb
    .rebalance_prefix_resumable(&src, &dst, &switch, "pool0/", &mut ckpt)
    .await
    .unwrap();
  assert!(ckpt.completed);
  assert_eq!(s_empty.migrated, 0);
}

#[test]
fn o08_seen_generations_stays_bounded_under_100k_inserts() {
  let mut bounded = SeenGenerations::with_capacity(64);
  for i in 0..1000_u64 {
    assert!(bounded.insert((format!("k/{i:04}").into_boxed_str(), i)));
  }
  assert_eq!(bounded.len(), 64);
  assert!(!bounded.contains(&(Box::from("k/0000"), 0)));
  assert!(bounded.contains(&(Box::from("k/0999"), 999)));

  let mut ckpt = RebalanceCheckpoint::default();
  for i in 0..100_000_u64 {
    ckpt
      .seen_generations
      .insert((format!("p/{i:06}").into_boxed_str(), 1));
  }
  assert!(ckpt.seen_generations.len() <= 16_384);
}

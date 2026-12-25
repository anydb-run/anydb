use std::{
  cell::RefCell,
  env, fs,
  future::Future,
  mem,
  path::PathBuf,
  pin::Pin,
  process,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{
  BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CacheResult,
};
use anydb_spi_obj::{ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec};
use anydb_spi_type::{Epoch, ShardId};
use hio_buf::AlignedBuf;
use hio_cache::{AlwaysAdmit, BlockKind as HioBlockKind, HybridCfg, RegionCfg, WritePolicy};

fn temp_dir(tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("anydb-hybrid-cache-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  dir
}

struct GateState {
  open: bool,
  waker_li: Vec<Waker>,
}

struct GateWait {
  state: Rc<RefCell<GateState>>,
}

impl Future for GateWait {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let mut state = self.state.borrow_mut();
    if state.open {
      return Poll::Ready(());
    }
    state.waker_li.push(cx.waker().clone());
    Poll::Pending
  }
}

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  range_calls: Rc<RefCell<Vec<RangeSpec>>>,
  gate: Rc<RefCell<GateState>>,
}

impl CountingObjStore {
  fn new(inner: MemObjStore, initially_open: bool) -> Self {
    Self {
      inner,
      range_calls: Rc::new(RefCell::new(Vec::new())),
      gate: Rc::new(RefCell::new(GateState {
        open: initially_open,
        waker_li: Vec::new(),
      })),
    }
  }

  fn open_gate(&self) {
    let waker_li = {
      let mut g = self.gate.borrow_mut();
      g.open = true;
      mem::take(&mut g.waker_li)
    };
    for w in waker_li {
      w.wake();
    }
  }
}

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_calls.borrow_mut().push(range);
    GateWait {
      state: Rc::clone(&self.gate),
    }
    .await;
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(
    &self,
    req: &anydb_spi_obj::ListPageReq,
  ) -> ObjResult<anydb_spi_obj::ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

struct ObjBlockLoader {
  obj: CountingObjStore,
  obj_key: ObjKey,
}

impl BlockLoader for ObjBlockLoader {
  async fn load(&self, key: BlockKey) -> CacheResult<AlignedBuf> {
    let bytes = self
      .obj
      .range_read(
        &self.obj_key,
        RangeSpec {
          off: key.block_off,
          len: key.block_len,
        },
      )
      .await
      .map_err(|err| CacheErr::OriginUnavailable(err.to_string().into()))?;
    Ok(AlignedBuf::from_slice(&bytes))
  }
}

#[test]
fn singleflight_exact_range_read_disk_tier_and_bitrot_fallback() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("hybrid");
  rt.block_on(async {
    let obj_key = ObjKey::parse("sst/1/0001.asst").unwrap();
    let payload: Vec<u8> = (0_usize..65_536).map(|i| (i % 251) as u8).collect();
    let mem_obj = MemObjStore::new();
    mem_obj
      .put(&obj_key, &payload, PutCond::if_absent())
      .await
      .unwrap();

    // Keep gate closed initially so 4 concurrent fetches overlap deterministically.
    let counting = CountingObjStore::new(mem_obj, false);
    let loader = Rc::new(ObjBlockLoader {
      obj: counting.clone(),
      obj_key: obj_key.clone(),
    });
    let driver = hio::try_current_driver().expect("active hio driver");
    let disk = open_region_cache(
      driver,
      RegionCfg::new(&dir, 2, 16_384)
        .with_write_buf_byte(0)
        .with_direct(false),
    )
    .await
    .unwrap();
    let cfg = HybridCfg::new(8192).with_write_policy(WritePolicy::WriteThrough);
    let cache = HybridCache::with_cfg(cfg, disk, counting.clone(), AlwaysAdmit);

    let blk = BlockKey {
      shard: ShardId::new(1),
      sst_id: 1,
      block_off: 4096,
      block_len: 4096,
      kind: BlockKind::Data,
    };

    let c1 = cache.clone();
    let c2 = cache.clone();
    let c3 = cache.clone();
    let c4 = cache.clone();
    let l1 = Rc::clone(&loader);
    let l2 = Rc::clone(&loader);
    let l3 = Rc::clone(&loader);
    let l4 = Rc::clone(&loader);

    let t1 = hio::spawn_local(async move { c1.get_or_load(blk, &*l1, CacheHint::Normal).await });
    let t2 = hio::spawn_local(async move { c2.get_or_load(blk, &*l2, CacheHint::Normal).await });
    let t3 = hio::spawn_local(async move { c3.get_or_load(blk, &*l3, CacheHint::Normal).await });
    let t4 = hio::spawn_local(async move { c4.get_or_load(blk, &*l4, CacheHint::Normal).await });

    // Yield one tick so all 4 futures register into inflight, then release the gate.
    hio::yield_now().await;
    counting.open_gate();

    let expected = &payload[4096..8192];
    let b1 = t1.await.unwrap().unwrap();
    let b2 = t2.await.unwrap().unwrap();
    let b3 = t3.await.unwrap().unwrap();
    let b4 = t4.await.unwrap().unwrap();
    assert_eq!(&*b1, expected);
    assert_eq!(&*b2, expected);
    assert_eq!(&*b3, expected);
    assert_eq!(&*b4, expected);
    assert_eq!(b2.as_ptr(), b1.as_ptr());

    let s = cache.stats();
    assert_eq!(cache.stat().singleflight_join_cnt, 3);
    assert_eq!(s.mem_byte, 4096);
    assert_eq!(counting.range_calls.borrow().len(), 1);
    assert_eq!(
      counting.range_calls.borrow()[0],
      RangeSpec {
        off: 4096,
        len: 4096
      }
    );

    // Zero-copy memory hit serves without hitting disk or object store.
    let mem_hit = cache
      .get_or_load(blk, &*loader, CacheHint::Normal)
      .await
      .unwrap();
    assert_eq!(mem_hit.as_ptr(), b1.as_ptr());
    assert_eq!(cache.stats().mem_hit, 1);
    assert_eq!(counting.range_calls.borrow().len(), 1);

    // Directly wait for watermark drain instead of polling background flush counters.
    cache.try_drain_writes().await.unwrap();
    assert!(cache.stats().write_flushed >= 1);

    // Evict memory tier -> must hit local RegionCache and promote back to memory.
    cache.set_mem_max_byte(1);
    cache.set_mem_max_byte(8192);
    assert_eq!(
      &*cache
        .get_or_load(blk, &*loader, CacheHint::Normal)
        .await
        .unwrap(),
      expected
    );
    assert_eq!(cache.stats().disk_hit, 1);
    assert_eq!(counting.range_calls.borrow().len(), 1);

    // LowBypass skips cache insertion cleanly.
    let blk2 = BlockKey {
      shard: ShardId::new(1),
      sst_id: 1,
      block_off: 8192,
      block_len: 4096,
      kind: BlockKind::Data,
    };
    assert_eq!(
      &*cache
        .get_or_load(blk2, &*loader, CacheHint::LowBypass)
        .await
        .unwrap(),
      &payload[8192..12_288]
    );
    assert_eq!(cache.stats().bypass_cnt, 1);

    // Corrupt local region file and evict memory -> must record corrupt_cnt and heal via ObjStore.
    cache.set_mem_max_byte(1);
    cache.set_mem_max_byte(8192);
    let r0 = dir.join("region_0000.acache");
    let mut raw = fs::read(&r0).unwrap();
    let entry_off = raw
      .windows(4)
      .rposition(|w| w == b"ACCH")
      .expect("entry frame");
    let payload_off = entry_off + hio_cache::ENTRY_HDR_LEN + 29;
    raw[payload_off] ^= 0xaa;
    fs::write(&r0, raw).unwrap();

    assert_eq!(
      &*cache
        .get_or_load(blk, &*loader, CacheHint::Normal)
        .await
        .unwrap(),
      expected
    );
    assert_eq!(cache.stat().corrupt_cnt, 1);
    assert_eq!(counting.range_calls.borrow().len(), 3);
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tinylfu_admission_blocks_one_hit_scan_and_admits_hot_blocks() {
  use anydb_cache_hybrid::TinyLfuAdmission;
  use hio_cache::AdmissionPicker;

  let picker = TinyLfuAdmission::new(256);
  let base_key = |obj_id: u64| hio_cache::BlockKey {
    shard_id: 1,
    obj_id,
    block_off: 0,
    block_len: 4096,
    block_kind: HioBlockKind::Data,
  };
  // LowBypass is rejected immediately without entering sketch.
  assert!(!picker.admit(base_key(99), 4096, hio_cache::CacheHint::LowBypass));
  // MetaHigh is always admitted immediately.
  assert!(picker.admit(base_key(100), 4096, hio_cache::CacheHint::MetaHigh));
  // One-hit normal scan is rejected on first sight.
  for id in 1..=64_u64 {
    let key = base_key(id);
    picker.record_access(key);
    assert!(!picker.admit(key, 4096, hio_cache::CacheHint::Normal));
  }
  // Repeated hot block crosses min_freq and gets admitted.
  let hot = base_key(777);
  picker.record_access(hot);
  assert!(!picker.admit(hot, 4096, hio_cache::CacheHint::Normal));
  picker.record_access(hot);
  assert!(picker.admit(hot, 4096, hio_cache::CacheHint::Normal));
  assert!(picker.memory_bytes() > 0);
}

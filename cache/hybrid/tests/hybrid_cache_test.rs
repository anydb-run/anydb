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

use anydb_cache_disk::{RegionCache, RegionCfg};
use anydb_cache_hybrid::{BlockKey, BlockKind, HybridCache};
use anydb_obj_api::{Epoch, MemObjStore, ObjKey, ObjMeta, ObjResult, ObjStore, PutMode, RangeSpec};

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
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, mode).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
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

  async fn list_prefix(&self, prefix: &str, limit: usize) -> ObjResult<Vec<ObjMeta>> {
    self.inner.list_prefix(prefix, limit).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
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
      .put(&obj_key, &payload, PutMode::IfAbsent)
      .await
      .unwrap();

    // Keep gate closed initially so 4 concurrent fetches overlap deterministically.
    let counting = CountingObjStore::new(mem_obj, false);
    let disk = RegionCache::open(RegionCfg::new(&dir, 2, 16_384))
      .await
      .unwrap();
    let cache = HybridCache::new(8192, disk, counting.clone());

    let blk = BlockKey {
      shard_id: 1,
      sst_id: 1,
      block_off: 4096,
      block_len: 4096,
      block_kind: BlockKind::Data,
    };

    let c1 = cache.clone();
    let c2 = cache.clone();
    let c3 = cache.clone();
    let c4 = cache.clone();
    let k1 = obj_key.clone();
    let k2 = obj_key.clone();
    let k3 = obj_key.clone();
    let k4 = obj_key.clone();

    let t1 = hio::spawn_local(async move { c1.fetch_block(&k1, blk).await });
    let t2 = hio::spawn_local(async move { c2.fetch_block(&k2, blk).await });
    let t3 = hio::spawn_local(async move { c3.fetch_block(&k3, blk).await });
    let t4 = hio::spawn_local(async move { c4.fetch_block(&k4, blk).await });

    // Yield one tick so all 4 futures register into inflight, then release the gate.
    hio::yield_now().await;
    counting.open_gate();

    let expected = &payload[4096..8192];
    assert_eq!(t1.await.unwrap().unwrap(), expected);
    assert_eq!(t2.await.unwrap().unwrap(), expected);
    assert_eq!(t3.await.unwrap().unwrap(), expected);
    assert_eq!(t4.await.unwrap().unwrap(), expected);

    let s = cache.stats();
    assert_eq!(s.obj_fetch, 1);
    assert_eq!(s.coalesced_hit, 3);
    assert_eq!(counting.range_calls.borrow().len(), 1);
    assert_eq!(
      counting.range_calls.borrow()[0],
      RangeSpec {
        off: 4096,
        len: 4096
      }
    );

    // Memory hit serves without hitting disk or object store.
    assert_eq!(cache.fetch_block(&obj_key, blk).await.unwrap(), expected);
    assert_eq!(cache.stats().mem_hit, 1);
    assert_eq!(cache.stats().obj_fetch, 1);

    // Evict memory tier -> must hit local RegionCache and promote back to memory.
    cache.set_mem_max_byte(1);
    cache.set_mem_max_byte(8192);
    assert_eq!(cache.fetch_block(&obj_key, blk).await.unwrap(), expected);
    assert_eq!(cache.stats().disk_hit, 1);
    assert_eq!(cache.stats().obj_fetch, 1);

    // Corrupt local region file and evict memory -> must transparently fall back to ObjStore.
    cache.set_mem_max_byte(1);
    cache.set_mem_max_byte(8192);
    let r0 = dir.join("region_0000.acache");
    let mut raw = fs::read(&r0).unwrap();
    let tail = raw.len() - 1;
    raw[tail] ^= 0xaa;
    fs::write(&r0, raw).unwrap();

    assert_eq!(cache.fetch_block(&obj_key, blk).await.unwrap(), expected);
    assert_eq!(cache.stats().obj_fetch, 2);
  });
  let _ = fs::remove_dir_all(&dir);
}

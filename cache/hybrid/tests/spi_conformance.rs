mod common;
#[path = "spi_conformance/policy_tests.rs"]
mod policy_tests;

use core::{
  cell::{Cell, RefCell},
  pin::pin,
  task::{Context, Waker},
};
use std::{fs, path::Path, rc::Rc};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_mock_cache::{
  MockCacheCfg, MockHybridCache,
  conformance::{
    ConformanceWritePolicy, verify_block_cache, verify_block_cache_inflight_contract,
    verify_write_policy_put_contract,
  },
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheErr, CacheHint, CacheResult,
};
use common::{GateState, GateWait, make_key, temp_dir};
use hio_buf::AlignedBuf;
use hio_cache::RegionCfg;

pub(crate) fn region_cfg(dir: &Path, region_size: u64) -> RegionCfg {
  RegionCfg::new(dir, 2, region_size)
    .with_write_buf_byte(0)
    .with_direct(false)
}

#[test]
fn hybrid_cache_passes_spi_conformance() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("anydb-hybrid-spi", "conformance");
  rt.block_on(async {
    let driver = hio::try_current_driver().expect("active hio driver");
    let disk = open_region_cache(driver, region_cfg(&dir, 32_768))
      .await
      .unwrap();
    let cache = HybridCache::new(16_384, disk, MemObjStore::new());
    let key = make_key(1, 0, 4096);
    let payload: Vec<u8> = (0_usize..4096).map(|i| (i % 251) as u8).collect();
    verify_block_cache(&cache, key, &payload).await.unwrap();

    let k_a = make_key(2, 0, 4096);
    let k_b = make_key(2, 4096, 4096);
    let data_a = vec![0x1a_u8; 4096];
    let data_b = vec![0x2b_u8; 4096];
    let override_b = vec![0x3c_u8; 4096];
    verify_block_cache_inflight_contract(&cache, k_a, k_b, &data_a, &data_b, &override_b)
      .await
      .unwrap();

    let loader_pol = ScriptedLoader::new(data_a.clone());
    verify_write_policy_put_contract(
      &cache,
      &loader_pol,
      ConformanceWritePolicy::WriteOnEviction,
      make_key(10, 0, 4096),
      make_key(10, 4096, 4096),
      &data_a,
    )
    .await
    .unwrap();
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn hybrid_cache_spills_to_disk_and_honors_invalidate() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("anydb-hybrid-spi", "spill");
  rt.block_on(async {
    let driver = hio::try_current_driver().expect("active hio driver");
    let disk = open_region_cache(driver, region_cfg(&dir, 32_768))
      .await
      .unwrap();
    // Memory fits exactly one 4 KiB block, so the second put spills the first to RegionCache.
    let cache = HybridCache::new(4096, disk, MemObjStore::new());
    let k1 = make_key(1, 0, 4096);
    let k2 = make_key(1, 4096, 4096);
    let v1 = vec![0x11_u8; 4096];
    let v2 = vec![0x22_u8; 4096];

    assert_eq!(
      cache
        .put(k1, AlignedBuf::from_slice(&v1), CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Admit
    );
    assert_eq!(
      cache
        .put(k2, AlignedBuf::from_slice(&v2), CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Admit
    );
    cache.try_drain_writes().await.unwrap();
    assert!(cache.stat().evict_cnt >= 1);
    assert!(cache.stat().disk_byte >= 4096);

    // Spilled block k1 is served transparently from the disk tier.
    assert_eq!(cache.get(k1).await.unwrap().as_deref(), Some(v1.as_slice()));
    assert!(cache.invalidate(k1).unwrap());
    assert!(!cache.invalidate(k1).unwrap());
    assert!(cache.get(k1).await.unwrap().is_none());

    // Re-inserting k1 after invalidation stays visible.
    let v1_new = vec![0x33_u8; 4096];
    assert_eq!(
      cache
        .put(k1, AlignedBuf::from_slice(&v1_new), CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Admit
    );
    assert_eq!(
      cache.get(k1).await.unwrap().as_deref(),
      Some(v1_new.as_slice())
    );
  });
  let _ = fs::remove_dir_all(&dir);
}

pub(crate) struct ScriptedLoader {
  pub(crate) calls: Cell<u32>,
  pub(crate) payload: RefCell<Vec<u8>>,
  pub(crate) fail_next: Cell<bool>,
  gate: Rc<RefCell<GateState>>,
  gated_key: Cell<Option<BlockKey>>,
}

impl ScriptedLoader {
  pub(crate) fn new(payload: Vec<u8>) -> Self {
    Self {
      calls: Cell::new(0),
      payload: RefCell::new(payload),
      fail_next: Cell::new(false),
      gate: GateState::new(true),
      gated_key: Cell::new(None),
    }
  }

  pub(crate) fn close_gate_for(&self, key: BlockKey) {
    self.gated_key.set(Some(key));
    self.gate.borrow_mut().open = false;
  }

  pub(crate) fn open_gate(&self) {
    self.gated_key.set(None);
    GateState::open_all(&self.gate);
  }
}

impl BlockLoader for ScriptedLoader {
  async fn load(&self, key: BlockKey) -> CacheResult<AlignedBuf> {
    self.calls.set(self.calls.get() + 1);
    if self.gated_key.get() == Some(key) {
      GateWait {
        state: Rc::clone(&self.gate),
      }
      .await;
    } else {
      hio_exec::yield_now().await;
    }
    if self.fail_next.get() {
      self.fail_next.set(false);
      return Err(CacheErr::OriginUnavailable(
        "injected origin failure".into(),
      ));
    }
    Ok(AlignedBuf::from_slice(&self.payload.borrow()))
  }
}

async fn verify_if25_shared_singleflight<C: BlockCache + 'static>(cache: Rc<C>) {
  let k_a = make_key(101, 0, 4096);
  let k_b = make_key(102, 0, 4096);
  let v_old: Vec<u8> = (0_usize..4096).map(|i| (i % 199) as u8).collect();
  let v_new = vec![0x5b_u8; 4096];
  let loader = Rc::new(ScriptedLoader::new(v_old.clone()));

  // 1. 32 concurrent same-key misses coalesce to 1 origin load and share 0-copy Block ptr,
  //    while another key completes independently.
  loader.close_gate_for(k_a);
  let mut tasks = Vec::with_capacity(32);
  for _ in 0..32 {
    let c = Rc::clone(&cache);
    let l = Rc::clone(&loader);
    tasks.push(hio::spawn_local(async move {
      c.get_or_load(k_a, &*l, CacheHint::Normal).await
    }));
  }
  hio::yield_now().await;

  let indep = cache
    .get_or_load(k_b, &*loader, CacheHint::Normal)
    .await
    .unwrap();
  assert_eq!(&*indep, v_old.as_slice());

  loader.open_gate();
  let mut blocks = Vec::with_capacity(32);
  for t in tasks {
    blocks.push(t.await.unwrap().unwrap());
  }
  let base_ptr = blocks[0].as_ptr();
  for b in &blocks {
    assert_eq!(&**b, v_old.as_slice());
    assert_eq!(b.as_ptr(), base_ptr, "per-caller copy detected");
  }
  assert_eq!(loader.calls.get(), 2); // 1 for k_a + 1 for k_b
  assert_eq!(cache.stat().singleflight_join_cnt, 31);

  // 2. Leader cancellation releases follower cleanly; subsequent request completes.
  let k_cancel = make_key(103, 0, 4096);
  loader.close_gate_for(k_cancel);
  let follower_handle = {
    let handle = {
      let mut leader_fut = pin!(cache.get_or_load(k_cancel, &*loader, CacheHint::Normal));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(leader_fut.as_mut().poll(&mut cx).is_pending());

      let c_f = Rc::clone(&cache);
      let l_f = Rc::clone(&loader);
      let handle =
        hio::spawn_local(async move { c_f.get_or_load(k_cancel, &*l_f, CacheHint::Normal).await });
      hio::yield_now().await;
      handle
    };
    // `leader_fut` dropped while suspended inside `loader.load`; now open gate for follower.
    loader.open_gate();
    handle
  };
  let recovered = follower_handle.await.unwrap().unwrap();
  assert_eq!(&*recovered, v_old.as_slice());
  let again = cache
    .get_or_load(k_cancel, &*loader, CacheHint::Normal)
    .await
    .unwrap();
  assert_eq!(again.as_ptr(), recovered.as_ptr());

  // 3. Origin error is surfaced cleanly and subsequent retry succeeds.
  let k_err = make_key(104, 0, 4096);
  loader.fail_next.set(true);
  let err = cache
    .get_or_load(k_err, &*loader, CacheHint::Normal)
    .await
    .err()
    .expect("expected origin failure");
  assert!(matches!(err, CacheErr::OriginUnavailable(_)));
  assert!(cache.get(k_err).await.unwrap().is_none());
  let ok_after_err = cache
    .get_or_load(k_err, &*loader, CacheHint::Normal)
    .await
    .unwrap();
  assert_eq!(&*ok_after_err, v_old.as_slice());

  // 4. Invalidation while leader is in-flight prevents stale payload from reaching new callers or cache.
  let k_inv = make_key(105, 0, 4096);
  loader.close_gate_for(k_inv);
  let c_stale = Rc::clone(&cache);
  let l_stale = Rc::clone(&loader);
  let stale_task = hio::spawn_local(async move {
    c_stale
      .get_or_load(k_inv, &*l_stale, CacheHint::Normal)
      .await
  });
  hio::yield_now().await;

  let _ = cache.invalidate(k_inv).unwrap();
  *loader.payload.borrow_mut() = v_new.clone();
  loader.open_gate();

  let new_task = {
    let c_new = Rc::clone(&cache);
    let l_new = Rc::clone(&loader);
    hio::spawn_local(async move { c_new.get_or_load(k_inv, &*l_new, CacheHint::Normal).await })
  };
  let new_res = new_task.await.unwrap().unwrap();
  assert_eq!(&*new_res, v_new.as_slice());
  let _ = stale_task.await.unwrap();

  let post_hit = cache.get(k_inv).await.unwrap().unwrap();
  assert_eq!(&*post_hit, v_new.as_slice());
}

#[test]
fn if25_real_hybrid_and_mock_share_singleflight_contract() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("anydb-hybrid-spi", "if25");
  rt.block_on(async {
    let driver = hio::try_current_driver().expect("active hio driver");
    let disk = open_region_cache(driver, region_cfg(&dir, 64 * 1024))
      .await
      .unwrap();
    let real_cache = Rc::new(HybridCache::new(64 * 1024, disk, MemObjStore::new()));
    verify_if25_shared_singleflight(real_cache).await;

    let mock_cache = Rc::new(MockHybridCache::new(MockCacheCfg::default()));
    verify_if25_shared_singleflight(mock_cache).await;
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn os4_02_singleflight_preserves_structured_origin_unavailable_error() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("anydb-hybrid-spi", "os4-02-structured-err");
  rt.block_on(async {
    let driver = hio::try_current_driver().expect("active hio driver");
    let disk = open_region_cache(driver, region_cfg(&dir, 32_768))
      .await
      .unwrap();
    let cache = Rc::new(HybridCache::new(16_384, disk, MemObjStore::new()));
    let key = make_key(301, 0, 4096);
    let loader = Rc::new(ScriptedLoader::new(vec![0x11_u8; 4096]));
    loader.fail_next.set(true);
    loader.close_gate_for(key);

    let leader_started = Rc::new(Cell::new(false));
    let ls_flag = Rc::clone(&leader_started);
    let c1 = Rc::clone(&cache);
    let l1 = Rc::clone(&loader);
    let leader = hio::spawn_local(async move {
      ls_flag.set(true);
      c1.get_or_load(key, &*l1, CacheHint::Normal).await
    });
    while !leader_started.get() {
      hio::yield_now().await;
    }

    let follower_started = Rc::new(Cell::new(false));
    let fs_flag = Rc::clone(&follower_started);
    let c2 = Rc::clone(&cache);
    let l2 = Rc::clone(&loader);
    let follower = hio::spawn_local(async move {
      fs_flag.set(true);
      c2.get_or_load(key, &*l2, CacheHint::Normal).await
    });
    while !follower_started.get() {
      hio::yield_now().await;
    }
    hio::yield_now().await;
    assert_eq!(loader.calls.get(), 1, "before open_gate");
    assert_eq!(cache.tracked_flight_cnt(), 1, "before open_gate tracked");

    loader.open_gate();
    let r1 = leader.await.unwrap();
    let r2 = follower.await.unwrap();
    assert!(matches!(r1, Err(CacheErr::OriginUnavailable(_))));
    assert!(
      matches!(r2, Err(CacheErr::OriginUnavailable(_))),
      "coalesced follower must preserve structured CacheErr::OriginUnavailable, got {r2:?}"
    );
    assert_eq!(loader.calls.get(), 1);
  });
  let _ = fs::remove_dir_all(&dir);
}

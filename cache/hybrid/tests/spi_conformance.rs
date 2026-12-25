use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  env, fs, mem,
  path::{Path, PathBuf},
  process,
  rc::Rc,
};

use anydb_cache_hybrid::{HybridCache, TinyLfuAdmission, open_region_cache};
use anydb_mock_cache::{
  MockCacheCfg, MockHybridCache,
  conformance::{
    verify_block_cache, verify_block_cache_inflight_contract, verify_corrupt_fallback,
  },
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CacheResult,
};
use anydb_spi_type::ShardId;
use hio_buf::AlignedBuf;
use hio_cache::{
  AdmissionPicker, BlockKey as HioBlockKey, BlockKind as HioBlockKind, CacheHint as HioCacheHint,
  HybridCfg, RegionCfg, RejectAllAdmit, WritePolicy,
};

fn temp_dir(tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("anydb-hybrid-spi-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  dir
}

fn region_cfg(dir: &Path, region_size: u64) -> RegionCfg {
  RegionCfg::new(dir, 2, region_size)
    .with_write_buf_byte(0)
    .with_direct(false)
}

fn make_key(sst_id: u64, block_off: u64, block_len: u32) -> BlockKey {
  BlockKey {
    shard: ShardId::new(1),
    sst_id,
    block_off,
    block_len,
    kind: BlockKind::Data,
  }
}

#[test]
fn hybrid_cache_passes_spi_conformance() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("conformance");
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
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn hybrid_cache_spills_to_disk_and_honors_invalidate() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("spill");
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

#[test]
fn tinylfu_admission_implements_hio_picker() {
  let picker = TinyLfuAdmission::new(256);
  let bypass_key = HioBlockKey {
    shard_id: 1,
    obj_id: 10,
    block_off: 0,
    block_len: 4096,
    block_kind: HioBlockKind::Data,
  };
  assert!(!AdmissionPicker::admit(
    &picker,
    bypass_key,
    4096,
    HioCacheHint::LowBypass
  ));
  let meta_key = HioBlockKey {
    obj_id: 11,
    ..bypass_key
  };
  assert!(AdmissionPicker::admit(
    &picker,
    meta_key,
    4096,
    HioCacheHint::MetaHigh
  ));
  let hot_key = HioBlockKey {
    obj_id: 12,
    ..bypass_key
  };
  AdmissionPicker::record_access(&picker, hot_key);
  assert!(!AdmissionPicker::admit(
    &picker,
    hot_key,
    4096,
    HioCacheHint::Normal
  ));
  AdmissionPicker::record_access(&picker, hot_key);
  assert!(AdmissionPicker::admit(
    &picker,
    hot_key,
    4096,
    HioCacheHint::Normal
  ));
}

#[test]
fn block_key_stack_encode_check() {
  let key = BlockKey {
    shard: ShardId::new(9),
    sst_id: 42,
    block_off: 8192,
    block_len: 4096,
    kind: BlockKind::Index,
  };
  let raw29 = key.encode();
  assert_eq!(raw29.len(), 29);
  assert_eq!(BlockKey::decode(&raw29).unwrap(), key);
}

struct GateInner {
  open: bool,
  waker_li: Vec<Waker>,
}

struct GateWait {
  inner: Rc<RefCell<GateInner>>,
}

impl Future for GateWait {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let mut g = self.inner.borrow_mut();
    if g.open {
      return Poll::Ready(());
    }
    g.waker_li.push(cx.waker().clone());
    Poll::Pending
  }
}

struct ScriptedLoader {
  calls: Cell<u32>,
  payload: RefCell<Vec<u8>>,
  fail_next: Cell<bool>,
  gate: Rc<RefCell<GateInner>>,
  gated_key: Cell<Option<BlockKey>>,
}

impl ScriptedLoader {
  fn new(payload: Vec<u8>) -> Self {
    Self {
      calls: Cell::new(0),
      payload: RefCell::new(payload),
      fail_next: Cell::new(false),
      gate: Rc::new(RefCell::new(GateInner {
        open: true,
        waker_li: Vec::new(),
      })),
      gated_key: Cell::new(None),
    }
  }

  fn close_gate_for(&self, key: BlockKey) {
    self.gated_key.set(Some(key));
    self.gate.borrow_mut().open = false;
  }

  fn open_gate(&self) {
    self.gated_key.set(None);
    let wakers = {
      let mut g = self.gate.borrow_mut();
      g.open = true;
      mem::take(&mut g.waker_li)
    };
    for w in wakers {
      w.wake();
    }
  }
}

impl BlockLoader for ScriptedLoader {
  async fn load(&self, key: BlockKey) -> CacheResult<AlignedBuf> {
    self.calls.set(self.calls.get() + 1);
    if self.gated_key.get() == Some(key) {
      GateWait {
        inner: Rc::clone(&self.gate),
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
  let dir = temp_dir("if25");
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

struct PtrTrackingLoader {
  last_ptr: Cell<usize>,
  payload: Vec<u8>,
}

impl BlockLoader for PtrTrackingLoader {
  async fn load(&self, _key: BlockKey) -> CacheResult<AlignedBuf> {
    let buf = AlignedBuf::from_slice(&self.payload);
    self.last_ptr.set(buf.as_ptr() as usize);
    Ok(buf)
  }
}

#[test]
fn hybrid_cache_zero_copy_put_and_load_real_admission_and_stats() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("if138-zero-copy-stats");
  rt.block_on(async {
    let driver = hio::try_current_driver().expect("active hio driver");
    let disk = open_region_cache(driver, region_cfg(&dir, 32_768))
      .await
      .unwrap();

    // 1. Zero-copy AlignedBuf ownership on both `put` and `get_or_load` + real `mem_byte` & `corrupt_cnt`.
    let cache = HybridCache::with_cfg(
      HybridCfg::new(16_384).with_write_policy(WritePolicy::WriteThrough),
      disk.clone(),
      MemObjStore::new(),
      hio_cache::AlwaysAdmit,
    );
    assert_eq!(cache.stat().mem_byte, 0);
    assert_eq!(cache.stat().corrupt_cnt, 0);

    let k_put = make_key(1, 0, 4096);
    let put_buf = AlignedBuf::from_slice(&[0x4a_u8; 4096]);
    let put_ptr = put_buf.as_ptr() as usize;
    assert_eq!(
      cache.put(k_put, put_buf, CacheHint::Normal).unwrap(),
      AdmitDecision::Admit
    );
    assert_eq!(cache.stat().mem_byte, 4096);
    let got_put = cache.get(k_put).await.unwrap().unwrap();
    assert_eq!(got_put.as_ptr() as usize, put_ptr, "put copied AlignedBuf");

    let k_load = make_key(1, 4096, 4096);
    let loader = PtrTrackingLoader {
      last_ptr: Cell::new(0),
      payload: vec![0x5b_u8; 4096],
    };
    let loaded = cache
      .get_or_load(k_load, &loader, CacheHint::Normal)
      .await
      .unwrap();
    assert_eq!(
      loaded.as_ptr() as usize,
      loader.last_ptr.get(),
      "get_or_load copied AlignedBuf"
    );
    assert_eq!(cache.stat().mem_byte, 8192);
    let cached_load = cache.get(k_load).await.unwrap().unwrap();
    assert_eq!(cached_load.as_ptr() as usize, loader.last_ptr.get());

    // Drain disk writes, evict memory, corrupt region_0000, and verify real corrupt_cnt + CorruptChecksum.
    cache.try_drain_writes().await.unwrap();
    cache.set_mem_max_byte(1);
    cache.set_mem_max_byte(16_384);
    assert_eq!(cache.stat().mem_byte, 0);

    let r0 = dir.join("region_0000.acache");
    let raw_saved = fs::read(&r0).unwrap();
    let mut raw = raw_saved.clone();
    let entry_off = raw
      .windows(4)
      .rposition(|w| w == b"ACCH")
      .expect("entry frame");
    let payload_off = entry_off + hio_cache::ENTRY_HDR_LEN + 29;
    raw[payload_off] ^= 0xff;
    fs::write(&r0, raw).unwrap();

    let err = cache.get(k_load).await.expect_err("corrupt error expected");
    assert!(matches!(err, CacheErr::CorruptChecksum));
    assert_eq!(cache.stat().corrupt_cnt, 1);
    assert!(cache.get(k_load).await.unwrap().is_none());

    // Re-insert k_load, flush to disk, corrupt again, and verify shared corrupt fallback heals via loader.
    assert_eq!(
      cache
        .put(
          k_load,
          AlignedBuf::from_slice(&[0x5b_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );
    cache.try_drain_writes().await.unwrap();
    cache.set_mem_max_byte(1);
    cache.set_mem_max_byte(16_384);
    let mut raw2 = fs::read(&r0).unwrap();
    let entry_off2 = raw2
      .windows(4)
      .rposition(|w| w == b"ACCH")
      .expect("entry frame 2");
    let payload_off2 = entry_off2 + hio_cache::ENTRY_HDR_LEN + 29;
    raw2[payload_off2] ^= 0xff;
    fs::write(&r0, raw2).unwrap();
    verify_corrupt_fallback(&cache, k_load, &loader, &[0x5b_u8; 4096])
      .await
      .unwrap();
    // Drain background WriteThrough task before dropping disk/FixedBufPool.
    cache.try_drain_writes().await.unwrap();

    // 2. Real admission rejection via RejectAllAdmit and TinyLfuAdmission.
    let dir_rej = temp_dir("if138-reject");
    let disk_rej = open_region_cache(
      hio::try_current_driver().expect("active hio driver"),
      region_cfg(&dir_rej, 16_384),
    )
    .await
    .unwrap();
    let reject_cache = HybridCache::with_cfg(
      HybridCfg::new(8192),
      disk_rej,
      MemObjStore::new(),
      RejectAllAdmit,
    );
    let k_rej = make_key(2, 0, 4096);
    assert_eq!(
      reject_cache
        .put(
          k_rej,
          AlignedBuf::from_slice(&[0x11_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Reject
    );
    assert_eq!(reject_cache.stat().admit_reject_cnt, 1);
    assert!(reject_cache.get(k_rej).await.unwrap().is_none());

    let dir_tlfu = temp_dir("if138-tlfu");
    let disk_tlfu = open_region_cache(
      hio::try_current_driver().expect("active hio driver"),
      region_cfg(&dir_tlfu, 16_384),
    )
    .await
    .unwrap();
    let tlfu_cache = HybridCache::with_cfg(
      HybridCfg::new(8192),
      disk_tlfu,
      MemObjStore::new(),
      Rc::new(TinyLfuAdmission::new(256)),
    );
    let k_hot = make_key(3, 0, 4096);
    assert_eq!(
      tlfu_cache
        .put(
          k_hot,
          AlignedBuf::from_slice(&[0x22_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Reject
    );
    assert_eq!(tlfu_cache.stat().admit_reject_cnt, 1);
    assert_eq!(
      tlfu_cache
        .put(
          k_hot,
          AlignedBuf::from_slice(&[0x22_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );
    assert!(tlfu_cache.get(k_hot).await.unwrap().is_some());

    // 3. Real WriteThrough throttling returns AdmitDecision::Throttled.
    let dir_th = temp_dir("if138-throttle");
    let disk_th = open_region_cache(
      hio::try_current_driver().expect("active hio driver"),
      region_cfg(&dir_th, 16_384),
    )
    .await
    .unwrap();
    let th_cache = HybridCache::with_cfg(
      HybridCfg::new(8192)
        .with_write_policy(WritePolicy::WriteThrough)
        .with_write_throttle(1000, 4096),
      disk_th,
      MemObjStore::new(),
      hio_cache::AlwaysAdmit,
    );
    assert_eq!(
      th_cache
        .put(
          make_key(4, 0, 4096),
          AlignedBuf::from_slice(&[0x33_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );
    assert!(matches!(
      th_cache
        .put(make_key(4, 4096, 4096), AlignedBuf::from_slice(&[0x44_u8; 4096]), CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Throttled { retry_ms } if retry_ms >= 1
    ));
    assert_eq!(th_cache.stat().throttle_cnt, 1);
    th_cache.try_drain_writes().await.unwrap();

    drop(th_cache);
    drop(tlfu_cache);
    drop(reject_cache);
    drop(cache);
    drop(disk);

    let _ = fs::remove_dir_all(&dir_rej);
    let _ = fs::remove_dir_all(&dir_tlfu);
    let _ = fs::remove_dir_all(&dir_th);
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn hybrid_cache_rejected_and_throttled_put_do_not_fence_inflight_load() {
  let rt = hio::Runtime::new().unwrap();
  let dir_normal = temp_dir("put-bypass-inflight");
  let dir_rej = temp_dir("put-reject-inflight");
  let dir_th = temp_dir("put-throttle-inflight");

  rt.block_on(async {
    let driver = hio::try_current_driver().expect("active hio driver");

    // 1. LowBypass put during suspended get_or_load must not fence fill, while Admit override does.
    let disk_normal = open_region_cache(Rc::clone(&driver), region_cfg(&dir_normal, 32_768))
      .await
      .unwrap();
    let cache = Rc::new(HybridCache::new(16_384, disk_normal, MemObjStore::new()));
    let loader = Rc::new(ScriptedLoader::new(vec![0x41_u8; 4096]));

    let k_bypass = make_key(20, 0, 4096);
    loader.close_gate_for(k_bypass);
    let c1 = Rc::clone(&cache);
    let l1 = Rc::clone(&loader);
    let task_bypass =
      hio::spawn_local(async move { c1.get_or_load(k_bypass, &*l1, CacheHint::Normal).await });
    hio::yield_now().await;

    assert_eq!(
      cache
        .put(
          k_bypass,
          AlignedBuf::from_slice(&[0xee_u8; 4096]),
          CacheHint::LowBypass
        )
        .unwrap(),
      AdmitDecision::Reject
    );
    loader.open_gate();
    let loaded_bypass = task_bypass.await.unwrap().unwrap();
    assert_eq!(&*loaded_bypass, &[0x41_u8; 4096]);
    assert_eq!(
      cache.get(k_bypass).await.unwrap().as_deref(),
      Some([0x41_u8; 4096].as_slice())
    );

    // Valid Admit put while get_or_load is suspended still supersedes stale origin fill.
    let k_admit = make_key(20, 4096, 4096);
    loader.close_gate_for(k_admit);
    let c2 = Rc::clone(&cache);
    let l2 = Rc::clone(&loader);
    let task_admit =
      hio::spawn_local(async move { c2.get_or_load(k_admit, &*l2, CacheHint::Normal).await });
    hio::yield_now().await;

    assert_eq!(
      cache
        .put(
          k_admit,
          AlignedBuf::from_slice(&[0x77_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );
    loader.open_gate();
    let _ = task_admit.await.unwrap().unwrap();
    assert_eq!(
      cache.get(k_admit).await.unwrap().as_deref(),
      Some([0x77_u8; 4096].as_slice())
    );

    // 2. RejectAllAdmit rejection during suspended get_or_load must not fence fill.
    let disk_rej = open_region_cache(Rc::clone(&driver), region_cfg(&dir_rej, 16_384))
      .await
      .unwrap();
    let reject_cache = Rc::new(HybridCache::with_cfg(
      HybridCfg::new(8192),
      disk_rej,
      MemObjStore::new(),
      RejectAllAdmit,
    ));
    let k_rej = make_key(21, 0, 4096);
    loader.close_gate_for(k_rej);
    let cr = Rc::clone(&reject_cache);
    let lr = Rc::clone(&loader);
    let task_rej =
      hio::spawn_local(async move { cr.get_or_load(k_rej, &*lr, CacheHint::Normal).await });
    hio::yield_now().await;

    assert_eq!(
      reject_cache
        .put(
          k_rej,
          AlignedBuf::from_slice(&[0x99_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Reject
    );
    loader.open_gate();
    let loaded_rej = task_rej.await.unwrap().unwrap();
    assert_eq!(&*loaded_rej, &[0x41_u8; 4096]);
    assert_eq!(
      reject_cache.get(k_rej).await.unwrap().as_deref(),
      Some([0x41_u8; 4096].as_slice())
    );

    // 3. WriteThrough throttling during suspended get_or_load must not fence fill.
    let disk_th = open_region_cache(driver, region_cfg(&dir_th, 16_384))
      .await
      .unwrap();
    let th_cache = Rc::new(HybridCache::with_cfg(
      HybridCfg::new(16_384)
        .with_write_policy(WritePolicy::WriteThrough)
        .with_write_throttle(1000, 4096),
      disk_th,
      MemObjStore::new(),
      hio_cache::AlwaysAdmit,
    ));
    assert_eq!(
      th_cache
        .put(
          make_key(22, 0, 4096),
          AlignedBuf::from_slice(&[0x12_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );

    let k_th = make_key(22, 4096, 4096);
    loader.close_gate_for(k_th);
    let ct = Rc::clone(&th_cache);
    let lt = Rc::clone(&loader);
    let task_th =
      hio::spawn_local(async move { ct.get_or_load(k_th, &*lt, CacheHint::Normal).await });
    hio::yield_now().await;

    assert!(matches!(
      th_cache
        .put(k_th, AlignedBuf::from_slice(&[0xaa_u8; 4096]), CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Throttled { retry_ms } if retry_ms >= 1
    ));
    loader.open_gate();
    let loaded_th = task_th.await.unwrap().unwrap();
    assert_eq!(&*loaded_th, &[0x41_u8; 4096]);
    assert_eq!(
      th_cache.get(k_th).await.unwrap().as_deref(),
      Some([0x41_u8; 4096].as_slice())
    );
    th_cache.try_drain_writes().await.unwrap();

    drop(th_cache);
    drop(reject_cache);
    drop(cache);
  });

  let _ = fs::remove_dir_all(&dir_normal);
  let _ = fs::remove_dir_all(&dir_rej);
  let _ = fs::remove_dir_all(&dir_th);
}

#[test]
fn hybrid_cache_one_million_put_invalidate_cycles_stay_bounded() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("if138-1m-bounded");
  rt.block_on(async {
    let driver = hio::try_current_driver().expect("active hio driver");
    let disk = open_region_cache(driver, region_cfg(&dir, 32_768))
      .await
      .unwrap();
    let cache = HybridCache::new(64 * 1024, disk, MemObjStore::new());
    let payload = [0x6c_u8; 64];

    for idx in 0_u64..1_000_000 {
      let key = make_key(idx / 1024 + 1, (idx % 1024) * 64, 64);
      assert_eq!(
        cache
          .put(key, AlignedBuf::from_slice(&payload), CacheHint::Normal)
          .unwrap(),
        AdmitDecision::Admit
      );
      assert!(cache.invalidate(key).unwrap());
      if idx % 100_000 == 0 {
        assert!(!cache.invalidate(key).unwrap());
        assert!(cache.get(key).await.unwrap().is_none());
        assert_eq!(cache.tracked_flight_cnt(), 0);
      }
    }

    assert_eq!(cache.tracked_flight_cnt(), 0);
    assert_eq!(cache.stat().mem_byte, 0);
    assert_eq!(cache.stat().disk_byte, 0);
    assert!(cache.disk().is_empty());
  });
  let _ = fs::remove_dir_all(&dir);
}

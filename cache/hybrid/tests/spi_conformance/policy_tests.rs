use core::cell::Cell;
use std::{fs, rc::Rc};

use anydb_cache_hybrid::{HybridCache, TinyLfuAdmit, open_region_cache};
use anydb_mock_cache::conformance::verify_corrupt_fallback;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheErr, CacheHint, CachePayload, CacheResult,
};
use hio::Runtime;
use hio_buf::AlignedBuf;
use hio_cache::{HybridCfg, RejectAllAdmit, WritePolicy};

use super::{ScriptedLoader, region_cfg};
use crate::common::{make_key, temp_dir};

struct PtrTrackingLoader {
  last_ptr: Cell<usize>,
  payload: Vec<u8>,
}

impl PtrTrackingLoader {
  fn build_aligned(&self) -> AlignedBuf {
    let buf = AlignedBuf::from_slice(&self.payload);
    self.last_ptr.set(buf.as_ptr() as usize);
    buf
  }
}

impl BlockLoader for PtrTrackingLoader {
  async fn load_payload(&self, _key: BlockKey) -> CacheResult<CachePayload> {
    Ok(CachePayload::Aligned(self.build_aligned()))
  }
}

struct SlicePtrTrackingLoader {
  last_slice_ptr: Cell<usize>,
  load_calls: Cell<u32>,
  payload: Vec<u8>,
}

impl BlockLoader for SlicePtrTrackingLoader {
  async fn load_payload(&self, _key: BlockKey) -> CacheResult<CachePayload> {
    let rc: Rc<[u8]> = Rc::from(self.payload.as_slice());
    self.last_slice_ptr.set(rc.as_ptr() as usize);
    Ok(CachePayload::Slice(rc))
  }
}

#[test]
fn hybrid_cache_slice_load_payload_zero_copy_and_put_slice() {
  let rt = Runtime::new().unwrap();
  let dir = temp_dir("anydb-hybrid-spi", "os4_04-slice-payload");
  let dir_rej = temp_dir("anydb-hybrid-spi", "os4_04-slice-reject");
  let dir_th = temp_dir("anydb-hybrid-spi", "os4_04-slice-throttle");
  rt.block_on(hio_exec::cold_pin(|| async {
    let driver = hio::try_current_driver().expect("active hio driver");
    let disk = open_region_cache(Rc::clone(&driver), region_cfg(&dir, 8))
      .await
      .unwrap();
    let cache = HybridCache::with_cfg(
      HybridCfg::new(16_384).with_write_policy(WritePolicy::WriteThrough),
      disk,
      hio_cache::AlwaysAdmit,
    );
    let loader = SlicePtrTrackingLoader {
      last_slice_ptr: Cell::new(0),
      load_calls: Cell::new(0),
      payload: vec![0x7c_u8; 4096],
    };
    let k_load = make_key(40, 0, 4096);
    let loaded = cache
      .get_or_load(k_load, &loader, CacheHint::Normal)
      .await
      .unwrap();
    assert_eq!(loader.load_calls.get(), 0);
    assert_eq!(loaded.as_ptr() as usize, loader.last_slice_ptr.get());
    let again = cache.get(k_load).await.unwrap().unwrap();
    assert_eq!(again.as_ptr() as usize, loader.last_slice_ptr.get());
    assert_eq!(cache.stat().mem_byte, 4096);

    // `put_slice` shares one `Rc<[u8]>` allocation across repeated zero-copy reads.
    let k_slice = make_key(41, 0, 4096);
    let slice = vec![0x2d_u8; 4096];
    assert_eq!(
      cache.put_slice(k_slice, &slice, CacheHint::Normal).unwrap(),
      AdmitDecision::Admit
    );
    let first = cache.get(k_slice).await.unwrap().unwrap();
    let second = cache.get(k_slice).await.unwrap().unwrap();
    assert_eq!(first.as_ptr(), second.as_ptr());
    assert_eq!(&*first, slice.as_slice());
    cache.try_drain_writes().await.unwrap();
    cache.close().await.unwrap();

    let disk_rej = open_region_cache(Rc::clone(&driver), region_cfg(&dir_rej, 4))
      .await
      .unwrap();
    let reject_cache = HybridCache::with_cfg(
      HybridCfg::new(8192).with_write_policy(WritePolicy::WriteThrough),
      disk_rej,
      RejectAllAdmit,
    );
    let rej_slice = vec![0x3e_u8; 4096];
    assert_eq!(
      reject_cache
        .put_slice(make_key(42, 0, 4096), &rej_slice, CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Reject
    );
    assert_eq!(reject_cache.stat().admit_reject_cnt, 1);

    let disk_th = open_region_cache(Rc::clone(&driver), region_cfg(&dir_th, 4))
      .await
      .unwrap();
    let th_cache = HybridCache::with_cfg(
      HybridCfg::new(8192)
        .with_write_policy(WritePolicy::WriteThrough)
        .with_write_throttle(1000, 4096),
      disk_th,
      hio_cache::AlwaysAdmit,
    );
    assert_eq!(
      th_cache
        .put_slice(make_key(43, 0, 4096), &rej_slice, CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Admit
    );
    assert!(matches!(
      th_cache
        .put_slice(make_key(43, 4096, 4096), &rej_slice, CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Throttled { retry_ms } if retry_ms >= 1
    ));
    assert_eq!(th_cache.stat().throttle_cnt, 1);
    th_cache.try_drain_writes().await.unwrap();
    th_cache.close().await.unwrap();
    reject_cache.close().await.unwrap();
  }));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::remove_dir_all(&dir_rej);
  let _ = fs::remove_dir_all(&dir_th);
}

#[test]
fn hybrid_cache_zero_copy_put_and_load_real_admission_and_stats() {
  let rt = Runtime::new().unwrap();
  let dir = temp_dir("anydb-hybrid-spi", "if138-zero-copy-stats");
  rt.block_on(hio_exec::cold_pin(|| async {
    let driver = hio::try_current_driver().expect("active hio driver");
    let disk = open_region_cache(driver, region_cfg(&dir, 8))
      .await
      .unwrap();

    // 1. Zero-copy AlignedBuf ownership on both `put` and `get_or_load` + real `mem_byte` & `corrupt_cnt`.
    let cache = HybridCache::with_cfg(
      HybridCfg::new(16_384).with_write_policy(WritePolicy::WriteThrough),
      disk.clone(),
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

    // 2. Real WriteThrough entry admission rejection via RejectAllAdmit and TinyLfuAdmit.
    let dir_rej = temp_dir("anydb-hybrid-spi", "if138-reject");
    let disk_rej = open_region_cache(
      hio::try_current_driver().expect("active hio driver"),
      region_cfg(&dir_rej, 4),
    )
    .await
    .unwrap();
    let reject_cache = HybridCache::with_cfg(
      HybridCfg::new(8192).with_write_policy(WritePolicy::WriteThrough),
      disk_rej,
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

    let dir_tlfu = temp_dir("anydb-hybrid-spi", "if138-tlfu");
    let disk_tlfu = open_region_cache(
      hio::try_current_driver().expect("active hio driver"),
      region_cfg(&dir_tlfu, 4),
    )
    .await
    .unwrap();
    let tlfu_cache = HybridCache::with_cfg(
      HybridCfg::new(8192).with_write_policy(WritePolicy::WriteThrough),
      disk_tlfu,
      Rc::new(TinyLfuAdmit::new(256)),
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
    let hot_got = tlfu_cache
      .get(k_hot)
      .await
      .unwrap()
      .expect("admitted hot block must exist");
    assert_eq!(hot_got.as_ref(), &[0x22_u8; 4096]);

    // 3. Real WriteThrough throttling returns AdmitDecision::Throttled.
    let dir_th = temp_dir("anydb-hybrid-spi", "if138-throttle");
    let disk_th = open_region_cache(
      hio::try_current_driver().expect("active hio driver"),
      region_cfg(&dir_th, 4),
    )
    .await
    .unwrap();
    let th_cache = HybridCache::with_cfg(
      HybridCfg::new(8192)
        .with_write_policy(WritePolicy::WriteThrough)
        .with_write_throttle(1000, 4096),
      disk_th,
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

    th_cache.close().await.unwrap();
    tlfu_cache.close().await.unwrap();
    reject_cache.close().await.unwrap();
    cache.close().await.unwrap();
    drop(disk);

    let _ = fs::remove_dir_all(&dir_rej);
    let _ = fs::remove_dir_all(&dir_tlfu);
    let _ = fs::remove_dir_all(&dir_th);
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn hybrid_cache_rejected_and_throttled_put_do_not_fence_inflight_load() {
  let rt = Runtime::new().unwrap();
  let dir_normal = temp_dir("anydb-hybrid-spi", "put-bypass-inflight");
  let dir_rej = temp_dir("anydb-hybrid-spi", "put-reject-inflight");
  let dir_th = temp_dir("anydb-hybrid-spi", "put-throttle-inflight");

  rt.block_on(hio_exec::cold_pin(|| async {
    let driver = hio::try_current_driver().expect("active hio driver");

    // 1. LowBypass put during suspended get_or_load must not fence fill, while Admit override does.
    let disk_normal = open_region_cache(Rc::clone(&driver), region_cfg(&dir_normal, 8))
      .await
      .unwrap();
    let cache = Rc::new(HybridCache::new(16_384, disk_normal));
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

    // 2. WriteThrough RejectAllAdmit rejection during suspended get_or_load must not fence fill.
    let disk_rej = open_region_cache(Rc::clone(&driver), region_cfg(&dir_rej, 4))
      .await
      .unwrap();
    let reject_cache = Rc::new(HybridCache::with_cfg(
      HybridCfg::new(8192).with_write_policy(WritePolicy::WriteThrough),
      disk_rej,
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
    let disk_th = open_region_cache(driver, region_cfg(&dir_th, 4))
      .await
      .unwrap();
    let th_cache = Rc::new(HybridCache::with_cfg(
      HybridCfg::new(16_384)
        .with_write_policy(WritePolicy::WriteThrough)
        .with_write_throttle(1000, 4096),
      disk_th,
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

    th_cache.close().await.unwrap();
    reject_cache.close().await.unwrap();
    cache.close().await.unwrap();
  }));

  let _ = fs::remove_dir_all(&dir_normal);
  let _ = fs::remove_dir_all(&dir_rej);
  let _ = fs::remove_dir_all(&dir_th);
}

#[test]
fn hybrid_cache_one_million_put_invalidate_cycles_stay_bounded() {
  let rt = Runtime::new().unwrap();
  let dir = temp_dir("anydb-hybrid-spi", "if138-1m-bounded");
  rt.block_on(hio_exec::cold_pin(|| async {
    let driver = hio::try_current_driver().expect("active hio driver");
    let disk = open_region_cache(driver, region_cfg(&dir, 8))
      .await
      .unwrap();
    let cache = HybridCache::new(64 * 1024, disk);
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
    cache.close().await.unwrap();
  }));
  let _ = fs::remove_dir_all(&dir);
}

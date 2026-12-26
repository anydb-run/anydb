//! K04 verification suite: windowed recovery, per-region reverse-index reclaim,
//! fixed-buffer/scheduler injection, watermarked HybridCache drain, error propagation,
//! singleflight leader re-competition, and TinyLFU scan interception.

mod common;
#[path = "k04_reclaim_hybrid/drain_tests.rs"]
mod drain_tests;
#[path = "common/gate.rs"]
mod gate;
#[path = "k04_reclaim_hybrid/gated.rs"]
mod gated;
#[path = "k04_reclaim_hybrid/harness.rs"]
mod harness;
#[path = "k04_reclaim_hybrid/rl6_tests.rs"]
mod rl6_tests;
#[path = "k04_reclaim_hybrid/singleflight_tests.rs"]
mod singleflight_tests;

use core::task::{Context, Waker};
use std::{path::Path, rc::Rc};

use common::mk_key;
use gated::GatedLoader;
use harness::{FixedMockDriver, IoGate};
use hio_cache::{
  CacheHint, HybridCache, HybridCfg, RecoverMode, RegionCache, RegionCfg, TinyLfuAdmit, WritePolicy,
};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_fs::{FixedBufPool, IoSched};
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

#[test]
fn recover_16x_region_stays_within_two_windows() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let win = 16 * 1024;
  let region_byte = (16 * win) as u64;
  let cfg = RegionCfg::new("/k04_win", 2, region_byte)
    .with_write_buf_byte(8192)
    .with_recover_window_byte(win)
    .with_recover_mode(RecoverMode::Strict);

  exec.block_on(async {
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    for i in 0_u32..40 {
      let key = format!("win-k-{i:03}");
      let val = vec![i as u8 + 1; 4000];
      cache.put(key.as_bytes(), &val).await.expect("put");
    }
    cache.close().await.expect("close");

    let reopened = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("reopen strict");
    assert!(
      reopened.last_recover_peak_bytes() <= 2 * win,
      "peak {} exceeded 2*win {}",
      reopened.last_recover_peak_bytes(),
      2 * win
    );
    for i in 0_u32..40 {
      let key = format!("win-k-{i:03}");
      assert_eq!(
        reopened
          .get_rc(key.as_bytes())
          .await
          .expect("get")
          .as_deref(),
        Some(vec![i as u8 + 1; 4000].as_slice())
      );
    }
    reopened.close().await.expect("close");
  });
}

#[test]
fn reclaim_is_o1_without_reverse_index_and_evicts_stale_region() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let cfg = RegionCfg::new("/k04_rev", 4, 16 * 1024)
    .with_direct(false)
    .with_write_buf_byte(8192)
    .with_recover_mode(RecoverMode::None);

  exec.block_on(async {
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    for i in 0_u32..10 {
      cache
        .put(format!("r0-{i}").as_bytes(), &[0_u8; 700])
        .await
        .expect("put r0");
    }
    for r in 1_u32..=3 {
      for i in 0_u32..40 {
        cache
          .put(format!("r{r}-{i}").as_bytes(), &[r as u8; 150])
          .await
          .expect("put r");
      }
      let _ = cache
        .put(format!("pad-{r}").as_bytes(), &[9_u8; 3000])
        .await;
    }
    cache.put(b"wrap", &[7_u8; 3500]).await.expect("wrap");
    assert!(cache.evicted_region_cnt() >= 1);
    assert_eq!(cache.get_rc(b"r0-0").await.expect("evicted"), None);
    assert_eq!(
      cache.get_rc(b"r2-1").await.expect("kept").as_deref(),
      Some([2_u8; 150].as_slice())
    );
    cache.close().await.expect("close");
  });
}

#[test]
fn fixed_buf_pool_and_io_sched_injection_counts_gt_zero() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let sched = Rc::new(IoSched::with_default());

  exec.block_on(async {
    // Use 64 KiB fixed slots so alignment holds on both 4 KiB (Linux) and 16 KiB (Apple Silicon) hosts.
    let pool = FixedBufPool::new(Rc::clone(&driver), 4, 64 * 1024).expect("fixed pool");
    let cfg = RegionCfg::new(Path::new("/k04_fixed"), 2, 128 * 1024)
      .with_direct(true)
      .with_write_buf_byte(0)
      .with_io_sched(Rc::clone(&sched))
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open_with_pool(Rc::clone(&driver), cfg, Some(pool))
      .await
      .expect("open with pool");
    cache.put(b"alpha", &[0xAB; 2048]).await.expect("put");
    // Write > 16 KiB so flush advances `stage_base_off` past `alpha`'s sector on Apple Silicon pages.
    cache.put(b"beta", &[0xCD; 20_000]).await.expect("put2");
    cache.flush().await.expect("flush");
    assert_eq!(
      cache.get_rc(b"alpha").await.expect("disk get").as_deref(),
      Some([0xAB; 2048].as_slice())
    );
    assert!(cache.fixed_write_cnt() > 0, "expected fixed_write_cnt > 0");
    assert!(cache.fixed_read_cnt() > 0, "expected fixed_read_cnt > 0");
    cache.close().await.expect("close");
  });
}

#[test]
fn tinylfu_scan_interception_and_bounded_memory() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));

  exec.block_on(async {
    let disk = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new("/k04_tlfu", 2, 512 * 1024)
        .with_direct(false)
        .with_recover_mode(RecoverMode::None),
    )
    .await
    .expect("disk");
    let admit = Rc::new(TinyLfuAdmit::new(64));
    let mem_before = admit.memory_bytes();
    let loader = GatedLoader::new(true, 128);
    let cache = HybridCache::with_cfg(
      HybridCfg::new(512).with_write_policy(WritePolicy::WriteThrough),
      disk,
      admit.clone(),
    );

    // Warm 16 hot keys (4 accesses each).
    for _ in 0..4 {
      for i in 0_u64..16 {
        let k = mk_key(1, i * 128, 128);
        let _ = loader.fetch_block_rc(&cache, b"hot", k).await.expect("hot");
      }
    }
    // One-hit sequential scan of 1,000 cold keys.
    for i in 1000_u64..2000 {
      let k = mk_key(2, i * 128, 128);
      let _ = loader
        .fetch_block_rc_with(&cache, b"scan", k, CacheHint::Normal)
        .await
        .expect("scan");
    }
    let _ = cache.try_drain_writes().await.expect("drain");

    assert_eq!(
      admit.memory_bytes(),
      mem_before,
      "TinyLFU memory must stay constant"
    );
    let st = cache.stats();
    assert!(
      st.write_rejected >= 900,
      "expected >= 900 scan rejections out of 1000, got {}",
      st.write_rejected
    );
    assert!(st.write_flushed > 0, "hot blocks must be admitted");
    assert!(st.hit_rate() > 0.0);
    assert!(st.byte_hit_rate() > 0.0);
    assert!(st.write_amplification() < 1.0);
  });
}

#[test]
fn region_index_1m_entries_stay_within_48_bytes_per_entry() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    // Two 64 MiB regions easily hold 1,000,000 29B BlockKey + 8B val frames (~69 MiB) without evicting.
    let cfg = RegionCfg::new("/k04_1m_density", 2, 64 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(4 * 1024 * 1024)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let val = [0xab_u8; 8];
    for idx in 0_u64..1_000_000 {
      let raw = mk_key(idx / 1024 + 1, (idx % 1024) * 8, 8).encode();
      cache.put(&raw, &val).await.expect("put 1m");
    }
    assert_eq!(cache.len(), 1_000_000);
    let idx_bytes = cache.index_memory_bytes();
    assert!(
      idx_bytes <= 48 * 1_000_000,
      "index memory {idx_bytes} bytes exceeded 48 B/entry (48,000,000 B)"
    );
  });
}

#[test]
fn region_100k_hot_key_overwrites_keep_constant_index_memory() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_100k_overwrite", 4, 256 * 1024)
      .with_direct(false)
      .with_write_buf_byte(64 * 1024)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let key = mk_key(99, 0, 64).encode();
    cache.put(&key, &[0_u8; 64]).await.expect("seed");
    let baseline_bytes = cache.index_memory_bytes();

    for step in 1_u32..=100_000 {
      let val = [(step & 0xff) as u8; 64];
      cache.put(&key, &val).await.expect("overwrite");
    }
    assert_eq!(cache.len(), 1);
    assert_eq!(
      cache.index_memory_bytes(),
      baseline_bytes,
      "repeated hot-key overwrites must keep index memory O(1) constant"
    );
    assert_eq!(
      cache.get_rc(&key).await.expect("get latest").as_deref(),
      Some([(100_000_u32 & 0xff) as u8; 64].as_slice())
    );
  });
}

#[test]
fn region_write_mutex_serializes_and_recovers_on_waiter_cancel() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_write_mutex_cancel", 2, 32 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let cache = Rc::new(
      RegionCache::open(Rc::clone(&driver), cfg)
        .await
        .expect("open"),
    );

    IoGate::set_permits(&driver.write_gate, Some(0));
    let c1 = Rc::clone(&cache);
    let w1 = spawn_local(async move { c1.put(b"w1", b"val-1").await });
    IoGate::wait_entered(&driver.write_gate, 1).await;

    // Enqueue w2 (then drop/cancel it while queued) and w3 behind w1 on hio_sync::Mutex.
    {
      let mut w2 = Box::pin(cache.put(b"w2", b"val-2"));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(w2.as_mut().poll(&mut cx).is_pending());

      let c3 = Rc::clone(&cache);
      let w3 = spawn_local(async move { c3.put(b"w3", b"val-3").await });
      yield_now().await;

      drop(w2);
      IoGate::set_permits(&driver.write_gate, None);

      w1.await.expect("join w1").expect("w1 ok");
      w3.await.expect("join w3").expect("w3 ok");
    }

    assert_eq!(
      cache.get_rc(b"w1").await.expect("get w1").as_deref(),
      Some(b"val-1".as_slice())
    );
    assert_eq!(cache.get_rc(b"w2").await.expect("get w2"), None);
    assert_eq!(
      cache.get_rc(b"w3").await.expect("get w3").as_deref(),
      Some(b"val-3".as_slice())
    );
    cache
      .put(b"w4", b"val-4")
      .await
      .expect("lock must remain usable");
    assert_eq!(
      cache.get_rc(b"w4").await.expect("get w4").as_deref(),
      Some(b"val-4".as_slice())
    );
  });
}

#[test]
fn os4_04_direct_single_entry_write_skips_stage_buf_copy() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let pool = FixedBufPool::new(Rc::clone(&driver), 4, 64 * 1024).expect("pool");
    let cfg = RegionCfg::new(Path::new("/os4_04_direct_entry"), 2, 128 * 1024)
      .with_direct(true)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open_with_pool(Rc::clone(&driver), cfg, Some(pool))
      .await
      .expect("open");

    let payload = vec![0x5c_u8; 4096];
    cache.put(b"os4-04-k", &payload).await.expect("put direct");
    assert_eq!(cache.buffered_bytes(), 0);
    assert!(cache.fixed_write_cnt() > 0);
    assert_eq!(
      cache
        .get_rc(b"os4-04-k")
        .await
        .expect("read back")
        .as_deref(),
      Some(payload.as_slice())
    );
    cache.close().await.expect("close");
  });
}

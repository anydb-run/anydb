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
#[path = "k04_reclaim_hybrid/st1_10_fault_tests.rs"]
mod st1_10_fault_tests;
#[path = "k04_reclaim_hybrid/st1_10_media_tests.rs"]
mod st1_10_media_tests;

use core::{
  future::poll_fn,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{path::Path, rc::Rc};

use common::mk_key;
use gated::GatedLoader;
use harness::{FixedMockDriver, IoGate};
use hio_cache::{
  AlwaysAdmit, CacheBytes, CacheHint, HybridCache, HybridCfg, RecoverMode, RegionCache, RegionCfg,
  TinyLfuAdmit, WritePolicy,
};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_fs::{FixedBufPool, IoSched};
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

#[test]
fn recover_16x_region_stays_within_two_windows() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let win = hio_buf::io_align().max(16 * 1024);
  let region_byte = (16 * win) as u64;
  let cfg = RegionCfg::new("/k04_win", 2, region_byte)
    .with_write_buf_byte(8192)
    .with_recover_window_byte(win)
    .with_recover_mode(RecoverMode::Strict);

  exec.block_on(hio_exec::cold_pin(|| async {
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
  }));
}

#[test]
fn reclaim_is_o1_without_reverse_index_and_evicts_stale_region() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let align = hio_buf::io_align();
  let region_byte = (2 * align.max(8192)) as u64;
  let payload = region_byte as usize - align;
  let target = payload - align / 2;
  let r0_val_len = (target - 600) / 10;
  let r_val_len = (target - 1500) / 40;
  let cfg = RegionCfg::new("/k04_rev", 4, region_byte)
    .with_direct(false)
    .with_write_buf_byte(payload)
    .with_reclaim_invalid_ratio_pct(100)
    .with_recover_mode(RecoverMode::None);

  exec.block_on(hio_exec::cold_pin(|| async {
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    for i in 0_u32..10 {
      cache
        .put(format!("r0-{i}").as_bytes(), &vec![0_u8; r0_val_len])
        .await
        .expect("put r0");
    }
    cache.flush().await.expect("flush r0");
    for r in 1_u32..=3 {
      for i in 0_u32..40 {
        cache
          .put(format!("r{r}-{i}").as_bytes(), &vec![r as u8; r_val_len])
          .await
          .expect("put r");
      }
      cache.flush().await.expect("flush region");
    }
    cache.put(b"wrap", &[7_u8; 3500]).await.expect("wrap");
    assert!(cache.evicted_region_cnt() >= 1);
    assert_eq!(cache.get_rc(b"r0-0").await.expect("evicted"), None);
    assert_eq!(
      cache.get_rc(b"r2-1").await.expect("kept").as_deref(),
      Some(vec![2_u8; r_val_len].as_slice())
    );
    cache.close().await.expect("close");
  }));
}

#[test]
fn fixed_buf_pool_and_io_sched_injection_counts_gt_zero() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let sched = Rc::new(IoSched::with_default());

  exec.block_on(hio_exec::cold_pin(|| async {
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
  }));
}

#[test]
fn tinylfu_scan_interception_and_bounded_memory() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));

  exec.block_on(hio_exec::cold_pin(|| async {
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
  }));
}

#[test]
fn region_index_1m_entries_stay_within_48_bytes_per_entry() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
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
  }));
}

#[test]
fn region_index_past_2_pow_20_and_delete_churn_stays_within_48_bytes_per_entry() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let over_2_pow_20 = 1_048_580_u64;
    let cfg = RegionCfg::new("/k04_2p20_churn", 2, 80 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(4 * 1024 * 1024)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let val = [0xcd_u8; 8];
    for idx in 0_u64..over_2_pow_20 {
      let raw = mk_key(idx / 1024 + 1, (idx % 1024) * 8, 8).encode();
      cache.put(&raw, &val).await.expect("put past 2^20");
    }
    let count_all = over_2_pow_20 as usize;
    assert_eq!(cache.len(), count_all);
    let bytes_all = cache.index_memory_bytes();
    assert!(
      bytes_all <= 48 * count_all,
      "past-2^20 index memory {bytes_all} exceeded 48 B/entry ({})",
      48 * count_all
    );

    // Delete 75% in waves and assert compact shrink preserves <= 48 B/entry density.
    let del_cnt = 786_435_u64;
    for idx in 0_u64..del_cnt {
      let raw = mk_key(idx / 1024 + 1, (idx % 1024) * 8, 8).encode();
      assert!(cache.remove(&raw));
    }
    let remain = (over_2_pow_20 - del_cnt) as usize;
    assert_eq!(cache.len(), remain);
    let bytes_after_del = cache.index_memory_bytes();
    assert!(
      bytes_after_del <= 48 * remain,
      "post-delete index memory {bytes_after_del} exceeded 48 B/entry ({})",
      48 * remain
    );

    for idx in del_cnt..over_2_pow_20 {
      let raw = mk_key(idx / 1024 + 1, (idx % 1024) * 8, 8).encode();
      assert!(cache.remove(&raw));
    }
    assert_eq!(cache.len(), 0);
    assert!(
      cache.index_memory_bytes() <= 4096,
      "drained index retained {} bytes",
      cache.index_memory_bytes()
    );
  }));
}

#[test]
fn region_100k_hot_key_overwrites_keep_constant_index_memory() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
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
  }));
}

#[test]
fn region_write_mutex_serializes_and_recovers_on_waiter_cancel() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let cfg = RegionCfg::new("/k04_write_mutex_cancel", 2, 8 * hio_buf::io_align() as u64)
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
  }));
}

#[test]
fn os4_04_direct_single_entry_write_skips_stage_buf_copy() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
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
  }));
}

#[test]
fn os4_04_hybrid_batch_write_skips_stage_buf_copy() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let cfg = RegionCfg::new("/os4_04_batch_direct", 2, 128 * 1024)
      .with_direct(true)
      .with_write_buf_byte(16 * 1024)
      .with_recover_mode(RecoverMode::Safe);
    let pool = FixedBufPool::new(Rc::clone(&driver), 4, 64 * 1024).expect("pool");
    let disk = RegionCache::open_with_pool(Rc::clone(&driver), cfg, Some(pool))
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(64, 8 * 1024 * 1024),
      disk,
      AlwaysAdmit,
    );

    // Four 4 KiB blocks cross the 16 KiB threshold, so the whole batch bypasses stage_buf.
    for i in 0_u64..4 {
      cache.insert_admitted_bytes(
        mk_key(941, i * 4096, 4096),
        CacheBytes::Slice(Rc::from(vec![(i as u8).wrapping_add(1); 4096])),
        CacheHint::Normal,
      );
    }
    let _ = cache.try_drain_writes().await.expect("drain direct batch");
    assert!(
      cache.disk().direct_write_cnt() > 0,
      "expected direct multi-entry batch write"
    );
    assert!(
      cache.disk().fixed_write_cnt() > 0,
      "expected fixed-buffer direct batch write"
    );
    assert_eq!(cache.disk().buffered_bytes(), 0);
    for i in 0_u64..4 {
      let got = cache
        .get_cached_bytes(mk_key(941, i * 4096, 4096), CacheHint::Normal)
        .await
        .expect("lookup direct")
        .expect("direct entry readable");
      let expected = [(i as u8).wrapping_add(1); 4096];
      assert_eq!(got.as_slice(), &expected[..]);
    }

    // Two more blocks stay below write_buf_byte and must remain tail-staged.
    for i in 4_u64..6 {
      cache.insert_admitted_bytes(
        mk_key(941, i * 4096, 4096),
        CacheBytes::Slice(Rc::from(vec![(i as u8).wrapping_add(1); 4096])),
        CacheHint::Normal,
      );
    }
    let mut tail_staged = false;
    for _ in 0..64 {
      yield_now().await;
      if cache.disk().buffered_bytes() > 0 {
        tail_staged = true;
        break;
      }
    }
    assert!(
      tail_staged,
      "remainder below write_buf_byte must stay staged in stage_buf"
    );
    for i in 4_u64..6 {
      let got = cache
        .get_cached_bytes(mk_key(941, i * 4096, 4096), CacheHint::Normal)
        .await
        .expect("lookup staged")
        .expect("staged entry readable");
      let expected = [(i as u8).wrapping_add(1); 4096];
      assert_eq!(got.as_slice(), &expected[..]);
    }
    cache.try_drain_writes().await.expect("flush tail");
    assert_eq!(cache.disk().buffered_bytes(), 0);
    cache.close().await.expect("close batch cache");
    drop(cache);
    yield_now().await;

    // Mid-flight invalidation of a direct batch member must tombstone and recover cleanly.
    let cf_mid = RegionCfg::new("/os4_04_batch_midflight", 2, 128 * 1024)
      .with_direct(true)
      .with_write_buf_byte(16 * 1024)
      .with_fixed_buf_pool(0, 0)
      .with_recover_mode(RecoverMode::Safe);
    let disk_mid = RegionCache::open(Rc::clone(&driver), cf_mid.clone())
      .await
      .expect("open midflight");
    let cache_mid = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(64, 8 * 1024 * 1024),
      disk_mid,
      AlwaysAdmit,
    );
    for i in 0_u64..4 {
      cache_mid.insert_admitted_bytes(
        mk_key(942, i * 4096, 4096),
        CacheBytes::Slice(Rc::from(vec![(i as u8).wrapping_add(0x20); 4096])),
        CacheHint::Normal,
      );
    }
    let k_invalid = mk_key(942, 4096, 4096);
    IoGate::set_permits(&driver.write_gate, Some(0));
    let base_entered = driver.write_gate.borrow().entered;
    {
      let mut drain_fut = pin!(cache_mid.try_drain_writes());
      poll_fn(|cx| {
        if driver.write_gate.borrow().entered > base_entered {
          return Poll::Ready(());
        }
        assert!(drain_fut.as_mut().poll(cx).is_pending());
        if driver.write_gate.borrow().entered > base_entered {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
      assert_eq!(driver.write_gate.borrow().entered, base_entered + 1);
      assert!(cache_mid.invalidate(k_invalid));
      IoGate::set_permits(&driver.write_gate, None);
      let _ = drain_fut.await.expect("drain after midflight invalidate");
    }
    assert!(
      cache_mid.disk().direct_write_cnt() > 0,
      "mid-flight batch must still use direct multi-entry path"
    );
    assert!(
      cache_mid
        .get_cached_bytes(k_invalid, CacheHint::Normal)
        .await
        .expect("lookup invalidated")
        .is_none(),
      "mid-flight invalidated entry must not be inserted into the index"
    );
    for i in 0_u64..4 {
      if i == 1 {
        continue;
      }
      let got = cache_mid
        .get_cached_bytes(mk_key(942, i * 4096, 4096), CacheHint::Normal)
        .await
        .expect("lookup midflight")
        .expect("remaining direct batch entry readable");
      let expected = [(i as u8).wrapping_add(0x20); 4096];
      assert_eq!(got.as_slice(), &expected[..]);
    }
    cache_mid.close().await.expect("close midflight cache");
    drop(cache_mid);
    yield_now().await;

    let reopened = RegionCache::open(Rc::clone(&driver), cf_mid)
      .await
      .expect("reopen recovery");
    assert_eq!(
      reopened
        .get_rc_checked(&k_invalid.encode())
        .await
        .expect("recover invalidated"),
      None
    );
    for i in 0_u64..4 {
      if i == 1 {
        continue;
      }
      let got = reopened
        .get_rc_checked(&mk_key(942, i * 4096, 4096).encode())
        .await
        .expect("recover entry")
        .expect("recovered entry present");
      let expected = [(i as u8).wrapping_add(0x20); 4096];
      assert_eq!(&got[..], &expected[..]);
    }
    reopened.close().await.expect("close reopened");
  }));
}

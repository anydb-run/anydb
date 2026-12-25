use core::{future::poll_fn, pin::pin, task::Poll};
use std::rc::Rc;

use hio_cache::{
  AlwaysAdmit, CacheBytes, CacheHint, HybridCache, HybridCfg, RecoverMode, RegionCache, RegionCfg,
  WritePolicy,
};
use hio_exec::{Executor, yield_now};
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

use crate::{
  common::mk_key,
  harness::{FixedMockDriver, GatedLoader, IoGate},
};

#[test]
fn lazy_tombstone_remove_skips_invalidated_queued_writes() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_tombstone", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let loader = GatedLoader::new(true, 128);
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(4096, 8 * 1024 * 1024),
      disk,
      loader,
      AlwaysAdmit,
    );

    // Queue 4096 items, then invalidate 1000 of them in O(1) before draining.
    for i in 0_u64..4096 {
      let k = mk_key(7, i * 128, 128);
      let _ = cache
        .fetch_block_rc(b"queue-tombstone", k)
        .await
        .expect("fetch");
    }
    for i in 0_u64..1000 {
      assert!(cache.invalidate(mk_key(7, i * 128, 128)));
    }
    let _flushed = cache.try_drain_writes().await.expect("drain");
    for i in 0_u64..1000 {
      assert!(
        cache
          .get_cached_bytes(mk_key(7, i * 128, 128), CacheHint::Normal)
          .await
          .expect("lookup")
          .is_none(),
        "invalidated queued key {i} must not hit disk"
      );
    }
    let live = cache
      .get_cached_bytes(mk_key(7, 1500 * 128, 128), CacheHint::Normal)
      .await
      .expect("lookup live")
      .expect("non-invalidated queued key must be flushed to disk");
    assert_eq!(live.as_slice(), &[0_u8; 128][..]);
  });
}

#[test]
fn drain_cancel_after_invalidate_removes_stale_disk_entry() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_drain_cancel_inv", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(16, 1024 * 1024),
      disk,
      GatedLoader::new(true, 128),
      AlwaysAdmit,
    );

    let k0 = mk_key(50, 0, 128);
    let k1 = mk_key(50, 128, 128);
    let k2 = mk_key(50, 256, 128);
    let old_val = vec![0x33_u8; 128];

    cache.insert_admitted_bytes(
      k0,
      CacheBytes::Slice(Rc::from(vec![0x10_u8; 128])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k1,
      CacheBytes::Slice(Rc::from(old_val.clone())),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k2,
      CacheBytes::Slice(Rc::from(vec![0x50_u8; 128])),
      CacheHint::Normal,
    );

    // Pause writes so k0 suspends inside file_write_at while k1 & k2 wait on RegionCache::write_queue.
    IoGate::set_permits(&driver.write_gate, Some(0));
    {
      let mut drain_fut = pin!(cache.try_drain_writes());
      poll_fn(|cx| {
        if driver.write_gate.borrow().entered >= 1 {
          return Poll::Ready(());
        }
        assert!(drain_fut.as_mut().poll(cx).is_pending());
        if driver.write_gate.borrow().entered >= 1 {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
      assert_eq!(driver.write_gate.borrow().entered, 1);

      // Invalidate k1 before put_batch_if_live reaches k1, so k1 never writes to disk.
      assert!(cache.invalidate(k1));

      // Let k0 finish and k2 enter write_gate and suspend (k1 is skipped, so entered == 2).
      IoGate::set_permits(&driver.write_gate, Some(1));
      poll_fn(|cx| {
        let _ = drain_fut.as_mut().poll(cx);
        if driver.write_gate.borrow().entered >= 2 {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
      assert_eq!(driver.write_gate.borrow().entered, 2);
      // Cancel try_drain_writes via drop while k2 is still suspended inside flush_stage_locked.
    }

    assert!(
      cache
        .get_cached_bytes(k1, CacheHint::Normal)
        .await
        .expect("lookup")
        .is_none(),
      "invalidated k1 must not resurrect from disk after drain cancel"
    );

    IoGate::set_permits(&driver.write_gate, None);
    let _ = cache.try_drain_writes().await.expect("drain remaining");
    assert_eq!(
      cache
        .get_cached_bytes(k0, CacheHint::Normal)
        .await
        .expect("k0")
        .expect("k0 cached")
        .as_slice(),
      &[0x10_u8; 128][..]
    );
    assert_eq!(
      cache
        .get_cached_bytes(k2, CacheHint::Normal)
        .await
        .expect("k2")
        .expect("k2 cached")
        .as_slice(),
      &[0x50_u8; 128][..]
    );
    assert!(
      cache
        .get_cached_bytes(k1, CacheHint::Normal)
        .await
        .expect("k1")
        .is_none()
    );
  });
}

#[test]
fn remove_during_inflight_preserves_queued_bytes_budget() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_inflight_bytes", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(8, 8192),
      disk,
      GatedLoader::new(true, 4096),
      AlwaysAdmit,
    );

    let ka = mk_key(60, 0, 4096);
    let kb = mk_key(60, 4096, 4096);
    let kc = mk_key(60, 8192, 4096);

    // Put A in-flight while suspended inside file_write_at.
    cache.insert_admitted_bytes(
      ka,
      CacheBytes::Slice(Rc::from(vec![0x11_u8; 4096])),
      CacheHint::Normal,
    );
    IoGate::set_permits(&driver.write_gate, Some(0));
    let mut drain_fut = pin!(cache.try_drain_writes());
    poll_fn(|cx| {
      if driver.write_gate.borrow().entered >= 1 {
        return Poll::Ready(());
      }
      assert!(drain_fut.as_mut().poll(cx).is_pending());
      if driver.write_gate.borrow().entered >= 1 {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;

    // Queue B (4096 B) while A (4096 B) is in-flight -> budget 8192 B is now full.
    cache.insert_admitted_bytes(
      kb,
      CacheBytes::Slice(Rc::from(vec![0x22_u8; 4096])),
      CacheHint::Normal,
    );
    assert_eq!(cache.stats().write_dropped, 0);

    // Invalidate in-flight A: must NOT double-subtract queued_bytes and admit C over budget.
    assert!(cache.invalidate(ka));
    cache.insert_admitted_bytes(
      kc,
      CacheBytes::Slice(Rc::from(vec![0x33_u8; 4096])),
      CacheHint::Normal,
    );
    assert_eq!(
      cache.stats().write_dropped,
      1,
      "queued B (4096B) + inflight A (4096B) must keep 8192B budget full so C is dropped"
    );

    IoGate::set_permits(&driver.write_gate, None);
    let _ = drain_fut.await.expect("drain");
    assert!(
      cache
        .get_cached_bytes(ka, CacheHint::Normal)
        .await
        .expect("ka")
        .is_none()
    );
    assert_eq!(
      cache
        .get_cached_bytes(kb, CacheHint::Normal)
        .await
        .expect("kb")
        .expect("kb cached")
        .as_slice(),
      &[0x22_u8; 4096][..]
    );
    assert!(
      cache
        .get_cached_bytes(kc, CacheHint::Normal)
        .await
        .expect("kc")
        .is_none()
    );
  });
}

#[test]
fn inflight_items_are_not_double_counted_against_max_items() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_inflight_items", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(4, 64 * 1024),
      disk,
      GatedLoader::new(true, 128),
      AlwaysAdmit,
    );

    let k1 = mk_key(61, 0, 128);
    let k2 = mk_key(61, 128, 128);
    let k3 = mk_key(61, 256, 128);
    let k4 = mk_key(61, 384, 128);
    let k5 = mk_key(61, 512, 128);

    cache.insert_admitted_bytes(
      k1,
      CacheBytes::Slice(Rc::from(vec![1_u8; 128])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k2,
      CacheBytes::Slice(Rc::from(vec![2_u8; 128])),
      CacheHint::Normal,
    );

    IoGate::set_permits(&driver.write_gate, Some(0));
    let mut drain_fut = pin!(cache.try_drain_writes());
    poll_fn(|cx| {
      if driver.write_gate.borrow().entered >= 1 {
        return Poll::Ready(());
      }
      assert!(drain_fut.as_mut().poll(cx).is_pending());
      if driver.write_gate.borrow().entered >= 1 {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;

    // 2 items are in-flight out of max_items = 4; 2 more queued items must fit before dropping k5.
    cache.insert_admitted_bytes(
      k3,
      CacheBytes::Slice(Rc::from(vec![3_u8; 128])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k4,
      CacheBytes::Slice(Rc::from(vec![4_u8; 128])),
      CacheHint::Normal,
    );
    assert_eq!(
      cache.stats().write_dropped,
      0,
      "2 inflight + 2 pending == max_items (4) must not drop"
    );

    cache.insert_admitted_bytes(
      k5,
      CacheBytes::Slice(Rc::from(vec![5_u8; 128])),
      CacheHint::Normal,
    );
    assert_eq!(
      cache.stats().write_dropped,
      1,
      "5th item must be dropped when 2 inflight + 2 pending reach max_items (4)"
    );

    IoGate::set_permits(&driver.write_gate, None);
    let _ = drain_fut.await.expect("drain");
    assert_eq!(
      cache
        .get_cached_bytes(k3, CacheHint::Normal)
        .await
        .expect("k3")
        .expect("k3 cached")
        .as_slice(),
      &[3_u8; 128][..]
    );
    assert_eq!(
      cache
        .get_cached_bytes(k4, CacheHint::Normal)
        .await
        .expect("k4")
        .expect("k4 cached")
        .as_slice(),
      &[4_u8; 128][..]
    );
    assert!(
      cache
        .get_cached_bytes(k5, CacheHint::Normal)
        .await
        .expect("k5")
        .is_none()
    );
  });
}

#[test]
fn os4_01_inflight_invalidate_fence_prevents_old_value_resurrection() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/os4_01_fence", 4, 256 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(4096)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(16, 1024 * 1024),
      disk,
      GatedLoader::new(true, 128),
      AlwaysAdmit,
    );

    let k_slow = mk_key(70, 0, 128);
    let k_target = mk_key(70, 128, 128);
    let k_after = mk_key(70, 256, 128);
    let stale_v1 = vec![0xab_u8; 128];

    cache.insert_admitted_bytes(
      k_slow,
      CacheBytes::Slice(Rc::from(vec![0x01_u8; 128])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k_target,
      CacheBytes::Slice(Rc::from(stale_v1)),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k_after,
      CacheBytes::Slice(Rc::from(vec![0x03_u8; 128])),
      CacheHint::Normal,
    );
    // Evict k_target from mem so concurrent lookup hits Tier 2 disk path if leaked.
    cache.set_mem_max_byte(0);
    cache.set_mem_max_byte(4096);

    IoGate::set_permits(&driver.write_gate, Some(0));
    let mut drain_fut = pin!(cache.try_drain_writes());
    poll_fn(|cx| {
      if driver.write_gate.borrow().entered >= 1 {
        return Poll::Ready(());
      }
      assert!(drain_fut.as_mut().poll(cx).is_pending());
      if driver.write_gate.borrow().entered >= 1 {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;

    // Invalidate k_target while k_slow holds the write lock in file_write_at.
    assert!(cache.invalidate(k_target));

    // Release k_slow and let the batch proceed until k_after suspends in file_write_at.
    IoGate::set_permits(&driver.write_gate, Some(1));
    poll_fn(|cx| {
      let _ = drain_fut.as_mut().poll(cx);
      if driver.write_gate.borrow().entered >= 2 {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;

    // While drain is still in-flight on k_after, concurrent read of k_target must NOT resurrect V1.
    let got = cache
      .get_cached_bytes(k_target, CacheHint::Normal)
      .await
      .expect("lookup");
    assert!(
      got.is_none(),
      "invalidated k_target must never resurrect stale V1 from disk/stage_buf during in-flight drain"
    );
    assert_eq!(cache.mem_used_byte(), 0);

    IoGate::set_permits(&driver.write_gate, None);
    let _ = drain_fut.await.expect("drain");
    assert!(
      cache
        .get_cached_bytes(k_target, CacheHint::Normal)
        .await
        .expect("post")
        .is_none()
    );
  });
}

#[test]
fn os4_03_bg_drain_batches_evictions_without_per_item_flush() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/os4_03_batch_bg", 4, 512 * 1024)
      .with_direct(false)
      .with_write_buf_byte(64 * 1024)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    driver.write_cnt.set(0);

    let cache = HybridCache::with_cfg(
      HybridCfg::new(0).with_write_policy(WritePolicy::WriteOnEviction),
      disk,
      GatedLoader::new(true, 4096),
      AlwaysAdmit,
    );

    for i in 0_u64..16 {
      cache.insert_admitted_bytes(
        mk_key(950, i * 4096, 4096),
        CacheBytes::Slice(Rc::from(vec![(i as u8).wrapping_add(1); 4096])),
        CacheHint::Normal,
      );
      yield_now().await;
    }
    for _ in 0..8 {
      yield_now().await;
    }

    assert!(
      driver.write_cnt.get() <= 2,
      "background drain must coalesce 16 x 4 KiB blocks into <= 2 aligned writes under 64 KiB write_buf_byte, got {}",
      driver.write_cnt.get()
    );
    for i in 0_u64..16 {
      let got = cache
        .get_cached_bytes(mk_key(950, i * 4096, 4096), CacheHint::Normal)
        .await
        .expect("lookup")
        .expect("present in stage_buf or disk");
      assert_eq!(got.as_slice()[0], (i as u8).wrapping_add(1));
    }
    cache.close().await.expect("close flushes remaining stage_buf");
  });
}

#[test]
fn os4_03_try_with_cfg_outside_executor_returns_err() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let disk = exec.block_on(async {
    let cfg = RegionCfg::new("/os4_03_no_exec", 2, 32 * 1024)
      .with_direct(false)
      .with_recover_mode(RecoverMode::None);
    RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open")
  });
  let err = HybridCache::try_with_cfg(
    HybridCfg::new(4096),
    disk,
    GatedLoader::new(true, 128),
    AlwaysAdmit,
  )
  .err()
  .expect("try_with_cfg outside executor must return error");
  assert!(err.to_string().contains("executor"));
}

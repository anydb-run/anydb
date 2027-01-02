//! Regression tests for GV6_20, GV6_22, and GV6_51 in `hio_cache`.

mod common;
#[path = "gv6_cache_regressions_test/fault_driver.rs"]
mod fault_driver;
#[path = "k04_reclaim_hybrid/harness.rs"]
mod harness;

use core::{future::poll_fn, mem::take, pin::pin, task::Poll};
use std::rc::Rc;

use common::mk_key;
use fault_driver::{FaultFsDriver, read_region_epoch_from_disk, truncate_region_file};
use hio_buf::io_align;
use hio_cache::{
  AlwaysAdmit, CacheBytes, CacheHint, HybridCache, HybridCfg, RecoverMode, RegionCache, RegionCfg,
  WritePolicy,
};
use hio_exec::Executor;
use hio_trait::{FsDriver, PathView};

use crate::harness::{FixedMockDriver, IoGate};

#[test]
fn gv6_20_flush_cancel_does_not_requeue_failed_entries() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let region_byte = (4 * align) as u64;
    let cfg = RegionCfg::new("/gv6_20_flush_cancel", 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(align * 2)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(64, 16 * 1024 * 1024),
      disk,
      AlwaysAdmit,
    );

    // First item fails with EntryTooLarge; second item succeeds into stage_buf so flush() runs.
    let k_bad = mk_key(20, 0, 128);
    let k_ok = mk_key(20, 128, 128);
    cache.insert_admitted_bytes(
      k_bad,
      CacheBytes::Slice(Rc::from(vec![0x11_u8; region_byte as usize])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k_ok,
      CacheBytes::Slice(Rc::from(vec![0x22_u8; 128])),
      CacheHint::Normal,
    );

    // Pause flush() write so try_drain_writes is cancelled while flush is pending.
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
    }

    IoGate::set_permits(&driver.write_gate, None);
    let stats = cache.stats();
    assert_eq!(stats.write_failed, 1);
    assert_eq!(stats.write_queued, 2);

    // Must converge immediately without re-trying k_bad or livelocking; k_ok was rolled back
    // from stage_buf on flush cancel and is requeued once here.
    let second = cache.try_drain_writes().await.expect("subsequent drain");
    assert_eq!(second, 1);
    let after = cache.stats();
    assert_eq!(after.write_failed, 1);
    assert_eq!(after.write_queued, 2);
    assert_eq!(after.write_flushed, 1);
    assert!(
      cache
        .get_cached_bytes(k_ok, CacheHint::Normal)
        .await
        .expect("lookup k_ok")
        .is_some()
    );
    cache.close().await.expect("close");
  }));
}

#[test]
fn gv6_20_closed_sink_cancel_keeps_fifo_empty() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let cfg = RegionCfg::new("/gv6_20_closed_cancel", 2, (8 * align) as u64)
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
      AlwaysAdmit,
    );

    let k = mk_key(21, 0, 128);
    cache.insert_admitted_bytes(
      k,
      CacheBytes::Slice(Rc::from(vec![0x33_u8; 128])),
      CacheHint::Normal,
    );
    IoGate::set_permits(&driver.write_gate, Some(0));
    {
      let mut close_fut = pin!(cache.close());
      let mut wait_fut = pin!(IoGate::wait_entered(&driver.write_gate, 1));
      poll_fn(|cx| {
        if wait_fut.as_mut().poll(cx).is_ready() {
          return Poll::Ready(());
        }
        assert!(close_fut.as_mut().poll(cx).is_pending());
        wait_fut.as_mut().poll(cx)
      })
      .await;
    }

    IoGate::set_permits(&driver.write_gate, None);
    let stats = cache.stats();
    assert_eq!(stats.write_queued, 1);
    assert_eq!(stats.write_flushed, 0);
    assert_eq!(
      cache
        .try_drain_writes()
        .await
        .expect("drain after closed cancel"),
      0
    );
  }));
}

#[test]
fn gv6_22_in_place_reclaim_failure_advances_next_gen() {
  let driver = Rc::new(FaultFsDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let region_byte = (4 * align) as u64;
    let payload_cap = (3 * align) as usize;
    let cfg = RegionCfg::new("/gv6_22_inplace", 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(payload_cap)
      .with_reclaim_invalid_ratio_pct(0)
      .with_reinsert_max_bytes(0)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");

    let big = vec![0x5a_u8; payload_cap - 128];
    // Region 0 (epoch 1) -> flush -> Region 1 (epoch 2).
    cache.put(b"k0", &big).await.expect("put r0");
    cache.flush().await.expect("flush r0");
    cache.put(b"k1", &big).await.expect("put r1");
    cache.flush().await.expect("flush r1");

    // Next put forces reclaim of Region 0 (would use new_gen = 3); inject write fault on sector 0 write.
    driver.write_fault.set(1);
    let err = cache.put(b"k2", &big).await;
    assert!(err.is_err(), "expected reclaim write fault");

    // Retry must advance to new_gen = 4 instead of reusing 3.
    cache.put(b"k2", &big).await.expect("retry put");
    cache.flush().await.expect("flush r0");
    let epoch = read_region_epoch_from_disk(&driver, "/gv6_22_inplace/region_0000.acache").await;
    assert_eq!(epoch, 4, "failed new_gen=3 must never be reused");
    cache.close().await.expect("close");
  }));
}

#[test]
fn gv6_22_size_replace_rename_failure_quarantines_and_recovers() {
  let driver = Rc::new(FaultFsDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let large_byte = (8 * align) as u64;
    let small_byte = (4 * align) as u64;
    let cfg = RegionCfg::new("/gv6_22_resize", 2, large_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_reclaim_invalid_ratio_pct(0)
      .with_reinsert_max_bytes(0)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");

    let chunk = vec![2_u8; (3 * align) - 64];
    // Write to region 0, then fill region 1 so next reclaim targets region 0.
    cache.put(b"seed-0a", &chunk).await.expect("seed 0a");
    cache.put(b"seed-0b", &chunk).await.expect("seed 0b");
    cache.put(b"fill-1a", &chunk).await.expect("fill 1a");
    cache.put(b"fill-1b", &chunk).await.expect("fill 1b");

    // Force size mismatch on region 0's open file so reclaim enters size-replace branch.
    truncate_region_file(&driver, "/gv6_22_resize/region_0000.acache", small_byte).await;

    driver.rename_fault.set(1);
    let err = cache.put(b"trigger-replace", &chunk).await;
    assert!(err.is_err(), "expected rename fault during replace");

    // Ensure no `.tmp` leaked on disk.
    let entries = driver
      .fs_read_dir(PathView::new(b"/gv6_22_resize"))
      .await
      .expect("readdir");
    assert!(
      entries
        .iter()
        .all(|e| !e.name.as_bytes().ends_with(b".tmp")),
      "stale .tmp file must be cleaned up on commit_tmp_region failure"
    );

    // Subsequent put must deterministically recover the region via init_region instead of getting stuck.
    cache
      .put(b"after-recover", &chunk)
      .await
      .expect("recover and write");
    assert_eq!(
      cache
        .get_rc(b"after-recover")
        .await
        .expect("get after recover")
        .as_deref(),
      Some(chunk.as_slice())
    );
    cache.close().await.expect("close");
  }));
}

#[test]
fn gv6_22_size_replace_cancel_cleans_tmp_and_recovers() {
  let driver = Rc::new(FaultFsDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let large_byte = (8 * align) as u64;
    let small_byte = (4 * align) as u64;
    let cfg = RegionCfg::new("/gv6_22_cancel", 2, large_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_reclaim_invalid_ratio_pct(0)
      .with_reinsert_max_bytes(0)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let chunk = vec![3_u8; (3 * align) - 64];
    cache.put(b"seed-0a", &chunk).await.expect("seed 0a");
    cache.put(b"seed-0b", &chunk).await.expect("seed 0b");
    cache.put(b"fill-1a", &chunk).await.expect("fill 1a");
    cache.put(b"fill-1b", &chunk).await.expect("fill 1b");

    truncate_region_file(&driver, "/gv6_22_cancel/region_0000.acache", small_byte).await;

    // Pause during fs_rename and drop the put future.
    {
      let mut g = driver.rename_gate.borrow_mut();
      g.permits = Some(0);
    }
    {
      let mut put_fut = pin!(cache.put(b"cancel-replace", &chunk));
      poll_fn(|cx| {
        if driver.rename_gate.borrow().entered >= 1 {
          return Poll::Ready(());
        }
        assert!(put_fut.as_mut().poll(cx).is_pending());
        if driver.rename_gate.borrow().entered >= 1 {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
    }
    {
      let wakers = {
        let mut g = driver.rename_gate.borrow_mut();
        g.permits = None;
        take(&mut g.wakers)
      };
      for w in wakers {
        w.wake();
      }
    }

    // Subsequent put recovers cleanly and cleans up the `.tmp` file.
    cache
      .put(b"recovered", &chunk)
      .await
      .expect("recover write");
    let entries = driver
      .fs_read_dir(PathView::new(b"/gv6_22_cancel"))
      .await
      .expect("readdir");
    assert!(
      entries
        .iter()
        .all(|e| !e.name.as_bytes().ends_with(b".tmp")),
      "cancelled .tmp file must be unlinked on next reclaim"
    );
    assert_eq!(
      cache.get_rc(b"recovered").await.expect("get").as_deref(),
      Some(chunk.as_slice())
    );
    cache.close().await.expect("close");
  }));
}

#[test]
fn gv6_51_reinsert_coalesces_adjacent_hot_reads() {
  let driver = Rc::new(FaultFsDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let region_byte = (8 * align) as u64;
    let payload_cap = (7 * align) as usize;
    let cfg = RegionCfg::new("/gv6_51_coalesce", 3, region_byte)
      .with_direct(false)
      .with_write_buf_byte(payload_cap)
      .with_reclaim_invalid_ratio_pct(0)
      .with_reinsert_max_bytes(payload_cap / 2)
      .with_hot_hit_threshold(2)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");

    // Seed 8 adjacent small hot items in Region 0 and warm them up (>= 2 hits each).
    for i in 0_u32..8 {
      let key = format!("hot-{i:02}");
      cache
        .put(key.as_bytes(), &[i as u8 + 1; 256])
        .await
        .expect("put hot");
    }
    cache.flush().await.expect("flush r0");
    for _ in 0..2 {
      for i in 0_u32..8 {
        let key = format!("hot-{i:02}");
        assert!(cache.get_rc(key.as_bytes()).await.expect("hit").is_some());
      }
    }

    // Fill Regions 1 & 2 so Region 0 is reclaimed.
    let filler = vec![0x77_u8; payload_cap - align];
    cache.put(b"fill-1", &filler).await.expect("fill1");
    cache.flush().await.expect("flush1");
    cache.put(b"fill-2", &filler).await.expect("fill2");
    cache.flush().await.expect("flush2");

    driver.read_cnt.set(0);
    // Trigger reclaim of Region 0 while leaving ample reserve room for hot reinserts.
    cache
      .put(b"trigger", &[0x88_u8; 256])
      .await
      .expect("trigger");
    let reclaim_reads = driver.read_cnt.get();

    assert!(cache.reinserted_entry_cnt() >= 8);
    assert!(
      reclaim_reads <= 2,
      "expected coalesced span read (<= 2 reads for 8 adjacent entries), got {reclaim_reads}"
    );
    for i in 0_u32..8 {
      let key = format!("hot-{i:02}");
      assert_eq!(
        cache
          .get_rc(key.as_bytes())
          .await
          .expect("after")
          .as_deref(),
        Some([i as u8 + 1; 256].as_slice())
      );
    }
    cache.close().await.expect("close");
  }));
}

#[test]
fn gv6_20_flush_cancel_does_not_requeue_ok_false_entries() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let cfg = RegionCfg::new("/gv6_20_ok_false", 2, (8 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(align)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(64, 16 * 1024 * 1024),
      disk,
      AlwaysAdmit,
    );
    let k_first = mk_key(22, 0, 128);
    let k_rejected = mk_key(22, 128, 128);
    let k_ok = mk_key(22, 256, 128);
    cache.insert_admitted_bytes(
      k_first,
      CacheBytes::Slice(Rc::from(vec![0x11_u8; align - 64])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k_rejected,
      CacheBytes::Slice(Rc::from(vec![0x22_u8; 128])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k_ok,
      CacheBytes::Slice(Rc::from(vec![0x33_u8; 128])),
      CacheHint::Normal,
    );
    IoGate::set_permits(&driver.write_gate, Some(0));
    {
      let mut drain_fut = pin!(cache.try_drain_writes());
      let mut wait_first = pin!(IoGate::wait_entered(&driver.write_gate, 1));
      poll_fn(|cx| {
        if wait_first.as_mut().poll(cx).is_ready() {
          return Poll::Ready(());
        }
        assert!(drain_fut.as_mut().poll(cx).is_pending());
        wait_first.as_mut().poll(cx)
      })
      .await;
      assert!(cache.invalidate(k_rejected));
      IoGate::set_permits(&driver.write_gate, Some(1));
      let mut wait_second = pin!(IoGate::wait_entered(&driver.write_gate, 2));
      poll_fn(|cx| {
        if wait_second.as_mut().poll(cx).is_ready() {
          return Poll::Ready(());
        }
        assert!(drain_fut.as_mut().poll(cx).is_pending());
        wait_second.as_mut().poll(cx)
      })
      .await;
    }
    IoGate::set_permits(&driver.write_gate, None);
    assert_eq!(cache.stats().write_failed, 0);
    assert_eq!(cache.try_drain_writes().await.expect("second drain"), 1);
    assert!(
      cache
        .get_cached_bytes(k_rejected, CacheHint::Normal)
        .await
        .expect("k_rejected")
        .is_none()
    );
    assert!(
      cache
        .get_cached_bytes(k_ok, CacheHint::Normal)
        .await
        .expect("k_ok")
        .is_some()
    );
    cache.close().await.expect("close");
  }));
}

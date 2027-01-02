//! Regression tests for `R5L6_01`..`R5L6_05` inside `hio_cache`:
//! initialized `FixedBuf` direct writes, concurrent `direct_batch`/`remove` and cancel safety,
//! multi-sector torn batch recovery + I/O error propagation + `u64::MAX` epoch rejection,
//! single-pass cross-window recovery without re-reads, and earliest-err/`SinkClock`/stats fidelity.

#[path = "k04_reclaim_hybrid/harness.rs"]
mod harness;

#[path = "common/mod.rs"]
mod common;

use core::{pin::pin, task::Poll, time::Duration};
use std::{path::Path, rc::Rc, thread::sleep};

use common::mk_key;
use crc32c_simd::crc32c;
use futures_util_helper::{poll_once, test_fail};
use harness::{FixedMockDriver, IoGate};
use hio_buf::io_align;
use hio_cache::{
  BATCH_HDR_LEN, CacheBytes, CacheHint, DiskCacheErr, HybridCache, HybridCfg, PutOutcome,
  REGION_HDR_LEN, REGION_MAGIC, RecoverMode, RegionCache, RegionCfg, WritePolicy,
};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_fs::{FixedBufPool, OpenOpt};
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

mod futures_util_helper {
  use core::{
    fmt::Display,
    future::Future,
    pin::Pin,
    ptr::null,
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
  };

  pub fn test_fail<T>(msg: impl Display) -> Result<T, String> {
    Err(msg.to_string())
  }

  fn noop_waker() -> Waker {
    unsafe fn clone(_: *const ()) -> RawWaker {
      RawWaker::new(null(), &VTABLE)
    }
    unsafe fn noop(_: *const ()) {}
    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
    // SAFETY: stateless vtable functions perform no dereferences.
    unsafe { Waker::from_raw(RawWaker::new(null(), &VTABLE)) }
  }

  pub fn poll_once<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    fut.poll(&mut cx)
  }
}

async fn read_raw_mock(driver: &Rc<MockDriver>, path: &Path) -> Result<Vec<u8>, String> {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .open(path)
    .await
    .map_err(|e| format!("open raw: {e}"))?;
  let st = file.stat().await.map_err(|e| format!("stat raw: {e}"))?;
  let (res, buf) = file.read_exact_at(vec![0_u8; st.size as usize], 0).await;
  res.map_err(|e| format!("read raw: {e}"))?;
  file.close().await.map_err(|e| format!("close raw: {e}"))?;
  Ok(buf)
}

async fn write_raw_mock(driver: &Rc<MockDriver>, path: &Path, data: Vec<u8>) -> Result<(), String> {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .write(true)
    .open(path)
    .await
    .map_err(|e| format!("open raw rw: {e}"))?;
  file
    .set_len(0)
    .await
    .map_err(|e| format!("truncate raw: {e}"))?;
  let (res, _) = file.write_all_at(data, 0).await;
  res.map_err(|e| format!("write raw: {e}"))?;
  file
    .close()
    .await
    .map_err(|e| format!("close raw rw: {e}"))?;
  Ok(())
}

#[test]
fn r5l6_01_fixed_buf_direct_batch_initializes_and_recovers() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let res = exec.block_on(hio_exec::cold_pin(|| async {
    let pool = FixedBufPool::new(Rc::clone(&driver), 4, 64 * 1024)
      .map_err(|e| format!("fixed pool: {e}"))?;
    let dir = Path::new("/r5l6_01_fixed_direct");
    let cfg = RegionCfg::new(dir, 2, 64 * io_align() as u64)
      .with_direct(true)
      .with_write_buf_byte(4096)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open_with_pool(Rc::clone(&driver), cfg.clone(), Some(pool))
      .await
      .map_err(|e| format!("open: {e}"))?;

    let v1 = vec![0x6a_u8; 8192];
    cache
      .put(b"direct-big-1", &v1)
      .await
      .map_err(|e| format!("put v1: {e}"))?;
    if cache.fixed_write_cnt() == 0 {
      return test_fail("expected direct_batch to use FixedBufPool");
    }
    let got1 = cache
      .get_rc_checked(b"direct-big-1")
      .await
      .map_err(|e| format!("get v1: {e}"))?;
    if got1.as_deref() != Some(v1.as_slice()) {
      return test_fail("direct_batch payload mismatch");
    }

    // EntryTooLarge must reject cleanly before poisoning FixedBufPool.
    let huge = vec![0x11_u8; 5 * 1024 * 1024];
    match cache.put(b"too-big", &huge).await {
      Err(DiskCacheErr::EntryTooLarge) => {}
      other => return test_fail(format!("expected EntryTooLarge, got {other:?}")),
    }

    let v2 = vec![0x7b_u8; 8192];
    cache
      .put(b"direct-big-2", &v2)
      .await
      .map_err(|e| format!("put v2: {e}"))?;
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .map_err(|e| format!("strict reopen: {e}"))?;
    let r1 = reopened
      .get_rc_checked(b"direct-big-1")
      .await
      .map_err(|e| format!("reopen get1: {e}"))?;
    let r2 = reopened
      .get_rc_checked(b"direct-big-2")
      .await
      .map_err(|e| format!("reopen get2: {e}"))?;
    if r1.as_deref() != Some(v1.as_slice()) || r2.as_deref() != Some(v2.as_slice()) {
      return test_fail("strict recover mismatch after FixedBufPool direct_batch");
    }
    reopened
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;
    Ok(())
  }));
  assert_eq!(res, Ok(()));
}

#[test]
fn r5l6_02_concurrent_direct_batch_and_remove_prevents_resurrection() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let res = exec.block_on(hio_exec::cold_pin(|| async {
    let dir = Path::new("/r5l6_02_conc_remove");
    let cfg = RegionCfg::new(dir, 2, 128 * 1024)
      .with_direct(false)
      .with_write_buf_byte(4096)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;

    IoGate::set_permits(&driver.write_gate, Some(0));
    let c_put = cache.clone();
    let val = vec![0x5c_u8; 8192];
    let v_put = val.clone();
    let put_task = spawn_local(async move { c_put.put(b"race-key", &v_put).await });

    IoGate::wait_entered(&driver.write_gate, 1).await;
    if !cache.remove(b"race-key") {
      return test_fail("remove must match active in-flight direct_batch key");
    }
    IoGate::set_permits(&driver.write_gate, None);
    put_task
      .await
      .map_err(|e| format!("join put: {e}"))?
      .map_err(|e| format!("put err: {e}"))?;

    let live = cache
      .get_rc(b"race-key")
      .await
      .map_err(|e| format!("get after race: {e}"))?;
    if live.is_some() {
      return test_fail("deleted key resurrected in memory after direct_batch completed");
    }
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let strict = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .map_err(|e| format!("strict reopen: {e}"))?;
    let rec = strict
      .get_rc(b"race-key")
      .await
      .map_err(|e| format!("strict get: {e}"))?;
    if rec.is_some() {
      return test_fail("deleted key resurrected across restart after direct_batch race");
    }
    strict
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;
    Ok(())
  }));
  assert_eq!(res, Ok(()));
}

#[test]
fn r5l6_02_cancelled_direct_batch_invalidate_prevents_resurrection_and_overwrite() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let res = exec.block_on(hio_exec::cold_pin(|| async {
    let dir = Path::new("/r5l6_02_cancel_direct");
    let reg_cfg = RegionCfg::new(dir, 2, 128 * 1024)
      .with_direct(false)
      .with_write_buf_byte(4096)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), reg_cfg.clone())
      .await
      .map_err(|e| format!("open disk: {e}"))?;
    let cache = HybridCache::with_cfg(
      HybridCfg::new(1024).with_write_policy(WritePolicy::WriteOnEviction),
      disk,
      hio_cache::AlwaysAdmit,
    );

    let k_base = mk_key(201, 0, 8192);
    let v_base = vec![0x1a_u8; 8192];
    cache.insert_admitted_bytes(
      k_base,
      CacheBytes::Slice(Rc::from(v_base.clone())),
      CacheHint::Normal,
    );
    cache
      .try_drain_writes()
      .await
      .map_err(|e| format!("drain base: {e}"))?;

    let k_cancel = mk_key(202, 0, 8192);
    let v_cancel = vec![0x2b_u8; 8192];
    IoGate::set_permits(&driver.write_gate, Some(0));
    cache.insert_admitted_bytes(
      k_cancel,
      CacheBytes::Slice(Rc::from(v_cancel)),
      CacheHint::Normal,
    );

    {
      let mut drain_fut = pin!(cache.try_drain_writes());
      for _ in 0..32 {
        if matches!(poll_once(drain_fut.as_mut()), Poll::Ready(_)) {
          return test_fail("drain should be blocked on write_gate");
        }
        if driver.write_gate.borrow().entered >= 1 {
          break;
        }
        yield_now().await;
      }
      if driver.write_gate.borrow().entered == 0 {
        return test_fail("expected submitted direct_batch write on write_gate");
      }
      if !cache.invalidate(k_cancel) {
        return test_fail("invalidate must match cancelled direct_batch key");
      }
    }

    IoGate::set_permits(&driver.write_gate, None);
    let k_next = mk_key(203, 0, 8192);
    let v_next = vec![0x3c_u8; 8192];
    cache.insert_admitted_bytes(
      k_next,
      CacheBytes::Slice(Rc::from(v_next.clone())),
      CacheHint::Normal,
    );
    cache
      .try_drain_writes()
      .await
      .map_err(|e| format!("drain after cancel: {e}"))?;
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let reopened = RegionCache::open(
      Rc::clone(&driver),
      reg_cfg.with_recover_mode(RecoverMode::Safe),
    )
    .await
    .map_err(|e| format!("safe reopen: {e}"))?;
    let got_base = reopened
      .get_rc_checked(&k_base.encode())
      .await
      .map_err(|e| format!("get base: {e}"))?;
    let got_cancel = reopened
      .get_rc(&k_cancel.encode())
      .await
      .map_err(|e| format!("get cancel: {e}"))?;
    let got_next = reopened
      .get_rc_checked(&k_next.encode())
      .await
      .map_err(|e| format!("get next: {e}"))?;
    if got_base.as_deref() != Some(v_base.as_slice()) {
      return test_fail("cancelled write corrupted prior committed batch");
    }
    if got_cancel.is_some() {
      return test_fail("invalidated cancelled direct_batch resurrected after reopen");
    }
    if got_next.as_deref() != Some(v_next.as_slice()) {
      return test_fail("subsequent write missing after tainted reclaim");
    }
    reopened
      .close()
      .await
      .map_err(|e| format!("close reopened: {e}"))?;
    Ok(())
  }));
  assert_eq!(res, Ok(()));
}

#[test]
fn r5l6_03_torn_multi_sector_batch_hdr_safe_truncates_strict_corrupt() {
  let res: Result<(), String> = match MockDriver::new(&DriverCfg::new()) {
    Err(e) => Err(format!("mock driver: {e}")),
    Ok((driver, _wake)) => {
      let exec = Executor::with_driver_clock(Rc::clone(&driver));
      exec.block_on(hio_exec::cold_pin(|| async {
        let dir = Path::new("/r5l6_03_torn_64k");
        let cfg = RegionCfg::new(dir, 2, 64 * io_align() as u64)
          .with_direct(false)
          .with_write_buf_byte(16 * io_align());
        let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
          .await
          .map_err(|e| format!("open: {e}"))?;

        let v_keep = vec![0x41_u8; io_align()];
        cache
          .put(b"keep-1", &v_keep)
          .await
          .map_err(|e| format!("put keep-1: {e}"))?;
        cache.flush().await.map_err(|e| format!("flush 1: {e}"))?;

        for idx in 0_u32..14 {
          let key = format!("torn-{idx:02}");
          let val = vec![0x50 + (idx as u8); io_align()];
          cache
            .put(key.as_bytes(), &val)
            .await
            .map_err(|e| format!("put torn-{idx}: {e}"))?;
        }
        cache.close().await.map_err(|e| format!("close: {e}"))?;

        // Corrupt Batch 2's leading BatchHdr sector while leaving its remaining ~14 sectors non-zero.
        let r0 = dir.join("region_0000.acache");
        let mut raw = read_raw_mock(&driver, &r0).await?;
        let b2_off = 3 * io_align();
        raw[b2_off..b2_off + BATCH_HDR_LEN].fill(0xa5);
        write_raw_mock(&driver, &r0, raw).await?;

        match RegionCache::open(
          Rc::clone(&driver),
          cfg.clone().with_recover_mode(RecoverMode::Strict),
        )
        .await
        {
          Err(DiskCacheErr::Corrupt) => {}
          Ok(_) => return test_fail("Strict must fail on torn multi-sector BatchHdr"),
          Err(other) => return test_fail(format!("Strict expected Corrupt, got {other}")),
        }

        let safe = RegionCache::open(
          Rc::clone(&driver),
          cfg.clone().with_recover_mode(RecoverMode::Safe),
        )
        .await
        .map_err(|e| format!("Safe must truncate torn tail batch: {e}"))?;
        let got_keep = safe
          .get_rc_checked(b"keep-1")
          .await
          .map_err(|e| format!("get keep-1: {e}"))?;
        if got_keep.as_deref() != Some(v_keep.as_slice()) {
          return test_fail("committed keep-1 lost after Safe truncation");
        }
        if safe.len() != 1 {
          return test_fail(format!(
            "expected len == 1 after Safe truncate, got {}",
            safe.len()
          ));
        }
        safe
          .put(b"after-safe", b"ok")
          .await
          .map_err(|e| format!("put after safe: {e}"))?;
        safe.close().await.map_err(|e| format!("close safe: {e}"))?;

        let strict_after = RegionCache::open(
          Rc::clone(&driver),
          cfg.with_recover_mode(RecoverMode::Strict),
        )
        .await
        .map_err(|e| format!("strict reopen after truncate: {e}"))?;
        if strict_after.len() != 2 {
          return test_fail("expected both keep-1 and after-safe after Strict reopen");
        }
        strict_after
          .close()
          .await
          .map_err(|e| format!("close strict_after: {e}"))?;
        Ok(())
      }))
    }
  };
  assert_eq!(res, Ok(()));
}

#[test]
fn r5l6_03_eio_open_scan_and_u64_max_and_bad_cfg_rejected() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let res = exec.block_on(hio_exec::cold_pin(|| async {
    let dir = Path::new("/r5l6_03_eio_epoch");
    let bad_cfg =
      RegionCfg::new(dir, 2, 4 * io_align() as u64).with_write_buf_byte(3 * io_align() + 1);
    match RegionCache::open(Rc::clone(&driver), bad_cfg).await {
      Err(DiskCacheErr::InvalidCfg) => {}
      Ok(_) => return test_fail("write_buf_byte > region_byte - align must fail"),
      Err(other) => return test_fail(format!("expected InvalidCfg, got {other}")),
    }

    let cfg = RegionCfg::new(dir, 2, 8 * io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;
    cache
      .put(b"k-io", b"v-io")
      .await
      .map_err(|e| format!("put: {e}"))?;
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    // 1. EIO in open_and_read_epoch must propagate as DiskCacheErr::Io in both Safe and Strict.
    for mode in [RecoverMode::Safe, RecoverMode::Strict] {
      driver.read_fault.set(1);
      match RegionCache::open(Rc::clone(&driver), cfg.clone().with_recover_mode(mode)).await {
        Err(DiskCacheErr::Io(_)) => {}
        Ok(_) => return test_fail("open EIO was swallowed as Ok"),
        Err(other) => return test_fail(format!("open EIO masked as {other} under {mode:?}")),
      }
    }

    // 2. EIO during scan_region_into_index (read #1 is sector 0, read #2 is batch scan) must propagate Io.
    for mode in [RecoverMode::Safe, RecoverMode::Strict] {
      driver.read_cnt.set(0);
      IoGate::set_permits(&driver.read_gate, Some(1));
      let d_clone = Rc::clone(&driver);
      let cfg_mode = cfg.clone().with_recover_mode(mode);
      let reopen_fut = spawn_local(async move { RegionCache::open(d_clone, cfg_mode).await });
      IoGate::wait_entered(&driver.read_gate, 2).await;
      driver.read_fault.set(1);
      IoGate::set_permits(&driver.read_gate, None);
      match reopen_fut.await.map_err(|e| format!("join: {e}"))? {
        Err(DiskCacheErr::Io(_)) => {}
        Ok(_) => return test_fail("scan EIO was swallowed as Ok"),
        Err(other) => return test_fail(format!("scan EIO masked as {other} under {mode:?}")),
      }
    }

    // 3. Superblock epoch == u64::MAX must be rejected rather than silently saturated.
    let r0 = dir.join("region_0000.acache");
    let f = OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .map_err(|e| format!("open r0: {e}"))?;
    let st = f.stat().await.map_err(|e| format!("stat r0: {e}"))?;
    let (rd, mut raw) = f.read_exact_at(vec![0_u8; st.size as usize], 0).await;
    rd.map_err(|e| format!("read r0: {e}"))?;
    if raw.get(..4) != Some(&REGION_MAGIC) {
      return test_fail("expected ACRG magic");
    }
    raw[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
    let crc = crc32c(&raw[..REGION_HDR_LEN - 4]);
    raw[REGION_HDR_LEN - 4..REGION_HDR_LEN].copy_from_slice(&crc.to_le_bytes());
    f.set_len(0).await.map_err(|e| format!("truncate: {e}"))?;
    let (wr, _) = f.write_all_at(raw, 0).await;
    wr.map_err(|e| format!("write u64::MAX: {e}"))?;
    f.close().await.map_err(|e| format!("close r0: {e}"))?;

    for mode in [RecoverMode::Safe, RecoverMode::Strict] {
      match RegionCache::open(Rc::clone(&driver), cfg.clone().with_recover_mode(mode)).await {
        Err(DiskCacheErr::InvalidCfg) => {}
        Ok(_) => return test_fail("u64::MAX epoch must fail open"),
        Err(other) => return test_fail(format!("expected InvalidCfg for u64::MAX, got {other}")),
      }
    }
    Ok(())
  }));
  assert_eq!(res, Ok(()));
}

#[test]
fn r5l6_04_cross_window_batch_recover_avoids_reread_and_verifies_once() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let res = exec.block_on(hio_exec::cold_pin(|| async {
    let dir = Path::new("/r5l6_04_no_reread");
    let cfg = RegionCfg::new(dir, 2, 64 * io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(16 * io_align())
      .with_recover_window_byte(io_align());
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;

    for i in 0_u32..12 {
      let key = format!("cw-{i:02}");
      let val = vec![0x30 + (i as u8); io_align()];
      cache
        .put(key.as_bytes(), &val)
        .await
        .map_err(|e| format!("put {i}: {e}"))?;
    }
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    driver.read_cnt.set(0);
    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .map_err(|e| format!("strict reopen: {e}"))?;
    // Expected reads: 1 (sector 0) + 1 (initial one-sector window) + 1 (incremental missing tail) = 3.
    if driver.read_cnt.get() != 3 {
      return test_fail(format!(
        "expected 3 reads without cross-window re-read, got {}",
        driver.read_cnt.get()
      ));
    }
    if reopened.len() != 12 {
      return test_fail(format!("expected 12 entries, got {}", reopened.len()));
    }
    reopened
      .close()
      .await
      .map_err(|e| format!("close reopened: {e}"))?;
    Ok(())
  }));
  assert_eq!(res, Ok(()));
}

#[test]
fn r5l6_05_earliest_last_err_clock_flush_and_close_mem_evicted() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let res = exec.block_on(hio_exec::cold_pin(|| async {
    // 1. Interleaved failed batches must preserve min failed seq error for earlier drain waiter.
    let dir1 = Path::new("/r5l6_05_last_err");
    let d1 = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(dir1, 2, 512 * 1024)
        .with_direct(false)
        .with_write_buf_byte(0)
        .with_recover_mode(RecoverMode::None),
    )
    .await
    .map_err(|e| format!("open d1: {e}"))?;
    let c1 = HybridCache::with_cfg(
      HybridCfg::new(512)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(128, 4 * 1024 * 1024),
      d1,
      hio_cache::AlwaysAdmit,
    );

    IoGate::set_permits(&driver.write_gate, Some(0));
    driver.write_fault.set(33);
    for i in 0_u64..32 {
      c1.insert_admitted_bytes(
        mk_key(51, i * 1024, 1024),
        CacheBytes::Slice(Rc::from(vec![0x11_u8; 1024])),
        CacheHint::Normal,
      );
    }
    // Poll until background task enters batch 1 (`seq = 1..=32`) and sets `draining = true`.
    while driver.write_gate.borrow().entered == 0 {
      yield_now().await;
    }
    // Start drain_to_watermark for `target_seq = 32` while batch 1 is draining, then queue `seq = 33`.
    let drain_32 = spawn_local({
      let c_ref = c1.clone();
      async move { c_ref.try_drain_writes().await }
    });
    yield_now().await;
    c1.insert_admitted_bytes(
      mk_key(51, 32 * 1024, 1024),
      CacheBytes::Slice(Rc::from(vec![0x22_u8; 1024])),
      CacheHint::Normal,
    );

    IoGate::set_permits(&driver.write_gate, None);
    let drain_res = drain_32.await.map_err(|e| format!("join drain_32: {e}"))?;
    if drain_res.is_ok() {
      return test_fail("earlier drain_to_watermark(32) swallowed error after seq=33 failure");
    }
    if c1.stats().write_failed < 32 {
      return test_fail(format!(
        "expected per-item write_failed >= 32, got {}",
        c1.stats().write_failed
      ));
    }
    // `drain_to_watermark(32)` must not wait for `seq = 33`, so settle the later queued write
    // explicitly and clear leftover injected faults before the unrelated `d2` scenario.
    match c1.try_drain_writes().await {
      Ok(_) | Err(DiskCacheErr::Io(_)) => {}
      Err(other) => return test_fail(format!("unexpected seq=33 drain error: {other}")),
    }
    if c1.stats().write_failed < 33 {
      return test_fail(format!(
        "expected seq=33 failure to bump write_failed to 33, got {}",
        c1.stats().write_failed
      ));
    }
    driver.write_fault.set(0);

    // 2. write_flushed only increments after disk flush; close + mem drop does not inflate mem_evicted.
    let dir2 = Path::new("/r5l6_05_stats");
    let d2 = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(dir2, 2, 256 * 1024)
        .with_direct(false)
        .with_write_buf_byte(64 * 1024)
        .with_recover_mode(RecoverMode::None),
    )
    .await
    .map_err(|e| format!("open d2: {e}"))?;
    let c2 = HybridCache::with_cfg(
      HybridCfg::new(16 * 1024)
        .with_write_policy(WritePolicy::WriteThrough)
        .with_write_throttle(64 * 1024, 64 * 1024),
      d2,
      hio_cache::AlwaysAdmit,
    );
    c2.insert_admitted_bytes(
      mk_key(52, 0, 4096),
      CacheBytes::Slice(Rc::from(vec![0x33_u8; 4096])),
      CacheHint::Normal,
    );
    yield_now().await;
    yield_now().await;
    if !c2.disk().has_unflushed() {
      return test_fail("expected 4KiB block staged in write_buf_byte=64KiB");
    }
    if c2.stats().write_flushed != 0 {
      return test_fail("write_flushed must remain 0 while only buffered in stage_buf");
    }
    c2.try_drain_writes()
      .await
      .map_err(|e| format!("drain c2: {e}"))?;
    if c2.stats().write_flushed != 1 {
      return test_fail("write_flushed must equal 1 after explicit disk flush");
    }
    c2.close().await.map_err(|e| format!("close c2: {e}"))?;
    c2.set_mem_max_byte(0);
    if c2.stats().mem_evicted != 0 {
      return test_fail("close/shutdown drop must not inflate mem_evicted");
    }
    if c2.put_bytes(
      mk_key(53, 0, 64 * 1024),
      CacheBytes::Slice(Rc::from(vec![0x44_u8; 64 * 1024])),
      CacheHint::Normal,
    ) != PutOutcome::Admit
    {
      return test_fail("initial full burst inside exec must be allowed");
    }
    if !matches!(
      c2.put_bytes(
        mk_key(53, 64 * 1024, 1024),
        CacheBytes::Slice(Rc::from(vec![0x55_u8; 1024])),
        CacheHint::Normal,
      ),
      PutOutcome::Throttled { .. }
    ) {
      return test_fail("burst exhausted inside exec must throttle");
    }
    Ok(c2)
  }));
  let off_exec = match res {
    Ok(cache) => cache,
    Err(err) => {
      assert_eq!(err, "");
      return;
    }
  };
  drop(exec);
  // First call outside executor anchors monotonic `Instant` fallback at `last_ns` while throttled.
  if !matches!(
    off_exec.put_bytes(
      mk_key(53, 65 * 1024, 1024),
      CacheBytes::Slice(Rc::from(vec![0x66_u8; 1024])),
      CacheHint::Normal,
    ),
    PutOutcome::Throttled { .. }
  ) {
    assert_eq!("expected Throttled before fallback sleep", "");
  }
  // Wait >16 ms outside executor: 64 KiB/s refills >1024 B only if clock advances monotonically.
  sleep(Duration::from_millis(25));
  assert_eq!(
    off_exec.put_bytes(
      mk_key(53, 65 * 1024, 1024),
      CacheBytes::Slice(Rc::from(vec![0x66_u8; 1024])),
      CacheHint::Normal,
    ),
    PutOutcome::Admit
  );
}

//! Regression tests for PF2_05: in-place region reclaim without tmp/rename/sync_dir churn,
//! clean invalidation across Strict/Safe reopen, and bounded per-core scratch capacity reuse.

#![cfg(not(miri))]

mod common;
#[path = "pf2_05_reclaim_scratch_test/driver.rs"]
mod driver;
#[path = "pf2_05_reclaim_scratch_test/fault.rs"]
mod fault;

use core::{
  alloc::{GlobalAlloc, Layout},
  cell::Cell,
};
use std::{alloc::System, path::Path, rc::Rc};

use common::mk_key;
use driver::ReclaimTrackDriver;
use hio_buf::io_align;
use hio_cache::{
  AlwaysAdmit, CacheBytes, CacheHint, DatasetIdentity, HybridCache, HybridCfg, RecoverMode,
  RegionCache, RegionCfg, WritePolicy,
};
use hio_exec::Executor;
use hio_fs::{FixedBufPool, OpenOpt};

const FIXED_FRAME_OVERHEAD: usize = 80;

thread_local! {
  static ARMED: Cell<bool> = const { Cell::new(false) };
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
  static ALLOC_BYTE: Cell<usize> = const { Cell::new(0) };
  static DEALLOC_BYTE: Cell<usize> = const { Cell::new(0) };
  static MAX_ALLOC_BYTE: Cell<usize> = const { Cell::new(0) };
}

struct CountAlloc;

#[inline]
fn note_alloc(byte: usize) {
  ARMED.with(|armed| {
    if armed.get() {
      ALLOC_CNT.with(|cnt| cnt.set(cnt.get() + 1));
      ALLOC_BYTE.with(|total| total.set(total.get() + byte));
      MAX_ALLOC_BYTE.with(|max| max.set(max.get().max(byte)));
    }
  });
}

#[inline]
fn note_dealloc(byte: usize) {
  ARMED.with(|armed| {
    if armed.get() {
      DEALLOC_BYTE.with(|total| total.set(total.get() + byte));
    }
  });
}

// SAFETY: forwards all allocations and deallocations to `System` unchanged.
unsafe impl GlobalAlloc for CountAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` is passed straight through to `System`.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      note_alloc(layout.size());
    }
    ptr
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` is passed straight through to `System`.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      note_alloc(layout.size());
    }
    ptr
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: `ptr`, `layout`, and `new_size` are forwarded unchanged to `System`.
    let out = unsafe { System.realloc(ptr, layout, new_size) };
    if !out.is_null() {
      note_dealloc(layout.size());
      note_alloc(new_size);
    }
    out
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    note_dealloc(layout.size());
    // SAFETY: `ptr` and `layout` are forwarded unchanged to `System`.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountAlloc = CountAlloc;

struct AllocStats {
  alloc_cnt: usize,
  alloc_byte: usize,
}

fn alloc_in<T>(body: impl FnOnce() -> T) -> (T, AllocStats) {
  ALLOC_CNT.with(|c| c.set(0));
  ALLOC_BYTE.with(|b| b.set(0));
  DEALLOC_BYTE.with(|d| d.set(0));
  MAX_ALLOC_BYTE.with(|m| m.set(0));
  ARMED.with(|a| a.set(true));
  let out = body();
  ARMED.with(|a| a.set(false));
  (
    out,
    AllocStats {
      alloc_cnt: ALLOC_CNT.with(Cell::get),
      alloc_byte: ALLOC_BYTE.with(Cell::get),
    },
  )
}

#[test]
fn pf2_05_in_place_reclaim_avoids_tmp_rename_sync_dir_and_invalidates_across_reopen()
-> Result<(), String> {
  let driver = ReclaimTrackDriver::new()?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let align = io_align();
  let region_byte = (8 * align) as u64;
  let val_len = align - FIXED_FRAME_OVERHEAD - 8;
  let dataset_id = DatasetIdentity::new([0x11; 16], [0x22; 16], 9).expect("valid dataset_id");
  let dir = Path::new("/pf2_05_in_place_reclaim");

  exec.block_on(hio_exec::cold_pin(|| async {
    let cfg = RegionCfg::new(dir, 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_dataset_id(dataset_id)
      .with_recover_mode(RecoverMode::None);

    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;

    // Fill region 0 and region 1 to exact `region_byte` (7 * 1-sector entries each).
    for idx in 0_u32..7 {
      let key = format!("r0-k{idx:04}");
      let val = vec![0x10_u8 + idx as u8; val_len];
      cache
        .put(key.as_bytes(), &val)
        .await
        .map_err(|e| format!("put r0-{idx}: {e}"))?;
    }
    for idx in 0_u32..7 {
      let key = format!("r1-k{idx:04}");
      let val = vec![0x20_u8 + idx as u8; val_len];
      cache
        .put(key.as_bytes(), &val)
        .await
        .map_err(|e| format!("put r1-{idx}: {e}"))?;
    }

    // Confirm both files have physical length == region_byte before rotation reclaim.
    for rid in 0..2 {
      let path = dir.join(format!("region_{rid:04}.acache"));
      let f = OpenOpt::new(Rc::clone(&driver))
        .read(true)
        .open(&path)
        .await
        .map_err(|e| format!("open stat r{rid}: {e}"))?;
      let st = f.stat().await.map_err(|e| format!("stat r{rid}: {e}"))?;
      f.close()
        .await
        .map_err(|e| format!("close stat r{rid}: {e}"))?;
      if st.size != region_byte {
        return Err(format!(
          "r{rid} size {} != region_byte {region_byte}",
          st.size
        ));
      }
    }

    // Trigger in-place reclaim of region 0 without tmp/rename/sync_dir/open churn.
    driver.reset_counters();
    let v_new = vec![0x30_u8; val_len];
    cache
      .put(b"r2-k0000", &v_new)
      .await
      .map_err(|e| format!("put r2-k0000: {e}"))?;

    if cache.evicted_region_cnt() != 1 {
      return Err(format!(
        "expected evicted_region_cnt == 1, got {}",
        cache.evicted_region_cnt()
      ));
    }
    if driver.open_tmp_cnt.get() != 0 {
      return Err(format!(
        "in-place reclaim must not open .tmp files, got {}",
        driver.open_tmp_cnt.get()
      ));
    }
    if driver.open_cnt.get() != 0 {
      return Err(format!(
        "in-place reclaim must reuse resident handle, got {} opens",
        driver.open_cnt.get()
      ));
    }
    if driver.rename_cnt.get() != 0 {
      return Err(format!(
        "in-place reclaim must not call fs_rename, got {}",
        driver.rename_cnt.get()
      ));
    }
    if driver.sync_dir_cnt.get() != 0 {
      return Err(format!(
        "in-place reclaim must not call fs_sync_dir, got {}",
        driver.sync_dir_cnt.get()
      ));
    }
    if driver.sync_data_cnt.get() < 2 {
      return Err(format!(
        "in-place reclaim must sync both payload clear and sector-0 header barriers, got {}",
        driver.sync_data_cnt.get()
      ));
    }

    for idx in 0_u32..7 {
      let key = format!("r0-k{idx:04}");
      if cache.contains(key.as_bytes()) {
        return Err(format!("prior key {key} still indexed after reclaim"));
      }
      if cache
        .get_rc_checked(key.as_bytes())
        .await
        .map_err(|e| format!("get evicted {key}: {e}"))?
        .is_some()
      {
        return Err(format!("prior key {key} still readable after reclaim"));
      }
    }

    cache.close().await.map_err(|e| format!("close: {e}"))?;

    // Strict and Safe reopen must observe only r1 + r2-k0000 with zero corruption.
    for mode in [RecoverMode::Strict, RecoverMode::Safe] {
      let reopened = RegionCache::open(Rc::clone(&driver), cfg.clone().with_recover_mode(mode))
        .await
        .map_err(|e| format!("reopen {mode:?}: {e}"))?;
      if reopened.recover_corrupt_region_cnt() != 0 {
        return Err(format!(
          "{mode:?} reported {} corrupt regions after in-place reclaim",
          reopened.recover_corrupt_region_cnt()
        ));
      }
      if reopened.dataset_id() != Some(dataset_id) || reopened.len() != 8 {
        return Err(format!(
          "{mode:?} unexpected len {} or dataset_id",
          reopened.len()
        ));
      }
      for idx in 0_u32..7 {
        let old_key = format!("r0-k{idx:04}");
        if reopened
          .get_rc_checked(old_key.as_bytes())
          .await
          .map_err(|e| format!("get old {old_key}: {e}"))?
          .is_some()
        {
          return Err(format!("{mode:?} resurrected prior key {old_key}"));
        }
        let r1_key = format!("r1-k{idx:04}");
        let expected = vec![0x20_u8 + idx as u8; val_len];
        let got = reopened
          .get_rc_checked(r1_key.as_bytes())
          .await
          .map_err(|e| format!("get {r1_key}: {e}"))?;
        if got.as_deref() != Some(expected.as_slice()) {
          return Err(format!("{mode:?} lost live key {r1_key}"));
        }
      }
      let got_new = reopened
        .get_rc_checked(b"r2-k0000")
        .await
        .map_err(|e| format!("get r2-k0000: {e}"))?;
      if got_new.as_deref() != Some(v_new.as_slice()) {
        return Err(format!("{mode:?} lost r2-k0000"));
      }
      reopened
        .close()
        .await
        .map_err(|e| format!("close {mode:?}: {e}"))?;
    }

    // Reopen, fill region 0 again, then rotate onto region 1 in-place as well.
    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .map_err(|e| format!("reopen for r1 reclaim: {e}"))?;
    for idx in 1_u32..7 {
      let key = format!("r2-k{idx:04}");
      let val = vec![0x30_u8 + idx as u8; val_len];
      reopened
        .put(key.as_bytes(), &val)
        .await
        .map_err(|e| format!("put {key}: {e}"))?;
    }
    driver.reset_counters();
    let v_r3 = vec![0x44_u8; val_len];
    reopened
      .put(b"r3-k0000", &v_r3)
      .await
      .map_err(|e| format!("put r3-k0000: {e}"))?;
    if driver.rename_cnt.get() != 0
      || driver.sync_dir_cnt.get() != 0
      || driver.open_tmp_cnt.get() != 0
    {
      return Err(String::from(
        "second in-place reclaim used tmp/rename/sync_dir",
      ));
    }
    reopened
      .close()
      .await
      .map_err(|e| format!("close reopened: {e}"))?;

    let final_open = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .map_err(|e| format!("final strict reopen: {e}"))?;
    for idx in 0_u32..7 {
      let old_r1 = format!("r1-k{idx:04}");
      if final_open
        .get_rc_checked(old_r1.as_bytes())
        .await
        .map_err(|e| format!("get old {old_r1}: {e}"))?
        .is_some()
      {
        return Err(format!(
          "resurrected {old_r1} after second in-place reclaim"
        ));
      }
    }
    let got_r3 = final_open
      .get_rc_checked(b"r3-k0000")
      .await
      .map_err(|e| format!("get r3-k0000: {e}"))?;
    if got_r3.as_deref() != Some(v_r3.as_slice()) {
      return Err(String::from("missing r3-k0000 after final strict reopen"));
    }
    final_open
      .close()
      .await
      .map_err(|e| format!("close final: {e}"))?;
    Ok(())
  }))
}

#[test]
fn pf2_05_size_mismatched_and_missing_region_fall_back_to_fresh_creation() -> Result<(), String> {
  let driver = ReclaimTrackDriver::new()?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let align = io_align();
  let region_byte = (8 * align) as u64;
  let dir = Path::new("/pf2_05_fresh_fallback");

  exec.block_on(hio_exec::cold_pin(|| async {
    let cfg = RegionCfg::new(dir, 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);

    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;
    // Leave region 0 smaller than `region_byte` (`2 * align` < `8 * align`), then force rotation.
    cache
      .put(b"small-r0", &vec![0x11_u8; align / 2])
      .await
      .map_err(|e| format!("put small-r0: {e}"))?;
    let big = vec![0x22_u8; 6 * align];
    cache
      .put(b"big-r1", &big)
      .await
      .map_err(|e| format!("put big-r1: {e}"))?;

    // Region 1 is also < `region_byte`, so the next 6*align write reclaims size-mismatched region 0.
    driver.reset_counters();
    let big2 = vec![0x33_u8; 6 * align];
    cache
      .put(b"big-r0-new", &big2)
      .await
      .map_err(|e| format!("put big-r0-new: {e}"))?;

    if driver.rename_cnt.get() == 0 || driver.sync_dir_cnt.get() == 0 {
      return Err(String::from(
        "size-mismatched region must fall back to tmp+rename+sync_dir",
      ));
    }
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let strict = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .map_err(|e| format!("strict reopen: {e}"))?;
    if strict
      .get_rc_checked(b"small-r0")
      .await
      .map_err(|e| format!("get small-r0: {e}"))?
      .is_some()
    {
      return Err(String::from(
        "small-r0 must be invalidated after fresh reclaim",
      ));
    }
    if strict
      .get_rc_checked(b"big-r1")
      .await
      .map_err(|e| format!("get big-r1: {e}"))?
      .as_deref()
      != Some(big.as_slice())
    {
      return Err(String::from("big-r1 missing after strict reopen"));
    }
    if strict
      .get_rc_checked(b"big-r0-new")
      .await
      .map_err(|e| format!("get big-r0-new: {e}"))?
      .as_deref()
      != Some(big2.as_slice())
    {
      return Err(String::from("big-r0-new missing after strict reopen"));
    }
    strict
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;
    Ok(())
  }))
}

#[test]
fn pf2_05_batch_scratch_and_stage_buf_stay_bounded_across_cycles() -> Result<(), String> {
  let driver = ReclaimTrackDriver::new()?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let align = io_align();
  // Scale region capacity with `io_align()` so 4 KiB-page hosts keep 4 MiB and
  // larger-page hosts (e.g. 16 KiB Apple Silicon) do not rotate mid-measurement.
  let region_byte = ((1024 * align) as u64).max(4 * 1024 * 1024);

  exec.block_on(hio_exec::cold_pin(|| async {
    let scratch_dir = Path::new("/pf2_05_scratch_bound");
    let pool =
      FixedBufPool::new(Rc::clone(&driver), 4, 64 * 1024).map_err(|e| format!("pool: {e}"))?;
    let cfg = RegionCfg::new(scratch_dir, 2, region_byte)
      .with_direct(true)
      .with_write_buf_byte(16 * 1024)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open_with_pool(Rc::clone(&driver), cfg, Some(pool))
      .await
      .map_err(|e| format!("open: {e}"))?;
    // Pre-reserve the full region capacity on `MockInode` without changing file length so
    // steady-state writes cannot cross a `Vec::try_reserve` doubling step on any page size.
    let region0 = OpenOpt::new(Rc::clone(&driver))
      .write(true)
      .open(&scratch_dir.join("region_0000.acache"))
      .await
      .map_err(|e| format!("open region0 alloc: {e}"))?;
    region0
      .allocate(0, region_byte)
      .await
      .map_err(|e| format!("allocate region0: {e}"))?;
    region0
      .close()
      .await
      .map_err(|e| format!("close region0 alloc: {e}"))?;
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(256, 8 * 1024 * 1024),
      disk,
      AlwaysAdmit,
    );

    let payload: Rc<[u8]> = Rc::from(vec![0x5c_u8; 1024]);
    let keys: Vec<_> = (0_u64..32).map(|i| mk_key(77, i * 1024, 1024)).collect();

    // Warm up queue maps, region index, FixedBufPool, and per-batch scratch.
    for _ in 0..60 {
      for &k in &keys {
        cache.insert_admitted_bytes(k, CacheBytes::Slice(Rc::clone(&payload)), CacheHint::Normal);
      }
      let _ = cache
        .try_drain_writes()
        .await
        .map_err(|e| format!("warmup drain: {e}"))?;
    }

    // Measure 12 steady-state 32-entry direct batches: retained live bytes must stay ~0 and
    // per-batch allocations must stay tiny (no per-batch VecDeque/Vec batch scratch churn).
    ALLOC_CNT.with(|c| c.set(0));
    ALLOC_BYTE.with(|b| b.set(0));
    DEALLOC_BYTE.with(|d| d.set(0));
    MAX_ALLOC_BYTE.with(|m| m.set(0));
    ARMED.with(|a| a.set(true));

    for _ in 0..12 {
      for &k in &keys {
        cache.insert_admitted_bytes(k, CacheBytes::Slice(Rc::clone(&payload)), CacheHint::Normal);
      }
      let _ = cache
        .try_drain_writes()
        .await
        .map_err(|e| format!("steady drain: {e}"))?;
    }

    ARMED.with(|a| a.set(false));
    let steady_cnt = ALLOC_CNT.with(Cell::get);
    let steady_alloc = ALLOC_BYTE.with(Cell::get);
    let steady_dealloc = DEALLOC_BYTE.with(Cell::get);
    let steady_max = MAX_ALLOC_BYTE.with(Cell::get);

    // Steady-state batches must not retain heap memory or allocate >= 512B batch scratch buffers.
    let net_retained = steady_alloc.saturating_sub(steady_dealloc);
    if net_retained > 1024 {
      return Err(format!(
        "steady-state batches retained {net_retained} bytes (alloc={steady_alloc}, dealloc={steady_dealloc})"
      ));
    }
    if steady_max >= 512 {
      return Err(format!(
        "observed oversized per-batch heap allocation of {steady_max} bytes (cnt={steady_cnt})"
      ));
    }

    // Verify in-place FIFO compaction in WriteSink::remove does not allocate a replacement VecDeque.
    let hot_key = mk_key(88, 0, 1024);
    for _ in 0_u64..257 {
      cache.replace_admitted_bytes(
        hot_key,
        CacheBytes::Slice(Rc::clone(&payload)),
        CacheHint::Normal,
      );
    }
    let (_, rm_stats) = alloc_in(|| {
      cache.replace_admitted_bytes(
        hot_key,
        CacheBytes::Slice(Rc::clone(&payload)),
        CacheHint::Normal,
      )
    });
    if rm_stats.alloc_cnt != 0 {
      return Err(format!(
        "in-place fifo compaction allocated {} times ({} bytes)",
        rm_stats.alloc_cnt, rm_stats.alloc_byte
      ));
    }
    assert!(cache.invalidate(hot_key));

    cache.close().await.map_err(|e| format!("close: {e}"))?;
    Ok(())
  }))?;

  // Verify stage_buf trims back down after a large outlier staged write.
  let stage_dir = Path::new("/pf2_05_stage_trim");
  let stage_cfg = RegionCfg::new(stage_dir, 2, 1024 * 1024)
    .with_direct(false)
    .with_write_buf_byte(8 * align);
  exec.block_on(hio_exec::cold_pin(|| async {
    let cache = RegionCache::open(
      Rc::clone(&driver),
      stage_cfg.with_recover_mode(RecoverMode::None),
    )
    .await
    .map_err(|e| format!("open stage: {e}"))?;
    let small = [0x11_u8; 64];
    let huge = vec![0x22_u8; 192 * 1024].into_boxed_slice();
    // Pre-grow MockInode capacity above 1 MiB via direct write without touching stage_buf.
    cache
      .put(b"warm-direct", &vec![0x33_u8; 600 * 1024])
      .await
      .map_err(|e| format!("put warm direct: {e}"))?;
    cache
      .put(b"warm-small", &small)
      .await
      .map_err(|e| format!("put warm: {e}"))?;
    cache.flush().await.map_err(|e| format!("flush warm: {e}"))?;

    ALLOC_CNT.with(|c| c.set(0));
    ALLOC_BYTE.with(|b| b.set(0));
    DEALLOC_BYTE.with(|d| d.set(0));
    ARMED.with(|a| a.set(true));

    // Seed stage_buf so the subsequent 192 KiB entry enters stage_buf and triggers high-water trim on flush.
    cache
      .put(b"seed-stage", &small)
      .await
      .map_err(|e| format!("put seed: {e}"))?;
    cache
      .put(b"huge-stage", &huge)
      .await
      .map_err(|e| format!("put huge: {e}"))?;

    ARMED.with(|a| a.set(false));
    let alloc_b = ALLOC_BYTE.with(Cell::get);
    let dealloc_b = DEALLOC_BYTE.with(Cell::get);
    let retained = alloc_b.saturating_sub(dealloc_b);
    let high_water = (8 * align).saturating_mul(2) + 8192;
    if dealloc_b < 100 * 1024 || retained > high_water {
      return Err(format!(
        "stage_buf spike not trimmed: alloc={alloc_b}, dealloc={dealloc_b}, retained={retained}, limit={high_water}"
      ));
    }

    cache
      .close()
      .await
      .map_err(|e| format!("close stage: {e}"))?;
    Ok(())
  }))
}

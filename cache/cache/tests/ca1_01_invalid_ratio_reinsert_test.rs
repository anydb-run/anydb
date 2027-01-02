//! Regression tests for `CA1_01`: invalid-bytes-ratio victim selection and bounded
//! hot-block reinsertion across reclaim, overwrite, delete, concurrent removal, and reopen.

#[path = "ca1_01_invalid_ratio_reinsert_test/driver.rs"]
mod driver;
#[path = "ca1_01_invalid_ratio_reinsert_test/race.rs"]
mod race;

use core::future::Future;
use std::{path::Path, rc::Rc};

use crc32c_simd::crc32c;
use driver::{GateDriver, IoGate};
use hio_buf::io_align;
use hio_cache::{DiskCacheErr, REGION_HDR_LEN, REGION_MAGIC, RecoverMode, RegionCache, RegionCfg};
use hio_exec::{Executor, spawn_local};
use hio_fs::OpenOpt;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

type TestRes = Result<(), String>;

pub(crate) fn run_mock<F, Fut>(f: F)
where
  F: FnOnce(Rc<MockDriver>) -> Fut,
  Fut: Future<Output = TestRes>,
{
  let res: TestRes = match MockDriver::new(&DriverCfg::new()) {
    Err(err) => Err(format!("mock driver init failed: {err}")),
    Ok((driver, _wake)) => {
      let exec = Executor::with_driver_clock(Rc::clone(&driver));
      exec.block_on(hio_exec::cold_pin(|| f(driver)))
    }
  };
  assert_eq!(res, Ok(()));
}

pub(crate) fn run_gate<F, Fut>(f: F)
where
  F: FnOnce(Rc<GateDriver>) -> Fut,
  Fut: Future<Output = TestRes>,
{
  let res: TestRes = match GateDriver::new() {
    Err(err) => Err(err),
    Ok(driver) => {
      let driver = Rc::new(driver);
      let exec = Executor::with_driver_clock(Rc::clone(&driver));
      exec.block_on(hio_exec::cold_pin(|| f(driver)))
    }
  };
  assert_eq!(res, Ok(()));
}

#[test]
fn ca1_01_config_bounds_reject_invalid_values() {
  run_mock(|driver| async move {
    let align = io_align();
    let region_byte = (4 * align) as u64;
    let payload_cap = (3 * align) as usize;

    let bad_ratio = RegionCfg::new("/ca1_cfg_ratio", 2, region_byte)
      .with_direct(false)
      .with_reclaim_invalid_ratio_pct(101);
    assert!(matches!(
      RegionCache::open(Rc::clone(&driver), bad_ratio).await,
      Err(DiskCacheErr::InvalidCfg)
    ));

    let bad_hits = RegionCfg::new("/ca1_cfg_hits", 2, region_byte)
      .with_direct(false)
      .with_hot_hit_threshold(0);
    assert!(matches!(
      RegionCache::open(Rc::clone(&driver), bad_hits).await,
      Err(DiskCacheErr::InvalidCfg)
    ));

    let bad_budget = RegionCfg::new("/ca1_cfg_budget", 2, region_byte)
      .with_direct(false)
      .with_reinsert_max_bytes(payload_cap + 1);
    assert!(matches!(
      RegionCache::open(Rc::clone(&driver), bad_budget).await,
      Err(DiskCacheErr::InvalidCfg)
    ));

    let ok_cfg = RegionCfg::new("/ca1_cfg_ok", 2, region_byte)
      .with_direct(false)
      .with_reclaim_invalid_ratio_pct(100)
      .with_reinsert_max_bytes(payload_cap)
      .with_hot_hit_threshold(1);
    let cache = RegionCache::open(driver, ok_cfg)
      .await
      .map_err(|e| format!("valid boundary open failed: {e}"))?;
    cache.close().await.map_err(|e| format!("close: {e}"))?;
    Ok(())
  });
}

#[test]
fn ca1_01_invalid_ratio_picker_prefers_high_invalid_and_falls_back_to_ring() {
  run_mock(|driver| async move {
    let align = io_align();
    let region_byte = (5 * align) as u64;
    let val_len = align - 128;

    // Part A: 4 regions, 50% invalid-ratio threshold, reinsert disabled to isolate victim choice.
    let cfg_pick = RegionCfg::new("/ca1_01_picker", 4, region_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_reclaim_invalid_ratio_pct(50)
      .with_reinsert_max_bytes(0)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg_pick)
      .await
      .map_err(|e| format!("open picker: {e}"))?;

    for r in 0_u32..4 {
      for i in 0_u32..4 {
        let k = format!("r{r}-k{i}");
        let v = vec![(r * 16 + i + 1) as u8; val_len];
        cache
          .put(k.as_bytes(), &v)
          .await
          .map_err(|e| format!("put {k}: {e}"))?;
      }
    }

    // Invalidate 3 of 4 entries in region 2 (75% invalid >= 50%), leaving r0 & r1 near 100% live.
    for i in 0_u32..3 {
      let k = format!("r2-k{i}");
      assert!(cache.remove(k.as_bytes()));
    }
    cache
      .put(b"trigger-high-invalid", &vec![0xAA_u8; val_len])
      .await
      .map_err(|e| format!("put trigger: {e}"))?;

    // Region 2 must be reclaimed ahead of older regions 0 and 1.
    for i in 0_u32..4 {
      assert!(
        cache.contains(format!("r0-k{i}").as_bytes()),
        "r0-k{i} should survive"
      );
      assert!(
        cache.contains(format!("r1-k{i}").as_bytes()),
        "r1-k{i} should survive"
      );
    }
    assert!(
      !cache.contains(b"r2-k3"),
      "region 2 should be selected as victim and evict r2-k3"
    );
    cache.close().await.map_err(|e| format!("close a: {e}"))?;

    // Part B: 80% threshold with only 25% invalid candidates -> must fall back to oldest ring (r0).
    let cfg_fallback = RegionCfg::new("/ca1_01_fallback", 4, region_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_reclaim_invalid_ratio_pct(80)
      .with_reinsert_max_bytes(0)
      .with_recover_mode(RecoverMode::None);
    let cache_fb = RegionCache::open(driver, cfg_fallback)
      .await
      .map_err(|e| format!("open fallback: {e}"))?;

    for r in 0_u32..4 {
      for i in 0_u32..4 {
        let k = format!("f{r}-k{i}");
        let v = vec![(r * 16 + i + 1) as u8; val_len];
        cache_fb
          .put(k.as_bytes(), &v)
          .await
          .map_err(|e| format!("put {k}: {e}"))?;
      }
    }
    assert!(cache_fb.remove(b"f1-k0"));
    assert!(cache_fb.remove(b"f2-k0"));
    cache_fb
      .put(b"trigger-ring-fallback", &vec![0xBB_u8; val_len])
      .await
      .map_err(|e| format!("put fallback: {e}"))?;

    assert!(
      !cache_fb.contains(b"f0-k0"),
      "oldest ring region 0 should be reclaimed on fallback"
    );
    assert!(cache_fb.contains(b"f1-k1"));
    assert!(cache_fb.contains(b"f2-k1"));
    cache_fb
      .close()
      .await
      .map_err(|e| format!("close b: {e}"))?;
    Ok(())
  });
}

#[test]
fn ca1_01_skewed_hot_reinsert_respects_budget_and_strict_reopen() {
  run_mock(|driver| async move {
    let align = io_align();
    let region_byte = (6 * align) as u64;
    let val_len = align - 256;
    let dir = Path::new("/ca1_01_skewed");

    let cfg = RegionCfg::new(dir, 3, region_byte)
      .with_direct(false)
      .with_write_buf_byte(5 * align)
      .with_hot_hit_threshold(2)
      .with_reinsert_max_bytes(2 * align)
      .with_recover_mode(RecoverMode::Safe);

    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;

    let hot0_val = vec![0x11_u8; val_len];
    let hot1_val = vec![0x22_u8; val_len];
    let hot2_val = vec![0x33_u8; val_len];
    let cold_val = vec![0x44_u8; val_len];

    cache
      .put(b"hot-0", &hot0_val)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"hot-1", &hot1_val)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"hot-2", &hot2_val)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"cold-0", &cold_val)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"cold-1", &cold_val)
      .await
      .map_err(|e| format!("{e}"))?;

    // Skewed access heat: hot-0 (4 hits), hot-1 (3 hits), hot-2 (2 hits), cold-0 (1 hit), cold-1 (0).
    for _ in 0..4 {
      assert!(
        cache
          .get_rc_checked(b"hot-0")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
    }
    for _ in 0..3 {
      assert!(
        cache
          .get_rc_checked(b"hot-1")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
    }
    for _ in 0..2 {
      assert!(
        cache
          .get_rc_checked(b"hot-2")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
    }
    assert!(
      cache
        .get_rc_checked(b"cold-0")
        .await
        .map_err(|e| format!("{e}"))?
        .is_some()
    );

    // Fill regions 1 and 2 to rotate back to victim region 0.
    for r in 1_u32..=2 {
      for i in 0_u32..5 {
        let k = format!("fill-r{r}-{i}");
        cache
          .put(k.as_bytes(), &vec![(r * 10 + i) as u8; val_len])
          .await
          .map_err(|e| format!("put {k}: {e}"))?;
      }
    }

    let new_val = vec![0x99_u8; val_len];
    cache
      .put(b"trigger-reinsert", &new_val)
      .await
      .map_err(|e| format!("put trigger: {e}"))?;

    assert_eq!(cache.evicted_region_cnt(), 1);
    assert_eq!(cache.reinserted_entry_cnt(), 2);
    assert!(
      cache.reinserted_bytes() <= (2 * align) as u64,
      "reinserted bytes {} exceeded budget {}",
      cache.reinserted_bytes(),
      2 * align
    );

    assert_eq!(
      cache
        .get_rc_checked(b"hot-0")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(hot0_val.as_slice())
    );
    assert_eq!(
      cache
        .get_rc_checked(b"hot-1")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(hot1_val.as_slice())
    );
    assert_eq!(
      cache
        .get_rc_checked(b"hot-2")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      cache
        .get_rc_checked(b"cold-0")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      cache
        .get_rc_checked(b"cold-1")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      cache
        .get_rc_checked(b"trigger-reinsert")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(new_val.as_slice())
    );

    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let reopened = RegionCache::open(driver, cfg.with_recover_mode(RecoverMode::Strict))
      .await
      .map_err(|e| format!("strict reopen: {e}"))?;
    assert_eq!(reopened.recover_corrupt_region_cnt(), 0);
    assert_eq!(
      reopened
        .get_rc_checked(b"hot-0")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(hot0_val.as_slice())
    );
    assert_eq!(
      reopened
        .get_rc_checked(b"hot-1")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(hot1_val.as_slice())
    );
    assert_eq!(
      reopened
        .get_rc_checked(b"trigger-reinsert")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(new_val.as_slice())
    );
    assert_eq!(
      reopened
        .get_rc_checked(b"cold-0")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    reopened
      .close()
      .await
      .map_err(|e| format!("close reopened: {e}"))?;
    Ok(())
  });
}

#[test]
fn ca1_01_prevents_stale_resurrection_on_overwrite_remove_and_epoch_wrap() {
  run_mock(|driver| async move {
    let align = io_align();
    let region_byte = (5 * align) as u64;
    let val_len = align - 256;
    let dir = Path::new("/ca1_01_stale_guard");

    let cfg = RegionCfg::new(dir, 3, region_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_hot_hit_threshold(2)
      .with_reinsert_max_bytes(3 * align)
      .with_reclaim_invalid_ratio_pct(100)
      .with_recover_mode(RecoverMode::Strict);

    // Seed region_0000 at epoch = u32::MAX to test cross-epoch wrap boundary during reinsertion.
    let init = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::None),
    )
    .await
    .map_err(|e| format!("open init: {e}"))?;
    init.close().await.map_err(|e| format!("close init: {e}"))?;

    let r0_path = dir.join("region_0000.acache");
    let f = OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0_path)
      .await
      .map_err(|e| format!("open raw r0: {e}"))?;
    let (r, mut sector) = f.read_exact_at(vec![0_u8; align], 0).await;
    r.map_err(|e| format!("read sector: {e}"))?;
    assert_eq!(&sector[..4], &REGION_MAGIC);
    let boundary_epoch = u64::from(u32::MAX);
    sector[16..24].copy_from_slice(&boundary_epoch.to_le_bytes());
    let crc = crc32c(&sector[..REGION_HDR_LEN - 4]);
    sector[REGION_HDR_LEN - 4..REGION_HDR_LEN].copy_from_slice(&crc.to_le_bytes());
    let (w, _) = f.write_all_at(sector, 0).await;
    w.map_err(|e| format!("write sector: {e}"))?;
    f.close().await.map_err(|e| format!("close raw r0: {e}"))?;

    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("reopen at u32::MAX: {e}"))?;

    let old_ov = vec![0x10_u8; val_len];
    let new_ov = vec![0x50_u8; val_len];
    let rm_val = vec![0x20_u8; val_len];
    let keep_val = vec![0x30_u8; val_len];

    cache
      .put(b"k-overwrite", &old_ov)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"k-remove", &rm_val)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"k-keep", &keep_val)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"k-pad-r0", &vec![0x40_u8; val_len])
      .await
      .map_err(|e| format!("{e}"))?;

    for _ in 0..3 {
      assert!(
        cache
          .get_rc_checked(b"k-overwrite")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
      assert!(
        cache
          .get_rc_checked(b"k-remove")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
      assert!(
        cache
          .get_rc_checked(b"k-keep")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
    }

    // Move to region 1, overwrite `k-overwrite`, and remove `k-remove` before rotating past r0.
    cache
      .put(b"k-overwrite", &new_ov)
      .await
      .map_err(|e| format!("{e}"))?;
    assert!(cache.remove(b"k-remove"));
    for i in 0_u32..3 {
      cache
        .put(
          format!("r1-pad-{i}").as_bytes(),
          &vec![0x60_u8 + i as u8; val_len],
        )
        .await
        .map_err(|e| format!("{e}"))?;
    }
    for i in 0_u32..4 {
      cache
        .put(
          format!("r2-pad-{i}").as_bytes(),
          &vec![0x70_u8 + i as u8; val_len],
        )
        .await
        .map_err(|e| format!("{e}"))?;
    }

    // Trigger reclaim of region 0 (crosses u32::MAX epoch wrap onto next_gen).
    cache
      .put(b"post-wrap", &vec![0x88_u8; val_len])
      .await
      .map_err(|e| format!("{e}"))?;

    assert_eq!(cache.reinserted_entry_cnt(), 1);
    assert_eq!(
      cache
        .get_rc_checked(b"k-keep")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(keep_val.as_slice())
    );
    assert_eq!(
      cache
        .get_rc_checked(b"k-overwrite")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(new_ov.as_slice())
    );
    assert_eq!(
      cache
        .get_rc_checked(b"k-remove")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );

    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let strict = RegionCache::open(driver, cfg)
      .await
      .map_err(|e| format!("strict reopen: {e}"))?;
    assert_eq!(
      strict
        .get_rc_checked(b"k-keep")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(keep_val.as_slice())
    );
    assert_eq!(
      strict
        .get_rc_checked(b"k-overwrite")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(new_ov.as_slice())
    );
    assert_eq!(
      strict
        .get_rc_checked(b"k-remove")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    strict
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;
    Ok(())
  });
}

#[test]
fn ca1_01_concurrent_remove_during_reinsert_read_and_reset_never_resurrects() {
  run_gate(|driver| async move {
    let align = io_align();
    let region_byte = (5 * align) as u64;
    let val_len = align - 256;
    let dir = Path::new("/ca1_01_concurrent_rm");

    let cfg = RegionCfg::new(dir, 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_hot_hit_threshold(2)
      .with_reinsert_max_bytes(3 * align)
      .with_recover_mode(RecoverMode::Strict);

    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;

    let v_keep = vec![0xA1_u8; val_len];
    let v_rm_read = vec![0xB2_u8; val_len];
    let v_rm_reset = vec![0xC3_u8; val_len];

    cache
      .put(b"k-survive", &v_keep)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"k-rm-read", &v_rm_read)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"k-rm-reset", &v_rm_reset)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"k-cold", &vec![0xD4_u8; val_len])
      .await
      .map_err(|e| format!("{e}"))?;

    for _ in 0..3 {
      assert!(
        cache
          .get_rc_checked(b"k-survive")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
      assert!(
        cache
          .get_rc_checked(b"k-rm-read")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
      assert!(
        cache
          .get_rc_checked(b"k-rm-reset")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
    }

    // Fill region 1 so the next put reclaims region 0.
    for i in 0_u32..4 {
      cache
        .put(
          format!("r1-{i}").as_bytes(),
          &vec![0xE0_u8 + i as u8; val_len],
        )
        .await
        .map_err(|e| format!("{e}"))?;
    }

    // Gate victim reads (phase 1) and victim reset syncs (phase 2).
    IoGate::set_permits(&driver.read_gate, Some(0));
    driver.gate_reads.set(true);
    IoGate::set_permits(&driver.sync_gate, Some(0));
    driver.gate_syncs.set(true);

    let cache_put = cache.clone();
    let v_trigger = vec![0xF5_u8; val_len];
    let put_task = spawn_local(async move { cache_put.put(b"k-trigger", &v_trigger).await });

    // Pause during victim hot-block read and remove `k-rm-read`.
    IoGate::wait_entered(&driver.read_gate, 1).await;
    assert!(cache.remove(b"k-rm-read"));
    driver.gate_reads.set(false);
    IoGate::set_permits(&driver.read_gate, None);

    // Pause after `invalidate_region_for_reclaim` during region reset and remove `k-rm-reset`.
    IoGate::wait_entered(&driver.sync_gate, 1).await;
    assert!(cache.remove(b"k-rm-reset"));
    driver.gate_syncs.set(false);
    IoGate::set_permits(&driver.sync_gate, None);

    put_task
      .await
      .map_err(|e| format!("join error: {e:?}"))?
      .map_err(|e| format!("put trigger: {e}"))?;

    assert_eq!(
      cache
        .get_rc_checked(b"k-rm-read")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      cache
        .get_rc_checked(b"k-rm-reset")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      cache
        .get_rc_checked(b"k-survive")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(v_keep.as_slice())
    );
    assert_eq!(cache.reinserted_entry_cnt(), 1);

    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let strict = RegionCache::open(driver, cfg)
      .await
      .map_err(|e| format!("strict reopen: {e}"))?;
    assert_eq!(
      strict
        .get_rc_checked(b"k-rm-read")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      strict
        .get_rc_checked(b"k-rm-reset")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      strict
        .get_rc_checked(b"k-survive")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(v_keep.as_slice())
    );
    strict
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;
    Ok(())
  });
}

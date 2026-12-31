use std::{path::Path, rc::Rc};

use hio_buf::io_align;
use hio_cache::{
  CacheBytes, CacheHint, DiskCacheErr, HybridCache, HybridLoadErr, RecoverMode, RegionCache,
  RegionCfg,
};
use hio_exec::Executor;
use hio_fs::OpenOpt;

use super::{FIXED_FRAME_OVERHEAD, common::mk_key, driver::ReclaimTrackDriver};

async fn seed_two_full_regions(
  driver: &Rc<ReclaimTrackDriver>,
  dir: &Path,
  region_byte: u64,
  val_len: usize,
) -> Result<(RegionCfg, RegionCache<ReclaimTrackDriver>), String> {
  let cfg = RegionCfg::new(dir, 2, region_byte)
    .with_direct(false)
    .with_write_buf_byte(0)
    .with_recover_mode(RecoverMode::None);
  let cache = RegionCache::open(Rc::clone(driver), cfg.clone())
    .await
    .map_err(|e| format!("open: {e}"))?;
  for idx in 0_u32..7 {
    let key = format!("r0-k{idx:04}");
    cache
      .put(key.as_bytes(), &vec![0x1a_u8 + idx as u8; val_len])
      .await
      .map_err(|e| format!("put {key}: {e}"))?;
  }
  for idx in 0_u32..7 {
    let key = format!("r1-k{idx:04}");
    cache
      .put(key.as_bytes(), &vec![0x2a_u8 + idx as u8; val_len])
      .await
      .map_err(|e| format!("put {key}: {e}"))?;
  }
  Ok((cfg, cache))
}

async fn assert_zero_corrupt_reopen(
  driver: &Rc<ReclaimTrackDriver>,
  cfg: &RegionCfg,
  val_len: usize,
) -> Result<(), String> {
  for mode in [RecoverMode::Strict, RecoverMode::Safe] {
    let reopened = RegionCache::open(Rc::clone(driver), cfg.clone().with_recover_mode(mode))
      .await
      .map_err(|e| format!("reopen {mode:?} after mid-reclaim fault: {e}"))?;
    if reopened.recover_corrupt_region_cnt() != 0 {
      return Err(format!(
        "{mode:?} reported {} corrupt regions after barrier fault",
        reopened.recover_corrupt_region_cnt()
      ));
    }
    if reopened.len() != 7 {
      return Err(format!(
        "{mode:?} expected 7 live entries from r1, got {}",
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
        return Err(format!("{mode:?} resurrected {old_key}"));
      }
      let r1_key = format!("r1-k{idx:04}");
      let expected = vec![0x2a_u8 + idx as u8; val_len];
      let got = reopened
        .get_rc_checked(r1_key.as_bytes())
        .await
        .map_err(|e| format!("get {r1_key}: {e}"))?;
      if got.as_deref() != Some(expected.as_slice()) {
        return Err(format!("{mode:?} lost {r1_key}"));
      }
    }
    reopened
      .close()
      .await
      .map_err(|e| format!("close {mode:?}: {e}"))?;
  }
  Ok(())
}

#[test]
fn pf2_05_in_place_reclaim_barrier_faults_keep_strict_clean_and_self_reclaim_recovers()
-> Result<(), String> {
  let driver = ReclaimTrackDriver::new()?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let align = io_align();
  let region_byte = (8 * align) as u64;
  let val_len = align - FIXED_FRAME_OVERHEAD - 8;

  // 1. Barrier-1 sync_data fault (payload cleared, header still old_epoch):
  //    Strict and Safe reopen both see 0 corrupt regions and 0 resurrected r0 entries.
  let dir1 = Path::new("/pf2_05_barrier1_fault");
  exec.block_on(hio_exec::cold_pin(|| async {
    let (cfg, cache) = seed_two_full_regions(&driver, dir1, region_byte, val_len).await?;
    driver.reset_counters();
    driver.fail_sync_on.set(1);
    let err = cache
      .put(b"r2-k0000", &vec![0x3c_u8; val_len])
      .await
      .expect_err("barrier-1 sync fault must fail reclaim");
    if !matches!(err, DiskCacheErr::Io(_)) {
      return Err(format!("expected DiskCacheErr::Io, got {err:?}"));
    }
    if cache
      .get_rc_checked(b"r0-k0000")
      .await
      .map_err(|e| format!("get r0-k0000: {e}"))?
      .is_some()
    {
      return Err(String::from("r0-k0000 must stay invalidated in memory"));
    }
    cache.close().await.map_err(|e| format!("close: {e}"))?;
    assert_zero_corrupt_reopen(&driver, &cfg, val_len).await
  }))?;

  // 2. Barrier-2 header write fault and Barrier-2 sync_data fault:
  //    Payload is already durably zeroed, so Strict and Safe reopen both report 0 corrupt regions.
  for (label, arm_write, arm_sync) in [("hdr-write", 1_usize, 0_usize), ("hdr-sync", 0, 2)] {
    let dir2 = Path::new("/pf2_05_barrier2_fault").join(label);
    exec.block_on(hio_exec::cold_pin(|| async {
      let (cfg, cache) = seed_two_full_regions(&driver, &dir2, region_byte, val_len).await?;
      driver.reset_counters();
      driver.fail_write_on.set(arm_write);
      driver.fail_sync_on.set(arm_sync);
      let err = cache
        .put(b"r2-k0000", &vec![0x3d_u8; val_len])
        .await
        .expect_err("barrier-2 fault must fail reclaim");
      if !matches!(err, DiskCacheErr::Io(_)) {
        return Err(format!("{label}: expected DiskCacheErr::Io, got {err:?}"));
      }
      cache
        .close()
        .await
        .map_err(|e| format!("{label} close: {e}"))?;
      assert_zero_corrupt_reopen(&driver, &cfg, val_len).await
    }))?;
  }

  // 3. Self-reclaim failure keeps active_id tainted so next write retries and succeeds cleanly.
  let dir3 = Path::new("/pf2_05_self_reclaim_fault");
  exec.block_on(hio_exec::cold_pin(|| async {
    let cfg = RegionCfg::new(dir3, 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open self-reclaim: {e}"))?;
    let k0 = mk_key(901, 0, 512);
    let k0_raw = k0.encode();
    disk
      .put(&k0_raw, &[0x41_u8; 512])
      .await
      .map_err(|e| format!("put k0: {e}"))?;
    for idx in 1_u32..7 {
      let key = format!("s0-k{idx:04}");
      disk
        .put(key.as_bytes(), &vec![0x42_u8; val_len])
        .await
        .map_err(|e| format!("put {key}: {e}"))?;
    }
    disk
      .put(b"s1-k0000", &vec![0x51_u8; val_len])
      .await
      .map_err(|e| format!("put s1-k0000: {e}"))?;

    // Corrupt k0 on disk so HybridCache quarantines region 0, forcing self-reclaim on region 1.
    let r0_path = dir3.join("region_0000.acache");
    let raw_file = OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0_path)
      .await
      .map_err(|e| format!("open r0 raw: {e}"))?;
    let st = raw_file.stat().await.map_err(|e| format!("stat r0: {e}"))?;
    let (rd, mut raw) = raw_file
      .read_exact_at(vec![0_u8; st.size as usize], 0)
      .await;
    rd.map_err(|e| format!("read r0: {e}"))?;
    let pos = raw
      .windows(k0_raw.len())
      .position(|w| w == k0_raw.as_slice())
      .ok_or_else(|| String::from("missing k0 in region_0000"))?;
    raw[pos + k0_raw.len()] ^= 0xff;
    let (wr, _) = raw_file.write_all_at(raw, 0).await;
    wr.map_err(|e| format!("write corrupt r0: {e}"))?;
    raw_file
      .close()
      .await
      .map_err(|e| format!("close r0 raw: {e}"))?;

    let hybrid = HybridCache::new(0, disk.clone());
    let healed = hybrid
      .get_or_load_with(k0, CacheHint::Normal, || async {
        Ok::<_, HybridLoadErr>(CacheBytes::Slice(Rc::from(vec![0x99_u8; 512])))
      })
      .await
      .map_err(|e| format!("quarantine load: {e:?}"))?;
    if healed.as_slice() != [0x99_u8; 512] {
      return Err(String::from("unexpected fallback value"));
    }

    for idx in 1_u32..7 {
      let key = format!("s1-k{idx:04}");
      disk
        .put(key.as_bytes(), &vec![0x52_u8; val_len])
        .await
        .map_err(|e| format!("put {key}: {e}"))?;
    }

    driver.reset_counters();
    driver.fail_sync_on.set(1);
    let err = disk
      .put(b"self-fail", &vec![0x61_u8; val_len])
      .await
      .expect_err("self-reclaim sync fault must fail");
    if !matches!(err, DiskCacheErr::Io(_)) {
      return Err(format!("expected DiskCacheErr::Io, got {err:?}"));
    }

    let v_ok = vec![0x62_u8; val_len];
    disk
      .put(b"self-ok", &v_ok)
      .await
      .map_err(|e| format!("retry after self-reclaim fault: {e}"))?;
    let got_ok = disk
      .get_rc_checked(b"self-ok")
      .await
      .map_err(|e| format!("get self-ok: {e}"))?;
    if got_ok.as_deref() != Some(v_ok.as_slice()) {
      return Err(String::from("self-ok missing after self-reclaim recovery"));
    }
    hybrid
      .close()
      .await
      .map_err(|e| format!("close hybrid: {e}"))?;

    let reopened = RegionCache::open(Rc::clone(&driver), cfg.with_recover_mode(RecoverMode::Safe))
      .await
      .map_err(|e| format!("reopen safe self-reclaim: {e}"))?;
    let recovered = reopened
      .get_rc_checked(b"self-ok")
      .await
      .map_err(|e| format!("reopen get self-ok: {e}"))?;
    if recovered.as_deref() != Some(v_ok.as_slice()) {
      return Err(String::from("self-ok lost across Safe reopen"));
    }
    reopened
      .close()
      .await
      .map_err(|e| format!("close final: {e}"))?;
    Ok(())
  }))
}

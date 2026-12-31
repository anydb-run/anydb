//! Integration tests for `LR1_12`: mid-region corruption truncates/quarantines under `Safe`
//! while `Strict` keeps returning `DiskCacheErr::Corrupt`.

use core::cell::Cell;
use std::{path::Path, rc::Rc};

use crc32c_simd::crc32c;
use hio_buf::io_align;
use hio_cache::{
  AlwaysAdmit, BATCH_HDR_LEN, BATCH_MAGIC, BlockKey, BlockKind, CacheBytes, CacheHint,
  DiskCacheErr, ENTRY_HDR_LEN, HybridCache, HybridCfg, RecoverMode, RegionCache, RegionCfg,
  WritePolicy,
};
use hio_exec::Executor;
use hio_fs::OpenOpt;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

type TestRes = Result<(), String>;

fn run_mock<F, Fut>(f: F)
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

async fn read_raw(driver: &Rc<MockDriver>, path: &Path) -> Result<Vec<u8>, String> {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .open(path)
    .await
    .map_err(|err| format!("open raw read: {err}"))?;
  let st = file
    .stat()
    .await
    .map_err(|err| format!("stat raw: {err}"))?;
  let (res, buf) = file.read_exact_at(vec![0_u8; st.size as usize], 0).await;
  res.map_err(|err| format!("read raw: {err}"))?;
  file
    .close()
    .await
    .map_err(|err| format!("close raw read: {err}"))?;
  Ok(buf)
}

async fn write_raw(driver: &Rc<MockDriver>, path: &Path, data: Vec<u8>) -> TestRes {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .write(true)
    .open(path)
    .await
    .map_err(|err| format!("open raw write: {err}"))?;
  file
    .set_len(0)
    .await
    .map_err(|err| format!("truncate raw: {err}"))?;
  let (res, _) = file.write_all_at(data, 0).await;
  res.map_err(|err| format!("write raw: {err}"))?;
  file
    .close()
    .await
    .map_err(|err| format!("close raw write: {err}"))?;
  Ok(())
}

async fn seed_three_batches(driver: &Rc<MockDriver>, dir: &Path) -> Result<RegionCfg, String> {
  let align = io_align();
  let cfg = RegionCfg::new(dir, 2, (8 * align) as u64)
    .with_direct(false)
    .with_write_buf_byte(0);
  let cache = RegionCache::open(Rc::clone(driver), cfg.clone())
    .await
    .map_err(|err| format!("open seed: {err}"))?;
  cache
    .put(b"batch-1", b"val-1")
    .await
    .map_err(|err| format!("put 1: {err}"))?;
  cache
    .put(b"batch-2", b"val-2")
    .await
    .map_err(|err| format!("put 2: {err}"))?;
  cache
    .put(b"batch-3", b"val-3")
    .await
    .map_err(|err| format!("put 3: {err}"))?;
  cache
    .close()
    .await
    .map_err(|err| format!("close seed: {err}"))?;
  Ok(cfg)
}

async fn assert_strict_corrupt_then_safe_prefix(
  driver: &Rc<MockDriver>,
  cfg: &RegionCfg,
  label: &str,
) -> Result<RegionCache<MockDriver>, String> {
  let strict = RegionCache::open(
    Rc::clone(driver),
    cfg.clone().with_recover_mode(RecoverMode::Strict),
  )
  .await;
  if !matches!(strict, Err(DiskCacheErr::Corrupt)) {
    return Err(format!("{label}: Strict must return Corrupt"));
  }

  let safe = RegionCache::open(
    Rc::clone(driver),
    cfg.clone().with_recover_mode(RecoverMode::Safe),
  )
  .await
  .map_err(|err| format!("{label}: Safe open must succeed: {err}"))?;
  if safe.recover_corrupt_region_cnt() != 1 {
    return Err(format!(
      "{label}: expected recover_corrupt_region_cnt == 1, got {}",
      safe.recover_corrupt_region_cnt()
    ));
  }
  let got1 = safe
    .get_rc(b"batch-1")
    .await
    .map_err(|err| format!("{label}: get batch-1: {err}"))?;
  if got1.as_deref() != Some(b"val-1".as_slice()) {
    return Err(format!("{label}: batch-1 must remain readable"));
  }
  for miss_key in [b"batch-2".as_slice(), b"batch-3".as_slice()] {
    if safe
      .get_rc(miss_key)
      .await
      .map_err(|err| format!("{label}: get miss: {err}"))?
      .is_some()
    {
      return Err(format!("{label}: entry after corruption must miss"));
    }
  }
  Ok(safe)
}

#[test]
fn lr1_12_mid_byte_flip_safe_recovers_and_rotates_reset() {
  run_mock(|driver| async move {
    let align = io_align();
    let dir = Path::new("/lr1_12_mid_bitflip");
    let cfg = seed_three_batches(&driver, dir).await?;

    // Flip 1 bit inside batch 2's value payload (header/tail CRC untouched).
    let r0 = dir.join("region_0000.acache");
    let mut raw = read_raw(&driver, &r0).await?;
    let val_off = 2 * align + BATCH_HDR_LEN + ENTRY_HDR_LEN + b"batch-2".len();
    raw[val_off] ^= 0x01;
    write_raw(&driver, &r0, raw).await?;

    let safe = assert_strict_corrupt_then_safe_prefix(&driver, &cfg, "mid-byte-flip").await?;

    // First write after Safe recovery must rotate to region 1 without appending to region 0.
    safe
      .put(b"after-rot", b"ok")
      .await
      .map_err(|err| format!("put after-rot: {err}"))?;
    let r0_after_rot = read_raw(&driver, &r0).await?;
    if r0_after_rot.len() != 2 * align {
      return Err(format!(
        "quarantined region 0 must stay truncated at 2*align, got {}",
        r0_after_rot.len()
      ));
    }
    let got_prefix = safe
      .get_rc(b"batch-1")
      .await
      .map_err(|err| format!("get prefix after rotate: {err}"))?;
    if got_prefix.as_deref() != Some(b"val-1".as_slice()) {
      return Err(String::from("batch-1 must still hit after rotation to r1"));
    }

    // Fill region 1 so rotation wraps around and resets region 0 cleanly.
    let fill = vec![0x42_u8; align.saturating_sub(512).max(256)];
    for idx in 0_u8..8 {
      let key = [b'f', idx];
      safe
        .put(&key, &fill)
        .await
        .map_err(|err| format!("put fill {idx}: {err}"))?;
    }
    if safe.evicted_region_cnt() == 0 {
      return Err(String::from(
        "expected region 0 to be reclaimed and reset on rotation",
      ));
    }
    safe
      .close()
      .await
      .map_err(|err| format!("close safe: {err}"))?;

    let strict_after = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .map_err(|err| format!("strict reopen after reset: {err}"))?;
    strict_after
      .close()
      .await
      .map_err(|err| format!("close strict_after: {err}"))?;
    Ok(())
  });
}

#[test]
fn lr1_12_forged_chain_break_safe_recovers_strict_corrupt() {
  run_mock(|driver| async move {
    let align = io_align();
    let dir = Path::new("/lr1_12_chain_break");
    let cfg = seed_three_batches(&driver, dir).await?;

    // Forge a valid-CRC BatchHdr for batch 2 whose prev_batch_crc no longer matches batch 1.
    let r0 = dir.join("region_0000.acache");
    let mut raw = read_raw(&driver, &r0).await?;
    let b2 = 2 * align;
    if raw.get(b2..b2 + 4) != Some(&BATCH_MAGIC) {
      return Err(String::from("expected ACCB magic at batch 2"));
    }
    let bad_prev =
      u32::from_le_bytes([raw[b2 + 20], raw[b2 + 21], raw[b2 + 22], raw[b2 + 23]]).wrapping_add(1);
    raw[b2 + 20..b2 + 24].copy_from_slice(&bad_prev.to_le_bytes());
    let new_hdr_crc = crc32c(&raw[b2..b2 + BATCH_HDR_LEN - 4]);
    raw[b2 + BATCH_HDR_LEN - 4..b2 + BATCH_HDR_LEN].copy_from_slice(&new_hdr_crc.to_le_bytes());
    write_raw(&driver, &r0, raw).await?;

    let safe = assert_strict_corrupt_then_safe_prefix(&driver, &cfg, "chain-break").await?;
    safe
      .close()
      .await
      .map_err(|err| format!("close safe: {err}"))?;
    Ok(())
  });
}

#[test]
fn lr1_12_nonzero_after_zero_batch_hdr_safe_recovers_strict_corrupt() {
  run_mock(|driver| async move {
    let align = io_align();
    let dir = Path::new("/lr1_12_nonzero_after_zero_hdr");
    let cfg = seed_three_batches(&driver, dir).await?;

    // Zero batch 2's header while leaving non-zero bytes in the same/following sectors.
    let r0 = dir.join("region_0000.acache");
    let mut raw = read_raw(&driver, &r0).await?;
    let b2 = 2 * align;
    raw[b2..b2 + BATCH_HDR_LEN].fill(0);
    raw[b2 + BATCH_HDR_LEN + 16] = 0x7e;
    write_raw(&driver, &r0, raw).await?;

    let safe = assert_strict_corrupt_then_safe_prefix(&driver, &cfg, "nonzero-after-zero").await?;
    safe
      .close()
      .await
      .map_err(|err| format!("close safe: {err}"))?;

    // Read-only close leaves the truncated region cleanly readable in Strict mode.
    let strict_after = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .map_err(|err| format!("strict reopen after truncate: {err}"))?;
    let got1 = strict_after
      .get_rc(b"batch-1")
      .await
      .map_err(|err| format!("strict get batch-1: {err}"))?;
    if got1.as_deref() != Some(b"val-1".as_slice()) {
      return Err(String::from("strict reopen lost batch-1"));
    }
    strict_after
      .close()
      .await
      .map_err(|err| format!("close strict_after: {err}"))?;
    Ok(())
  });
}

#[test]
fn lr1_12_undecodable_mid_hdr_before_committed_batch() {
  run_mock(|driver| async move {
    let align = io_align();
    let dir = Path::new("/lr1_12_undecodable_mid_hdr");
    let cfg = seed_three_batches(&driver, dir).await?;

    // Corrupt batch 2 header so it cannot decode while valid batch 3 remains after it.
    let r0 = dir.join("region_0000.acache");
    let mut raw = read_raw(&driver, &r0).await?;
    let b2 = 2 * align;
    raw[b2..b2 + BATCH_HDR_LEN].fill(0x5a);
    write_raw(&driver, &r0, raw).await?;

    let safe = assert_strict_corrupt_then_safe_prefix(&driver, &cfg, "undecodable-mid-hdr").await?;
    safe
      .close()
      .await
      .map_err(|err| format!("close safe: {err}"))?;
    Ok(())
  });
}

#[test]
fn lr1_12_hybrid_cache_mid_corrupt_reopens_and_falls_back_to_origin() {
  run_mock(|driver| async move {
    let align = io_align();
    let dir = Path::new("/lr1_12_hybrid_fallback");
    let cfg = RegionCfg::new(dir, 2, (8 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::Safe);

    let k1 = BlockKey {
      shard_id: 1,
      obj_id: 10,
      block_off: 0,
      block_len: 16,
      block_kind: BlockKind::Data,
    };
    let k2 = BlockKey {
      block_off: 16,
      ..k1
    };
    let k3 = BlockKey {
      block_off: 32,
      ..k1
    };
    let v1 = [0x11_u8; 16];
    let v2 = [0x22_u8; 16];
    let v3 = [0x33_u8; 16];

    let disk = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|err| format!("open seed disk: {err}"))?;
    disk
      .put(&k1.encode(), &v1)
      .await
      .map_err(|err| format!("put k1: {err}"))?;
    disk
      .put(&k2.encode(), &v2)
      .await
      .map_err(|err| format!("put k2: {err}"))?;
    disk
      .put(&k3.encode(), &v3)
      .await
      .map_err(|err| format!("put k3: {err}"))?;
    disk
      .close()
      .await
      .map_err(|err| format!("close seed disk: {err}"))?;

    // Corrupt batch 2 payload byte in the middle of region 0.
    let r0 = dir.join("region_0000.acache");
    let mut raw = read_raw(&driver, &r0).await?;
    let val2_off = 2 * align + BATCH_HDR_LEN + ENTRY_HDR_LEN + k2.encode().len();
    raw[val2_off] ^= 0x80;
    write_raw(&driver, &r0, raw).await?;

    let reopened = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .map_err(|err| format!("Safe reopen disk: {err}"))?;
    if reopened.recover_corrupt_region_cnt() != 1 {
      return Err(String::from("expected recover_corrupt_region_cnt == 1"));
    }
    let hybrid = HybridCache::try_with_cfg(
      HybridCfg::new(0).with_write_policy(WritePolicy::WriteThrough),
      reopened,
      AlwaysAdmit,
    )
    .map_err(|err| format!("open hybrid: {err}"))?;

    let loads = Cell::new(0_u32);
    let got1 = hybrid
      .get_or_load_with(k1, CacheHint::Normal, || {
        loads.set(loads.get() + 1);
        async { Ok(CacheBytes::Slice(Rc::from(v1.as_slice()))) }
      })
      .await
      .map_err(|err| format!("load k1: {err}"))?;
    if got1.as_slice() != v1 || loads.get() != 0 {
      return Err(String::from(
        "prefix block k1 must hit disk without origin load",
      ));
    }
    let got2 = hybrid
      .get_or_load_with(k2, CacheHint::Normal, || {
        loads.set(loads.get() + 1);
        async { Ok(CacheBytes::Slice(Rc::from(v2.as_slice()))) }
      })
      .await
      .map_err(|err| format!("load k2: {err}"))?;
    let got3 = hybrid
      .get_or_load_with(k3, CacheHint::Normal, || {
        loads.set(loads.get() + 1);
        async { Ok(CacheBytes::Slice(Rc::from(v3.as_slice()))) }
      })
      .await
      .map_err(|err| format!("load k3: {err}"))?;
    if got2.as_slice() != v2 || got3.as_slice() != v3 || loads.get() != 2 {
      return Err(String::from(
        "corrupted and trailing blocks must miss disk and fall back to origin",
      ));
    }
    hybrid
      .close()
      .await
      .map_err(|err| format!("close hybrid: {err}"))?;
    Ok(())
  });
}

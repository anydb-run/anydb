//! Regression tests for `R5L6_01`, `R5L6_03`, and `R5L6_04` on `region/io.rs` and `format.rs`:
//! zero-UB `FixedBufPool` slot initialization and error-path slot hygiene, multi-sector torn
//! batch header/tail truncation vs mid-region corruption, `EIO` propagation across open/scan/tail,
//! `init_region` `.tmp` cleanup, `u64::MAX` epoch rejection, and single-pass cross-window recovery.

#[path = "r5l6_01_03_io_test/driver.rs"]
mod driver;

use std::{path::Path, rc::Rc};

use crc32c_simd::crc32c;
use driver::{check_kv, open_mode, open_outcome, put_pairs, read_raw, run_with_driver, write_raw};
use hio_buf::io_align;
use hio_cache::{
  BATCH_HDR_LEN, BATCH_TAIL_LEN, DiskCacheErr, ENTRY_HDR_LEN, REGION_HDR_LEN, REGION_MAGIC,
  RecoverMode, RegionCache, RegionCfg,
};
use hio_fs::FixedBufPool;
use hio_trait::{ErrorKind as HioErrorKind, FsDriver, PathView};

#[test]
fn r5l6_01_fixed_buf_direct_slot_reuse_and_error_hygiene() {
  run_with_driver(async |driver| {
    let pool = FixedBufPool::new(Rc::clone(&driver), 2, io_align().max(16 * 1024))
      .map_err(|e| format!("fixed pool: {e}"))?;
    let dir = Path::new("/r5l6_01_io_hygiene");
    let cfg = RegionCfg::new(dir, 2, 64 * io_align() as u64)
      .with_direct(true)
      .with_write_buf_byte(4096)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open_with_pool(Rc::clone(&driver), cfg.clone(), Some(pool.clone()))
      .await
      .map_err(|e| format!("open: {e}"))?;

    // Reuse the 2 slots repeatedly via direct_batch (`write_buf_byte = 4096`, val = 8192).
    for idx in 0_u8..6 {
      let key = format!("slot-reuse-{idx}");
      let val = vec![0x31_u8.wrapping_add(idx); 8192];
      cache
        .put(key.as_bytes(), &val)
        .await
        .map_err(|e| format!("put {idx}: {e}"))?;
      assert_eq!(pool.free_cnt(), 2, "leaked slot after direct_batch #{idx}");
    }
    assert_eq!(cache.fixed_write_cnt(), 6, "expected 6 fixed writes");

    // Encode failure paths must reject before acquiring/tainting any FixedBuf slot.
    let writes_before = driver.write_cnt.get();
    for (k, v, expect_cfg) in [
      (&b""[..], &b"non-empty"[..], true),
      (&b"non-empty"[..], &b""[..], true),
    ] {
      let res = cache.put(k, v).await;
      assert!(
        matches!(res, Err(DiskCacheErr::InvalidCfg)) && expect_cfg,
        "bad input must fail InvalidCfg, got {res:?}"
      );
    }
    let oversize_res = cache
      .put(b"oversize", &vec![0x99_u8; 5 * 1024 * 1024])
      .await;
    assert!(
      matches!(oversize_res, Err(DiskCacheErr::EntryTooLarge)),
      "oversize must fail EntryTooLarge, got {oversize_res:?}"
    );
    assert_eq!(
      pool.free_cnt(),
      2,
      "encode failure touched FixedBufPool slots"
    );
    assert_eq!(
      cache.fixed_write_cnt(),
      6,
      "encode failure incremented fixed_write_cnt"
    );
    assert_eq!(
      driver.write_cnt.get(),
      writes_before,
      "encode failure issued unexpected I/O"
    );

    // I/O failure during direct_batch submit must still return the FixedBuf slot cleanly.
    driver.arm_write_fail_at(1);
    let io_fail_res = cache.put(b"io-fail-direct", &vec![0x7e_u8; 8192]).await;
    assert!(
      matches!(io_fail_res, Err(DiskCacheErr::Io(_))),
      "expected Io error on write fault, got {io_fail_res:?}"
    );
    assert_eq!(pool.free_cnt(), 2, "write failure leaked FixedBuf slot");

    // Subsequent direct write reclaims tainted region and uses FixedBufPool cleanly.
    let v_after = vec![0x8f_u8; 8192];
    cache
      .put(b"post-fault", &v_after)
      .await
      .map_err(|e| format!("post-fault: {e}"))?;
    assert_eq!(
      pool.free_cnt(),
      2,
      "post-fault direct write leaked FixedBuf slot"
    );

    for idx in 0_u8..6 {
      let key = format!("slot-reuse-{idx}");
      let expected = vec![0x31_u8.wrapping_add(idx); 8192];
      check_kv(&cache, key.as_bytes(), &expected).await?;
    }
    check_kv(&cache, b"post-fault", &v_after).await?;
    assert!(
      cache.fixed_read_cnt() >= 7,
      "expected FixedBuf reads >= 7, got {}",
      cache.fixed_read_cnt()
    );
    assert_eq!(pool.free_cnt(), 2, "FixedBuf reads leaked slots");
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let strict = open_mode(&driver, &cfg, RecoverMode::Strict, Some(pool.clone()))
      .await
      .map_err(|e| format!("strict reopen: {e}"))?;
    assert_eq!(strict.len(), 7, "expected 7 entries on strict reopen");
    for idx in 0_u8..6 {
      let key = format!("slot-reuse-{idx}");
      let expected = vec![0x31_u8.wrapping_add(idx); 8192];
      check_kv(&strict, key.as_bytes(), &expected).await?;
    }
    check_kv(&strict, b"post-fault", &v_after).await?;
    strict
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;
    assert_eq!(pool.free_cnt(), 2, "leaked slot after strict reopen");
    Ok(())
  });
}

#[test]
fn r5l6_01_fixed_buf_staged_batch_flush_and_recover() {
  run_with_driver(async |driver| {
    let pool = FixedBufPool::new(Rc::clone(&driver), 2, io_align().max(16 * 1024))
      .map_err(|e| format!("fixed pool: {e}"))?;
    let dir = Path::new("/r5l6_01_staged_fixed");
    let cfg = RegionCfg::new(dir, 2, 128 * 1024)
      .with_direct(true)
      .with_write_buf_byte(8192)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open_with_pool(Rc::clone(&driver), cfg.clone(), Some(pool.clone()))
      .await
      .map_err(|e| format!("open: {e}"))?;

    for idx in 0_u8..8 {
      let key = format!("staged-{idx}");
      cache
        .put(key.as_bytes(), &vec![0x20 + idx; 512])
        .await
        .map_err(|e| format!("put {idx}: {e}"))?;
    }
    cache.flush().await.map_err(|e| format!("flush: {e}"))?;
    assert!(
      cache.fixed_write_cnt() > 0,
      "expected FixedBuf writes on staged flush"
    );
    assert_eq!(pool.free_cnt(), 2, "staged flush leaked FixedBuf slots");
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let strict = open_mode(&driver, &cfg, RecoverMode::Strict, Some(pool))
      .await
      .map_err(|e| format!("strict reopen: {e}"))?;
    assert_eq!(strict.len(), 8, "expected 8 staged entries");
    for idx in 0_u8..8 {
      let key = format!("staged-{idx}");
      check_kv(&strict, key.as_bytes(), &vec![0x20 + idx; 512]).await?;
    }
    strict
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;
    Ok(())
  });
}

#[test]
fn r5l6_03_torn_hdr_tail_vs_middle_corrupt_and_epoch_limits() {
  run_with_driver(async |driver| {
    // 1. Multi-sector torn tail batch header: Safe truncates, Strict rejects.
    let dir1 = Path::new("/r5l6_03_torn_hdr");
    let cfg1 = RegionCfg::new(dir1, 2, 64 * io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(16 * io_align());
    let c1 = RegionCache::open(Rc::clone(&driver), cfg1.clone())
      .await
      .map_err(|e| format!("open c1: {e}"))?;
    let v_keep = vec![0x41_u8; io_align()];
    c1.put(b"keep-b1", &v_keep)
      .await
      .map_err(|e| format!("put keep: {e}"))?;
    c1.flush().await.map_err(|e| format!("flush b1: {e}"))?;
    for idx in 0_u32..14 {
      let key = format!("tail-{idx:02}");
      c1.put(key.as_bytes(), &vec![0x50 + idx as u8; io_align()])
        .await
        .map_err(|e| format!("put tail-{idx}: {e}"))?;
    }
    c1.close().await.map_err(|e| format!("close c1: {e}"))?;

    let r0_1 = dir1.join("region_0000.acache");
    let mut raw_1 = read_raw(&driver, &r0_1).await?;
    let b2_off = 3 * io_align();
    raw_1[b2_off..b2_off + BATCH_HDR_LEN].fill(0xa5);
    write_raw(&driver, &r0_1, raw_1).await?;

    let strict_1 = open_mode(&driver, &cfg1, RecoverMode::Strict, None).await;
    assert!(
      matches!(strict_1, Err(DiskCacheErr::Corrupt)),
      "Strict must reject torn hdr, got {}",
      open_outcome(strict_1)
    );
    let safe_1 = open_mode(&driver, &cfg1, RecoverMode::Safe, None)
      .await
      .map_err(|e| format!("Safe must truncate torn tail: {e}"))?;
    assert_eq!(safe_1.len(), 1, "expected len 1 after truncate");
    check_kv(&safe_1, b"keep-b1", &v_keep).await?;
    safe_1
      .close()
      .await
      .map_err(|e| format!("close safe_1: {e}"))?;

    // 2. Interior corruption before a committed batch fails Strict, truncates/quarantines under Safe.
    let dir2 = Path::new("/r5l6_03_mid_corrupt");
    let cfg2 = RegionCfg::new(dir2, 2, 8 * io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let c2 = RegionCache::open(Rc::clone(&driver), cfg2.clone())
      .await
      .map_err(|e| format!("open c2: {e}"))?;
    put_pairs(
      &c2,
      &[
        (b"mid-1", b"val-1"),
        (b"mid-2", b"val-2"),
        (b"mid-3", b"val-3"),
      ],
    )
    .await?;
    c2.close().await.map_err(|e| format!("close c2: {e}"))?;

    let r0_2 = dir2.join("region_0000.acache");
    let mut raw_2 = read_raw(&driver, &r0_2).await?;
    raw_2[2 * io_align()..2 * io_align() + BATCH_HDR_LEN].fill(0x5a);
    write_raw(&driver, &r0_2, raw_2).await?;

    let strict_2 = open_mode(&driver, &cfg2, RecoverMode::Strict, None).await;
    assert!(
      matches!(strict_2, Err(DiskCacheErr::Corrupt)),
      "mid corrupt must fail under Strict, got {}",
      open_outcome(strict_2)
    );
    let safe_2 = open_mode(&driver, &cfg2, RecoverMode::Safe, None)
      .await
      .map_err(|e| format!("Safe must truncate mid corrupt: {e}"))?;
    assert_eq!(safe_2.recover_corrupt_region_cnt(), 1);
    check_kv(&safe_2, b"mid-1", b"val-1").await?;
    assert_eq!(
      safe_2
        .get_rc(b"mid-2")
        .await
        .map_err(|e| format!("get mid-2: {e}"))?,
      None
    );
    assert_eq!(
      safe_2
        .get_rc(b"mid-3")
        .await
        .map_err(|e| format!("get mid-3: {e}"))?,
      None
    );
    safe_2
      .close()
      .await
      .map_err(|e| format!("close safe_2: {e}"))?;

    // 3. All-zero BatchTail at tail of region: Safe truncates, Strict rejects.
    let dir3 = Path::new("/r5l6_03_zero_tail");
    let cfg3 = RegionCfg::new(dir3, 2, 8 * io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let c3 = RegionCache::open(Rc::clone(&driver), cfg3.clone())
      .await
      .map_err(|e| format!("open c3: {e}"))?;
    put_pairs(&c3, &[(b"zt-1", b"val-1"), (b"zt-2", b"val-2")]).await?;
    c3.close().await.map_err(|e| format!("close c3: {e}"))?;

    let r0_3 = dir3.join("region_0000.acache");
    let mut raw_3 = read_raw(&driver, &r0_3).await?;
    let b2 = 2 * io_align();
    let plen = u32::from_le_bytes([
      raw_3[b2 + 24],
      raw_3[b2 + 25],
      raw_3[b2 + 26],
      raw_3[b2 + 27],
    ]) as usize;
    raw_3[b2 + BATCH_HDR_LEN + plen..b2 + BATCH_HDR_LEN + plen + BATCH_TAIL_LEN].fill(0);
    write_raw(&driver, &r0_3, raw_3).await?;

    let strict_3 = open_mode(&driver, &cfg3, RecoverMode::Strict, None).await;
    assert!(
      matches!(strict_3, Err(DiskCacheErr::Corrupt)),
      "Strict must reject zero BatchTail, got {}",
      open_outcome(strict_3)
    );
    let safe_3 = open_mode(&driver, &cfg3, RecoverMode::Safe, None)
      .await
      .map_err(|e| format!("Safe must truncate zero BatchTail: {e}"))?;
    assert_eq!(
      safe_3.len(),
      1,
      "Safe zero-tail truncation did not preserve zt-1"
    );
    check_kv(&safe_3, b"zt-1", b"val-1").await?;
    safe_3
      .close()
      .await
      .map_err(|e| format!("close safe_3: {e}"))?;
    Ok(())
  });
}

#[test]
fn r5l6_03_eio_propagation_init_tmp_cleanup_and_u64_max_epoch() {
  run_with_driver(async |driver| {
    let dir = Path::new("/r5l6_03_io_errors");
    let bad_cfg =
      RegionCfg::new(dir, 2, 4 * io_align() as u64).with_write_buf_byte(3 * io_align() + 1);
    let bad_res = RegionCache::open(Rc::clone(&driver), bad_cfg).await;
    assert!(
      matches!(bad_res, Err(DiskCacheErr::InvalidCfg)),
      "expected InvalidCfg, got {}",
      open_outcome(bad_res)
    );

    // Rename failure during init_region must close and unlink `.tmp`.
    driver.fail_rename.set(true);
    let cfg = RegionCfg::new(dir, 2, 8 * io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_window_byte(io_align());
    let rename_res = RegionCache::open(Rc::clone(&driver), cfg.clone()).await;
    assert!(
      matches!(rename_res, Err(DiskCacheErr::Io(_))),
      "expected Io on init rename fault, got {}",
      open_outcome(rename_res)
    );
    let tmp_path = dir.join("region_0000.acache.tmp");
    let stat_res = driver
      .fs_stat(PathView::new(tmp_path.as_os_str().as_encoded_bytes()))
      .await;
    assert!(
      matches!(stat_res, Err(ref err) if err.kind() == HioErrorKind::NotFound),
      "stale .tmp survived init_region error: {stat_res:?}"
    );

    // Populate 1 batch + trailing zeroed sectors to exercise verify_trailing_zeroes (read #4).
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;
    cache
      .put(b"k1", b"v1")
      .await
      .map_err(|e| format!("put: {e}"))?;
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let r0 = dir.join("region_0000.acache");
    let mut raw = read_raw(&driver, &r0).await?;
    raw.resize(4 * io_align(), 0);
    write_raw(&driver, &r0, raw).await?;

    for read_call in 1_usize..=4 {
      for mode in [RecoverMode::Safe, RecoverMode::Strict] {
        driver.arm_read_fail_at(read_call);
        let res = open_mode(&driver, &cfg, mode, None).await;
        assert!(
          matches!(res, Err(DiskCacheErr::Io(_))),
          "read #{read_call} EIO masked under {mode:?}: {}",
          open_outcome(res)
        );
      }
    }

    // Sector-0 epoch == u64::MAX must fail with InvalidCfg rather than saturating.
    let mut max_raw = read_raw(&driver, &r0).await?;
    assert_eq!(
      max_raw.get(..4),
      Some(&REGION_MAGIC[..]),
      "expected ACRG magic"
    );
    max_raw[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
    let crc = crc32c(&max_raw[..REGION_HDR_LEN - 4]);
    max_raw[REGION_HDR_LEN - 4..REGION_HDR_LEN].copy_from_slice(&crc.to_le_bytes());
    write_raw(&driver, &r0, max_raw).await?;

    for mode in [RecoverMode::Safe, RecoverMode::Strict] {
      let res = open_mode(&driver, &cfg, mode, None).await;
      assert!(
        matches!(res, Err(DiskCacheErr::InvalidCfg)),
        "u64::MAX epoch failed wrong under {mode:?}: {}",
        open_outcome(res)
      );
    }
    Ok(())
  });
}

#[test]
fn r5l6_04_cross_window_no_reread_and_atomic_batch_reject() {
  run_with_driver(async |driver| {
    let dir = Path::new("/r5l6_04_single_pass");
    let cfg = RegionCfg::new(dir, 2, 64 * io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(16 * io_align())
      .with_recover_window_byte(io_align());
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;

    for idx in 0_u32..12 {
      let key = format!("cw-{idx:02}");
      cache
        .put(key.as_bytes(), &vec![0x30 + idx as u8; io_align()])
        .await
        .map_err(|e| format!("put {idx}: {e}"))?;
    }
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    driver.read_cnt.set(0);
    let strict = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .map_err(|e| format!("strict reopen: {e}"))?;
    assert_eq!(
      driver.read_cnt.get(),
      3,
      "expected 3 reads across single pass"
    );
    assert_eq!(strict.len(), 12, "expected 12 entries on strict reopen");
    strict
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;

    // Corrupt entry #2's value byte while BatchHdr and BatchTail stay untouched.
    let r0 = dir.join("region_0000.acache");
    let mut raw = read_raw(&driver, &r0).await?;
    let entry2_val_off =
      io_align() + BATCH_HDR_LEN + (ENTRY_HDR_LEN + 5 + io_align()) + ENTRY_HDR_LEN + 5;
    raw[entry2_val_off] ^= 0x01;
    write_raw(&driver, &r0, raw).await?;

    let corrupt_res = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await;
    assert!(
      matches!(corrupt_res, Err(DiskCacheErr::Corrupt)),
      "corrupt entry payload must fail Corrupt, got {}",
      open_outcome(corrupt_res)
    );
    Ok(())
  });
}

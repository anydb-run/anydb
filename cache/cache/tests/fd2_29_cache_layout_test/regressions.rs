use std::{path::Path, rc::Rc};

use hio_buf::io_align;
use hio_cache::{
  AlwaysAdmit, DatasetIdentity, DiskCacheErr, HybridCache, HybridCfg, RecoverMode, RegionCache,
  RegionCfg, TAIL_INDEX_HDR_LEN,
};
use hio_exec::Executor;
use hio_fs::OpenOpt;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

use super::{patch_acix_crcs, read_raw, write_raw};

#[test]
fn fd2_29_acix_partial_seal_wraparound_never_resurrects_tombstone() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/fd2_29_acix_partial_wrap");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = io_align();
    let cfg = RegionCfg::new(dir, 2, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");

    // Step 1: Fill rid=0 (epoch=1) to force rotation into rid=1 (epoch=2).
    cache
      .put(b"fill-r0", &vec![0x11_u8; align * 2])
      .await
      .expect("put fill r0");
    // Step 2: Put k-victim + pad-r1 into rid=1 (epoch=2), filling rid=1 without reclaiming it yet.
    cache
      .put(b"k-victim", b"alive-v1")
      .await
      .expect("put victim in r1");
    cache
      .put(b"pad-r1", &vec![0x22_u8; align])
      .await
      .expect("fill r1");
    // Step 3: Wrap back into rid=0 (epoch=3), then delete k-victim so the tombstone commits to rid=0.
    cache
      .put(b"wrap-r0", b"wrap-v1")
      .await
      .expect("wrap into r0 epoch 3");
    assert!(cache.remove(b"k-victim"));
    cache.flush_and_seal_tail_index().await.expect("seal all");
    cache.close().await.expect("close");

    // Simulate a partial crash where rid=0 (epoch=3, newest, 0 live records) has `.acix`
    // while older rid=1 (epoch=2, containing PUT k-victim on `.acache`) lost its `.acix`.
    let acix_r1 = dir.join("region_0001.acix");
    let raw_r1_acix = read_raw(&driver, &acix_r1).await;
    hio_fs::remove_file(&*driver, &acix_r1)
      .await
      .expect("unlink r1 acix");

    let safe = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Safe),
    )
    .await
    .expect("safe open after partial seal");
    assert_eq!(
      safe.get_rc_checked(b"k-victim").await.expect("lookup"),
      None,
      "partial ACIX seal must not resurrect deleted key in Safe mode"
    );
    safe.close().await.expect("close safe");

    // Also verify Strict agrees on tombstone absence when both `.acix` are restored.
    write_raw(&driver, &acix_r1, raw_r1_acix).await;
    let strict = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict open");
    assert_eq!(
      strict
        .get_rc_checked(b"k-victim")
        .await
        .expect("lookup strict"),
      None
    );
    strict.close().await.expect("close strict");
  }));
}

#[test]
fn fd2_29_small_box_stage_flush_bounded_under_5mib_torn_tail() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/fd2_29_5mib_torn");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = io_align();
    let five_mib = 5 * 1024 * 1024;
    let cfg = RegionCfg::new(dir, 2, 16 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(five_mib);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");

    // Fill stage_buf close to 5 MiB (4 * 1.2 MiB = 4.8 MiB staged without flushing yet).
    let large_val = vec![0x3d_u8; 1_200_000];
    for i in 0_u32..4 {
      let k = format!("large-{i}");
      cache
        .put(k.as_bytes(), &large_val)
        .await
        .expect("put large");
    }

    // Now write ~800 KiB of small items via put_packed_small_items. Before our fix this merged
    // into a ~5.6 MiB batch exceeding max_batch_bytes (5 MiB).
    let small_items: Vec<(String, Vec<u8>)> = (0_u32..800)
      .map(|i| (format!("small-{i:04}"), vec![(i & 0xff) as u8; 1024]))
      .collect();
    let refs: Vec<(&[u8], &[u8])> = small_items
      .iter()
      .map(|(k, v)| (k.as_bytes(), v.as_slice()))
      .collect();
    assert_eq!(
      cache.put_packed_small_items(&refs).await.expect("pack"),
      800
    );
    cache.close().await.expect("close");

    // Verify no on-disk ACCB batch header exceeds write_buf_byte (5 MiB), and simulate a torn tail.
    let r0 = dir.join("region_0000.acache");
    let mut raw = read_raw(&driver, &r0).await;
    let mut off = align;
    while off + 36 <= raw.len() {
      assert_eq!(&raw[off..off + 4], b"ACCB");
      let payload_len =
        u32::from_le_bytes([raw[off + 24], raw[off + 25], raw[off + 26], raw[off + 27]]) as usize;
      let raw_total = 36 + payload_len + 20;
      let aligned_len = raw_total.div_ceil(align) * align;
      assert!(
        aligned_len <= five_mib,
        "batch at {off} aligned_len={aligned_len} exceeded 5 MiB bound {five_mib}"
      );
      off += aligned_len;
    }
    assert_eq!(off, raw.len());

    // Append a torn partial write (invalid ACCB header followed by zeroed sector) within max_batch_bytes.
    raw.extend_from_slice(b"ACCB");
    raw.resize(raw.len() - 4 + 2 * align, 0);
    write_raw(&driver, &r0, raw).await;

    let safe = RegionCache::open(Rc::clone(&driver), cfg.with_recover_mode(RecoverMode::Safe))
      .await
      .expect("safe reopen after torn tail");
    assert_eq!(safe.recover_corrupt_region_cnt(), 0);
    assert_eq!(safe.len(), 804);
    assert_eq!(
      safe
        .get_rc_checked(b"large-0")
        .await
        .expect("get large")
        .as_deref(),
      Some(large_val.as_slice())
    );
    assert_eq!(
      safe
        .get_rc_checked(b"small-0799")
        .await
        .expect("get small")
        .as_deref(),
      Some(small_items[799].1.as_slice())
    );
    safe.close().await.expect("close safe");
  }));
}

#[test]
fn fd2_29_acix_rejects_short_frame_len_and_truncated_region_file() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/fd2_29_acix_bounds");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = io_align();
    let cfg = RegionCfg::new(dir, 2, (8 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    cache
      .put(b"k-bound", &vec![0xab_u8; align])
      .await
      .expect("put");
    cache.flush_and_seal_tail_index().await.expect("seal");
    cache.close().await.expect("close");

    let acix_path = dir.join("region_0000.acix");
    let r0_path = dir.join("region_0000.acache");
    let clean_acix = read_raw(&driver, &acix_path).await;
    let clean_r0 = read_raw(&driver, &r0_path).await;

    // 1. Sub-header `frame_len` (0 and 23 < ENTRY_HDR_LEN = 24) with valid CRCs must fail Strict.
    for bad_len in [0_u32, 23_u32] {
      let mut bad_acix = clean_acix.clone();
      bad_acix[TAIL_INDEX_HDR_LEN + 12..TAIL_INDEX_HDR_LEN + 16]
        .copy_from_slice(&bad_len.to_le_bytes());
      patch_acix_crcs(&mut bad_acix);
      write_raw(&driver, &acix_path, bad_acix).await;

      let err = RegionCache::open(
        Rc::clone(&driver),
        cfg.clone().with_recover_mode(RecoverMode::Strict),
      )
      .await
      .err()
      .expect("short frame_len must fail Strict");
      assert!(matches!(err, DiskCacheErr::Corrupt), "got {err:?}");
    }

    // Restore valid ACIX, then truncate `.acache` below `decoded.write_off`.
    write_raw(&driver, &acix_path, clean_acix).await;
    let mut trunc_r0 = clean_r0.clone();
    trunc_r0.truncate(trunc_r0.len() - align);
    write_raw(&driver, &r0_path, trunc_r0).await;

    let strict_err = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .err()
    .expect("truncated region under valid ACIX must fail Strict");
    assert!(
      matches!(strict_err, DiskCacheErr::Corrupt),
      "got {strict_err:?}"
    );

    let safe = RegionCache::open(Rc::clone(&driver), cfg.with_recover_mode(RecoverMode::Safe))
      .await
      .expect("Safe must fall back from ACIX when region is shorter than write_off");
    assert_eq!(
      safe.get_rc_checked(b"k-bound").await.expect("safe get"),
      None
    );
    safe.close().await.expect("close safe");
  }));
}

#[test]
fn fd2_29_acrg_v4_strict_rejects_identity_when_cfg_dataset_id_is_none() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/fd2_29_strict_none_id");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let id = DatasetIdentity::new([0x33; 16], [0x44; 16], 7).expect("valid id");
    let cfg_with_id = RegionCfg::new(dir, 2, (4 * io_align()) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_dataset_id(id);
    let cache = RegionCache::open(Rc::clone(&driver), cfg_with_id)
      .await
      .expect("open with id");
    cache.put(b"k-id", b"v-id").await.expect("put");
    cache.close().await.expect("close");

    let cfg_none_strict = RegionCfg::new(dir, 2, (4 * io_align()) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::Strict);
    let err = RegionCache::open(Rc::clone(&driver), cfg_none_strict)
      .await
      .err()
      .expect("Strict without dataset_id must reject bound ACRG header");
    assert!(matches!(err, DiskCacheErr::Corrupt), "got {err:?}");
  }));
}

#[test]
fn gv9_14_rejects_oversized_acix_and_safe_recovers_on_fallback_tail_mismatch() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/gv9_14_acix_bounds");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = io_align();
    let cfg = RegionCfg::new(dir, 2, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    cache
      .put(b"k-r0", &vec![0x11_u8; align * 2])
      .await
      .expect("put r0");
    cache.put(b"k-r1", b"v-r1").await.expect("put r1");
    cache.flush_and_seal_tail_index().await.expect("seal");
    cache.close().await.expect("close");

    // 1. Oversized `.acix` above theoretical max for `region_byte` fails Strict without OOM
    //    and degrades cleanly in Safe mode.
    let acix_r0 = dir.join("region_0000.acix");
    let clean_r0_acix = read_raw(&driver, &acix_r0).await;
    let bloated = vec![0_u8; 512 * 1024];
    write_raw(&driver, &acix_r0, bloated).await;
    let strict_err = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .err()
    .expect("oversized acix must fail Strict");
    assert!(matches!(strict_err, DiskCacheErr::Corrupt));

    let safe = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Safe),
    )
    .await
    .expect("Safe must unlink oversized acix and recover");
    assert_eq!(safe.len(), 2);
    safe.close().await.expect("close safe");

    // 2. When an older region has no `.acix` (saw_unsealed_earlier) and a newer region has a
    //    structurally valid `.acix` whose `last_batch_crc` mismatches `.acache`, Safe unlinks the
    //    stale `.acix` and continues recovery instead of aborting.
    write_raw(&driver, &acix_r0, clean_r0_acix).await;
    let acix_r1 = dir.join("region_0001.acix");
    let mut bad_r1_acix = read_raw(&driver, &acix_r1).await;
    bad_r1_acix[28..32].copy_from_slice(&0xDEAD_BEEF_u32.to_le_bytes());
    patch_acix_crcs(&mut bad_r1_acix);
    write_raw(&driver, &acix_r1, bad_r1_acix).await;
    hio_fs::remove_file(&*driver, &acix_r0)
      .await
      .expect("unlink r0 acix");

    let strict_mismatch = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .err()
    .expect("mismatched last_batch_crc must fail Strict");
    assert!(matches!(strict_mismatch, DiskCacheErr::Corrupt));

    let safe_mismatch =
      RegionCache::open(Rc::clone(&driver), cfg.with_recover_mode(RecoverMode::Safe))
        .await
        .expect("Safe must unlink mismatched acix and recover");
    assert_eq!(safe_mismatch.len(), 2);
    safe_mismatch.close().await.expect("close safe mismatch");
  }));
}

#[test]
fn gv10_03_hybrid_close_seals_acix_and_skips_clean_regions() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/gv10_03_hybrid_seal");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = io_align();
    let cfg = RegionCfg::new(dir, 2, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::Safe);
    let disk = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open disk");
    disk
      .put(b"gv10-r0", &vec![0x33_u8; align * 2])
      .await
      .expect("put r0");
    disk.put(b"gv10-r1", b"val-r1").await.expect("put r1");
    let hybrid =
      HybridCache::try_with_cfg(HybridCfg::new(4096), disk, AlwaysAdmit).expect("try_with_cfg");
    hybrid.close().await.expect("hybrid close seals acix");

    // Both regions now have valid `.acix` files written during HybridCache::close.
    for rid in 0..2 {
      let acix = dir.join(format!("region_{rid:04}.acix"));
      let f = OpenOpt::new(Rc::clone(&driver))
        .read(true)
        .open(&acix)
        .await
        .expect("acix created on HybridCache::close");
      f.close().await.expect("close acix");
    }

    // Reopen, remove key from r0 (tombstone committed to r1) and verify cross-region dirty flag
    // updates r0's `.acix` so Safe recovery does not resurrect deleted key.
    let reopened = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("reopen");
    assert_eq!(reopened.len(), 2);
    assert!(reopened.remove(b"gv10-r0"));
    reopened
      .flush_and_seal_tail_index()
      .await
      .expect("reseal after cross-region delete");
    // Second seal with no changes is a clean no-op.
    reopened
      .flush_and_seal_tail_index()
      .await
      .expect("idempotent seal");
    reopened.close().await.expect("close reopened");

    let safe_after_delete = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("safe reopen after delete");
    assert_eq!(
      safe_after_delete
        .get_rc_checked(b"gv10-r0")
        .await
        .expect("get r0"),
      None
    );
    assert_eq!(
      safe_after_delete
        .get_rc_checked(b"gv10-r1")
        .await
        .expect("get r1")
        .as_deref(),
      Some(b"val-r1".as_slice())
    );
    safe_after_delete.close().await.expect("close final");
  }));
}

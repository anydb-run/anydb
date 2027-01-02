//! FD2_29 integration tests: v4 unified `ACRG` single-CRC superblock, `ACIX` separated
//! tail index fast recovery and corruption rejection, full 64-bit `Slot.epoch`, and
//! `SmallBoxPool` contiguous small-item packing write amplification reduction.

#[path = "fd2_29_cache_layout_test/regressions.rs"]
mod regressions;

use core::cell::Cell;
use std::{path::Path, rc::Rc};

use crc32c_simd::crc32c;
use hio_buf::io_align;
use hio_cache::{
  DatasetIdentity, DiskCacheErr, REGION_FLAG_HAS_IDENTITY, REGION_FLAG_PACK_POOL, REGION_HDR_LEN,
  REGION_MAGIC, REGION_VER, RecoverMode, RegionCache, RegionCfg, SMALL_PACK_MAX_BYTES,
  TAIL_INDEX_HDR_LEN, TAIL_INDEX_MAGIC, TAIL_INDEX_REC_LEN, TAIL_INDEX_VER,
};
use hio_exec::Executor;
use hio_fs::OpenOpt;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

const _: () = {
  assert!(REGION_HDR_LEN == 96);
  assert!(REGION_VER == 4);
  assert!(TAIL_INDEX_HDR_LEN == 48);
  assert!(TAIL_INDEX_REC_LEN == 16);
  assert!(TAIL_INDEX_VER == 1);
  assert!(SMALL_PACK_MAX_BYTES == 2048);
  assert!(REGION_FLAG_HAS_IDENTITY == 1);
  assert!(REGION_FLAG_PACK_POOL == 2);
};

async fn read_raw(driver: &Rc<MockDriver>, path: &Path) -> Vec<u8> {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .open(path)
    .await
    .expect("open raw");
  let st = file.stat().await.expect("stat raw");
  let (res, buf) = file.read_exact_at(vec![0_u8; st.size as usize], 0).await;
  res.expect("read raw");
  file.close().await.expect("close raw");
  buf
}

async fn write_raw(driver: &Rc<MockDriver>, path: &Path, data: Vec<u8>) {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .write(true)
    .create(true)
    .truncate(true)
    .open(path)
    .await
    .expect("open raw rw");
  let (res, _) = file.write_all_at(data, 0).await;
  res.expect("write raw");
  file.close().await.expect("close raw rw");
}

fn patch_region_crc(sector: &mut [u8]) {
  let crc = crc32c(&sector[..REGION_HDR_LEN - 4]);
  sector[REGION_HDR_LEN - 4..REGION_HDR_LEN].copy_from_slice(&crc.to_le_bytes());
}

fn patch_acix_crcs(raw: &mut [u8]) {
  let entries_crc = crc32c(&raw[TAIL_INDEX_HDR_LEN..]);
  raw[36..40].copy_from_slice(&entries_crc.to_le_bytes());
  let hdr_crc = crc32c(&raw[..TAIL_INDEX_HDR_LEN - 4]);
  raw[44..48].copy_from_slice(&hdr_crc.to_le_bytes());
}

#[test]
fn fd2_29_unified_superblock_incompat_and_reserved_rejected() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/fd2_29_superblock");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let id = DatasetIdentity::new([0x11; 16], [0x22; 16], 42).expect("valid identity");
    let cfg = RegionCfg::new(dir, 2, (4 * io_align()) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_dataset_id(id);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    cache.put(b"k-sb", b"v-sb").await.expect("put");
    cache.close().await.expect("close");

    let r0 = dir.join("region_0000.acache");
    let clean = read_raw(&driver, &r0).await;
    assert_eq!(&clean[..4], &REGION_MAGIC);
    assert_eq!(u16::from_le_bytes([clean[4], clean[5]]), REGION_VER);
    let flags = u16::from_le_bytes([clean[8], clean[9]]);
    assert_eq!(flags, REGION_FLAG_HAS_IDENTITY | REGION_FLAG_PACK_POOL);

    // Unknown incompat_flags, unknown flags, or non-zero reserved bytes must fail Strict even with valid CRC.
    for (label, mutate) in [
      (
        "incompat_flags",
        Box::new(|buf: &mut Vec<u8>| {
          buf[10..12].copy_from_slice(&1_u16.to_le_bytes());
          patch_region_crc(buf);
        }) as Box<dyn FnOnce(&mut Vec<u8>)>,
      ),
      (
        "unknown_flags",
        Box::new(|buf: &mut Vec<u8>| {
          buf[8..10].copy_from_slice(&(1_u16 << 15).to_le_bytes());
          patch_region_crc(buf);
        }),
      ),
      (
        "reserved_nonzero",
        Box::new(|buf: &mut Vec<u8>| {
          buf[72] = 0x55;
          patch_region_crc(buf);
        }),
      ),
    ] {
      let mut bad = clean.clone();
      mutate(&mut bad);
      write_raw(&driver, &r0, bad).await;
      let err = RegionCache::open(
        Rc::clone(&driver),
        cfg.clone().with_recover_mode(RecoverMode::Strict),
      )
      .await
      .err()
      .expect(label);
      assert!(
        matches!(err, DiskCacheErr::Corrupt),
        "{label}: expected Corrupt, got {err:?}"
      );
      let safe = RegionCache::open(
        Rc::clone(&driver),
        cfg.clone().with_recover_mode(RecoverMode::Safe),
      )
      .await
      .expect("safe reset");
      assert!(safe.is_empty(), "{label}: safe must reset");
      safe.close().await.expect("close safe");
      write_raw(&driver, &r0, clean.clone()).await;
    }
  }));
}

#[test]
fn fd2_29_separated_tail_index_fast_recovery_and_corruption_reject() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/fd2_29_acix");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = io_align();
    let cfg = RegionCfg::new(dir, 2, (8 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(8 * 1024);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");

    let mut pairs = Vec::new();
    for i in 0_u32..16 {
      pairs.push((
        format!("acix-k-{i:02}"),
        vec![(i as u8).wrapping_add(1); 512],
      ));
    }
    let refs: Vec<(&[u8], &[u8])> = pairs
      .iter()
      .map(|(k, v)| (k.as_bytes(), v.as_slice()))
      .collect();
    assert_eq!(cache.put_packed_small_items(&refs).await.expect("pack"), 16);
    cache
      .flush_and_seal_tail_index()
      .await
      .expect("seal tail index");
    cache.close().await.expect("close");

    let acix_path = dir.join("region_0000.acix");
    let clean_acix = read_raw(&driver, &acix_path).await;
    assert_eq!(&clean_acix[..4], &TAIL_INDEX_MAGIC);
    assert_eq!(
      clean_acix.len(),
      TAIL_INDEX_HDR_LEN + 16 * TAIL_INDEX_REC_LEN
    );

    // Safe reopen recovers all 16 entries directly from ACIX.
    let safe_reopen = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Safe),
    )
    .await
    .expect("safe reopen");
    assert_eq!(safe_reopen.len(), 16);
    for (k, v) in &pairs {
      assert_eq!(
        safe_reopen
          .get_rc_checked(k.as_bytes())
          .await
          .expect("hit")
          .as_deref(),
        Some(v.as_slice())
      );
    }
    safe_reopen.close().await.expect("close safe");

    // Mutated ACIX (unknown incompat_flags + bitflip + truncated) fails Strict and falls back cleanly in Safe.
    for mutate in [
      Box::new(|buf: &mut Vec<u8>| {
        buf[8..10].copy_from_slice(&1_u16.to_le_bytes());
        patch_acix_crcs(buf);
      }) as Box<dyn FnOnce(&mut Vec<u8>)>,
      Box::new(|buf: &mut Vec<u8>| {
        buf[TAIL_INDEX_HDR_LEN] ^= 0x01;
      }),
      Box::new(|buf: &mut Vec<u8>| {
        buf.truncate(TAIL_INDEX_HDR_LEN + 4);
      }),
    ] {
      let mut bad = clean_acix.clone();
      mutate(&mut bad);
      write_raw(&driver, &acix_path, bad).await;

      let strict_err = RegionCache::open(
        Rc::clone(&driver),
        cfg.clone().with_recover_mode(RecoverMode::Strict),
      )
      .await
      .err()
      .expect("corrupt acix must fail Strict");
      assert!(matches!(strict_err, DiskCacheErr::Corrupt));

      let safe_fallback = RegionCache::open(
        Rc::clone(&driver),
        cfg.clone().with_recover_mode(RecoverMode::Safe),
      )
      .await
      .expect("Safe must fall back to data scan and unlink bad acix");
      assert_eq!(safe_fallback.len(), 16);
      safe_fallback.close().await.expect("close fallback");

      // Re-seal for next iteration.
      let reseed = RegionCache::open(Rc::clone(&driver), cfg.clone())
        .await
        .expect("reseed");
      reseed.flush_and_seal_tail_index().await.expect("reseal");
      reseed.close().await.expect("close reseed");
    }
    // Appending new write invalidates stale acix cleanly.
    let append_open = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open append");
    append_open.put(b"acix-new", b"val-new").await.expect("put");
    append_open.close().await.expect("close append");
    let strict_after = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict after append");
    assert_eq!(strict_after.len(), 17);
    strict_after.close().await.expect("close strict");
  }));
}

#[test]
fn fd2_29_small_item_packing_pool_reduces_write_amplification() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/fd2_29_small_box");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = io_align();
    let cfg = RegionCfg::new(dir, 2, (16 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(8192);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");

    let items: Vec<(String, Vec<u8>)> = (0_u32..32)
      .map(|i| (format!("sb-{i:02}"), vec![0x40 + i as u8; 128]))
      .collect();
    let refs: Vec<(&[u8], &[u8])> = items
      .iter()
      .map(|(k, v)| (k.as_bytes(), v.as_slice()))
      .collect();

    let packed_cnt = cache.put_packed_small_items(&refs).await.expect("pack");
    assert_eq!(packed_cnt, 32);
    cache.close().await.expect("close");

    // 32 x (~158B frames) ~ 5 KiB total -> packed into a single 8 KiB write (at most 2 aligned writes),
    // reducing small-item write amplification by >16x vs 32 unboxed sector writes.
    let raw_r0 = read_raw(&driver, &dir.join("region_0000.acache")).await;
    assert!(
      raw_r0.len() <= 3 * align,
      "32 small items should fit inside <= 2 data pages + sector 0 (<= {}), got {}",
      3 * align,
      raw_r0.len()
    );

    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict reopen");
    assert_eq!(reopened.len(), 32);
    for (k, v) in &items {
      assert_eq!(
        reopened
          .get_rc_checked(k.as_bytes())
          .await
          .expect("hit")
          .as_deref(),
        Some(v.as_slice())
      );
    }
    reopened.close().await.expect("close reopened");
  }));
}

#[test]
fn fd2_29_full_u64_epoch_survives_31_and_32_bit_boundaries_without_wrap_purge() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/fd2_29_epoch64");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = io_align();
    let cfg = RegionCfg::new(dir, 3, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let init = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open init");
    init.close().await.expect("close init");

    // Set region_0000 epoch to (1 << 32) - 1 so next two rotations cross both 31-bit and 32-bit limits.
    let r0 = dir.join("region_0000.acache");
    let mut sector = read_raw(&driver, &r0).await;
    let boundary = u64::from(u32::MAX);
    sector[16..24].copy_from_slice(&boundary.to_le_bytes());
    patch_region_crc(&mut sector);
    write_raw(&driver, &r0, sector).await;

    let cache = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("reopen at u32::MAX");
    let payload = vec![0x7c_u8; align * 2];
    let hit_guard = Cell::new(0_usize);
    cache.put(b"k-r0", &payload).await.expect("put r0");
    cache.put(b"k-r1", &payload).await.expect("put r1 (2^32)");
    cache
      .put(b"k-r2", &payload)
      .await
      .expect("put r2 (2^32 + 1)");
    for k in [b"k-r1", b"k-r2"] {
      assert!(cache.get_rc_checked(k).await.expect("check").is_some());
      hit_guard.set(hit_guard.get() + 1);
    }
    assert_eq!(hit_guard.get(), 2);
    cache.close().await.expect("close");
  }));
}

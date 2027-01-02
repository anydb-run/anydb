//! Format v3 (`DF1_16`) regression tests: zero-copy header contracts, single-pass CRC32C
//! integrity across region/batch/entry layers, and 64-bit epoch survival past `u32::MAX`.

use std::{path::Path, rc::Rc};

use crc32c_simd::crc32c;
use hio_cache::{
  BATCH_HDR_LEN, BATCH_MAGIC, BATCH_TAIL_LEN, BATCH_TAIL_MAGIC, BATCH_VER, DiskCacheErr,
  ENTRY_HDR_LEN, ENTRY_MAGIC, ENTRY_VER, REGION_HDR_LEN, REGION_MAGIC, REGION_VER, RecoverMode,
  RegionCache, RegionCfg,
};
use hio_exec::Executor;
use hio_fs::OpenOpt;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

const _: () = {
  assert!(REGION_HDR_LEN == 96);
  assert!(BATCH_HDR_LEN == 36);
  assert!(BATCH_TAIL_LEN == 20);
  assert!(ENTRY_HDR_LEN <= 24);
  assert!(ENTRY_HDR_LEN == 24);
  assert!(REGION_VER == 4);
  assert!(BATCH_VER == 3);
  assert!(ENTRY_VER == 3);
};

async fn read_raw(driver: &Rc<MockDriver>, path: &Path) -> Vec<u8> {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .open(path)
    .await
    .expect("open raw region");
  let stat = file.stat().await.expect("stat raw region");
  let (res, buf) = file.read_exact_at(vec![0_u8; stat.size as usize], 0).await;
  res.expect("read raw region");
  file.close().await.expect("close raw region");
  buf
}

async fn write_raw(driver: &Rc<MockDriver>, path: &Path, data: Vec<u8>) {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .write(true)
    .open(path)
    .await
    .expect("open raw region rw");
  file.set_len(0).await.expect("truncate raw region");
  let (res, _) = file.write_all_at(data, 0).await;
  res.expect("write raw region");
  file.close().await.expect("close raw region rw");
}

#[test]
fn df1_16_header_contracts_and_bitflip_rejection() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/df1_16_bitflips");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let cfg = RegionCfg::new(dir, 2, 4 * hio_buf::io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open region cache");
    let key = b"df16-key-alpha";
    let val = vec![0x5a_u8; 512];
    cache.put(key, &val).await.expect("put entry 1");
    cache
      .put(b"df16-key-beta", &[0x6b_u8; 64])
      .await
      .expect("put entry 2 so batch 1 is interior sealed");
    cache.close().await.expect("close cache");

    let r0 = dir.join("region_0000.acache");
    let clean = read_raw(&driver, &r0).await;
    assert_eq!(&clean[..4], &REGION_MAGIC);
    let batch_off = hio_buf::io_align();
    assert_eq!(&clean[batch_off..batch_off + 4], &BATCH_MAGIC);
    let entry_off = batch_off + BATCH_HDR_LEN;
    assert_eq!(&clean[entry_off..entry_off + 4], &ENTRY_MAGIC);
    let plen = u32::from_le_bytes(
      clean[batch_off + 24..batch_off + 28]
        .try_into()
        .expect("payload_len slice"),
    ) as usize;
    let tail_off = entry_off + plen;
    assert_eq!(&clean[tail_off..tail_off + 4], &BATCH_TAIL_MAGIC);

    // Corrupting RegionHdr must fail Strict recovery (Safe resets damaged sector 0 cleanly).
    let key_off = entry_off + ENTRY_HDR_LEN;
    let val_off = key_off + key.len();
    for (label, off) in [
      ("region_epoch", 16_usize),
      ("region_crc", REGION_HDR_LEN - 1),
    ] {
      let mut mutated = clean.clone();
      mutated[off] ^= 0x01;
      write_raw(&driver, &r0, mutated).await;
      let strict_err = RegionCache::open(
        Rc::clone(&driver),
        cfg.clone().with_recover_mode(RecoverMode::Strict),
      )
      .await
      .err()
      .unwrap_or_else(|| panic!("{label} bitflip must fail Strict recovery"));
      assert!(matches!(strict_err, DiskCacheErr::Corrupt));
      let safe = RegionCache::open(
        Rc::clone(&driver),
        cfg.clone().with_recover_mode(RecoverMode::Safe),
      )
      .await
      .expect("Safe resets corrupt superblock cleanly");
      assert!(safe.is_empty());
      safe.close().await.expect("close safe");
    }

    // Corrupting any bit in BatchHdr, BatchTail, EntryHdr, key, or value must fail Strict
    // and truncate cleanly with recover_corrupt_region_cnt == 1 under Safe.
    let probe_offsets = [
      ("batch_payload_len", batch_off + 24),
      ("batch_hdr_crc", batch_off + BATCH_HDR_LEN - 1),
      ("batch_tail_epoch", tail_off + 12),
      ("entry_meta_rid", entry_off + 5),
      ("entry_epoch", entry_off + 12),
      ("entry_crc", entry_off + ENTRY_HDR_LEN - 1),
      ("entry_key", key_off + 3),
      ("entry_val", val_off + 64),
    ];
    for (label, off) in probe_offsets {
      let mut mutated = clean.clone();
      mutated[off] ^= 0x01;
      write_raw(&driver, &r0, mutated).await;
      let err = RegionCache::open(
        Rc::clone(&driver),
        cfg.clone().with_recover_mode(RecoverMode::Strict),
      )
      .await
      .err()
      .unwrap_or_else(|| panic!("{label} bitflip must fail recovery under Strict"));
      assert!(matches!(err, DiskCacheErr::Corrupt));
      let safe = RegionCache::open(
        Rc::clone(&driver),
        cfg.clone().with_recover_mode(RecoverMode::Safe),
      )
      .await
      .unwrap_or_else(|e| panic!("{label} bitflip must recover under Safe: {e}"));
      assert_eq!(safe.recover_corrupt_region_cnt(), 1, "{label}");
      assert!(safe.is_empty(), "{label}");
      safe.close().await.expect("close safe");
    }

    // Restore clean image and verify point-read also rejects value bitflips with Corrupt.
    write_raw(&driver, &r0, clean.clone()).await;
    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict reopen clean");
    let mut val_corrupt = clean;
    val_corrupt[val_off + 10] ^= 0x80;
    write_raw(&driver, &r0, val_corrupt).await;
    let read_err = reopened
      .get_rc_checked(key)
      .await
      .expect_err("point read must reject value bitflip");
    assert!(matches!(read_err, DiskCacheErr::Corrupt));
    assert_eq!(reopened.corrupt_cnt(), 1);
  }));
}

#[test]
fn df1_16_epoch_exceeds_u32_max_rotates_and_recovers() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/df1_16_epoch_u64");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let cfg = RegionCfg::new(dir, 2, 4 * hio_buf::io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let initial = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open initial");
    initial.close().await.expect("close initial");

    // Patch sector-0 epoch in region_0000 to `u32::MAX` so the next rotation crosses 32-bit boundary.
    let r0 = dir.join("region_0000.acache");
    let mut sector = read_raw(&driver, &r0).await;
    assert_eq!(&sector[..4], &REGION_MAGIC);
    let boundary_epoch = u64::from(u32::MAX);
    sector[16..24].copy_from_slice(&boundary_epoch.to_le_bytes());
    let crc = crc32c(&sector[..REGION_HDR_LEN - 4]);
    sector[REGION_HDR_LEN - 4..REGION_HDR_LEN].copy_from_slice(&crc.to_le_bytes());
    write_raw(&driver, &r0, sector).await;

    let cache = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("reopen at u32::MAX epoch");

    let v0 = vec![0x11_u8; hio_buf::io_align()];
    let v1 = vec![0x22_u8; hio_buf::io_align()];
    let v2 = vec![0x33_u8; hio_buf::io_align()];
    cache.put(b"e-hi-0", &v0).await.expect("put e-hi-0");
    cache
      .put(b"e-hi-1", &v1)
      .await
      .expect("put e-hi-1 at u32::MAX + 1");
    cache
      .put(b"e-hi-2", &v2)
      .await
      .expect("put e-hi-2 reclaiming region 0 onto u32::MAX + 2");

    assert!(cache.evicted_region_cnt() >= 1);
    assert_eq!(cache.get_rc(b"e-hi-0").await.expect("evicted 0"), None);
    assert_eq!(
      cache
        .get_rc_checked(b"e-hi-1")
        .await
        .expect("hit 1")
        .as_deref(),
      Some(v1.as_slice())
    );
    assert_eq!(
      cache
        .get_rc_checked(b"e-hi-2")
        .await
        .expect("hit 2")
        .as_deref(),
      Some(v2.as_slice())
    );
    cache.close().await.expect("close above u32::MAX");

    // Verify region_0000 disk superblock recorded epoch = u32::MAX + 2.
    let r0_after = read_raw(&driver, &r0).await;
    let persisted_epoch = u64::from_le_bytes(r0_after[16..24].try_into().expect("epoch slice"));
    assert_eq!(persisted_epoch, boundary_epoch + 2);

    // Reopen strictly and confirm full 64-bit epoch slots recover intact.
    let strict = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict reopen above u32::MAX");
    assert_eq!(strict.len(), 2);
    assert_eq!(
      strict
        .get_rc_checked(b"e-hi-1")
        .await
        .expect("recover 1")
        .as_deref(),
      Some(v1.as_slice())
    );
    assert_eq!(
      strict
        .get_rc_checked(b"e-hi-2")
        .await
        .expect("recover 2")
        .as_deref(),
      Some(v2.as_slice())
    );
    strict.close().await.expect("close strict");
  }));
}

#[test]
fn df1_16_batch_1024x4k_write_and_strict_recover() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/df1_16_batch_1024");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let cfg = RegionCfg::new(dir, 2, 8 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(512 * 1024);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open 8MiB regions");

    for i in 0_u32..1024 {
      let key = format!("blk-{i:04}");
      let val = vec![(i & 0xff) as u8; 4096];
      cache.put(key.as_bytes(), &val).await.expect("put 4k");
    }
    cache.flush().await.expect("flush 1024 blocks");
    assert_eq!(cache.len(), 1024);
    cache.close().await.expect("close 1024 blocks");

    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict recover 1024 blocks");
    assert_eq!(reopened.len(), 1024);
    for idx in [0_u32, 1, 511, 1022, 1023] {
      let key = format!("blk-{idx:04}");
      let expected = vec![(idx & 0xff) as u8; 4096];
      assert_eq!(
        reopened
          .get_rc_checked(key.as_bytes())
          .await
          .expect("checked read")
          .as_deref(),
        Some(expected.as_slice())
      );
    }
    reopened.close().await.expect("close reopened");
  }));
}

//! Integration tests for Foyer-aligned `RegionCache` and `HybridCache` (`hio_cache`).

use hio_fs::OpenOpt;
mod common;
#[path = "cache/direct_tests.rs"]
mod direct_tests;
#[path = "common/gate.rs"]
mod gate;
#[path = "cache/hybrid_recover_tests.rs"]
mod hybrid_recover_tests;

use core::cell::RefCell;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
};

use gate::{GateState, GateWait};
use hio_cache::{
  AdmissionPicker, BlockKey, CacheBytes, CacheHint, DiskCacheErr, HybridCache, HybridLoadErr,
  RecoverMode, RegionCache, RegionCfg,
};
use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_trait::{DriverCfg, FsExtDriver};

fn temp_dir(tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("hio-cache-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  dir
}

type CallLog = Rc<RefCell<Vec<(Vec<u8>, u64, usize)>>>;

#[derive(Clone)]
struct MemLoader {
  data: Rc<Vec<u8>>,
  calls: CallLog,
  gate: Rc<RefCell<GateState>>,
}

impl MemLoader {
  fn new(data: Vec<u8>, open: bool) -> Self {
    Self {
      data: Rc::new(data),
      calls: Rc::new(RefCell::new(Vec::new())),
      gate: GateState::new(open),
    }
  }

  fn open_gate(&self) {
    GateState::open_all(&self.gate);
  }

  async fn fetch_block_rc<D: FsExtDriver, A: AdmissionPicker>(
    &self,
    cache: &HybridCache<D, A>,
    obj_key: &[u8],
    key: BlockKey,
  ) -> Result<CacheBytes, HybridLoadErr> {
    self
      .fetch_block_rc_with(cache, obj_key, key, CacheHint::Normal)
      .await
  }

  async fn fetch_block_rc_with<D: FsExtDriver, A: AdmissionPicker>(
    &self,
    cache: &HybridCache<D, A>,
    obj_key: &[u8],
    key: BlockKey,
    hint: CacheHint,
  ) -> Result<CacheBytes, HybridLoadErr> {
    cache
      .get_or_load_with(key, hint, || async {
        let off = key.block_off;
        let len = key.block_len as usize;
        self.calls.borrow_mut().push((obj_key.to_vec(), off, len));
        GateWait {
          state: Rc::clone(&self.gate),
        }
        .await;
        let start = off as usize;
        let end = start.saturating_add(len).min(self.data.len());
        Ok(CacheBytes::Slice(Rc::from(&self.data[start..end])))
      })
      .await
  }
}

#[test]
fn region_append_reclaim_flush_and_recover_modes() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/region_test");

  exec.block_on(hio_exec::cold_pin(|| async {
    // Two regions with one aligned batch per flush.
    let cfg = RegionCfg::new(dir, 2, 2 * hio_buf::io_align().max(8192) as u64)
      .with_write_buf_byte(8192)
      .with_recover_mode(RecoverMode::Safe);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open region cache");

    for i in 0_u32..8 {
      let key = format!("k{i}");
      let val = vec![i as u8 + 1; 4500];
      cache.put(key.as_bytes(), &val).await.expect("put");
      // Staged entries are immediately readable before disk flush.
      assert_eq!(
        cache.get_rc(key.as_bytes()).await.expect("get").as_deref(),
        Some(val.as_slice())
      );
    }
    assert!(cache.evicted_region_cnt() >= 1);
    assert_eq!(cache.get_rc(b"k0").await.expect("evicted"), None);
    assert_eq!(
      cache.get_rc(b"k7").await.expect("live").as_deref(),
      Some([8_u8; 4500].as_slice())
    );

    cache.flush().await.expect("flush staged");
    assert_eq!(cache.buffered_bytes(), 0);
    cache.close().await.expect("close");

    // Reopen under Strict mode cleanly verifies aligned zero-padded sector tail.
    let strict_cfg = cfg.clone().with_recover_mode(RecoverMode::Strict);
    let reopened = RegionCache::open(Rc::clone(&driver), strict_cfg)
      .await
      .expect("strict reopen");
    assert_eq!(
      reopened
        .get_rc(b"k7")
        .await
        .expect("get reopened")
        .as_deref(),
      Some([8_u8; 4500].as_slice())
    );
    reopened.close().await.expect("close strict");

    // RecoverMode::None skips replay and starts clean.
    let none_cfg = cfg.with_recover_mode(RecoverMode::None);
    let empty = RegionCache::open(Rc::clone(&driver), none_cfg)
      .await
      .expect("none reopen");
    assert!(empty.is_empty());
    empty.close().await.expect("close none");
  }));
}

#[test]
fn region_key_bitflip_rejected_on_read_and_recover() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = temp_dir("key-bitflip");
  let dir_clone = dir.clone();

  exec.block_on(hio_exec::cold_pin(|| async move {
    let cfg = RegionCfg::new(&dir_clone, 2, 4 * hio_buf::io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    cache
      .put(b"hot-block-alpha", b"clean-payload-a")
      .await
      .expect("put a");
    cache
      .put(b"hot-block-beta", b"clean-payload-b")
      .await
      .expect("put b");
    cache.close().await.expect("close");

    // Flip 1 bit inside the first entry's on-disk key bytes (leaving value untouched).
    let r0 = dir_clone.join("region_0000.acache");
    let file = OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .expect("open raw");
    let stat = file.stat().await.expect("stat");
    let (r, mut buf) = file.read_exact_at(vec![0u8; stat.size as usize], 0).await;
    r.expect("read raw");
    let key_pos = buf
      .windows(b"hot-block-alpha".len())
      .position(|w| w == b"hot-block-alpha")
      .expect("key in batch");
    buf[key_pos + 2] ^= 0x01;
    let (wr, _) = file.write_all_at(buf, 0).await;
    wr.expect("write key flip");
    file.close().await.expect("close raw");

    // Strict recovery must reject the corrupted key frame; Safe truncates and counts it.
    let strict_err = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .err()
    .expect("key bitflip must fail Strict recovery");
    assert!(matches!(strict_err, DiskCacheErr::Corrupt));
    let safe_reopen = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Safe),
    )
    .await
    .expect("Safe must truncate corrupted key batch");
    assert_eq!(safe_reopen.recover_corrupt_region_cnt(), 1);
    assert_eq!(
      safe_reopen
        .get_rc(b"hot-block-alpha")
        .await
        .expect("get alpha"),
      None
    );
    assert_eq!(
      safe_reopen
        .get_rc(b"hot-block-beta")
        .await
        .expect("get beta"),
      None
    );
    safe_reopen.close().await.expect("close safe");

    // Point-read path must also reject a 1-bit disk key flip with Corrupt.
    let dir2 = temp_dir("key-bitflip-read");
    let cfg2 = RegionCfg::new(&dir2, 2, 4 * hio_buf::io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache2 = RegionCache::open(Rc::clone(&driver), cfg2)
      .await
      .expect("open2");
    cache2
      .put(b"point-key-alpha", b"point-val-a")
      .await
      .expect("put2");
    let r0_2 = dir2.join("region_0000.acache");
    let f2 = OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0_2)
      .await
      .expect("open raw2");
    let s2 = f2.stat().await.expect("stat2");
    let (r2, mut b2) = f2.read_exact_at(vec![0u8; s2.size as usize], 0).await;
    r2.expect("read raw2");
    let kpos2 = b2
      .windows(b"point-key-alpha".len())
      .position(|w| w == b"point-key-alpha")
      .expect("key2");
    b2[kpos2] ^= 0x01;
    let (wr2, _) = f2.write_all_at(b2, 0).await;
    wr2.expect("write key flip2");
    f2.close().await.expect("close raw2");

    let err2 = cache2
      .get_rc_checked(b"point-key-alpha")
      .await
      .expect_err("point read must detect key flip");
    assert!(matches!(err2, DiskCacheErr::Corrupt));
    assert_eq!(cache2.corrupt_cnt(), 1);
  }));
}

#[test]
fn region_sector0_and_tail_tear_preserve_committed_batches() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = temp_dir("tear-safe");
  let dir_clone = dir.clone();

  exec.block_on(hio_exec::cold_pin(|| async move {
    let cfg = RegionCfg::new(&dir_clone, 2, 8 * hio_buf::io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    cache.put(b"batch-1", b"val-1").await.expect("put1");

    let r0 = dir_clone.join("region_0000.acache");
    let snap_before_b2 = {
      let f = OpenOpt::new(Rc::clone(&driver))
        .read(true)
        .open(&r0)
        .await
        .expect("open r0");
      let st = f.stat().await.expect("stat");
      let (r, b) = f.read_exact_at(vec![0u8; st.size as usize], 0).await;
      r.expect("read");
      f.close().await.expect("close");
      b
    };

    cache.put(b"batch-2", b"val-2").await.expect("put2");
    cache.put(b"batch-3", b"val-3").await.expect("put3");
    cache.close().await.expect("close");

    // Sector 0 (RegionHdr) and Batch 1 must never be overwritten by subsequent flushes.
    let f = OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .expect("open r0");
    let st = f.stat().await.expect("stat");
    let (r, mut full) = f.read_exact_at(vec![0u8; st.size as usize], 0).await;
    r.expect("read full");
    assert_eq!(
      &full[..snap_before_b2.len()],
      snap_before_b2.as_slice(),
      "sector 0 and prior committed batches must remain untouched"
    );

    // Simulate power-loss tail tear inside Batch 3 (truncate mid-sector).
    full.truncate(hio_buf::io_align() * 3 + 512);
    f.set_len(0).await.expect("reset len");
    let (wr, _) = f.write_all_at(full, 0).await;
    wr.expect("write torn tail");
    f.close().await.expect("close raw");

    let strict_err = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .err()
    .expect("strict must fail on torn tail");
    assert!(matches!(strict_err, DiskCacheErr::Corrupt));

    // Default Safe mode preserves Batch 1 & Batch 2 and truncates torn Batch 3 cleanly.
    let safe = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("safe reopen");
    assert_eq!(
      safe.get_rc(b"batch-1").await.expect("b1").as_deref(),
      Some(b"val-1".as_slice())
    );
    assert_eq!(
      safe.get_rc(b"batch-2").await.expect("b2").as_deref(),
      Some(b"val-2".as_slice())
    );
    assert_eq!(safe.get_rc(b"batch-3").await.expect("b3"), None);

    // Subsequent writes append cleanly after truncated tail.
    safe.put(b"batch-4", b"val-4").await.expect("put4");
    safe.close().await.expect("close safe");
    let strict_after = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict after safe truncate");
    assert_eq!(
      strict_after
        .get_rc(b"batch-4")
        .await
        .expect("b4")
        .as_deref(),
      Some(b"val-4".as_slice())
    );
  }));
}

#[test]
fn region_reclaim_rejects_injected_old_epoch_frames() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = temp_dir("old-epoch");
  let dir_clone = dir.clone();

  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = hio_buf::io_align();
    let cfg = RegionCfg::new(&dir_clone, 2, 2 * align.max(8192) as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    cache
      .put(b"old-epoch-key", &[0x55_u8; 4096])
      .await
      .expect("put old");

    let r0 = dir_clone.join("region_0000.acache");
    let saved_epoch1_batch = {
      let f = OpenOpt::new(Rc::clone(&driver))
        .read(true)
        .open(&r0)
        .await
        .expect("open r0");
      let st = f.stat().await.expect("stat");
      let (r, raw) = f.read_exact_at(vec![0u8; st.size as usize], 0).await;
      r.expect("read r0");
      f.close().await.expect("close");
      raw[align..].to_vec()
    };

    // Advance into region 1 and reclaim region 0 onto epoch 3.
    cache
      .put(b"r1-fill", &[0x66_u8; 4096])
      .await
      .expect("put r1");
    cache
      .put(b"r0-new", &[0x77_u8; 4096])
      .await
      .expect("reclaim r0");
    assert!(cache.evicted_region_cnt() >= 1);
    cache.close().await.expect("close");

    // Inject the saved valid epoch-1 batch into reclaimed region 0 right after sector 0.
    let f = OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .expect("open r0 inject");
    let (wr, _) = f.write_all_at(saved_epoch1_batch, align as u64).await;
    wr.expect("inject old epoch batch");
    f.close().await.expect("close inject");

    let strict_err = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .err()
    .expect("injected old-epoch batch must be rejected in Strict mode");
    assert!(matches!(strict_err, DiskCacheErr::Corrupt));
    let safe_reopen = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Safe),
    )
    .await
    .expect("Safe must quarantine region with injected old-epoch batch");
    assert_eq!(safe_reopen.recover_corrupt_region_cnt(), 1);
    assert_eq!(
      safe_reopen
        .get_rc(b"old-epoch-key")
        .await
        .expect("old epoch"),
      None
    );
    assert_eq!(safe_reopen.get_rc(b"r0-new").await.expect("r0-new"), None);
    assert_eq!(
      safe_reopen
        .get_rc(b"r1-fill")
        .await
        .expect("r1-fill")
        .as_deref(),
      Some([0x66_u8; 4096].as_slice())
    );
    safe_reopen.close().await.expect("close safe");
  }));
}

#[test]
fn region_open_rejects_unaligned_region_byte() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = hio_buf::io_align() as u64;
    for bad in [align, 2 * align + 1, 4 * align + 512] {
      let err = RegionCache::open(
        Rc::clone(&driver),
        RegionCfg::new("/bad_align", 2, bad).with_direct(false),
      )
      .await
      .err()
      .expect("unaligned or too-small region_byte must fail");
      assert!(matches!(err, DiskCacheErr::InvalidCfg));
    }
  }));
}

#[test]
fn region_default_buffer_fits_after_header_and_survives_reopen() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = hio_buf::io_align();
    for sector_cnt in [2, 4, 64] {
      let bytes = sector_cnt * align;
      let cfg = RegionCfg::new(format!("/default-{sector_cnt}"), 2, bytes as u64);
      assert_eq!(cfg.write_buf_byte, (bytes - align).min(64 * 1024));
      let bad = cfg.clone().with_write_buf_byte(bytes - align + 1);
      assert!(matches!(
        RegionCache::open(Rc::clone(&driver), bad).await,
        Err(DiskCacheErr::InvalidCfg)
      ));
      let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
        .await
        .expect("default region");
      cache.put(b"k", b"v").await.expect("put");
      cache.close().await.expect("close");
      let strict = RegionCache::open(
        Rc::clone(&driver),
        cfg.with_recover_mode(RecoverMode::Strict),
      )
      .await
      .expect("strict reopen");
      assert_eq!(
        strict
          .get_rc_checked(b"k")
          .await
          .expect("recover")
          .as_deref(),
        Some(b"v".as_slice())
      );
      strict.close().await.expect("close strict");
    }
  }));
}

//! Regression tests for SY1_27 bounding MemTable tombstone preloading and preserving LowBypass hints.

use core::cell::Cell;
use std::{
  env,
  error::Error,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::MIN_BLOCK_SIZE;
use anydb_kv_lsm::{CacheHint, LOW_BYPASS_SCAN_LIMIT, LsmCfg, LsmEngine, ScanOpts};
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align};
use hio_cache::{RegionCache, RegionCfg};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

async fn temp_disk_cache(tag: &str) -> TestResult<(PathBuf, RegionCache<PlatDriver>)> {
  let seq = DIR_SEQ.with(|c| {
    let next = c.get() + 1;
    c.set(next);
    next
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let path = env::temp_dir().join(format!("anydb-sy127-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&path);
  let _ = fs::create_dir_all(&path);
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let disk = open_region_cache(driver, RegionCfg::new(&path, 2, 4 * io_align() as u64)).await?;
  Ok((path, disk))
}

#[hio::test]
async fn scan_50k_mem_only_tombstones_skips_in_place_without_unbounded_preload() -> TestResult {
  let (dir, disk) = temp_disk_cache("mem-only").await?;
  let obj = MemObjStore::new();
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::new(1, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 32 * 1024 * 1024;
  cfg.wal_pending_max_bytes = 32 * 1024 * 1024;

  let lsm = LsmEngine::open(cfg, obj, cache).await?;
  for i in 0..5_u32 {
    lsm
      .put(
        format!("a_{i:05}").into_bytes(),
        format!("va_{i:05}").into_bytes(),
      )
      .await?;
  }
  for i in 0..50_000_u32 {
    lsm.delete(format!("m_{i:05}").into_bytes()).await?;
  }
  for i in 0..12_u32 {
    lsm
      .put(
        format!("z_{i:05}").into_bytes(),
        format!("vz_{i:05}").into_bytes(),
      )
      .await?;
  }

  let (fwd_rows, fwd_peak) = lsm
    .scan_with_preload_peak(
      b"m_00000",
      b"z_99999",
      ScanOpts {
        reverse: false,
        limit: 10,
        ..Default::default()
      },
    )
    .await?;
  assert_eq!(fwd_rows.len(), 10);
  assert_eq!(fwd_rows[0].0, b"z_00000");
  assert_eq!(fwd_rows[9].0, b"z_00009");
  assert!(
    fwd_peak <= 10,
    "mem-only forward scan should skip 50k tombstones in place, peak={fwd_peak}"
  );

  let (rev_rows, rev_peak) = lsm
    .scan_with_preload_peak(
      b"a_00000",
      b"m_50000",
      ScanOpts {
        reverse: true,
        limit: 4,
        ..Default::default()
      },
    )
    .await?;
  assert_eq!(rev_rows.len(), 4);
  assert_eq!(rev_rows[0].0, b"a_00004");
  assert_eq!(rev_rows[3].0, b"a_00001");
  assert!(
    rev_peak <= 4,
    "mem-only reverse scan should skip 50k tombstones in place, peak={rev_peak}"
  );

  lsm.mark_closed();
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[hio::test]
async fn scan_50k_shadowing_tombstones_over_sst_bounds_preload_and_keeps_low_bypass() -> TestResult
{
  let (dir, disk) = temp_disk_cache("sst-shadow").await?;
  let obj = MemObjStore::new();
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::new(2, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 32 * 1024 * 1024;
  cfg.wal_pending_max_bytes = 32 * 1024 * 1024;

  let lsm = LsmEngine::open(cfg, obj, cache).await?;
  for i in 0..5_u32 {
    lsm
      .put(
        format!("k_head_{i:02}").into_bytes(),
        format!("vh_{i:02}").into_bytes(),
      )
      .await?;
  }
  for i in 0..50_000_u32 {
    lsm
      .put(format!("k_mid_{i:05}").into_bytes(), b"stale".to_vec())
      .await?;
  }
  for i in 0..10_u32 {
    lsm
      .put(
        format!("k_tail_{i:02}").into_bytes(),
        format!("vt_{i:02}").into_bytes(),
      )
      .await?;
  }
  let _ = lsm.flush().await?;

  // Delete all 50,000 middle keys in the active MemTable while SST candidates remain live.
  for i in 0..50_000_u32 {
    lsm.delete(format!("k_mid_{i:05}").into_bytes()).await?;
  }

  let (fwd_rows, fwd_peak) = lsm
    .scan_with_preload_peak(
      b"k_mid_00000",
      b"k_tail_99",
      ScanOpts {
        reverse: false,
        limit: 10,
        ..Default::default()
      },
    )
    .await?;
  assert_eq!(fwd_rows.len(), 10);
  assert_eq!(fwd_rows[0].0, b"k_tail_00");
  assert_eq!(fwd_rows[9].0, b"k_tail_09");
  assert!(
    fwd_peak <= 512,
    "forward scan over 50k tombstones must stay page-bounded, peak={fwd_peak}"
  );

  let (rev_rows, rev_peak) = lsm
    .scan_with_preload_peak(
      b"k_head_00",
      b"k_mid_99999",
      ScanOpts {
        reverse: true,
        limit: 5,
        ..Default::default()
      },
    )
    .await?;
  assert_eq!(rev_rows.len(), 5);
  assert_eq!(rev_rows[0].0, b"k_head_04");
  assert_eq!(rev_rows[4].0, b"k_head_00");
  assert!(
    rev_peak <= 512,
    "reverse scan over 50k tombstones must stay page-bounded, peak={rev_peak}"
  );

  // Verify high-limit scan (`> LOW_BYPASS_SCAN_LIMIT`) returns the exact live tail/head set.
  let bypassed_rows = lsm
    .scan(
      b"k_head_00",
      b"k_tail_99",
      false,
      LOW_BYPASS_SCAN_LIMIT + 10,
    )
    .await?;
  assert_eq!(bypassed_rows.len(), 15);
  assert_eq!(bypassed_rows[0].0, b"k_head_00");
  assert_eq!(bypassed_rows[14].0, b"k_tail_09");
  let (again_rows, _) = lsm
    .scan_with_preload_peak(
      b"k_tail_00",
      b"k_tail_99",
      ScanOpts {
        reverse: false,
        limit: 10,
        data_cache_hint: CacheHint::Normal,
        ..Default::default()
      },
    )
    .await?;
  assert_eq!(again_rows.len(), 10);

  lsm.mark_closed();
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

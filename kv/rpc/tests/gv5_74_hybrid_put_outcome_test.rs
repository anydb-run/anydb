//! Regression tests for GV5_74: `HybridCache::put_bytes` `PutOutcome` accuracy
//! on oversized `WriteOnEviction` writes (admission rejection, throttling, queue drop, closed).

#[path = "support/dir.rs"]
mod dir;

use core::error::Error;
use std::{fs, path::PathBuf, rc::Rc};

use dir::next_test_dir;
use hio::{buf::io_align, try_current_driver};
use hio_cache::{
  BlockKey, BlockKind, CacheBytes, CacheHint, HybridCache, HybridCfg, PutOutcome, RegionCache,
  RegionCfg, RejectAllAdmit, WritePolicy,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn mk_key(id: u64, len: u32) -> BlockKey {
  BlockKey {
    shard_id: 1,
    obj_id: id,
    block_off: 0,
    block_len: len,
    block_kind: BlockKind::Data,
  }
}

#[hio::test]
async fn gv5_74_oversized_write_on_eviction_put_bytes_reports_exact_outcome() -> TestResult {
  let drv = try_current_driver().ok_or("active hio driver")?;
  let dir = TempDir(next_test_dir("gv5-74-put-outcome"));
  let reg_bytes = (8 * io_align() as u64).max(256 * 1024);

  // 1. Admission rejection on oversized WriteOnEviction returns PutOutcome::Reject.
  let disk_rej = RegionCache::open(
    Rc::clone(&drv),
    RegionCfg::new(dir.0.join("rej"), 2, reg_bytes).with_direct(false),
  )
  .await?;
  let cache_rej = HybridCache::with_cfg(
    HybridCfg::new(512).with_write_policy(WritePolicy::WriteOnEviction),
    disk_rej,
    RejectAllAdmit,
  );
  assert_eq!(
    cache_rej.put_bytes(
      mk_key(1, 2048),
      CacheBytes::Slice(Rc::from(vec![0xaa_u8; 2048])),
      CacheHint::Normal,
    ),
    PutOutcome::Reject
  );
  assert_eq!(cache_rej.stats().admit_reject_cnt, 1);
  cache_rej.close().await?;

  // 2. Bandwidth throttling on oversized WriteOnEviction returns PutOutcome::Throttled.
  let disk_thr = RegionCache::open(
    Rc::clone(&drv),
    RegionCfg::new(dir.0.join("thr"), 2, reg_bytes).with_direct(false),
  )
  .await?;
  let cache_thr = HybridCache::with_cfg(
    HybridCfg::new(512)
      .with_write_policy(WritePolicy::WriteOnEviction)
      .with_write_throttle(1024, 2048),
    disk_thr,
    hio_cache::AlwaysAdmit,
  );
  assert_eq!(
    cache_thr.put_bytes(
      mk_key(2, 2048),
      CacheBytes::Slice(Rc::from(vec![0xbb_u8; 2048])),
      CacheHint::Normal,
    ),
    PutOutcome::Admit
  );
  assert!(matches!(
    cache_thr.put_bytes(
      mk_key(3, 2048),
      CacheBytes::Slice(Rc::from(vec![0xcc_u8; 2048])),
      CacheHint::Normal,
    ),
    PutOutcome::Throttled { retry_ms } if retry_ms > 0
  ));
  assert_eq!(cache_thr.stats().write_throttled, 1);
  cache_thr.close().await?;

  // 3. Queue drop and closed state on oversized WriteOnEviction return PutOutcome::Reject.
  let disk_drop = RegionCache::open(
    drv,
    RegionCfg::new(dir.0.join("drop"), 2, reg_bytes).with_direct(false),
  )
  .await?;
  let cache_drop = HybridCache::with_cfg(
    HybridCfg::new(512)
      .with_write_policy(WritePolicy::WriteOnEviction)
      .with_write_queue_bounds(1, 2048),
    disk_drop,
    hio_cache::AlwaysAdmit,
  );
  assert_eq!(
    cache_drop.put_bytes(
      mk_key(4, 2048),
      CacheBytes::Slice(Rc::from(vec![0xdd_u8; 2048])),
      CacheHint::Normal,
    ),
    PutOutcome::Admit
  );
  assert_eq!(
    cache_drop.put_bytes(
      mk_key(5, 2048),
      CacheBytes::Slice(Rc::from(vec![0xee_u8; 2048])),
      CacheHint::Normal,
    ),
    PutOutcome::Reject
  );
  assert_eq!(cache_drop.stats().write_dropped, 1);

  cache_drop.close().await?;
  assert_eq!(
    cache_drop.put_bytes(
      mk_key(6, 2048),
      CacheBytes::Slice(Rc::from(vec![0xff_u8; 2048])),
      CacheHint::Normal,
    ),
    PutOutcome::Reject
  );
  Ok(())
}

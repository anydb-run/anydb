//! Regression tests for SY1_26 lazy `HotTracker` allocation on `ShardMgr`.

use std::{
  env,
  error::Error,
  fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_shard::{HotCfg, ShardErr, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::buf::io_align;
use hio_cache::RegionCfg;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn test_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-shard-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

async fn make_mgr(
  dir: &Path,
  hot_cfg: HotCfg,
) -> TestResult<Rc<ShardMgr<MemObjStore, hio::PlatDriver>>> {
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let obj = MemObjStore::new();
  let disk = open_region_cache(driver, RegionCfg::new(dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(64 * 1024, disk);
  let mgr = Rc::new(ShardMgr::new(NodeId(1), 1_000, obj, cache, hot_cfg)?);
  Ok(mgr)
}

#[hio::test]
async fn sy1_26_default_shard_mgr_allocates_hot_tracker_lazily() -> TestResult {
  let dir = test_dir("sy1-26-lazy");
  let hot_cfg = HotCfg {
    window_ms: 1_000,
    op_threshold: 2,
    byte_threshold: 10_000,
    prefix_len: 7,
  };
  let mgr = make_mgr(&dir, hot_cfg).await?;
  assert!(!mgr.hot_tracker_allocated());
  assert!(
    mgr
      .plan_hot_split(ShardId(1), ShardId(9), NodeId(3), Epoch(10), 100)
      .is_none()
  );
  assert!(!mgr.hot_tracker_allocated());

  mgr.record_access(b"tenantA:row1", 64, 100);
  assert!(mgr.hot_tracker_allocated());
  mgr.record_access(b"tenantA:row2", 64, 200);
  let plan = mgr
    .plan_hot_split(ShardId(1), ShardId(9), NodeId(3), Epoch(10), 250)
    .ok_or("missing hot split plan after lazy allocation")?;
  assert_eq!(plan.prefix, b"tenantA".to_vec());

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[hio::test]
async fn sy1_26_invalid_hot_cfg_is_rejected_at_construction() -> TestResult {
  let dir = test_dir("sy1-26-invalid");
  let hot_cfg = HotCfg {
    window_ms: 0,
    ..HotCfg::default()
  };
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let obj = MemObjStore::new();
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(64 * 1024, disk);
  let res = ShardMgr::new(NodeId(1), 1_000, obj, cache, hot_cfg);
  assert!(matches!(res, Err(ShardErr::InvalidCfg(_))));

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

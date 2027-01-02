//! Regression tests for `GV10_20`: independent monotonic and wall clock injection slots.

#[path = "common/dir.rs"]
mod common;

use core::{cell::Cell, error::Error};
use std::{fs, rc::Rc};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_shard::{HotCfg, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::NodeId;
use hio::{buf::io_align, try_current_driver};
use hio_cache::RegionCfg;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[hio::test]
async fn gv10_20_mono_and_wall_clock_slots_are_isolated() -> TestResult {
  let dir = common::next_dir("gv10-20-clock-split");
  let driver = try_current_driver().ok_or("missing active hio driver")?;
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(512 * 1024, disk);

  let mono = Rc::new(Cell::new(5_000_u64));
  let wall = Rc::new(Cell::new(1_700_000_000_000_u64));
  let mgr = ShardMgr::new(
    NodeId(1),
    10_000,
    MemObjStore::new(),
    cache,
    HotCfg::default(),
  )?
  .with_clock_ms(Rc::clone(&mono))
  .with_wall_clock_ms(Rc::clone(&wall));

  assert_eq!(mgr.try_current_now_ms()?, 5_000);
  assert_eq!(mgr.try_current_fresh_now_ms()?, 5_000);
  assert_eq!(mgr.try_current_cached_now_ms()?, 5_000);
  assert_eq!(mgr.try_current_wall_ms()?, 1_700_000_000_000);

  // Advancing monotonic clock must not move wall clock, and vice versa.
  mono.set(9_999);
  assert_eq!(mgr.try_current_now_ms()?, 9_999);
  assert_eq!(mgr.try_current_cached_now_ms()?, 9_999);
  assert_eq!(mgr.try_current_wall_ms()?, 1_700_000_000_000);

  wall.set(1_700_000_123_456);
  assert_eq!(mgr.try_current_wall_ms()?, 1_700_000_123_456);
  assert_eq!(mgr.try_current_now_ms()?, 9_999);

  let _ = fs::remove_dir_all(dir);
  Ok(())
}

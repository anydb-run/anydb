//! Shared `ShardMgr` constructor for cluster integration tests.

use core::cell::Cell;
use std::{path::Path, rc::Rc};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_shard::{HotCfg, ShardMgr};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::NodeId;
use hio::{PlatDriver, buf::io_align};
use hio_cache::RegionCfg;

/// Opens a `ShardMgr` backed by `obj`, an on-disk region cache under `dir`, and `clock_ms`.
pub async fn make_shard_mgr<O: ObjStore + Clone + 'static>(
  dir: &Path,
  node_id: u64,
  obj: O,
  clock_ms: Rc<Cell<u64>>,
) -> Rc<ShardMgr<O, PlatDriver>> {
  let driver = hio::try_current_driver().expect("active hio driver");
  let cache_dir = dir.join(format!("cache-n{node_id}"));
  let disk = open_region_cache(
    driver,
    RegionCfg::new(&cache_dir, 2, (4 * io_align() as u64).max(256 * 1024)),
  )
  .await
  .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  Rc::new(
    ShardMgr::new(NodeId(node_id), 1_000_000, obj, cache, HotCfg::default())
      .unwrap()
      .with_clock_ms(Rc::clone(&clock_ms))
      .with_wall_clock_ms(clock_ms),
  )
}

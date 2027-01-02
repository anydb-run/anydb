//! `ShardMgr` construction and polling wait helpers for shard tests.

use core::cell::Cell;
use std::{path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_shard::{HotCfg, ShardMgr};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::NodeId;
use hio::{
  PlatDriver,
  buf::io_align,
  time::{Deadline, sleep, timeout_at, try_now_ns},
  try_current_driver,
};
use hio_cache::RegionCfg;

use super::dir::next_dir;

pub async fn make_mgr_with_driver<O: ObjStore + Clone + 'static>(
  tag: &str,
  driver: Rc<PlatDriver>,
  node: NodeId,
  ttl_ms: u64,
  obj: O,
  clock_ms: Rc<Cell<u64>>,
) -> (PathBuf, Rc<ShardMgr<O, PlatDriver>>) {
  let dir = next_dir(tag);
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mgr = Rc::new(
    ShardMgr::new(node, ttl_ms, obj, cache, HotCfg::default())
      .unwrap()
      .with_clock_ms(Rc::clone(&clock_ms))
      .with_wall_clock_ms(clock_ms),
  );
  (dir, mgr)
}

pub async fn make_mgr<O: ObjStore + Clone + 'static>(
  tag: &str,
  node: NodeId,
  ttl_ms: u64,
  obj: O,
  clock_ms: Rc<Cell<u64>>,
) -> (PathBuf, Rc<ShardMgr<O, PlatDriver>>) {
  let driver = try_current_driver().expect("active hio driver");
  make_mgr_with_driver(tag, driver, node, ttl_ms, obj, clock_ms).await
}

pub async fn wait_until<F>(timeout: Duration, poll: Duration, mut pred: F, msg: &str)
where
  F: FnMut() -> bool,
{
  let now_ns = try_now_ns().expect("active hio executor clock");
  let dl_ns = now_ns.saturating_add(u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX));
  let Err(_) = timeout_at(Deadline::Ns(dl_ns), async {
    while !pred() {
      sleep(poll).await;
    }
  })
  .await
  else {
    return;
  };
  panic!("{msg}");
}

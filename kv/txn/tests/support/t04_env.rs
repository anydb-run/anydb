use core::cell::Cell;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::Epoch;
use hio::buf::io_align;
use hio_cache::RegionCfg;

thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub fn next_dir(tag: &str) -> PathBuf {
  let seq = TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-t04-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

pub async fn open_lsm<O: ObjStore + ObjStreamStore + Clone + 'static>(
  dir: &Path,
  shard_id: u64,
  epoch: u64,
  obj: O,
) -> LsmEngine<O, hio::PlatDriver> {
  let driver = hio::try_current_driver().expect("active hio driver");
  let cache_dir = dir.join(format!("cache-s{shard_id}-e{epoch}"));
  let disk = open_region_cache(
    driver,
    RegionCfg::new(&cache_dir, 2, (4 * io_align() as u64).max(256 * 1024)),
  )
  .await
  .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  LsmEngine::open(LsmCfg::mvcc(shard_id, Epoch(epoch)), obj, cache)
    .await
    .unwrap()
}

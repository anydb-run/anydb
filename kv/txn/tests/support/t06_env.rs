use core::cell::Cell;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::LsmKvStore;
use anydb_mock_kv::MockWallClock;
use anydb_spi_kv::{KvStore, ShardFence};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::Epoch;
use hio::buf::io_align;
use hio_cache::RegionCfg;
use hlc_clock::HlcClock;

thread_local! {
  static T06_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub fn next_dir(tag: &str) -> PathBuf {
  let seq = T06_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-txn-t06-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

pub async fn open_store<O: ObjStore + ObjStreamStore + Clone + 'static>(
  dir: &Path,
  shard_cnt: u64,
  epoch: u64,
  obj: O,
  base_ms: u64,
) -> LsmKvStore<O, MockWallClock, hio::PlatDriver> {
  let mut shard_li = Vec::with_capacity(shard_cnt as usize);
  let driver = hio::try_current_driver().expect("active hio driver");
  for sid in 0..shard_cnt {
    let cache_dir = dir.join(format!("cache-s{sid}-e{epoch}"));
    let disk = open_region_cache(
      driver.clone(),
      RegionCfg::new(&cache_dir, 2, 4 * io_align() as u64),
    )
    .await
    .unwrap();
    let cache = HybridCache::new(512 * 1024, disk);
    let lsm = LsmEngine::open(LsmCfg::mvcc(sid, Epoch(epoch)), obj.clone(), cache)
      .await
      .unwrap();
    shard_li.push(lsm);
  }
  let clock = HlcClock::new(MockWallClock::new(base_ms), 500).unwrap();
  LsmKvStore::new(clock, shard_li, epoch).unwrap()
}

pub fn collect_fences<O: ObjStore + ObjStreamStore, W: hlc_clock::WallClock>(
  store: &LsmKvStore<O, W, hio::PlatDriver>,
  shard_cnt: usize,
) -> Vec<ShardFence> {
  let mut out = Vec::new();
  for i in 0..1024_u32 {
    let f = store.shard_fence(format!("probe:{i}").as_bytes()).unwrap();
    if !out.iter().any(|x: &ShardFence| x.shard == f.shard) {
      out.push(f);
    }
    if out.len() == shard_cnt {
      break;
    }
  }
  out
}

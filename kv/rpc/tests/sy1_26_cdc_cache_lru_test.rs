//! Regression tests for SY1_26 deterministic LRU eviction in the shard CDC decoder cache.

use std::{error::Error, fs, path::PathBuf, rc::Rc};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_rpc::{KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, KvRpcErr, ShardKvStore};
use anydb_kv_shard::{HotCfg, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::{NodeId, ShardId};
use hio::{PlatDriver, buf::io_align};
use hio_cache::RegionCfg;
use hlc_clock::SysWallClock;

#[path = "support/dir.rs"]
mod dir_support;

use dir_support::next_test_dir;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

async fn make_store(
  tag: &str,
) -> TestResult<(PathBuf, ShardKvStore<MemObjStore, PlatDriver, SysWallClock>)> {
  let dir = next_test_dir(tag);
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let obj = MemObjStore::new();
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(64 * 1024, disk);
  let mgr = Rc::new(ShardMgr::new(
    NodeId(1),
    60_000,
    obj,
    cache,
    HotCfg::default(),
  )?);
  let store = ShardKvStore::try_new(mgr)?;
  Ok((dir, store))
}

#[hio::test]
async fn sy1_26_cdc_cache_evicts_coldest_and_keeps_hot_shard() -> TestResult {
  let (dir, store) = make_store("sy1-26-lru").await?;
  let hot = ShardId(0);
  store.cdc_cache_touch(hot);
  for sid in 1..=4095u64 {
    store.cdc_cache_touch(ShardId(sid));
    store.cdc_cache_touch(hot);
  }
  assert_eq!(store.cdc_cache_shard_li().len(), 4096);

  store.cdc_cache_touch(hot);
  store.cdc_cache_touch(ShardId(4096));
  let resident = store.cdc_cache_shard_li();
  assert_eq!(resident.len(), 4096);
  assert!(!resident.contains(&ShardId(1)));
  assert!(resident.contains(&hot));
  assert!(resident.contains(&ShardId(4096)));
  assert!(resident.contains(&ShardId(2)));

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[hio::test]
async fn sy1_26_cdc_cache_drops_entry_when_lease_is_revoked() -> TestResult {
  let (dir, store) = make_store("sy1-26-revoked").await?;
  let shard = ShardId(77);
  store.cdc_cache_touch(shard);
  assert!(store.cdc_cache_shard_li().contains(&shard));

  let req = KvPollCdcReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: shard.0,
    epoch: None,
    after_ms: 0,
    after_log: 0,
    after_seq: 0,
    limit: 8,
    include_same_ts: false,
  };
  let res = store.poll_cdc(shard, None, req).await;
  assert!(matches!(res, Err(KvRpcErr::NotHeld(_))));
  assert!(!store.cdc_cache_shard_li().contains(&shard));

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

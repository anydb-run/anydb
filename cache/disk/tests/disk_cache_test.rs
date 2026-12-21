use std::{env, fs, path::PathBuf, process};

use anydb_cache_disk::{RegionCache, RegionCfg};

fn temp_dir(tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("anydb-disk-cache-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  dir
}

#[test]
fn region_append_reclaim_and_reopen() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("reclaim");
  rt.block_on(async {
    // 2 regions x 4096 bytes => 3 entries per region; writing 8 forces FIFO reclaim of region 0.
    let cfg = RegionCfg::new(&dir, 2, 4096);
    let cache = RegionCache::open(cfg.clone()).await.unwrap();
    for i in 0_u32..8 {
      let key = format!("k{i}");
      let val = vec![i as u8 + 1; 1000];
      cache.put(key.as_bytes(), &val).await.unwrap();
    }
    assert!(cache.evicted_region_cnt() >= 1);
    assert_eq!(cache.get(b"k0").await.unwrap(), None);
    assert_eq!(cache.get(b"k7").await.unwrap(), Some(vec![8_u8; 1000]));

    drop(cache);
    let reopened = RegionCache::open(cfg).await.unwrap();
    assert_eq!(reopened.get(b"k7").await.unwrap(), Some(vec![8_u8; 1000]));
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn bitrot_returns_cold_miss_silently() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("bitrot");
  rt.block_on(async {
    let cfg = RegionCfg::new(&dir, 2, 4096);
    let cache = RegionCache::open(cfg).await.unwrap();
    cache.put(b"hot-block", b"clean-payload").await.unwrap();
    assert_eq!(
      cache.get(b"hot-block").await.unwrap().as_deref(),
      Some(b"clean-payload".as_slice())
    );

    // Flip one byte inside the payload of region 0.
    let r0 = dir.join("region_0000.acache");
    let mut raw = fs::read(&r0).unwrap();
    let last = raw.len() - 1;
    raw[last] ^= 0xff;
    fs::write(&r0, raw).unwrap();

    // Corrupt block must silently behave as a cold miss.
    assert_eq!(cache.get(b"hot-block").await.unwrap(), None);
    assert!(cache.is_empty());
  });
  let _ = fs::remove_dir_all(&dir);
}

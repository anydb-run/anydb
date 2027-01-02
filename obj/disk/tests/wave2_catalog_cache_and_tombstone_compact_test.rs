//! Wave 2 regression tests: per-core bounded `WSieve` catalog page/block caches,
//! exact mutation/compaction/drop invalidation, and tombstone/small-segment compaction.

use core::{error::Error, future::poll_fn, pin::pin, task::Poll, time::Duration};
use std::{
  cell::Cell,
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  CATALOG_DIR, DiskCfg, DiskObjStore, SyncPolicy, catalog_cache_stats,
  seg_proto::SUPERBLOCK_GUARD_SIZE,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond,
  ReadPage, ReadPageReq, UnsupportedPinned, VolKind, VolResult, VolStore,
};
use hio::{Runtime, time::sleep};

type TestResult = Result<(), Box<dyn Error>>;

fn assert_read_page_eq(actual: &ReadPage, expected: &ReadPage) {
  assert_eq!(actual.item_li, expected.item_li);
  assert_eq!(actual.next_cursor, expected.next_cursor);
}

const SEG_BYTES: u64 = 256 * 1024;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-wave2-disk-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn test_cfg(root: PathBuf) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

#[derive(Clone)]
struct CountingVol {
  inner: MemVolStore,
  read_cnt: Rc<Cell<u64>>,
}

impl CountingVol {
  fn new(cap: u64) -> Result<Self, Box<dyn Error>> {
    Ok(Self {
      inner: MemVolStore::new(cap, 4096)?,
      read_cnt: Rc::new(Cell::new(0)),
    })
  }
}

impl VolStore for CountingVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.read_cnt.set(self.read_cnt.get().saturating_add(1));
    self.inner.read_at(offset, buf).await
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    self.inner.flush().await
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.inner.discard(offset, len).await
  }

  fn capacity_byte(&self) -> u64 {
    self.inner.capacity_byte()
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    self.inner.refresh_capacity().await
  }

  fn align_byte(&self) -> u32 {
    self.inner.align_byte()
  }

  fn vol_kind(&self) -> VolKind {
    self.inner.vol_kind()
  }
}

#[test]
fn read_catalog_page_cache_hits_without_vol_reads_and_invalidates_on_mutations() -> TestResult {
  let dir = CleanDir(temp_root("page-cache"));
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 8 * SEG_BYTES;
  let vol = CountingVol::new(cap)?;
  let cfg = test_cfg(dir.0.clone());

  Runtime::new()?.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), SEG_BYTES).await?;
    for i in 0..16_u32 {
      let key = ObjKey::parse(&format!("w2/cache/k{i:02}"))?;
      store
        .put(
          &key,
          format!("payload-{i:02}").as_bytes(),
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await?;
    }
    let _ = store.checkpoint_catalog().await?;

    let req = ListPageReq::prefix("w2/cache/", 32);
    vol.read_cnt.set(0);
    let page1 = store.read_page(ReadPageReq::Scan(&req)).await?;
    assert_eq!(page1.item_li.len(), 16);
    assert!(
      vol.read_cnt.get() > 0,
      "cold catalog scan must read frames from underlying volume"
    );

    // Second identical scan must hit the per-core WSieve page cache with zero underlying reads.
    let (stats_before, _) = catalog_cache_stats();
    vol.read_cnt.set(0);
    let page2 = store.read_page(ReadPageReq::Scan(&req)).await?;
    let (stats_after, _) = catalog_cache_stats();
    assert_eq!(
      vol.read_cnt.get(),
      0,
      "cache hit must incur zero VolStore reads"
    );
    assert_read_page_eq(&page2, &page1);
    assert!(stats_after.hits > stats_before.hits);

    // Mutate via put -> must invalidate cached page and return updated entry.
    let k_new = ObjKey::parse("w2/cache/k05b")?;
    store
      .put(
        &k_new,
        b"fresh-insert",
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    let page3 = store.read_page(ReadPageReq::Scan(&req)).await?;
    assert_eq!(page3.item_li.len(), 17);
    assert!(page3.item_li.iter().any(|row| row.meta.key == k_new));

    // Warm cache again, then delete -> must invalidate and omit deleted key.
    vol.read_cnt.set(0);
    let page3_cached = store.read_page(ReadPageReq::Scan(&req)).await?;
    assert_eq!(vol.read_cnt.get(), 0);
    assert_read_page_eq(&page3_cached, &page3);

    let k_del = ObjKey::parse("w2/cache/k02")?;
    assert!(store.delete(&k_del, DeleteCond::any()).await?);
    let page4 = store.read_page(ReadPageReq::Scan(&req)).await?;
    assert_eq!(page4.item_li.len(), 16);
    assert!(page4.item_li.iter().all(|row| row.meta.key != k_del));

    // Checkpoint & drop -> cached entries for this store must be evicted cleanly.
    let _ = store.checkpoint_catalog().await?;
    let page5 = store.read_page(ReadPageReq::Scan(&req)).await?;
    assert_read_page_eq(&page5, &page4);
    drop(store);

    let (stats_dropped, (_, block_bytes)) = catalog_cache_stats();
    assert_eq!(
      stats_dropped.resident_bytes, 0,
      "dropping store must release cached catalog pages"
    );
    assert_eq!(
      block_bytes, 0,
      "dropping store must release cached catalog blocks"
    );
    Ok(())
  }))
}

#[test]
fn per_core_catalog_caches_stay_within_16_mib_rss_ceiling() -> TestResult {
  let dir = CleanDir(temp_root("rss-cap"));
  let seg_bytes = 2 * 1024 * 1024_u64;
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 16 * seg_bytes;
  let vol = CountingVol::new(cap)?;
  let cfg = test_cfg(dir.0.clone());

  Runtime::new()?.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, vol, seg_bytes).await?;
    // Write 24 objects of 512 KiB each (12 MiB total > 8 MiB page cache limit).
    let payload = vec![0x5A_u8; 512 * 1024];
    for i in 0..24_u32 {
      let key = ObjKey::parse(&format!("w2/rss/item-{i:02}"))?;
      store
        .put(
          &key,
          &payload,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await?;
    }
    let _ = store.checkpoint_catalog().await?;

    let mut cursor: Option<ListCursor> = None;
    for _ in 0..24_u32 {
      let req = ListPageReq {
        prefix: Box::from("w2/rss/"),
        start_after: cursor.take(),
        limit: 1,
      };
      let page = store.read_page(ReadPageReq::Scan(&req)).await?;
      assert_eq!(page.item_li.len(), 1);
      cursor = page.next_cursor;
      let (page_stats, (_, block_bytes)) = catalog_cache_stats();
      assert!(
        page_stats.resident_bytes <= 8 * 1024 * 1024,
        "page cache exceeded 8 MiB: {}",
        page_stats.resident_bytes
      );
      assert!(
        block_bytes <= 8 * 1024 * 1024,
        "block cache exceeded 8 MiB: {block_bytes}"
      );
      assert!(
        page_stats.resident_bytes + block_bytes <= 16 * 1024 * 1024,
        "combined per-core catalog cache exceeded 16 MiB"
      );
    }
    let (page_stats, _) = catalog_cache_stats();
    assert!(
      page_stats.evictions > 0,
      "expected WSieve evictions when scanning 12 MiB through 8 MiB page cache"
    );
    drop(store);
    let (after_drop, (_, block_bytes_after)) = catalog_cache_stats();
    assert_eq!(after_drop.resident_bytes, 0);
    assert_eq!(block_bytes_after, 0);
    Ok(())
  }))
}

#[test]
fn high_tombstone_ratio_triggers_compaction_and_stops_when_idle() -> TestResult {
  let dir = CleanDir(temp_root("tombstone-compact"));
  let cfg = test_cfg(dir.0.clone());
  let cat_dir = dir.0.join(CATALOG_DIR);

  Runtime::new()?.block_on(Box::pin(async {
    let store = Rc::new(DiskObjStore::open(cfg.clone()).await?);
    assert!(store.enable_bg_compactor());

    // Seed 200 live entries into L1.
    for i in 0..200_u32 {
      let key = ObjKey::parse(&format!("w2/tomb/{i:04}"))?;
      store.put(&key, b"val", PutCond::if_absent()).await?;
    }
    let _ = store.checkpoint_catalog().await?;
    assert_eq!(store.bg_compact_runs(), 0);

    // Delete 180 entries in a single checkpoint (180 tombstones > 0 live in L0 -> triggers compaction).
    for i in 0..180_u32 {
      let key = ObjKey::parse(&format!("w2/tomb/{i:04}"))?;
      assert!(store.delete(&key, DeleteCond::any()).await?);
    }
    let _ = store.checkpoint_catalog().await?;

    for _ in 0..200_usize {
      if store.bg_compact_runs() >= 1 {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    let runs_after_compact = store.bg_compact_runs();
    assert!(
      runs_after_compact >= 1,
      "high-tombstone L0 must trigger background compaction without waiting for 4 L0 files"
    );

    // Verify no spurious idle compactions run once tombstones are dropped.
    sleep(Duration::from_millis(60)).await;
    assert_eq!(
      store.bg_compact_runs(),
      runs_after_compact,
      "idle store must not perform repeated compactions"
    );

    let lsm_cnt = fs::read_dir(&cat_dir)?
      .filter_map(Result::ok)
      .filter(|e| {
        e.file_name()
          .to_str()
          .is_some_and(|n| n.starts_with("lsm_") && n.ends_with(".idx"))
      })
      .count();
    assert_eq!(lsm_cnt, 1, "tombstones must be compacted down to 1 segment");

    let page = store
      .list_page(&ListPageReq::prefix("w2/tomb/", 256))
      .await?;
    assert_eq!(page.item_li.len(), 20);
    assert_eq!(page.item_li[0].key.as_str(), "w2/tomb/0180");
    assert!(matches!(
      store.head(&ObjKey::parse("w2/tomb/0000")?).await,
      Err(ObjErr::NotFound)
    ));
    store.stop_bg_compactor();
    Ok(())
  }))
}

#[test]
fn small_lsm_segments_coalesce_and_terminate_cleanly() -> TestResult {
  let dir = CleanDir(temp_root("small-coalesce"));
  let cfg = test_cfg(dir.0.clone());
  let cat_dir = dir.0.join(CATALOG_DIR);

  Runtime::new()?.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg).await?;
    for i in 0..800_u32 {
      let key = ObjKey::parse(&format!("w2/small/{i:04}"))?;
      store.put(&key, b"v", PutCond::if_absent()).await?;
    }
    let _ = store.checkpoint_catalog().await?;
    // Split into >= 6 small segments (< 1 MiB each) using tiny target_bytes.
    assert!(store.compact_catalog_step_with_target(1024).await?);

    let count_idx = || -> Result<usize, Box<dyn Error>> {
      Ok(
        fs::read_dir(&cat_dir)?
          .filter_map(Result::ok)
          .filter(|e| {
            e.file_name()
              .to_str()
              .is_some_and(|n| n.starts_with("lsm_") && n.ends_with(".idx"))
          })
          .count(),
      )
    };
    let before = count_idx()?;
    assert!(
      before >= 4,
      "expected >= 4 small lsm_*.idx segments, got {before}"
    );

    // Default-target compaction must coalesce small segments into fewer files and then stop.
    let mut coalesced_steps = 0_usize;
    while store.compact_catalog_step().await? {
      coalesced_steps += 1;
      assert!(
        coalesced_steps <= 16,
        "small-segment coalescing must terminate cleanly"
      );
    }
    assert!(
      coalesced_steps >= 1,
      "expected small-segment coalescing to run at least once"
    );
    let after = count_idx()?;
    assert!(
      after < before,
      "expected coalescing to reduce segment count: before={before}, after={after}"
    );
    assert!(
      !store.compact_catalog_step().await?,
      "idle store must return Ok(false) after coalescing finishes"
    );
    Ok(())
  }))
}

#[test]
fn shared_incremental_wal_reload_and_sync_group_commit_invalidate_page_cache() -> TestResult {
  let dir = CleanDir(temp_root("shared-sync-invalidate"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::SyncData,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  Runtime::new()?.block_on(Box::pin(async {
    let writer = DiskObjStore::open(cfg.clone()).await?;
    let reader = DiskObjStore::open(cfg).await?;
    assert!(writer.is_catalog_shared());
    assert!(reader.is_catalog_shared());

    let k1 = ObjKey::parse("w2/sh/k1")?;
    let k2 = ObjKey::parse("w2/sh/k2")?;
    writer.put(&k1, b"v1", PutCond::if_absent()).await?;
    let _ = writer.checkpoint_catalog().await?;

    let req = ListPageReq::prefix("w2/sh/", 16);
    let r1 = reader.read_page(ReadPageReq::Scan(&req)).await?;
    assert_eq!(r1.item_li.len(), 1);
    assert_eq!(r1.item_li[0].meta.key, k1);

    let (stats_before, _) = catalog_cache_stats();
    let r1_cached = reader.read_page(ReadPageReq::Scan(&req)).await?;
    let (stats_after, _) = catalog_cache_stats();
    assert_read_page_eq(&r1_cached, &r1);
    assert!(stats_after.hits > stats_before.hits);

    // Mutate via sync_group (SyncData) on writer without checkpointing so reader replays WAL tail.
    writer.put(&k2, b"v2", PutCond::if_absent()).await?;
    assert!(writer.delete(&k1, DeleteCond::any()).await?);

    // Writer's own sync-group commit must invalidate writer's cached page.
    let w_page = writer.read_page(ReadPageReq::Scan(&req)).await?;
    assert_eq!(w_page.item_li.len(), 1);
    assert_eq!(w_page.item_li[0].meta.key, k2);

    // Reader's incremental WAL reload must invalidate reader's cached page.
    let r2 = reader.read_page(ReadPageReq::Scan(&req)).await?;
    assert_eq!(r2.item_li.len(), 1);
    assert_eq!(r2.item_li[0].meta.key, k2);
    Ok(())
  }))
}

#[test]
fn cancelled_compaction_sets_manifest_stale_and_refreshes_on_read_and_write() -> TestResult {
  let dir = CleanDir(temp_root("manifest-stale"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::SyncData,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  Runtime::new()?.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg).await?;
    let mut keys = Vec::new();
    for round in 0..4_u32 {
      let key = ObjKey::parse(&format!("stale/k-{round:02}"))?;
      let val = vec![0x20_u8 + round as u8; 1024];
      store.put(&key, &val, PutCond::if_absent()).await?;
      let _ = store.checkpoint_catalog().await?;
      keys.push((key, val));
    }
    assert!(!store.is_catalog_shared());

    let man_path = dir.0.join(CATALOG_DIR).join("catalog.man");
    let before_man = fs::read(&man_path)?;
    let before_idx: Vec<PathBuf> = fs::read_dir(dir.0.join(CATALOG_DIR))?
      .filter_map(|e| e.ok().map(|entry| entry.path()))
      .filter(|p| {
        p.file_name()
          .and_then(|n| n.to_str())
          .is_some_and(|n| n.starts_with("lsm_") && n.ends_with(".idx"))
      })
      .collect();

    // Cancel compact_catalog_step right after manifest rename commits on disk (while sync_dir awaits).
    let mut cancelled = false;
    {
      let mut fut = pin!(store.compact_catalog_step());
      let res = poll_fn(|cx| match fut.as_mut().poll(cx) {
        Poll::Ready(out) => Poll::Ready(Some(out)),
        Poll::Pending => {
          if let Ok(cur) = fs::read(&man_path)
            && cur != before_man
          {
            cancelled = true;
            return Poll::Ready(None);
          }
          Poll::Pending
        }
      })
      .await;
      if res.is_none() {
        assert!(cancelled);
      }
    }

    // Even if an obsolete L0 index file is unlinked on disk, read/scan/put must refresh via
    // `manifest_stale` rather than hitting stale segment descriptors.
    if cancelled {
      let cur_man = fs::read(&man_path)?;
      assert_ne!(cur_man, before_man);
      for p in before_idx {
        let name = p.file_name().and_then(|n| n.to_str()).unwrap_or_default();
        if let Some(gen_str) = name
          .strip_prefix("lsm_")
          .and_then(|s| s.strip_suffix(".idx"))
          && gen_str.parse::<u64>().is_ok_and(|g| g <= 4)
        {
          let _ = fs::remove_file(&p);
        }
      }
    }

    for (key, val) in &keys {
      let got = store.get(key).await?;
      assert_eq!(got.data, *val);
    }
    let page = store
      .read_page(ReadPageReq::Scan(&ListPageReq::prefix("stale/", 16)))
      .await?;
    assert_eq!(page.item_li.len(), 4);

    let extra_key = ObjKey::parse("stale/k-04")?;
    store
      .put(&extra_key, b"after-stale-refresh", PutCond::if_absent())
      .await?;
    assert_eq!(store.get(&extra_key).await?.data, b"after-stale-refresh");
    Ok(())
  }))
}

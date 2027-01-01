//! Integration tests for LR1_06 single-core background high-water segment reclamation.

use std::{
  env::temp_dir,
  error::Error,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE};
use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjKey, ObjStore, PutCond};
use hio::{Runtime, time::sleep, yield_now};

type TestResult = Result<(), Box<dyn Error>>;

const SEG_BYTES: u64 = 64 * 1024;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr1-06-bg-{tag}-{}-{nanos}", process::id()))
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

/// Polls with brief timer sleeps so the `hio` executor can harvest async `hio_fs` WAL I/O.
async fn wait_for_bg_reclaim(store: &DiskObjStore<MemVolStore>, min_free: usize) {
  for _ in 0..400_usize {
    if store.bg_reclaim_runs() > 0 && store.free_seg_count() >= min_free {
      break;
    }
    sleep(Duration::from_millis(5)).await;
  }
}

#[test]
fn bg_reclaimer_triggers_below_high_water_before_zero_free_segs() -> TestResult {
  let dir = CleanDir(temp_root("high-water"));
  let usable_segs = 8_u64;
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + usable_segs * SEG_BYTES;
  let mem = MemVolStore::new(cap, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, mem, SEG_BYTES).await?);
    assert_eq!(store.bg_reclaim_high_water(), 2);
    assert!(store.enable_bg_reclaimer());
    assert!(store.enable_bg_reclaimer());

    let key = ObjKey::parse("lr1_06/bg/hot")?;
    let mut last_payload = Vec::new();
    for round in 0..6_u8 {
      let payload = vec![0x40 + round; 1024];
      store
        .put(
          &key,
          &payload,
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await?;
      last_payload = payload;
      assert_eq!(store.seal_active_segment().await?, u64::from(round));
    }

    // Active segment is 6 with slot 7 still unused, so foreground never hit zero free segments.
    assert_eq!(store.active_seg_id(), 6);

    wait_for_bg_reclaim(&store, 2).await;

    assert!(
      store.bg_reclaim_runs() > 0,
      "expected background reclaimer to wake below high water"
    );
    assert!(
      store.free_seg_count() >= 2,
      "expected free segments replenished to high water, got {}",
      store.free_seg_count()
    );
    assert_eq!(store.get(&key).await?.data, last_payload);
    Ok(())
  }))
}

#[test]
fn bg_reclaimer_scales_high_water_and_skips_pinned_only_without_spinning() -> TestResult {
  let dir = CleanDir(temp_root("pinned-nospin"));
  let usable_segs = 64_u64;
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + usable_segs * SEG_BYTES;
  let mem = MemVolStore::new(cap, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, mem, SEG_BYTES).await?);
    assert_eq!(store.bg_reclaim_high_water(), 4);
    assert!(store.enable_bg_reclaimer());

    let mut pins = Vec::with_capacity(60);

    let key = ObjKey::parse("lr1_06/bg/pinned")?;
    let mut last_payload = Vec::new();
    for round in 0..60_u8 {
      let payload = vec![0x80 + round; 512];
      store
        .put(
          &key,
          &payload,
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await?;
      last_payload = payload;
      assert_eq!(store.seal_active_segment().await?, u64::from(round));
      pins.push(store.pin_table().pin(u32::from(round), 0));
    }

    // Active=60 leaves 3 free segments (< high_water 4), but all sealed victims are pinned.
    assert_eq!(store.active_seg_id(), 60);
    assert_eq!(store.free_seg_count(), 3);
    for _ in 0..16_usize {
      yield_now().await;
    }
    assert_eq!(store.bg_reclaim_runs(), 0);
    assert_eq!(store.free_seg_count(), 3);

    // Unpin dead segment 0 and rotate once more (still 2 free segments left, never 0).
    drop(pins.remove(0));
    assert_eq!(store.seal_active_segment().await?, 60);
    assert_eq!(store.active_seg_id(), 61);

    wait_for_bg_reclaim(&store, 3).await;
    assert!(store.bg_reclaim_runs() > 0);
    assert!(
      store.free_seg_count() >= 3,
      "expected reclaimed free segments >= 3, got {}",
      store.free_seg_count()
    );
    assert_eq!(store.get(&key).await?.data, last_payload);
    Ok(())
  }))
}

#[test]
fn bg_reclaimer_handles_missing_runtime_and_drop_cleanly() -> TestResult {
  let dir = CleanDir(temp_root("drop-clean"));
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 8 * SEG_BYTES;
  let mem = MemVolStore::new(cap, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  let store = rt.block_on(Box::pin(async {
    DiskObjStore::open_with_vol_and_seg(cfg, mem, SEG_BYTES)
      .await
      .map(Rc::new)
  }))?;

  // Outside any entered `hio` runtime, enabling returns `false` without panicking.
  assert!(!store.enable_bg_reclaimer());

  rt.block_on(Box::pin(async move {
    assert!(store.enable_bg_reclaimer());
    assert!(store.enable_bg_reclaimer());
    drop(store);
    for _ in 0..8_usize {
      yield_now().await;
    }
    Ok(())
  }))
}

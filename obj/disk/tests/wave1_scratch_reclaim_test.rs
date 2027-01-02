//! Integration tests for `DiskObjStore` and `DirSegVol` 64 KiB scratch caps and +60s idle release.

use std::{
  env::temp_dir,
  error::Error,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  DirCacheMode, DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE, vol::DirSegVol,
};
use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjKey, ObjStore, PutCond, VolStore};
use hio::{Runtime, time::now_ns};

type TestResult = Result<(), Box<dyn Error>>;

const STEADY_CAP: usize = 64 * 1024;
const IDLE_DROP_NS: u64 = 60 * 1_000_000_000;
const TICK_NS: u64 = 1_000_000_000;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!(
    "anydb-wave1-scratch-{tag}-{}-{nanos}",
    process::id()
  ))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn store_scratch_shrinks_burst_and_releases_after_60s() -> TestResult {
  let dir = CleanDir(temp_root("store"));
  let seg_bytes = 512 * 1024_u64;
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes;
  let mem = MemVolStore::new(cap, 4096)?;
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
    assert!(!store.scratch_has_reclaim());

    // Oversized write burst (> STEADY_CAP) must shrink down before retaining in write_scratch.
    let burst_key = ObjKey::parse("wave1/scratch/burst")?;
    let burst_payload = vec![0xA5_u8; 256 * 1024];
    store
      .put(
        &burst_key,
        &burst_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    assert_eq!(store.get(&burst_key).await?.data, burst_payload);
    let write_cap = store.scratch_caps().0;
    assert!(write_cap > 0 && write_cap <= STEADY_CAP * 2);
    assert!(store.scratch_has_reclaim());

    let key = ObjKey::parse("wave1/scratch/obj")?;
    let payload = vec![0x5A_u8; 8 * 1024];
    store
      .put(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    assert_eq!(store.get(&key).await?.data, payload);
    assert!(store.scratch_has_reclaim());

    let t0 = now_ns();
    store.reclaim_scratch_at(t0 + TICK_NS);
    assert!(store.scratch_has_reclaim());

    store.reclaim_scratch_at(t0 + TICK_NS + IDLE_DROP_NS);
    assert_eq!(store.scratch_caps(), (0, 0, 0));
    assert!(!store.scratch_has_reclaim());
    Ok(())
  }))
}

#[test]
fn dir_seg_vol_scratch_caps_burst_and_releases_after_60s() -> TestResult {
  let dir = CleanDir(temp_root("dirvol"));
  let seg_bytes = 256 * 1024_u64;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let vol = DirSegVol::open_with_cache_mode(
      &dir.0,
      4096,
      seg_bytes,
      seg_bytes * 2,
      DirCacheMode::Buffered,
    )
    .await?;
    assert!(!vol.scratch_has_reclaim());

    // Burst write (> 64 KiB) is not retained past the steady-state cap.
    let burst = vec![0xAB_u8; 128 * 1024];
    assert_eq!(vol.write_at(4096, &burst).await?, burst.len());
    assert_eq!(vol.scratch_caps().1, 0);

    // Steady-state write/read (<= 64 KiB) retains scratch and marks reclaim dirty.
    let steady = vec![0xCD_u8; 16 * 1024];
    assert_eq!(vol.write_at(4096, &steady).await?, steady.len());
    let mut read_back = vec![0_u8; steady.len()];
    assert_eq!(vol.read_at(4096, &mut read_back).await?, steady.len());
    assert_eq!(read_back, steady);
    assert!(vol.scratch_caps().0 > 0 && vol.scratch_caps().1 > 0);
    assert!(vol.scratch_has_reclaim());

    let t0 = now_ns();
    vol.reclaim_scratch_at(t0 + TICK_NS);
    assert!(vol.scratch_has_reclaim());

    vol.reclaim_scratch_at(t0 + TICK_NS + IDLE_DROP_NS);
    assert_eq!(vol.scratch_caps(), (0, 0));
    assert!(!vol.scratch_has_reclaim());
    Ok(())
  }))
}

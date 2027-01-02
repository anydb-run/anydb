//! Regression tests for `GV10_22` (`seg_log_len` upper bound & no premature prealloc OOM).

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
  CATALOG_DIR, DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE,
};
use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjKey, ObjStore, PutCond};
use hio::Runtime;
use icode::{Decode, Encode};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const MAN_MAGIC: [u8; 4] = *b"CMAN";
const MAN_VERSION: u16 = 4;
const CATALOG_MAN_FILE: &str = "catalog.man";

#[derive(Encode, Decode)]
struct MirrorManifestSegMeta {
  level: u8,
  seg_gen: u64,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
}

#[derive(Encode, Decode)]
struct MirrorActiveSegBoundary {
  seg_id: u32,
  seg_gen: u64,
  start_off: u64,
  commit_off: u64,
}

#[derive(Encode, Decode)]
struct MirrorManifestBody {
  manifest_gen: u64,
  next_seg_gen: u64,
  checkpoint_lsn: u64,
  max_version: u64,
  live_entries: u64,
  segments: Vec<MirrorManifestSegMeta>,
  fences: Vec<(String, u64)>,
  seg_snap_gen: u64,
  seg_log_len: u64,
  seg_log_crc: u32,
  active_boundary: Option<MirrorActiveSegBoundary>,
  seg_tombstones: Vec<(u64, u64)>,
}

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-gv-disk-r4-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn gv10_22_oversized_seg_log_len_in_manifest_fails_corrupt_without_oom() -> TestResult {
  let dir = CleanDir(temp_root("seg-log-bound"));
  let seg_bytes = 64 * 1024_u64;
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes;
  let vol = MemVolStore::new(cap, 4096)?;
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), seg_bytes).await?;
    let key = ObjKey::parse("gv10_22/seed")?;
    store.put(&key, b"seed", PutCond::if_absent()).await?;
    let _ = store.checkpoint_catalog().await?;
    drop(store);

    let man_path = dir.0.join(CATALOG_DIR).join(CATALOG_MAN_FILE);
    let raw_man = fs::read(&man_path)?;
    let frame = anyframe::decode_frame(&raw_man, Some(MAN_MAGIC), 0, 64 * 1024 * 1024)?;
    let mut body: MirrorManifestBody = icode::decode_exact(frame.payload)?;
    // Set an adversarial 33-multiple multi-GiB seg_log_len with a valid CMAN frame CRC.
    body.seg_snap_gen = body.seg_snap_gen.max(1);
    body.seg_log_len = 33 * (1_u64 << 28);
    body.seg_log_crc = 0x1234_5678;
    let tampered = anyframe::encode_frame(
      anyframe::FrameSpec::raw(MAN_MAGIC, MAN_VERSION),
      &icode::encode(&body),
    )?;
    fs::write(&man_path, tampered)?;

    let err = DiskObjStore::open_with_vol_and_seg(cfg, vol, seg_bytes)
      .await
      .err()
      .ok_or("oversized seg_log_len must fail open")?;
    assert!(
      matches!(err, ObjErr::Corrupt { .. }),
      "expected ObjErr::Corrupt for oversized seg_log_len, got {err:?}"
    );
    Ok(())
  }))
}

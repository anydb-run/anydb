//! PF2_09: verifies bounded catalog block cache reuse, SIEVE hot retention, and capacity eviction.

use std::{
  env::temp_dir,
  fs::{self, OpenOptions},
  io::{Read, Seek, SeekFrom, Write},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_IDX_FILE, CatalogEntry, CatalogIndex, CatalogScanStats, CheckpointMeta,
  STANDALONE_VOL_ID, SyncPolicy,
};
use anydb_spi_obj::{Checksum, ChecksumAlg, CodecKind, ObjErr, StreamClass};
use anydb_spi_type::Epoch;
use hio::Runtime;

const LEAF_ENTRIES: usize = 128;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-pf2-09-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn synth_entry(lsn: u64) -> CatalogEntry {
  CatalogEntry {
    vol_id: STANDALONE_VOL_ID,
    offset: 0,
    size_byte: 64,
    stored_len: 64,
    key_len: 8,
    obj_gen: lsn,
    etag: lsn.wrapping_mul(0x9E37_79B9_7F4A_7C15),
    checksum: Checksum::new(ChecksumAlg::Crc32c, lsn as u32),
    epoch: Epoch(1),
    lsn,
    content_digest: [0x66_u8; 16],
    codec: CodecKind::Raw,
    high_entropy_hint: false,
    stream_class: StreamClass::Fresh,
  }
}

fn synth_entries(count: usize) -> Vec<(String, CatalogEntry)> {
  (0..count)
    .map(|i| (format!("k/{i:06}"), synth_entry(i as u64 + 1)))
    .collect()
}

/// Flips the stored CRC32C of the first on-disk block to make a disk reload fail verification.
fn corrupt_first_block_crc(path: &Path) {
  let mut file = OpenOptions::new()
    .read(true)
    .write(true)
    .open(path)
    .unwrap();
  let mut crc = [0_u8; 4];
  file.seek(SeekFrom::Start(0)).unwrap();
  file.read_exact(&mut crc).unwrap();
  for byte in &mut crc {
    *byte = !*byte;
  }
  file.seek(SeekFrom::Start(0)).unwrap();
  file.write_all(&crc).unwrap();
  file.sync_all().unwrap();
}

async fn build_index(dir: &Path, entries: Vec<(String, CatalogEntry)>) -> CatalogIndex {
  fs::create_dir_all(dir).unwrap();
  CatalogIndex::write_sorted_checkpoint(
    dir,
    entries,
    &[],
    CheckpointMeta {
      checkpoint_lsn: 1,
      max_version: 1,
      idx_gen: 1,
    },
    SyncPolicy::Buffered,
  )
  .await
  .unwrap()
}

#[test]
fn repeated_leaf_lookup_hits_cache_without_disk_reload_or_rechecksum() {
  let dir = CleanDir(temp_root("hit"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let entries = synth_entries(32);
    let idx = build_index(&dir.0, entries.clone()).await;
    let path = dir.0.join(CATALOG_IDX_FILE);
    let mut stats = CatalogScanStats::default();

    // Warm the single leaf block and prove repeated lookups hit the same cached bytes.
    for probe in [0_usize, 1, 31, 0, 1] {
      let (key, expected) = &entries[probe];
      let got = idx.get(key.as_bytes(), &mut stats).await.unwrap();
      assert_eq!(got.as_ref(), Some(expected));
    }

    corrupt_first_block_crc(&path);

    // A cache hit must not re-read the corrupted block or recompute its CRC32C.
    for probe in [0_usize, 1, 31] {
      let (key, expected) = &entries[probe];
      let got = idx.get(key.as_bytes(), &mut stats).await.unwrap();
      assert_eq!(got.as_ref(), Some(expected));
    }

    // A fresh index has an empty cache and must fail verification on the corrupted block.
    let reopened = CatalogIndex::open(path).await.unwrap();
    let mut fresh_stats = CatalogScanStats::default();
    let err = reopened
      .get(entries[0].0.as_bytes(), &mut fresh_stats)
      .await
      .err();
    assert!(matches!(err, Some(ObjErr::Corrupt { .. })));
  }));
}

#[test]
fn cache_retains_hot_block_and_evicts_cold_blocks_under_wsieve() {
  let dir = CleanDir(temp_root("evict"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    // More than the 256-block per-index cache capacity in distinct leaf blocks.
    let entries = synth_entries(265 * LEAF_ENTRIES);
    let idx = build_index(&dir.0, entries).await;
    assert_eq!(idx.leaf_cnt(), 265);
    let path = dir.0.join(CATALOG_IDX_FILE);
    let mut stats = CatalogScanStats::default();

    // 1. Hot block (accessed twice -> visited=true) survives a 259-block cold scan under WSieve.
    let first_key = format!("k/{:06}", 0);
    assert!(
      idx
        .get(first_key.as_bytes(), &mut stats)
        .await
        .unwrap()
        .is_some()
    );
    corrupt_first_block_crc(&path);
    assert!(
      idx
        .get(first_key.as_bytes(), &mut stats)
        .await
        .unwrap()
        .is_some()
    );
    for leaf_id in 1..260_usize {
      let key = format!("k/{:06}", leaf_id * LEAF_ENTRIES);
      assert!(idx.get(key.as_bytes(), &mut stats).await.unwrap().is_some());
    }
    assert!(
      idx
        .get(first_key.as_bytes(), &mut stats)
        .await
        .unwrap()
        .is_some(),
      "hot block 0 must survive a cap-sized cold scan under WSieve"
    );

    // 2. Cold unvisited block (accessed once -> visited=false) is evicted once cap (256) is exceeded.
    let dir_cold = CleanDir(temp_root("evict-cold"));
    let entries_cold = synth_entries(265 * LEAF_ENTRIES);
    let idx_cold = build_index(&dir_cold.0, entries_cold).await;
    let path_cold = dir_cold.0.join(CATALOG_IDX_FILE);
    let mut cold_stats = CatalogScanStats::default();

    assert!(
      idx_cold
        .get(first_key.as_bytes(), &mut cold_stats)
        .await
        .unwrap()
        .is_some()
    );
    corrupt_first_block_crc(&path_cold);
    for leaf_id in 1..265_usize {
      let key = format!("k/{:06}", leaf_id * LEAF_ENTRIES);
      assert!(
        idx_cold
          .get(key.as_bytes(), &mut cold_stats)
          .await
          .unwrap()
          .is_some()
      );
    }

    // The evicted cold first leaf must be reloaded from disk and fail CRC verification.
    let err = idx_cold
      .get(first_key.as_bytes(), &mut cold_stats)
      .await
      .err();
    assert!(matches!(err, Some(ObjErr::Corrupt { .. })));
  }));
}

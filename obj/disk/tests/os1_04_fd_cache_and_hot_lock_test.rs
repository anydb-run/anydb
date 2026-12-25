use std::{
  env::temp_dir,
  fs::{self, OpenOptions},
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  DiskCfg, DiskObjStore, SyncPolicy,
  vol::{DEFAULT_FD_CACHE_CAP, DirSegVol, RawBlockVol},
};
use anydb_spi_obj::{ChecksumAlg, ObjKey, ObjStore, PutCond, VolStore};

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-os1-04-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[hio::test]
async fn os1_04_single_handle_hot_reads_skip_flock_and_stat_probes() {
  let dir = CleanDir(temp_root("hot-read"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let store = DiskObjStore::open(cfg).await.unwrap();
  let key = ObjKey::parse("os1_04/hot").unwrap();
  let payload = vec![0x5a_u8; 4096];
  store
    .put(&key, &payload, PutCond::if_absent())
    .await
    .unwrap();

  let (locks_before, probes_before) = store.lock_and_probe_stats();
  for _ in 0..1000 {
    let got = store.get(&key).await.unwrap();
    assert_eq!(got.data.len(), 4096);
    let meta = store.head(&key).await.unwrap();
    assert_eq!(meta.size_byte, 4096);
  }
  let (locks_after, probes_after) = store.lock_and_probe_stats();
  assert_eq!(
    locks_after - locks_before,
    0,
    "single-handle hot get/head must issue 0 flock calls"
  );
  assert_eq!(
    probes_after - probes_before,
    0,
    "single-handle hot get/head must issue 0 catalog metadata probes"
  );

  let shared = store.with_shared_catalog(true);
  let _ = shared.head(&key).await.unwrap();
  let (s_locks, s_probes) = shared.lock_and_probe_stats();
  assert!(s_locks > locks_after);
  assert!(s_probes > probes_after);
}

#[hio::test]
async fn os1_04_dir_seg_vol_caches_bounded_fds_and_evicts_on_shrink_and_discard() {
  let dir = CleanDir(temp_root("dir-fd-cache"));
  let seg_bytes = 64 * 1024;
  let total_cap = seg_bytes * 80;
  let vol = DirSegVol::open(&dir.0, 4096, seg_bytes, total_cap)
    .await
    .unwrap();

  let block = vec![0x33_u8; 4096];
  let mut read_buf = vec![0_u8; 4096];
  for i in 0..1000_u64 {
    let off = (i % 8) * 4096;
    assert_eq!(vol.write_at(off, &block).await.unwrap(), 4096);
    assert_eq!(vol.read_at(off, &mut read_buf).await.unwrap(), 4096);
    assert_eq!(read_buf, block);
  }
  assert_eq!(
    vol.file_open_cnt(),
    1,
    "2000 I/Os on one segment must open its file descriptor only once"
  );
  assert_eq!(vol.cached_fd_cnt(), 1);
  vol.flush().await.unwrap();
  assert_eq!(
    vol.file_open_cnt(),
    1,
    "flush must reuse cached segment FD instead of reopening"
  );

  // Write 80 distinct segments -> cache remains bounded by DEFAULT_FD_CACHE_CAP (64).
  for seg in 0..80_u64 {
    vol.write_at(seg * seg_bytes, &block).await.unwrap();
  }
  assert!(
    vol.cached_fd_cnt() <= DEFAULT_FD_CACHE_CAP,
    "cached fd count {} exceeds cap {DEFAULT_FD_CACHE_CAP}",
    vol.cached_fd_cnt()
  );

  // Discard whole segment 0 and shrink away tail segments -> evicted FDs are closed cleanly.
  vol.discard(0, seg_bytes).await.unwrap();
  let mut zero_probe = vec![0xff_u8; 4096];
  vol.read_at(0, &mut zero_probe).await.unwrap();
  assert!(zero_probe.iter().all(|&b| b == 0));

  vol.shrink_capacity(seg_bytes).await.unwrap();
  vol.discard(0, seg_bytes).await.unwrap();
  assert_eq!(
    vol.cached_fd_cnt(),
    0,
    "all removed segments must be evicted from FD cache"
  );
}

#[hio::test]
async fn os1_04_raw_block_vol_conserves_aligned_pools_across_errors() {
  let dir = CleanDir(temp_root("raw-pool"));
  fs::create_dir_all(&dir.0).unwrap();
  let img_path = dir.0.join("raw0");
  let f = OpenOptions::new()
    .create(true)
    .write(true)
    .read(true)
    .truncate(true)
    .open(&img_path)
    .unwrap();
  f.set_len(128 * 1024).unwrap();
  drop(f);

  let vol = RawBlockVol::open(&img_path).await.unwrap();
  assert_eq!(vol.read_pool_len(), 4);
  assert_eq!(vol.write_pool_len(), 4);

  let payload = vec![0x7c_u8; 16 * 1024];
  assert_eq!(vol.write_at(0, &payload).await.unwrap(), 16 * 1024);
  let mut out = vec![0_u8; 16 * 1024];
  assert_eq!(vol.read_at(0, &mut out).await.unwrap(), 16 * 1024);
  assert_eq!(out, payload);
  assert_eq!(vol.read_pool_len(), 4);
  assert_eq!(vol.write_pool_len(), 4);

  // Truncate backing file externally to trigger UnexpectedEof inside read_at without leaking pool slot.
  let tf = OpenOptions::new().write(true).open(&img_path).unwrap();
  tf.set_len(0).unwrap();
  drop(tf);
  let err = vol.read_at(0, &mut out).await.unwrap_err();
  assert!(!err.to_string().is_empty());
  assert_eq!(
    vol.read_pool_len(),
    4,
    "read_pool leaked a buffer after read_exact_at failure"
  );
  assert_eq!(vol.write_pool_len(), 4);
}

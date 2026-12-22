use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::conformance::verify_obj_store;
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
use anydb_spi_obj::ChecksumAlg;
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  env::temp_dir().join(format!(
    "anydb-obj-disk-conf-{tag}-{}-{nanos}",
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
fn disk_store_passes_obj_store_conformance() {
  let dir = CleanDir(temp_root("default"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let store = DiskObjStore::open(DiskCfg::new(dir.0.clone()))
      .await
      .unwrap();
    verify_obj_store(&store).await.unwrap();
  });
}

#[test]
fn disk_store_small_block_sync_all_passes_conformance() {
  let dir = CleanDir(temp_root("sync"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4,
      sync_policy: SyncPolicy::SyncAll,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open(cfg).await.unwrap();
    verify_obj_store(&store).await.unwrap();
  });
}

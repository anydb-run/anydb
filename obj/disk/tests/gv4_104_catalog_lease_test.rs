//! Regression tests for GV4_104 catalog handle lease identity across path aliases.

use std::{
  env::{current_dir, temp_dir},
  error::Error,
  fs,
  path::{Component, Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{CATALOG_DIR, DiskCfg, DiskObjStore, SyncPolicy};
use anydb_spi_obj::{ChecksumAlg, ObjKey, ObjStore, PutCond};

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-gv4-104-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn cfg(root: PathBuf) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

fn relative_from_cwd(path: &Path) -> Result<PathBuf, Box<dyn Error>> {
  let cwd = current_dir()?;
  let abs = if path.is_absolute() {
    path.to_path_buf()
  } else {
    cwd.join(path)
  };
  let cwd_comps: Vec<_> = cwd.components().collect();
  let abs_comps: Vec<_> = abs.components().collect();
  let common = cwd_comps
    .iter()
    .zip(abs_comps.iter())
    .take_while(|(left, right)| left == right)
    .count();
  let mut rel = PathBuf::new();
  for comp in &cwd_comps[common..] {
    if matches!(comp, Component::Normal(_)) {
      rel.push("..");
    }
  }
  for comp in &abs_comps[common..] {
    rel.push(comp.as_os_str());
  }
  Ok(rel)
}

#[cfg(unix)]
#[hio::test]
async fn gv4_104_relative_and_symlink_open_share_catalog_lease() -> TestResult {
  use std::os::unix::fs::symlink;

  let dir = CleanDir(temp_root("catalog-lease"));
  fs::create_dir_all(&dir.0)?;
  let link_root = CleanDir(temp_root("catalog-lease-link"));
  symlink(&dir.0, &link_root.0)?;

  let first = DiskObjStore::open(cfg(dir.0.clone())).await?;
  assert!(!first.is_catalog_shared());
  let key = ObjKey::parse("gv4_104/seed")?;
  first
    .put(&key, b"shared-payload", PutCond::if_absent())
    .await?;
  let _ = first.checkpoint_catalog().await?;

  let orphan = dir.0.join(CATALOG_DIR).join("lsm_000098.idx");
  fs::write(&orphan, b"orphan-unreferenced-segment")?;

  let rel_root = relative_from_cwd(&dir.0)?;
  let relative = DiskObjStore::open(cfg(rel_root)).await?;
  assert!(first.is_catalog_shared());
  assert!(relative.is_catalog_shared());
  assert!(
    orphan.exists(),
    "shared lease must preserve orphan segment during relative-path open"
  );

  let linked = DiskObjStore::open(cfg(link_root.0.clone())).await?;
  assert!(first.is_catalog_shared());
  assert!(relative.is_catalog_shared());
  assert!(linked.is_catalog_shared());
  assert!(
    orphan.exists(),
    "shared lease must preserve orphan segment during symlink open"
  );
  assert_eq!(linked.get(&key).await?.data, b"shared-payload");

  drop(linked);
  drop(relative);
  drop(first);

  let solo = DiskObjStore::open(cfg(dir.0.clone())).await?;
  assert!(!solo.is_catalog_shared());
  assert!(
    !orphan.exists(),
    "solo open must clean orphan segment once all shared handles drop"
  );
  assert_eq!(solo.get(&key).await?.data, b"shared-payload");
  Ok(())
}

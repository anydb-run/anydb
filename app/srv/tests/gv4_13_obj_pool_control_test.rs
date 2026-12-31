#![cfg(feature = "role-obj")]
//! GV4_13 regression tests: object-pool expansion preflight stays side-effect free.

use core::error::Error as StdError;
use std::{
  env, fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_pool::{ClusterCfg, PoolCluster};
use anydb_srv::server::{
  node_obj::{LocalDriveSpec, LocalPoolSpec, LocalSetSpec, PoolControlPlane},
  obj_adapter::{LocalDiskObj, NodeObjDrive, NodePoolMetaStore},
};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

/// Removes the temporary tree owned by one test case.
struct CleanTempDir(PathBuf);

impl Drop for CleanTempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

/// Creates an isolated temporary directory prefixed with `tag`.
fn temp_dir(tag: &str) -> TestResult<CleanTempDir> {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-{tag}-{}-{nanos}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(CleanTempDir(dir))
}

/// Builds one `2+1` candidate pool spec whose drives point at `path_li`.
fn pool_spec(path_li: &[PathBuf]) -> LocalPoolSpec {
  LocalPoolSpec {
    pool_id: 1,
    data_cnt: 2,
    parity_cnt: 1,
    stripe_byte: 4096,
    weight: 1,
    tier: None,
    sets: vec![LocalSetSpec {
      set_id: 0,
      drives: path_li
        .iter()
        .enumerate()
        .map(|(idx, path)| LocalDriveSpec {
          endpoint: format!("gv4-13-d{idx}"),
          path: path.to_string_lossy().into_owned(),
        })
        .collect(),
    }],
  }
}

/// Counts directory entries without creating anything.
fn entry_cnt(path: &Path) -> TestResult<usize> {
  Ok(fs::read_dir(path)?.count())
}

#[hio::test]
async fn gv4_13_preflight_rejects_missing_path_without_creating_directory() -> TestResult {
  let root = temp_dir("gv4-13-preflight")?;
  let missing_li: Vec<PathBuf> = (0..3)
    .map(|idx| root.0.join(format!("missing-drive-{idx}")))
    .collect();
  let meta_dir = root.0.join("meta");
  fs::create_dir_all(&meta_dir)?;

  let disk = DiskObjStore::open_dir(DiskCfg::new(meta_dir.join("obj"))).await?;
  let meta_store = NodePoolMetaStore::Single(LocalDiskObj::new(disk));
  let cluster = PoolCluster::<NodeObjDrive, NodePoolMetaStore>::open(
    meta_store,
    ClusterCfg::default(),
    Vec::new(),
  )
  .await?;
  let control = PoolControlPlane::new(cluster, vec![root.0.clone()]);

  let err = control
    .preflight_local_pool(&pool_spec(&missing_li))
    .await
    .err()
    .ok_or("preflight accepted a missing drive path")?;
  assert!(err.contains("unavailable"), "{err}");
  for path in &missing_li {
    assert!(!path.exists(), "preflight created {}", path.display());
  }
  Ok(())
}

#[hio::test]
async fn gv4_13_preflight_accepts_existing_dirs_without_opening_them() -> TestResult {
  let root = temp_dir("gv4-13-open")?;
  let drive_li: Vec<PathBuf> = (0..3)
    .map(|idx| root.0.join(format!("drive-{idx}")))
    .collect();
  for dir in &drive_li {
    fs::create_dir_all(dir)?;
  }
  let outside = temp_dir("gv4-13-outside")?;
  let outside_li: Vec<PathBuf> = (0..3)
    .map(|idx| outside.0.join(format!("drive-{idx}")))
    .collect();
  for dir in &outside_li {
    fs::create_dir_all(dir)?;
  }
  let meta_dir = root.0.join("meta");
  fs::create_dir_all(&meta_dir)?;

  let disk = DiskObjStore::open_dir(DiskCfg::new(meta_dir.join("obj"))).await?;
  let meta_store = NodePoolMetaStore::Single(LocalDiskObj::new(disk));
  let cluster = PoolCluster::<NodeObjDrive, NodePoolMetaStore>::open(
    meta_store,
    ClusterCfg::default(),
    Vec::new(),
  )
  .await?;
  let control = PoolControlPlane::new(cluster, vec![root.0.clone()]);

  let normalized_li = control.preflight_local_pool(&pool_spec(&drive_li)).await?;
  assert_eq!(normalized_li.len(), drive_li.len());
  for (got, want) in normalized_li.iter().zip(&drive_li) {
    assert_eq!(got, &fs::canonicalize(want)?);
  }
  for dir in &drive_li {
    assert_eq!(entry_cnt(dir)?, 0, "preflight opened {}", dir.display());
  }

  let outside_err = control
    .preflight_local_pool(&pool_spec(&outside_li))
    .await
    .err()
    .ok_or("preflight accepted a path outside configured roots")?;
  assert!(
    outside_err.contains("outside configured storage roots"),
    "{outside_err}"
  );

  let dup_li = vec![
    drive_li[0].clone(),
    drive_li[0].clone(),
    drive_li[1].clone(),
  ];
  let dup_err = control
    .preflight_local_pool(&pool_spec(&dup_li))
    .await
    .err()
    .ok_or("preflight accepted duplicate drive paths")?;
  assert!(dup_err.contains("duplicate drive path"), "{dup_err}");
  Ok(())
}

#[hio::test]
async fn gv4_13_preflight_rejects_relative_parent_root_and_symlink_escape() -> TestResult {
  let root = temp_dir("gv4-13-escape")?;
  let drive_li: Vec<PathBuf> = (0..3)
    .map(|idx| root.0.join(format!("drive-{idx}")))
    .collect();
  for dir in &drive_li {
    fs::create_dir_all(dir)?;
  }
  let meta_dir = root.0.join("meta");
  fs::create_dir_all(&meta_dir)?;
  let disk = DiskObjStore::open_dir(DiskCfg::new(meta_dir.join("obj"))).await?;
  let meta_store = NodePoolMetaStore::Single(LocalDiskObj::new(disk));
  let cluster = PoolCluster::<NodeObjDrive, NodePoolMetaStore>::open(
    meta_store,
    ClusterCfg::default(),
    Vec::new(),
  )
  .await?;
  let control = PoolControlPlane::new(cluster, vec![root.0.clone()]);

  let rel_li: Vec<PathBuf> = (0..3)
    .map(|idx| PathBuf::from(format!("relative-drive-{idx}")))
    .collect();
  let rel_err = control
    .preflight_local_pool(&pool_spec(&rel_li))
    .await
    .err()
    .ok_or("preflight accepted relative drive paths")?;
  assert!(rel_err.contains("must be absolute"), "{rel_err}");

  let parent_li = vec![
    root.0.join("sub").join("..").join("drive-0"),
    drive_li[1].clone(),
    drive_li[2].clone(),
  ];
  let parent_err = control
    .preflight_local_pool(&pool_spec(&parent_li))
    .await
    .err()
    .ok_or("preflight accepted parent-directory escape")?;
  assert!(parent_err.contains("must be normalized"), "{parent_err}");

  let root_li = vec![root.0.clone(), drive_li[1].clone(), drive_li[2].clone()];
  let root_err = control
    .preflight_local_pool(&pool_spec(&root_li))
    .await
    .err()
    .ok_or("preflight accepted the storage root itself")?;
  assert!(root_err.contains("subdirectory"), "{root_err}");

  #[cfg(unix)]
  {
    let outside = temp_dir("gv4-13-symlink-outside")?;
    let link = root.0.join("escape-link");
    symlink(&outside.0, &link)?;
    let link_li = vec![link, drive_li[1].clone(), drive_li[2].clone()];
    let link_err = control
      .preflight_local_pool(&pool_spec(&link_li))
      .await
      .err()
      .ok_or("preflight accepted a symlink escaping storage roots")?;
    assert!(
      link_err.contains("outside configured storage roots"),
      "{link_err}"
    );
  }
  Ok(())
}

#[hio::test]
async fn gv4_13_preflight_tolerates_one_unavailable_root() -> TestResult {
  let root = temp_dir("gv4-13-roots")?;
  let drive_li: Vec<PathBuf> = (0..3)
    .map(|idx| root.0.join(format!("drive-{idx}")))
    .collect();
  for dir in &drive_li {
    fs::create_dir_all(dir)?;
  }
  let meta_dir = root.0.join("meta");
  fs::create_dir_all(&meta_dir)?;
  let disk = DiskObjStore::open_dir(DiskCfg::new(meta_dir.join("obj"))).await?;
  let meta_store = NodePoolMetaStore::Single(LocalDiskObj::new(disk));
  let cluster = PoolCluster::<NodeObjDrive, NodePoolMetaStore>::open(
    meta_store.clone(),
    ClusterCfg::default(),
    Vec::new(),
  )
  .await?;
  let missing_root = root.0.join("missing-root");
  let mixed_control = PoolControlPlane::new(cluster, vec![missing_root.clone(), root.0.clone()]);
  let normalized_li = mixed_control
    .preflight_local_pool(&pool_spec(&drive_li))
    .await?;
  assert_eq!(normalized_li.len(), drive_li.len());
  drop(mixed_control);

  let cluster = PoolCluster::<NodeObjDrive, NodePoolMetaStore>::open(
    meta_store,
    ClusterCfg::default(),
    Vec::new(),
  )
  .await?;
  let unavailable_control = PoolControlPlane::new(cluster, vec![missing_root]);
  let err = unavailable_control
    .preflight_local_pool(&pool_spec(&drive_li))
    .await
    .err()
    .ok_or("preflight accepted when every storage root was unavailable")?;
  assert!(
    err.contains("no configured storage root is available"),
    "{err}"
  );
  Ok(())
}

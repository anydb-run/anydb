//! GV4_57 regressions: executor spill directories are pre-created per engine
//! instance with explicit startup failures and isolated per-instance paths.

use std::{
  env, error, fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_pg_engine::{AnyDbConfig, SharedEngineCfg};

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

/// RAII temporary directory cleaned up on drop.
struct TempRoot(PathBuf);

impl TempRoot {
  fn new(label: &str) -> Result<Self, Box<dyn error::Error>> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |dur| dur.as_nanos());
    let path = env::temp_dir().join(format!("anydb-gv4-57-{label}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempRoot {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn gv4_57_unwritable_spill_dir_fails_engine_startup() -> TestResult {
  let root = TempRoot::new("unwritable")?;
  // A regular file where the spill root parent is expected makes directory
  // creation fail even for privileged test users.
  let blocker = root.path().join("not-a-dir");
  fs::write(&blocker, b"x")?;
  let cfg = AnyDbConfig {
    shared: SharedEngineCfg {
      data_dir: Some(blocker),
      ..SharedEngineCfg::default()
    },
    ..AnyDbConfig::default()
  };
  let err = support::mock_engine(&cfg)
    .err()
    .ok_or("expected spill directory creation failure")?;
  let message = err.to_string();
  assert!(
    message.contains("spill") && message.contains("not-a-dir"),
    "unexpected startup error: {message}"
  );
  Ok(())
}

#[test]
fn gv4_57_instances_use_isolated_spill_directories() -> TestResult {
  let root = TempRoot::new("isolated")?;
  let cfg = AnyDbConfig {
    shared: SharedEngineCfg {
      data_dir: Some(root.path().to_path_buf()),
      ..SharedEngineCfg::default()
    },
    ..AnyDbConfig::default()
  };
  let engine_a = support::mock_engine(&cfg)?;
  let engine_b = support::mock_engine(&cfg)?;
  let dir_a = engine_a.spill_dir().to_path_buf();
  let dir_b = engine_b.spill_dir().to_path_buf();
  assert_ne!(dir_a, dir_b);
  assert!(dir_a.starts_with(root.path()));
  assert!(dir_b.starts_with(root.path()));
  assert!(dir_a.is_dir());
  assert!(dir_b.is_dir());
  drop(engine_a);
  drop(engine_b);
  Ok(())
}

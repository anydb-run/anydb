//! Keep native test fixtures within a single Cargo profile and build.

use std::{
  fs::{create_dir_all, remove_dir_all, write},
  path::Path,
  process::id,
};

pub mod fixture_path;

#[test]
fn resolves_only_the_recorded_build_artifact() {
  let base = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("abi_fixture_lookup_{}", id()));
  let profile = base.join("debug/build");
  let make = |dir: &Path| {
    create_dir_all(dir).unwrap();
    let file = dir.join("c_ext_fixture.so");
    write(&file, []).unwrap();
    file
  };
  let current_rel = "anydb_pg_abi-current/out";
  create_dir_all(&profile).unwrap();
  assert_eq!(fixture_path::fixture_in_root(&profile, current_rel), None);
  // Historical artifacts from other feature sets or worktrees must never be selected.
  let stale = make(&profile.join("anydb_pg_abi-stale/out"));
  let other = make(&profile.join("anydb_pg_abi-other/out"));
  assert_eq!(fixture_path::fixture_in_root(&profile, current_rel), None);
  let expected = make(&profile.join(current_rel));
  assert_eq!(
    fixture_path::fixture_in_root(&profile, current_rel),
    Some(expected)
  );
  assert!(stale.is_file() && other.is_file());
  remove_dir_all(base).unwrap();
}

#[test]
fn missing_recorded_artifact_reports_missing() {
  let base = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("abi_fixture_missing_{}", id()));
  let profile = base.join("debug/build");
  let stale = profile.join("anydb_pg_abi-stale/out/c_ext_fixture.so");
  create_dir_all(stale.parent().unwrap()).unwrap();
  write(&stale, []).unwrap();
  assert_eq!(
    fixture_path::fixture_in_root(&profile, "anydb_pg_abi-current/out"),
    None
  );
  remove_dir_all(base).unwrap();
}

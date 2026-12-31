//! Native test artifacts shared by the ABI and engine integration suites.

use std::{
  env::current_exe,
  path::{Path, PathBuf},
};

use anydb_pg_abi::{FIXTURE_REL_DIR, UPSTREAM_EXT_BUILD, UPSTREAM_REL_DIR};

const FIXTURE: &str = "c_ext_fixture.so";

/// Cargo profile `build` directory that owns the running test binary.
///
/// The executable path is preferred over the compile-time `OUT_DIR` because a shared
/// `target` directory can be reused from another worktree whose absolute paths no longer
/// exist.
fn build_root() -> Option<PathBuf> {
  let exe = current_exe().ok()?;
  let local = exe
    .ancestors()
    .find(|p| p.ends_with("deps"))
    .and_then(Path::parent)
    .map(|p| p.join("build"));
  if let Some(root) = local {
    return Some(root);
  }
  let out = Path::new(env!("OUT_DIR"));
  let build = out.ancestors().find(|p| p.ends_with("build"))?;
  Some(build.to_path_buf())
}

/// Resolves the fixture of the current build inside `root`, using only the build-relative
/// identifier recorded by `plugin/pg_abi/build.rs`.
///
/// Historical build directories under the same profile are never scanned or loaded.
pub(super) fn fixture_in_root(root: &Path, rel_dir: &str) -> Option<PathBuf> {
  let path = root.join(rel_dir).join(FIXTURE);
  path.is_file().then_some(path)
}

/// Path of the fixture compiled by this build, or `None` when this build produced no
/// fixture or the recorded artifact is missing.
pub fn fixture_so_path() -> Option<PathBuf> {
  let root = build_root()?;
  fixture_in_root(&root, FIXTURE_REL_DIR?)
}

/// Only an explicit upstream build may supply optional contrib modules.
pub fn upstream_ext_dir() -> Option<PathBuf> {
  if !UPSTREAM_EXT_BUILD {
    return None;
  }
  let root = build_root()?;
  let path = root.join(UPSTREAM_REL_DIR?);
  path.is_dir().then_some(path)
}

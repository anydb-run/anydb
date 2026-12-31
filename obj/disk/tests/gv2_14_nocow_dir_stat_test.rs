//! Regression tests for GV2_14: explicit stat() failure handling and handle close in dir.rs,
//! plus observable non-ignorable ioctl error reporting in nocow.rs.

use core::error::Error;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::{
  env::temp_dir,
  fs,
  io::Error as StdIoError,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::vol::dir::DirSegVol;
use anydb_spi_obj::VolErr;
use hio::{Runtime, fs::open_opt};
#[cfg(target_os = "linux")]
use hio_fs::{nocow_non_ignorable_err_count, try_set_nocow_fd};

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-gv2-14-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn gv2_14_dir_finalize_grow_seg_closes_handle_and_returns_stat_error() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("dir-stat-err"));
    fs::create_dir_all(&dir.0)?;
    let seg_path = dir.0.join("seg_000000.dat");

    let file = open_opt()
      .read(true)
      .write(true)
      .create(true)
      .open(&seg_path)
      .await?;
    #[cfg(target_os = "linux")]
    let raw_fd = file.as_raw_fd();
    #[cfg(target_os = "linux")]
    assert!(fs::symlink_metadata(format!("/proc/self/fd/{raw_fd}")).is_ok());

    let res = DirSegVol::finalize_grow_seg(
      file,
      Err(StdIoError::other("injected stat failure").into()),
      64 * 1024,
    )
    .await;
    assert!(
      matches!(res, Err(VolErr::Io(_))),
      "stat failure must propagate VolErr::Io instead of being swallowed, got {res:?}"
    );
    assert_eq!(
      fs::metadata(&seg_path)?.len(),
      0,
      "preallocate must not run after stat failure"
    );
    #[cfg(target_os = "linux")]
    assert!(
      !matches!(
        fs::read_link(format!("/proc/self/fd/{raw_fd}")),
        Ok(target) if target == seg_path
      ),
      "file descriptor must be closed when stat fails"
    );
    Ok(())
  }))
}

#[cfg(target_os = "linux")]
#[test]
fn gv2_14_nocow_non_ignorable_ioctl_error_is_observable() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("nocow-err"));
    fs::create_dir_all(&dir.0)?;
    let path = dir.0.join("probe.dat");

    let file = open_opt()
      .read(true)
      .write(true)
      .create(true)
      .open(&path)
      .await?;
    let before = nocow_non_ignorable_err_count();

    // Unsupported/ENOTTY/EOPNOTSUPP on a valid fd (such as tmpfs/ext4) stays ignorable.
    assert!(try_set_nocow_fd(file.as_raw_fd()).is_ok());
    assert_eq!(nocow_non_ignorable_err_count(), before);

    file.close().await?;

    // Invalid fd (-1) produces EBADF, which is non-ignorable and observable.
    let err = try_set_nocow_fd(-1);
    assert!(err.is_err(), "EBADF ioctl failure must not be ignored");
    assert_eq!(nocow_non_ignorable_err_count(), before + 1);
    Ok(())
  }))
}

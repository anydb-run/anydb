#![cfg(all(target_os = "linux", feature = "fs"))]
#![cfg(not(miri))]

//! Integration tests for [`FsBulkDirDriver`] and OFD byte-range locks.
//!
//! Both Linux backends are driven through the same assertions: a directory with
//! regular files, a subdirectory, a symbolic link and a non-UTF-8 name is
//! scanned in one pass, and two independent descriptors on one inode must keep
//! independent open-file-description locks. A backend that was not compiled in,
//! or that the kernel refuses, is skipped instead of failing the run.

pub mod support;

use std::{
  env,
  ffi::OsString,
  fs,
  os::unix::{ffi::OsStringExt, fs::symlink},
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use hio_linux::{LinuxBackend, LinuxDriver};
use hio_trait::{FsBulkDirDriver, FsDriver, FsExtDriver};
use support::{block_on, file::open_rw, try_driver, view};

/// Content of the regular file the scan must describe.
const PAYLOAD: &[u8] = b"hello_bulk_linux";

/// Name of the non-UTF-8 entry the scan must preserve byte for byte.
const RAW_NAME: &[u8] = b"raw_\xff_name";

/// Sequence that keeps temporary trees of parallel tests apart.
#[expect(
  clippy::disallowed_types,
  reason = "parallel test threads share one temporary-tree sequence"
)]
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Directory removed when the test that created it ends.
struct TempDir {
  /// Root of the tree this guard owns.
  path: PathBuf,
}

impl TempDir {
  /// Creates one empty tree named after the test that owns it.
  fn new(tag: &str, backend: LinuxBackend) -> Self {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!(
      "hio_linux_bulk_{tag}_{backend:?}_{}_{seq}",
      process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("temporary directory creation failed");
    Self { path }
  }

  /// Root of the tree.
  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

/// Runs every bulk and lock assertion against one backend.
fn run_backend(backend: LinuxBackend) {
  let Some(driver) = try_driver(backend) else {
    return;
  };
  let tmp = TempDir::new("bulk", backend);
  let root = tmp.path();
  let reg = root.join("payload.bin");
  let sub = root.join("folder");
  let link = root.join("link_to_payload");
  let raw = root.join(OsString::from_vec(RAW_NAME.to_vec()));
  fs::write(&reg, PAYLOAD).expect("regular file creation failed");
  fs::create_dir(&sub).expect("subdirectory creation failed");
  symlink("payload.bin", &link).expect("symlink creation failed");
  fs::write(&raw, b"raw").expect("non-UTF-8 file creation failed");

  let entry_li = block_on(&driver, driver.fs_read_dir_bulk(view(root))).expect("bulk scan failed");
  let find = |name: &[u8]| {
    entry_li
      .iter()
      .find(|entry| entry.name.as_bytes() == name)
      .unwrap_or_else(|| panic!("missing bulk entry {name:?} in {entry_li:?}"))
  };

  assert!(
    entry_li
      .iter()
      .all(|entry| entry.name.as_bytes() != b"." && entry.name.as_bytes() != b".."),
    "the scan leaked a dot entry"
  );

  let reg_entry = find(b"payload.bin");
  assert!(reg_entry.is_file);
  assert!(!reg_entry.is_dir);
  assert!(!reg_entry.is_symlink);
  assert_eq!(reg_entry.size, PAYLOAD.len() as u64);
  assert!(reg_entry.ino > 0);
  assert!(reg_entry.mtime_ns > 0);
  assert_eq!(reg_entry.mode & libc::S_IFMT, libc::S_IFREG);
  let reg_stat = block_on(&driver, driver.fs_stat(view(&reg))).expect("stat failed");
  assert_eq!(reg_entry.size, reg_stat.size);
  assert_eq!(reg_entry.ino, reg_stat.ino);
  assert_eq!(reg_entry.mode, reg_stat.mode);
  assert_eq!(reg_entry.mtime_ns, reg_stat.mtime_ns);
  if let Some(birth) = reg_stat.birthtime_ns {
    assert_eq!(
      reg_entry.birthtime_ns,
      Some(birth),
      "the bulk birth time disagrees with the metadata call"
    );
  }
  // The epoll backend reads `stat`, which carries no birth time even when the
  // mount reports one through `statx`; the scan may therefore surface a value
  // the metadata call cannot, but any value it reports must be a real instant.
  assert!(reg_entry.birthtime_ns.is_none_or(|birth| birth > 0));

  let sub_entry = find(b"folder");
  assert!(sub_entry.is_dir);
  assert!(!sub_entry.is_file);
  assert!(!sub_entry.is_symlink);
  assert!(sub_entry.ino > 0);
  assert_eq!(sub_entry.mode & libc::S_IFMT, libc::S_IFDIR);

  let link_entry = find(b"link_to_payload");
  assert!(link_entry.is_symlink);
  assert!(!link_entry.is_file);
  assert!(!link_entry.is_dir);
  assert_eq!(link_entry.mode & libc::S_IFMT, libc::S_IFLNK);
  let link_meta = fs::symlink_metadata(&link).expect("symlink metadata failed");
  assert_eq!(link_entry.size, link_meta.len());

  let raw_entry = find(RAW_NAME);
  assert!(raw_entry.is_file);
  assert_eq!(raw_entry.size, 3);
  assert!(
    raw_entry.name.to_str().is_none(),
    "the non-UTF-8 name was rewritten"
  );

  let vol = block_on(&driver, driver.fs_volume_info(view(root))).expect("volume query failed");
  assert!(vol.block_size > 0);
  assert!(vol.total_byte > 0);
  assert!(vol.avail_byte <= vol.total_byte);

  check_ofd_lock(&driver, root);
}

/// Verifies that two descriptors on one inode keep independent OFD locks.
fn check_ofd_lock(driver: &LinuxDriver, root: &Path) {
  let path = root.join("lock.bin");
  fs::write(&path, b"lock").expect("lock file creation failed");
  let f1 = open_rw(driver, &path);
  let f2 = open_rw(driver, &path);

  // One description takes the range, the other cannot.
  assert!(block_on(driver, driver.file_try_lock_range(&f1, 0, 100, true)).expect("lock failed"));
  assert!(
    !block_on(driver, driver.file_try_lock_range(&f2, 0, 100, true)).expect("lock failed"),
    "a second description shared the lock"
  );
  block_on(driver, driver.file_unlock_range(&f1, 0, 100)).expect("unlock failed");
  assert!(
    block_on(driver, driver.file_try_lock_range(&f2, 0, 100, true)).expect("lock failed"),
    "the range stayed locked after its owner released it"
  );
  block_on(driver, driver.file_unlock_range(&f2, 0, 100)).expect("unlock failed");

  // Closing one description releases only the locks it owned.
  let f3 = open_rw(driver, &path);
  assert!(block_on(driver, driver.file_try_lock_range(&f1, 0, 100, true)).expect("lock failed"));
  assert!(block_on(driver, driver.file_try_lock_range(&f3, 200, 100, true)).expect("lock failed"));
  block_on(driver, driver.file_close(f1)).expect("close failed");
  assert!(
    block_on(driver, driver.file_try_lock_range(&f2, 0, 100, true)).expect("lock failed"),
    "closing a descriptor did not release its own lock"
  );
  assert!(
    !block_on(driver, driver.file_try_lock_range(&f2, 200, 100, true)).expect("lock failed"),
    "closing one descriptor released another descriptor's lock"
  );

  block_on(driver, driver.file_unlock_range(&f2, 0, 100)).expect("unlock failed");
  block_on(driver, driver.file_close(f2)).expect("close failed");
  block_on(driver, driver.file_unlock_range(&f3, 200, 100)).expect("unlock failed");
  block_on(driver, driver.file_close(f3)).expect("close failed");
}

#[test]
fn bulk_and_ofd_lock_on_io_uring() {
  run_backend(LinuxBackend::IoUring);
}

#[test]
fn bulk_and_ofd_lock_on_epoll() {
  run_backend(LinuxBackend::Epoll);
}

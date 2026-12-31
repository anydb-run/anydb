#![cfg(all(target_os = "windows", feature = "fs"))]

//! Integration tests of the Windows bulk directory scan and volume probe.
//!
//! Each test owns a private tree under `env::temp_dir()` and drives one real
//! loop against the volume behind it, so the `GetFileInformationByHandleEx`
//! batching path is pinned instead of mocked: field extraction from
//! `FILE_ID_BOTH_DIR_INFO`, the multi-batch continuation, `.`/`..` filtering,
//! the `birthtime_ns` conversion, reparse-point classification and the volume
//! capacity and case-sensitivity probe.
//!
//! The symlink assertion is best effort: creating a symbolic link needs
//! Developer Mode or the create-symbolic-link privilege, and an unprivileged
//! volume skips it rather than failing the suite.

use std::{
  env, fs,
  future::Future,
  path::{Path, PathBuf},
  pin::pin,
  process,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use hio_trait::{DriverCfg, FsBulkDirDriver, FsDriver, FsExtDriver, IoDriver, PathView};
use hio_win::WinDriver;

/// Wall-clock bound of one asynchronous operation in a test.
const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Lower bound of a plausible creation or modification time (2020-01-01).
const LOWER_NS: i64 = 1_577_836_800_000_000_000;

/// Upper bound of a plausible creation or modification time (2100-01-01).
const UPPER_NS: i64 = 4_102_444_800_000_000_000;

/// Files a batch test creates, far more than one 64 KiB batch can hold.
const BATCH_FILE_CNT: usize = 1024;

/// Length of the long entry name that exercises a multi-unit file name.
const LONG_NAME_LEN: usize = 200;

/// Borrows a standard path as the byte view the driver contract takes.
///
/// Windows paths are stored as WTF-8; the checked conversion rejects a lone
/// surrogate instead of letting it become U+FFFD.
fn vp(path: &Path) -> PathView<'_> {
  PathView::try_from(path).expect("test path is valid UTF-8")
}

/// Temporary tree removed when the test that created it ends.
struct TempDir {
  /// Root of the tree this guard owns.
  path: PathBuf,
}

impl TempDir {
  /// Creates one empty tree named after the test that owns it.
  fn new(tag: &str) -> Self {
    let path = env::temp_dir().join(format!("hio_win_bulk_{tag}_{}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create the temporary directory");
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

/// Creates one loop on the calling thread.
fn new_driver() -> Rc<WinDriver> {
  WinDriver::new(&DriverCfg::new())
    .expect("create the Windows driver")
    .0
}

/// Drives `future` on this core until it is ready.
///
/// Every pending poll parks the loop in `submit_wait`, so a completion the
/// offload worker reports through its wake handle ends the sleep promptly.
fn block_on<F: Future>(driver: &WinDriver, future: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut future = pin!(future);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(
      !remain.is_zero(),
      "a bulk directory operation exceeded the test deadline"
    );
    driver
      .submit_wait(Some(remain))
      .expect("drive the Windows loop");
  }
}

#[test]
fn bulk_dir_reports_entry_meta() {
  let dir = TempDir::new("fields");
  let root = dir.path();
  let body = vec![0x5au8; 300];
  fs::write(root.join("data.bin"), &body).expect("write the payload file");
  fs::create_dir(root.join("sub")).expect("create the subdirectory");
  let long_name = "n".repeat(LONG_NAME_LEN);
  fs::write(root.join(&long_name), b"x").expect("write the long-named file");
  let driver = new_driver();

  let entry_li =
    block_on(&driver, driver.fs_read_dir_bulk(vp(root))).expect("list the directory in one pass");
  // `.` and `..` never surface, so the three real entries are all of them.
  assert_eq!(
    entry_li.len(),
    3,
    "the listing must hold exactly the three created entries"
  );

  let file = entry_li
    .iter()
    .find(|entry| entry.name.to_str() == Some("data.bin"))
    .expect("the payload file must be listed");
  assert!(file.is_file, "the payload entry must be a file");
  assert!(!file.is_dir, "a file must not be reported as a directory");
  assert!(!file.is_symlink, "a plain file is not a reparse point");
  assert_eq!(
    file.size,
    body.len() as u64,
    "the size must match the bytes"
  );
  assert_ne!(file.ino, 0, "NTFS reports a stable file identifier");
  assert_eq!(
    file.mode & 0o170000,
    0o100000,
    "the mode bits must name a regular file"
  );
  assert_eq!(
    file.mode & 0o777,
    0o644,
    "a writable file starts with the default permissions"
  );
  assert!(
    file.mtime_ns > LOWER_NS && file.mtime_ns < UPPER_NS,
    "the modification time must be a plausible Unix timestamp, got {}",
    file.mtime_ns
  );
  assert!(
    file
      .birthtime_ns
      .is_some_and(|ns| ns > LOWER_NS && ns < UPPER_NS),
    "the creation time must convert to the Unix epoch, got {:?}",
    file.birthtime_ns
  );

  let sub = entry_li
    .iter()
    .find(|entry| entry.name.to_str() == Some("sub"))
    .expect("the subdirectory must be listed");
  assert!(sub.is_dir, "the subdirectory must be reported as one");
  assert!(!sub.is_file, "a directory must not be reported as a file");
  assert!(!sub.is_symlink, "a plain directory is not a reparse point");
  assert_eq!(sub.size, 0, "a directory reports no logical size");
  assert_eq!(
    sub.mode & 0o170000,
    0o040000,
    "the mode bits must name a directory"
  );
  assert_eq!(sub.mode & 0o777, 0o755, "a directory starts world readable");

  let long = entry_li
    .iter()
    .find(|entry| entry.name.to_str() == Some(long_name.as_str()))
    .expect("the long name must survive the UTF-16 decode");
  assert_eq!(long.size, 1, "the long-named file holds one byte");
}

#[test]
fn bulk_dir_continues_across_batch() {
  let dir = TempDir::new("batch");
  let root = dir.path();
  for idx in 0..BATCH_FILE_CNT {
    fs::write(root.join(format!("f{idx:04}")), b"x").expect("write a batch file");
  }
  let driver = new_driver();
  let entry_li = block_on(&driver, driver.fs_read_dir_bulk(vp(root)))
    .expect("list a directory larger than one batch");
  assert_eq!(
    entry_li.len(),
    BATCH_FILE_CNT,
    "the continuation calls must return every entry exactly once"
  );
  assert!(
    entry_li
      .iter()
      .all(|entry| entry.is_file && entry.size == 1),
    "every batch entry must keep its file type and size"
  );
  assert!(
    entry_li
      .iter()
      .any(|entry| entry.name.to_str() == Some("f0512")),
    "an entry from a later continuation batch must be present"
  );
}

#[test]
fn bulk_dir_of_empty_tree_is_empty() {
  let dir = TempDir::new("empty");
  let driver = new_driver();
  let entry_li =
    block_on(&driver, driver.fs_read_dir_bulk(vp(dir.path()))).expect("list an empty directory");
  assert!(
    entry_li.is_empty(),
    "an empty directory must report no entry, including `.` and `..`"
  );
}

#[test]
fn plain_and_bulk_listing_agree() {
  let dir = TempDir::new("agree");
  let root = dir.path();
  fs::write(root.join("file.bin"), b"payload").expect("write a payload file");
  fs::create_dir(root.join("sub")).expect("create a subdirectory");
  let driver = new_driver();

  let plain = block_on(&driver, driver.fs_read_dir(vp(root))).expect("list through the plain walk");
  let bulk = block_on(&driver, driver.fs_read_dir_bulk(vp(root))).expect("list through the batch");
  let mut plain_li: Vec<_> = plain
    .iter()
    .map(|entry| (entry.name.to_str(), entry.is_file, entry.is_dir))
    .collect();
  let mut bulk_li: Vec<_> = bulk
    .iter()
    .map(|entry| (entry.name.to_str(), entry.is_file, entry.is_dir))
    .collect();
  plain_li.sort_unstable();
  bulk_li.sort_unstable();
  assert_eq!(
    plain_li, bulk_li,
    "both listings must project the same directory"
  );
}

#[test]
fn bulk_dir_reports_symlink() {
  let dir = TempDir::new("link");
  let root = dir.path();
  let target = root.join("target.txt");
  let link = root.join("link.txt");
  fs::write(&target, b"payload").expect("write the link target");
  let driver = new_driver();
  if block_on(&driver, driver.fs_symlink(vp(&target), vp(&link))).is_err() {
    // Creating a symbolic link needs Developer Mode or the
    // create-symbolic-link privilege, so the check stays best effort.
    return;
  }
  let entry_li = block_on(&driver, driver.fs_read_dir_bulk(vp(root)))
    .expect("list the directory holding a link");
  let entry = entry_li
    .iter()
    .find(|entry| entry.name.to_str() == Some("link.txt"))
    .expect("the symbolic link must be listed");
  assert!(
    entry.is_symlink,
    "the reparse tag must name a symbolic link"
  );
  assert!(!entry.is_file, "a symbolic link is not a regular file");
  assert!(!entry.is_dir, "a file link is not a directory");
  assert_eq!(
    entry.mode & 0o170000,
    0o120000,
    "the mode bits must name a symbolic link"
  );
}

#[test]
fn volume_info_reports_capacity() {
  let dir = TempDir::new("volume");
  let path = dir.path().join("probe.bin");
  fs::write(&path, b"x").expect("write the probe file");
  let driver = new_driver();

  let dir_info = block_on(&driver, driver.fs_volume_info(vp(dir.path())))
    .expect("read the volume behind the directory");
  assert!(
    dir_info.block_size > 0,
    "the volume must report a preferred block size"
  );
  assert!(
    dir_info.total_byte > 0,
    "the volume must report its capacity"
  );
  assert!(
    dir_info.avail_byte > 0 && dir_info.avail_byte <= dir_info.total_byte,
    "the available capacity must stay inside the total: {} / {}",
    dir_info.avail_byte,
    dir_info.total_byte
  );

  // The same volume answers for a file path, where the per-directory case
  // query is rejected and the volume-wide flag takes over.
  let file_info =
    block_on(&driver, driver.fs_volume_info(vp(&path))).expect("read the volume behind a file");
  assert_eq!(
    file_info.block_size, dir_info.block_size,
    "both paths name the same volume"
  );
  assert_eq!(
    file_info.total_byte, dir_info.total_byte,
    "both paths must report the same capacity"
  );
}

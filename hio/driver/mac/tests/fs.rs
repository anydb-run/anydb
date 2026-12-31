#![cfg(all(target_os = "macos", feature = "fs"))]

//! Integration tests of the macOS file-system primitives.
//!
//! Every test owns a private temporary tree under `env::temp_dir()` and drives
//! one real loop against the APFS volume behind it, so the Darwin-only paths are
//! pinned rather than mocked: `F_NOCACHE` through a direct open,
//! `F_BARRIERFSYNC` and `F_FULLFSYNC` for the three durability levels,
//! `F_PREALLOCATE` reserving space without extending the file, positional
//! transfers keeping the shared cursor untouched, and `F_FULLFSYNC` on an opened
//! directory descriptor.
//!
//! The tests that count process descriptors serialize on one lock, because the
//! descriptor table is process-wide and a sibling test opening its own files
//! would make the count meaningless.

use std::{
  env,
  ffi::OsStr,
  fs,
  future::Future,
  io,
  os::{
    fd::AsRawFd,
    unix::{
      ffi::OsStrExt,
      fs::{MetadataExt, PermissionsExt},
    },
  },
  path::{Path, PathBuf},
  pin::pin,
  process,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use hio_exec::join;
use hio_mac::MacDriver;
use hio_trait::{Advise, DriverCfg, FsDriver, IoDriver, OpenOpt, SyncMode};
use libc::{EINVAL, SEEK_CUR, SEEK_SET, lseek};

mod support;

use support::{open_fd_cnt, process_guard};

/// File handle of the macOS driver.
type File = <MacDriver as FsDriver>::File;

/// Wall-clock bound of one asynchronous operation in a test.
const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Sleep slice used between idle-drain polls.
const WAIT_SLICE: Duration = Duration::from_millis(20);

/// Byte count of the payload written by the transfer tests.
const FILE_LEN: usize = 32 * 1024;

/// Byte written at the patch offset of the cached descriptor.
const PATCH_OFF: u64 = 1024;

/// Byte the patch overwrites every stored byte with.
const PATCH: u8 = 0xa5;

/// Distance the tests move the shared cursor away from zero.
const CURSOR_SEED: i64 = 123;

/// Bytes reserved by the preallocation test, well above the written payload.
const ALLOC_LEN: u64 = 1024 * 1024;

/// Length the truncation test extends the file to.
const EXT_LEN: u64 = 64 * 1024;

/// Tail of the extended region the test verifies as zero filled.
const ZERO_TAIL: usize = 4096;

/// Length the truncation test shrinks the file back to.
const SHRINK_LEN: u64 = 4 * 1024;

/// Largest offset the signed kernel field can represent.
const MAX_OFF: u64 = i64::MAX as u64;

/// Temporary tree removed when the test that created it ends.
struct TempDir {
  /// Root of the tree this guard owns.
  path: PathBuf,
}

impl TempDir {
  /// Creates one empty tree named after the test that owns it.
  fn new(tag: &str) -> Self {
    let path = env::temp_dir().join(format!("hio_mac_fs_{tag}_{}", process::id()));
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

/// Drives `fut` on this core until it is ready.
///
/// Every pending poll parks the loop in `submit_wait`, so the disk worker
/// reaches the core only through its wake handle.
fn block_on<F: Future>(driver: &MacDriver, fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(
      !remain.is_zero(),
      "a file operation exceeded the test deadline"
    );
    driver
      .submit_wait(Some(remain))
      .expect("drive the macOS loop");
  }
}

/// Waits until the disk pool reports no slot and no in-flight job.
fn pump_until_idle(driver: &MacDriver) {
  let pool = driver.fs_pool().expect("start the disk pool");
  let deadline = Instant::now() + TEST_TIMEOUT;
  while pool.live_slot_cnt() != 0 || pool.in_flight_cnt() != 0 {
    assert!(
      Instant::now() < deadline,
      "a cancelled operation never drained"
    );
    driver
      .submit_wait(Some(WAIT_SLICE))
      .expect("drive the macOS loop");
  }
}

/// Options of an open that creates a missing file for reading and writing.
fn open_create() -> OpenOpt {
  OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true)
}

/// Opens `path` for reading and writing, creating it when missing.
fn open_rw(driver: &MacDriver, path: &Path) -> File {
  block_on(driver, driver.file_open(vp(path), open_create())).expect("open the temporary file")
}

/// Writes `data` at `off` and asserts that every byte was accepted.
fn write_at(driver: &MacDriver, file: &File, off: u64, data: &[u8]) {
  let (res, _buf) = block_on(driver, driver.file_write_at(file, data.to_vec(), off));
  assert_eq!(res.expect("write the payload"), data.len());
}

/// Reads `len` bytes at `off` and returns exactly the bytes that arrived.
fn read_at(driver: &MacDriver, file: &File, off: u64, len: usize) -> Vec<u8> {
  let (res, buf) = block_on(driver, driver.file_read_at(file, vec![0u8; len], off));
  let got = res.expect("read the payload");
  buf[..got].to_vec()
}

/// Builds a payload with a repeated, non-trivial byte pattern.
fn payload(len: usize) -> Vec<u8> {
  (0..len).map(|idx| (idx % 251) as u8).collect()
}

#[test]
fn direct_open_and_cache_hint() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("direct");
  let path = dir.path().join("direct.bin");
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    assert!(
      driver.cap().direct_io,
      "Darwin unbuffered support is expressed through F_NOCACHE"
    );
    let file = block_on(
      &driver,
      driver.file_open(
        vp(&path),
        OpenOpt::new()
          .with_read(true)
          .with_write(true)
          .with_create_new(true)
          .with_direct(true)
          .with_no_cache(true)
          .with_mode(0o600),
      ),
    )
    .expect("open a direct file");
    assert!(file.as_raw_fd() >= 0, "an open file must own a descriptor");
    assert_eq!(
      fs::metadata(&path)
        .expect("read the created file")
        .permissions()
        .mode()
        & 0o777,
      0o600,
      "the creation mode must reach the kernel"
    );
    let body = payload(FILE_LEN);
    write_at(&driver, &file, 0, &body);
    assert_eq!(
      read_at(&driver, &file, 0, body.len()),
      body,
      "a direct descriptor must transfer every byte"
    );

    // The page-cache hint applies without the direct request as well.
    let cached = block_on(
      &driver,
      driver.file_open(
        vp(&path),
        OpenOpt::new()
          .with_read(true)
          .with_write(true)
          .with_no_cache(true),
      ),
    )
    .expect("open a cached file");
    write_at(&driver, &cached, PATCH_OFF, &[PATCH; 512]);
    let patched = read_at(&driver, &cached, PATCH_OFF, 512);
    assert!(
      patched.iter().all(|&byte| byte == PATCH),
      "the buffered path must see the patch it wrote"
    );
    block_on(&driver, driver.file_close(cached)).expect("close the cached file");

    // Truncation through a second handle empties the file for every descriptor.
    let truncated = block_on(
      &driver,
      driver.file_open(
        vp(&path),
        OpenOpt::new()
          .with_read(true)
          .with_write(true)
          .with_truncate(true),
      ),
    )
    .expect("open the file with truncation");
    assert_eq!(
      block_on(&driver, driver.fs_stat(vp(&path)))
        .expect("stat the truncated file")
        .size,
      0,
      "truncation must empty the file"
    );
    block_on(&driver, driver.file_close(truncated)).expect("close the truncated handle");
    assert!(
      read_at(&driver, &file, 0, 16).is_empty(),
      "a truncated file has no bytes left to read"
    );
    block_on(&driver, driver.file_close(file)).expect("close the direct file");
  }
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the direct path leaked a descriptor"
  );
}

#[test]
fn shared_cursor_stays_put() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("cursor");
  let path = dir.path().join("cursor.bin");
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let file = open_rw(&driver, &path);
    let fd = file.as_raw_fd();
    // SAFETY: `fd` is a live descriptor of this test and `SEEK_SET` only moves
    // its shared cursor.
    let seeded = unsafe { lseek(fd, CURSOR_SEED, SEEK_SET) };
    assert_eq!(
      seeded, CURSOR_SEED,
      "the cursor must start where it was put"
    );

    let lower = vec![0x11u8; FILE_LEN];
    let upper = vec![0x22u8; FILE_LEN];
    let half = FILE_LEN as u64;
    // Both writes are in flight together and target unrelated offsets.
    let ((low_res, _low_buf), (up_res, _up_buf)) = block_on(
      &driver,
      join(
        driver.file_write_at(&file, lower.clone(), 0),
        driver.file_write_at(&file, upper.clone(), half),
      ),
    );
    assert_eq!(low_res.expect("write the lower half"), FILE_LEN);
    assert_eq!(up_res.expect("write the upper half"), FILE_LEN);

    // The reads arrive in the opposite order and never share a cursor step.
    let ((low_res, low_buf), (up_res, up_buf)) = block_on(
      &driver,
      join(
        driver.file_read_at(&file, vec![0u8; FILE_LEN], half),
        driver.file_read_at(&file, vec![0u8; FILE_LEN], 0),
      ),
    );
    assert_eq!(low_res.expect("read the upper half"), FILE_LEN);
    assert_eq!(up_res.expect("read the lower half"), FILE_LEN);
    assert_eq!(low_buf, upper, "the upper half must hold its own payload");
    assert_eq!(up_buf, lower, "the lower half must hold its own payload");

    // SAFETY: `fd` is still live and the call only reports the cursor.
    let cur = unsafe { lseek(fd, 0, SEEK_CUR) };
    assert_eq!(
      cur, CURSOR_SEED,
      "a positional transfer must leave the shared cursor untouched"
    );
    block_on(&driver, driver.file_close(file)).expect("close the file");
  }
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the transfer path leaked a descriptor"
  );
}

#[test]
fn durability_level() {
  let _guard = process_guard();
  let dir = TempDir::new("sync");
  let path = dir.path().join("sync.bin");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let file = open_rw(&driver, &path);
  write_at(&driver, &file, 0, &payload(FILE_LEN));
  for mode in [SyncMode::Data, SyncMode::Barrier, SyncMode::Full] {
    block_on(&driver, driver.file_sync(&file, mode))
      .unwrap_or_else(|err| panic!("{mode:?} flush failed: {err}"));
  }
  block_on(&driver, driver.file_close(file)).expect("close the file");
}

#[test]
fn allocation_truncation_and_metadata() {
  let _guard = process_guard();
  let dir = TempDir::new("alloc");
  let path = dir.path().join("alloc.bin");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let file = open_rw(&driver, &path);
  let body = payload(FILE_LEN);
  write_at(&driver, &file, 0, &body);

  let st = block_on(&driver, driver.file_stat(&file)).expect("stat the open file");
  assert!(st.is_file, "the handle must describe a regular file");
  assert!(!st.is_dir, "the handle must not describe a directory");
  assert_eq!(st.size, FILE_LEN as u64, "metadata must report the length");
  assert!(st.mtime_ns > 0, "the modification time must be set");
  let path_st = block_on(&driver, driver.fs_stat(vp(&path))).expect("stat the path");
  assert_eq!(path_st.size, st.size, "both stat paths must agree");
  assert_eq!(path_st.is_file, st.is_file);

  // A reservation reserves blocks without changing the logical length.
  let block_cnt = fs::metadata(&path)
    .expect("read the allocated size")
    .blocks();
  block_on(&driver, driver.file_alloc(&file, 0, ALLOC_LEN)).expect("reserve storage");
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat after the reservation")
      .size,
    FILE_LEN as u64,
    "a reservation must not extend the file"
  );
  let reserved_cnt = fs::metadata(&path)
    .expect("read the reserved size")
    .blocks();
  assert!(
    reserved_cnt > block_cnt,
    "the reservation must hand out blocks, not just report success: {block_cnt} -> {reserved_cnt}"
  );
  block_on(&driver, driver.file_alloc(&file, 0, 0)).expect("a zero-length reservation is a no-op");

  block_on(&driver, driver.file_set_len(&file, EXT_LEN)).expect("extend the file");
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat after the extension")
      .size,
    EXT_LEN,
    "the extension must move the length"
  );
  // The newly visible tail is zero filled, so a reader sees initialized bytes.
  assert!(
    read_at(&driver, &file, FILE_LEN as u64, ZERO_TAIL)
      .iter()
      .all(|&byte| byte == 0),
    "the extended region must read as zero"
  );
  block_on(&driver, driver.file_set_len(&file, SHRINK_LEN)).expect("shrink the file");
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat after the shrink")
      .size,
    SHRINK_LEN,
    "the shrink must move the length"
  );

  for mode in [Advise::Sequential, Advise::Random, Advise::DontNeed] {
    block_on(&driver, driver.file_advise(&file, 0, SHRINK_LEN, mode))
      .unwrap_or_else(|err| panic!("{mode:?} advice failed: {err}"));
  }
  block_on(&driver, driver.file_close(file)).expect("close the file");
}

#[test]
fn directory_operation() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("dir");
  let root = dir.path();
  let nested = root.join("a").join("b").join("c");
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    block_on(&driver, driver.fs_mkdir(vp(&root.join("a")))).expect("create one directory");
    assert_eq!(
      block_on(&driver, driver.fs_mkdir(vp(&root.join("a"))))
        .expect_err("an existing directory must be reported")
        .kind(),
      io::ErrorKind::AlreadyExists
    );
    // The deeper tree is created together with its missing parents.
    block_on(&driver, driver.fs_mkdir_all(vp(&nested))).expect("create the nested tree");
    // An empty path names the tree that already exists, so nothing is created.
    block_on(&driver, driver.fs_mkdir_all(vp(Path::new("")))).expect("an empty path is a no-op");
    block_on(&driver, driver.fs_sync_dir(vp(root))).expect("flush the root entry");
    assert!(
      block_on(&driver, driver.fs_stat(vp(&root.join("a"))))
        .expect("stat the first directory")
        .is_dir,
      "the created entry must be a directory"
    );

    let outer_li = block_on(&driver, driver.fs_read_dir(vp(root))).expect("list the root");
    assert_eq!(outer_li.len(), 1, "the root must hold one entry");
    assert_eq!(
      outer_li[0].name_str(),
      Some("a"),
      "the listed name must match"
    );
    assert!(outer_li[0].is_dir, "the listed entry must be a directory");

    let name = OsStr::new("note.txt");
    let file_path = nested.join(name);
    let file = open_rw(&driver, &file_path);
    write_at(&driver, &file, 0, &payload(1024));
    block_on(&driver, driver.file_close(file)).expect("close the nested file");
    block_on(&driver, driver.fs_sync_dir(vp(&nested))).expect("flush the nested directory");

    let inner_li =
      block_on(&driver, driver.fs_read_dir(vp(&nested))).expect("list the nested tree");
    assert_eq!(inner_li.len(), 1, "the nested tree must hold one entry");
    assert_eq!(inner_li[0].name_str(), Some("note.txt"));
    assert!(inner_li[0].is_file, "the listed entry must be a file");
    assert_eq!(
      block_on(&driver, driver.fs_read_dir(vp(&nested.join("absent"))))
        .expect_err("listing a missing directory must fail")
        .kind(),
      io::ErrorKind::NotFound
    );

    // A rename replaces an existing target instead of failing on it.
    let target = nested.join("moved.txt");
    let target_file = open_rw(&driver, &target);
    write_at(&driver, &target_file, 0, &payload(256));
    block_on(&driver, driver.file_close(target_file)).expect("close the target file");
    block_on(&driver, driver.fs_rename(vp(&file_path), vp(&target)))
      .expect("rename over the target");
    assert!(
      block_on(&driver, driver.fs_stat(vp(&target)))
        .expect("stat the moved file")
        .is_file,
      "the renamed entry must be a file"
    );
    assert_eq!(
      block_on(&driver, driver.fs_stat(vp(&target)))
        .expect("stat the replaced target")
        .size,
      1024,
      "the rename must replace the target with the source"
    );
    assert_eq!(
      block_on(&driver, driver.fs_stat(vp(&file_path)))
        .expect_err("the old name must be gone")
        .kind(),
      io::ErrorKind::NotFound
    );

    block_on(&driver, driver.fs_unlink(vp(&target))).expect("remove the file");
    assert_eq!(
      block_on(&driver, driver.fs_stat(vp(&target)))
        .expect_err("the removed file must be gone")
        .kind(),
      io::ErrorKind::NotFound
    );
    block_on(&driver, driver.fs_rmdir(vp(&nested))).expect("remove the nested directory");
    block_on(&driver, driver.fs_rmdir(vp(&root.join("a").join("b")))).expect("remove the parent");
    block_on(&driver, driver.fs_rmdir(vp(&root.join("a")))).expect("remove the first directory");
  }
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the directory path leaked a descriptor"
  );
}

#[test]
fn invalid_input_and_cancel_safety() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("reject");
  let path = dir.path().join("data.bin");
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");

    // A path with an interior NUL byte never reaches the kernel.
    let bad_path = Path::new(OsStr::from_bytes(b"hio\0nul"));
    let err = block_on(
      &driver,
      driver.file_open(vp(bad_path), OpenOpt::new().with_read(true)),
    )
    .expect_err("a NUL path must be rejected");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    // An open that grants neither read nor write access is rejected.
    let err = block_on(&driver, driver.file_open(vp(&path), OpenOpt::new()))
      .expect_err("an open without access must be rejected");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    let file = open_rw(&driver, &path);
    write_at(&driver, &file, 0, &payload(64));
    let err = block_on(
      &driver,
      driver.file_open(vp(&path), open_create().with_create_new(true)),
    )
    .expect_err("exclusive creation must fail on an existing file");
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);

    // A range outside the signed offset field is rejected before any work.
    for off in [MAX_OFF + 1, u64::MAX] {
      let (res, _buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 8], off));
      assert_eq!(
        res
          .expect_err("an out-of-range read must fail")
          .raw_os_error(),
        Some(EINVAL)
      );
      let (res, _buf) = block_on(&driver, driver.file_write_at(&file, vec![0u8; 8], off));
      assert_eq!(
        res
          .expect_err("an out-of-range write must fail")
          .raw_os_error(),
        Some(EINVAL)
      );
      assert_eq!(
        block_on(&driver, driver.file_alloc(&file, off, 1))
          .expect_err("an out-of-range reservation must fail")
          .raw_os_error(),
        Some(EINVAL)
      );
      assert_eq!(
        block_on(
          &driver,
          driver.file_advise(&file, off, 8, Advise::Sequential)
        )
        .expect_err("an out-of-range advice must fail")
        .raw_os_error(),
        Some(EINVAL)
      );
    }
    assert_eq!(
      block_on(&driver, driver.file_set_len(&file, u64::MAX))
        .expect_err("an out-of-range truncation must fail")
        .raw_os_error(),
      Some(EINVAL)
    );
    assert_eq!(
      block_on(&driver, driver.file_alloc(&file, MAX_OFF, 2))
        .expect_err("a reservation whose end overflows must fail")
        .raw_os_error(),
      Some(EINVAL)
    );

    // A handle of a second loop is rejected by every operation of this one.
    let (other, _other_wake) = MacDriver::new(&DriverCfg::new()).expect("create the second driver");
    let foreign = block_on(
      &other,
      other.file_open(vp(&path), OpenOpt::new().with_read(true)),
    )
    .expect("open on the second driver");
    let (res, _buf) = block_on(&driver, driver.file_read_at(&foreign, vec![0u8; 8], 0));
    assert_eq!(
      res.expect_err("a foreign handle was read").kind(),
      io::ErrorKind::InvalidInput
    );
    assert_eq!(
      block_on(&driver, driver.file_sync(&foreign, SyncMode::Data))
        .expect_err("a foreign handle was flushed")
        .kind(),
      io::ErrorKind::InvalidInput
    );
    assert_eq!(
      block_on(&driver, driver.file_stat(&foreign))
        .expect_err("a foreign handle was stat-ed")
        .kind(),
      io::ErrorKind::InvalidInput
    );
    block_on(&other, other.file_close(foreign)).expect("close the foreign handle");
    // Closing a handle through the wrong loop is rejected, yet the rejected
    // handle is consumed and releases its descriptor right away. A second close
    // of the same handle cannot be expressed at all: `file_close` consumes it,
    // so the compiler already makes a double release impossible.
    let before_straggler = open_fd_cnt();
    let straggler = block_on(
      &other,
      other.file_open(vp(&path), OpenOpt::new().with_read(true)),
    )
    .expect("open another handle on the second driver");
    assert_eq!(
      open_fd_cnt(),
      before_straggler + 1,
      "the extra handle must own its descriptor"
    );
    assert_eq!(
      block_on(&driver, driver.file_close(straggler))
        .expect_err("a foreign handle was closed")
        .kind(),
      io::ErrorKind::InvalidInput
    );
    assert_eq!(
      open_fd_cnt(),
      before_straggler,
      "the rejected handle must still release its descriptor"
    );

    // An open whose future vanished must close the descriptor it produced.
    let before_open = open_fd_cnt();
    {
      let mut open_fut = pin!(driver.file_open(vp(&path), OpenOpt::new().with_read(true)));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(
        open_fut.as_mut().poll(&mut cx).is_pending(),
        "the open must be in flight"
      );
    }
    pump_until_idle(&driver);
    assert_eq!(
      open_fd_cnt(),
      before_open,
      "a cancelled open leaked its descriptor"
    );

    // A transfer dropped early keeps the descriptor alive until the worker is
    // done, so the immediate close finishes cleanly and releases everything.
    let pool = driver.fs_pool().expect("start the disk pool");
    {
      let mut read_fut = pin!(driver.file_read_at(&file, vec![0u8; 4096], 0));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(
        read_fut.as_mut().poll(&mut cx).is_pending(),
        "the transfer must be in flight"
      );
    }
    block_on(&driver, driver.file_close(file)).expect("close after a cancelled transfer");
    pump_until_idle(&driver);
    assert_eq!(pool.live_slot_cnt(), 0, "no slot may leak");
    assert_eq!(pool.in_flight_cnt(), 0, "no job may stay in flight");
    drop(other);
  }
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the error paths leaked a descriptor"
  );
}

use std::path::Path as StdPath;

use hio_trait::PathView;

/// Borrows `path` as the contract view.
fn vp<T: AsRef<StdPath> + ?Sized>(path: &T) -> PathView<'_> {
  PathView::from(path.as_ref())
}

#[path = "fs/cancel.rs"]
mod cancel;

#[path = "fs/block.rs"]
mod block;

#[cfg(feature = "tcp")]
#[expect(
  clippy::disallowed_methods,
  reason = "the loopback receiver must run on another thread during sendfile"
)]
#[path = "fs/send_file.rs"]
mod send_file;

#[test]
fn slow_open_samples_keep_inline_open_closed() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let pool = driver.fs_pool().expect("start the disk pool");
    pool.note_open_time(0);
    assert!(
      pool.open_inline_now(),
      "a fast open sample arms core-thread inline opens"
    );
    // The pool retires inline opens after three consecutive slow samples.
    for _ in 0..3 {
      pool.note_open_time(u64::MAX);
    }
    assert!(
      !pool.open_inline_now(),
      "slow open samples retire core-thread inline opens"
    );
    pool.note_open_time(0);
    assert!(
      !pool.open_inline_now(),
      "a retired inline open path must stay closed for this pool"
    );
  }
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the inline-open probe leaked a descriptor"
  );
}

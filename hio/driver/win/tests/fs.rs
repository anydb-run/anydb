#![cfg(all(target_os = "windows", feature = "fs"))]

//! Integration tests of the Windows file-system primitives.
//!
//! Every test owns a private temporary tree under `env::temp_dir()` and drives
//! one real loop against the volume behind it, so the Windows-only paths are
//! pinned instead of mocked: positional transfers on the loop's completion
//! port, `FILE_FLAG_NO_BUFFERING` through a direct open,
//! `SetFileInformationByHandle` reserving clusters without moving the logical
//! length, and the lazily started offload worker behind directory and metadata
//! calls.
//!
//! Positional transfers of a `WinFile` never enter the ring: every handle is
//! bound to the completion port, so the ring only carries flushes and the
//! fixed file/buffer entry points.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives cancellations from a real second thread"
)]
use std::{
  env,
  ffi::{OsStr, OsString},
  fs,
  future::Future,
  io,
  mem::{self, size_of},
  os::windows::{
    ffi::{OsStrExt, OsStringExt},
    io::AsRawHandle,
  },
  path::{Path, PathBuf},
  pin::pin,
  process, ptr,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use hio_buf::AlignedBuf;
use hio_trait::{Advise, DriverCfg, FsDriver, IoDriver, OpenOpt, PathView, SyncMode};
use hio_win::WinDriver;
use windows_sys::Win32::{
  Foundation::{CloseHandle, ERROR_INVALID_PARAMETER, INVALID_HANDLE_VALUE},
  Storage::FileSystem::{
    FILE_STANDARD_INFO, FileStandardInfo, GetFileInformationByHandleEx, PIPE_ACCESS_DUPLEX,
  },
  System::Pipes::{
    ConnectNamedPipe, CreateNamedPipeW, PIPE_READMODE_BYTE, PIPE_TYPE_BYTE, PIPE_WAIT,
  },
};

/// File handle of the Windows driver.
type File = <WinDriver as FsDriver>::File;

/// Borrows a standard path as the byte view the driver contract takes.
///
/// Windows paths are stored as WTF-8; the checked conversion rejects a lone
/// surrogate instead of letting it become U+FFFD.
fn vp(path: &Path) -> PathView<'_> {
  PathView::try_from(path).expect("test path is valid UTF-8")
}

/// Wall-clock bound of one asynchronous operation in a test.
const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Sleep slice used between idle-drain polls.
const WAIT_SLICE: Duration = Duration::from_millis(20);

/// Byte count of the payload written by the transfer tests.
const FILE_LEN: usize = 32 * 1024;

/// Offset of the patch that overwrites a cached region.
const PATCH_OFF: u64 = 1024;

/// Byte the patch overwrites every stored byte with.
const PATCH: u8 = 0xa5;

/// Bytes reserved by the preallocation test, well above the written payload.
const ALLOC_LEN: u64 = 1024 * 1024;

/// Length the truncation test extends the file to.
const EXT_LEN: u64 = 64 * 1024;

/// Tail of the extended region the test verifies as zero filled.
const ZERO_TAIL: usize = 4096;

/// Length the truncation test shrinks the file back to.
const SHRINK_LEN: u64 = 4 * 1024;

/// Bytes of one sector, the alignment a direct transfer requires.
const SECTOR_LEN: usize = 4096;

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
    let path = env::temp_dir().join(format!("hio_win_fs_{tag}_{}", process::id()));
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
/// Every pending poll parks the loop in `submit_wait`, so a completion that the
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
      "a file operation exceeded the test deadline"
    );
    driver
      .submit_wait(Some(remain))
      .expect("drive the Windows loop");
  }
}

/// Waits until both the slot table and the offload worker are idle.
fn pump_until_idle(driver: &WinDriver) {
  let deadline = Instant::now() + TEST_TIMEOUT;
  while driver.live_slot_cnt() != 0
    || driver.orphan_cnt() != 0
    || driver.fs_offload_pending_cnt() != 0
    || driver.fs_offload_orphan_cnt() != 0
  {
    assert!(
      Instant::now() < deadline,
      "a cancelled operation never drained"
    );
    driver
      .submit_wait(Some(WAIT_SLICE))
      .expect("drive the Windows loop");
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
fn open_rw(driver: &WinDriver, path: &Path) -> File {
  block_on(driver, driver.file_open(vp(path), open_create())).expect("open the temporary file")
}

/// Writes `data` at `off` and asserts that every byte was accepted.
fn write_at(driver: &WinDriver, file: &File, off: u64, data: &[u8]) {
  let (res, _buf) = block_on(driver, driver.file_write_at(file, data.to_vec(), off));
  assert_eq!(res.expect("write the payload"), data.len());
}

/// Reads `len` bytes at `off` and returns exactly the bytes that arrived.
fn read_at(driver: &WinDriver, file: &File, off: u64, len: usize) -> Vec<u8> {
  let (res, buf) = block_on(driver, driver.file_read_at(file, vec![0u8; len], off));
  let got = res.expect("read the payload");
  buf[..got].to_vec()
}

/// Builds a payload with a repeated, non-trivial byte pattern.
fn payload(len: usize) -> Vec<u8> {
  (0..len).map(|idx| (idx % 251) as u8).collect()
}

/// Clusters the volume reports as allocated to `file`.
fn alloc_size(file: &File) -> u64 {
  // SAFETY: `info` is a plain-old-data out-parameter that the successful call
  // below fills completely.
  let mut info = unsafe { mem::zeroed::<FILE_STANDARD_INFO>() };
  // SAFETY: the handle is live for the call and `info` is one writable record.
  let ok = unsafe {
    GetFileInformationByHandleEx(
      file.as_raw_handle(),
      FileStandardInfo,
      ptr::from_mut(&mut info).cast(),
      size_of::<FILE_STANDARD_INFO>() as u32,
    )
  };
  assert_ne!(ok, 0, "read the standard information");
  u64::try_from(info.AllocationSize).expect("a non-negative allocation size")
}

#[test]
fn direct_io_claim() {
  let driver = new_driver();
  assert!(
    driver.cap().direct_io,
    "Windows expresses unbuffered I/O through FILE_FLAG_NO_BUFFERING"
  );
}

#[test]
fn write_read_eof_and_overwrite() {
  let dir = TempDir::new("roundtrip");
  let path = dir.path().join("data.bin");
  let driver = new_driver();
  let file = open_rw(&driver, &path);
  let body = payload(FILE_LEN);
  write_at(&driver, &file, 0, &body);
  assert_eq!(
    read_at(&driver, &file, 0, FILE_LEN),
    body,
    "a positional roundtrip must return every byte"
  );

  // A read at or past the end reports a short zero-byte result, not an error.
  assert!(
    read_at(&driver, &file, FILE_LEN as u64, 64).is_empty(),
    "a read at the end must move nothing"
  );
  assert!(
    read_at(&driver, &file, FILE_LEN as u64 + SECTOR_LEN as u64, 64).is_empty(),
    "a read past the end must move nothing"
  );

  // An overwrite only replaces the requested range.
  let patch = vec![PATCH; 512];
  write_at(&driver, &file, PATCH_OFF, &patch);
  assert_eq!(read_at(&driver, &file, PATCH_OFF, patch.len()), patch);
  assert_eq!(
    read_at(&driver, &file, 0, 16),
    body[..16],
    "an overwrite must leave the earlier bytes untouched"
  );

  // Unregistered positional transfers never enter the ring, so a roundtrip
  // leaves the ring completion counter untouched even on a kernel that owns a
  // usable ring.
  if driver.ioring_info().is_some() {
    assert_eq!(
      driver.ioring_cqe_cnt(),
      0,
      "a positional roundtrip must not use the ring"
    );
  }
  block_on(&driver, driver.file_close(file)).expect("close the file");
}

#[test]
fn overlapped_roundtrip() {
  let dir = TempDir::new("overlapped");
  let path = dir.path().join("data.bin");
  let driver = new_driver();
  let file = open_rw(&driver, &path);
  let body = payload(FILE_LEN);

  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, body.clone(), 0));
  assert_eq!(
    res.expect("write through the completion port"),
    FILE_LEN,
    "the completion port must submit every byte"
  );
  let (res, buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; FILE_LEN], 0));
  assert_eq!(res.expect("read through the completion port"), FILE_LEN);
  assert_eq!(
    buf, body,
    "the completion port must return the written bytes"
  );

  let (res, buf) = block_on(
    &driver,
    driver.file_read_at(&file, vec![0u8; 64], FILE_LEN as u64),
  );
  assert_eq!(res.expect("read at the end through the completion port"), 0);
  assert!(buf.is_empty(), "the end-of-file read must move nothing");

  // An appending handle places every write at the current end of the file.
  let append_path = dir.path().join("append.bin");
  let append = block_on(
    &driver,
    driver.file_open(
      vp(&append_path),
      OpenOpt::new().with_create(true).with_append(true),
    ),
  )
  .expect("open an append-only file");
  let (res, _buf) = block_on(&driver, driver.file_write_at(&append, b"alpha".to_vec(), 0));
  assert_eq!(res.expect("append the first chunk"), 5);
  let (res, _buf) = block_on(&driver, driver.file_write_at(&append, b"beta".to_vec(), 0));
  assert_eq!(res.expect("append the second chunk"), 4);
  block_on(&driver, driver.file_close(append)).expect("close the append-only file");
  assert_eq!(
    fs::read(&append_path).expect("read the append-only file"),
    b"alphabeta",
    "every append must land at the current end"
  );
  block_on(&driver, driver.file_close(file)).expect("close the file");
}

#[test]
fn append_lands_at_end() {
  let dir = TempDir::new("append");
  let driver = new_driver();

  // Append alone grants write access, so the open must not be rejected as
  // no-access and every write must reach the end of the file.
  let solo_path = dir.path().join("solo.bin");
  let solo = block_on(
    &driver,
    driver.file_open(
      vp(&solo_path),
      OpenOpt::new().with_create(true).with_append(true),
    ),
  )
  .expect("open an append-only file");
  write_at(&driver, &solo, 0, b"alpha");
  write_at(&driver, &solo, 0, b"beta");
  block_on(&driver, driver.file_close(solo)).expect("close the append-only file");
  assert_eq!(
    fs::read(&solo_path).expect("read the append-only file"),
    b"alphabeta",
    "an append-only handle must append every write"
  );

  // A pre-populated file keeps its bytes: the requested offset is ignored and
  // the payload follows the initial content.
  let read_path = dir.path().join("read.bin");
  let initial = payload(300);
  fs::write(&read_path, &initial).expect("seed the append target");
  let file = block_on(
    &driver,
    driver.file_open(
      vp(&read_path),
      OpenOpt::new().with_read(true).with_append(true),
    ),
  )
  .expect("open a read-append file");
  let extra = payload(120);
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, extra.clone(), 0));
  assert_eq!(res.expect("append the payload"), extra.len());
  let mut want = initial;
  want.extend_from_slice(&extra);
  assert_eq!(
    read_at(&driver, &file, 0, want.len()),
    want,
    "the appended payload must follow the seed bytes"
  );
  block_on(&driver, driver.file_close(file)).expect("close the read-append file");
}

#[test]
fn direct_open_transfers_aligned_sector() {
  let dir = TempDir::new("direct");
  let path = dir.path().join("direct.bin");
  let driver = new_driver();
  let file = block_on(
    &driver,
    driver.file_open(
      vp(&path),
      OpenOpt::new()
        .with_read(true)
        .with_write(true)
        .with_create_new(true)
        .with_direct(true),
    ),
  )
  .expect("open a direct file");
  let body = payload(SECTOR_LEN);
  let (res, _buf) = block_on(
    &driver,
    driver.file_write_at(&file, AlignedBuf::from_slice(&body), 0),
  );
  assert_eq!(
    res.expect("write one aligned sector"),
    SECTOR_LEN,
    "a direct handle must accept an aligned sector"
  );
  let (res, buf) = block_on(
    &driver,
    driver.file_read_at(&file, AlignedBuf::with_zeroed(SECTOR_LEN), 0),
  );
  assert_eq!(res.expect("read one aligned sector"), SECTOR_LEN);
  assert_eq!(&buf[..], &body[..], "the sector must round-trip");

  // A cache hint without the direct request keeps the buffered path, so an
  // unaligned write is accepted instead of rejected by NO_BUFFERING.
  let cached_path = dir.path().join("cached.bin");
  let cached = block_on(
    &driver,
    driver.file_open(vp(&cached_path), open_create().with_no_cache(true)),
  )
  .expect("open a cached file");
  write_at(&driver, &cached, 3, &payload(100));
  assert_eq!(
    read_at(&driver, &cached, 3, 100),
    payload(100),
    "a bare cache hint must keep the buffered path"
  );
  block_on(&driver, driver.file_close(cached)).expect("close the cached file");
  block_on(&driver, driver.file_close(file)).expect("close the direct file");
}

#[test]
fn durability_level() {
  let dir = TempDir::new("sync");
  let path = dir.path().join("sync.bin");
  let driver = new_driver();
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
  let dir = TempDir::new("alloc");
  let path = dir.path().join("alloc.bin");
  let driver = new_driver();
  let file = open_rw(&driver, &path);
  let body = payload(FILE_LEN);
  write_at(&driver, &file, 0, &body);

  let st = block_on(&driver, driver.file_stat(&file)).expect("stat the open file");
  assert!(st.is_file, "the handle must describe a regular file");
  assert!(!st.is_dir, "the handle must not describe a directory");
  assert_eq!(st.size, FILE_LEN as u64, "metadata must report the length");
  // Every reported time must land inside 2020-01-01..2100-01-01 in Unix
  // nanoseconds, which catches a tick/epoch scaling error in the conversion.
  const LOWER_NS: i64 = 1_577_836_800_000_000_000;
  const UPPER_NS: i64 = 4_102_444_800_000_000_000;
  assert!(
    st.mtime_ns > LOWER_NS && st.mtime_ns < UPPER_NS,
    "the modification time must be a plausible Unix timestamp, got {}",
    st.mtime_ns
  );
  assert!(
    st.ctime_ns > LOWER_NS && st.ctime_ns < UPPER_NS,
    "the change time must be a plausible Unix timestamp, got {}",
    st.ctime_ns
  );
  assert!(
    st.birthtime_ns
      .is_some_and(|ns| ns > LOWER_NS && ns < UPPER_NS),
    "the creation time must be a plausible Unix timestamp, got {:?}",
    st.birthtime_ns
  );
  assert_ne!(st.ino, 0, "NTFS reports a file index");
  assert!(st.nlink >= 1, "a regular file has at least one link");
  assert_eq!(
    st.mode & 0o170000,
    0o100000,
    "the mode bits must name a regular file"
  );
  let path_st = block_on(&driver, driver.fs_stat(vp(&path))).expect("stat the path");
  assert_eq!(path_st.size, st.size, "both stat paths must agree");
  assert_eq!(path_st.is_file, st.is_file);
  assert_eq!(path_st.ino, st.ino, "both stat paths must name one entry");

  let dir_st = block_on(&driver, driver.fs_stat(vp(dir.path()))).expect("stat the directory");
  assert!(dir_st.is_dir, "a directory must be reported as one");
  assert_eq!(
    dir_st.mode & 0o170000,
    0o040000,
    "the mode bits must name a directory"
  );

  // A reservation reserves clusters without changing the logical length.
  let before = alloc_size(&file);
  block_on(&driver, driver.file_alloc(&file, 0, ALLOC_LEN)).expect("reserve storage");
  let reserved = alloc_size(&file);
  assert!(
    reserved >= ALLOC_LEN,
    "the reservation must hand out clusters, not just report success: {before} -> {reserved}"
  );
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat after the reservation")
      .size,
    FILE_LEN as u64,
    "a reservation must not extend the file"
  );
  block_on(&driver, driver.file_alloc(&file, 0, 0)).expect("a zero-length reservation is a no-op");
  block_on(&driver, driver.file_alloc(&file, 0, 64 * 1024))
    .expect("a reservation below the allocated size is a no-op");
  assert_eq!(
    alloc_size(&file),
    reserved,
    "a reservation must never shrink an earlier one"
  );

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
  let dir = TempDir::new("dir");
  let root = dir.path();
  let nested = root.join("a").join("b").join("c");
  let driver = new_driver();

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

  let inner_li = block_on(&driver, driver.fs_read_dir(vp(&nested))).expect("list the nested tree");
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
  block_on(&driver, driver.fs_rename(vp(&file_path), vp(&target))).expect("rename over the target");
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

#[test]
fn invalid_input() {
  let dir = TempDir::new("reject");
  let path = dir.path().join("data.bin");
  let driver = new_driver();

  // A path with an interior NUL unit never reaches the kernel.
  let bad_name = OsString::from_wide(&[0x71, 0, 0x6e]);
  let bad_path = Path::new(&bad_name);
  let err = block_on(
    &driver,
    driver.file_open(vp(bad_path), OpenOpt::new().with_read(true)),
  )
  .expect_err("a NUL path must be rejected");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  // An open that grants neither read, write nor append access is rejected.
  let err = block_on(&driver, driver.file_open(vp(&path), OpenOpt::new()))
    .expect_err("an open without access must be rejected");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  // Creation without write access is rejected the way the standard library
  // rejects it.
  let err = block_on(
    &driver,
    driver.file_open(vp(&path), OpenOpt::new().with_read(true).with_create(true)),
  )
  .expect_err("creating a file without write access must be rejected");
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
  let bad_off = MAX_OFF + 1;
  let (res, _buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 8], bad_off));
  assert_eq!(
    res
      .expect_err("an out-of-range read must fail")
      .raw_os_error(),
    Some(ERROR_INVALID_PARAMETER as i32)
  );
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, vec![0u8; 8], bad_off));
  assert_eq!(
    res
      .expect_err("an out-of-range write must fail")
      .raw_os_error(),
    Some(ERROR_INVALID_PARAMETER as i32)
  );
  assert_eq!(
    block_on(&driver, driver.file_alloc(&file, bad_off, 1))
      .expect_err("an out-of-range reservation must fail")
      .raw_os_error(),
    Some(ERROR_INVALID_PARAMETER as i32)
  );
  assert_eq!(
    block_on(
      &driver,
      driver.file_advise(&file, bad_off, 8, Advise::Sequential)
    )
    .expect_err("an out-of-range advice must fail")
    .raw_os_error(),
    Some(ERROR_INVALID_PARAMETER as i32)
  );
  assert_eq!(
    block_on(&driver, driver.file_set_len(&file, u64::MAX))
      .expect_err("an out-of-range truncation must fail")
      .raw_os_error(),
    Some(ERROR_INVALID_PARAMETER as i32)
  );
  assert_eq!(
    block_on(&driver, driver.file_alloc(&file, MAX_OFF, 2))
      .expect_err("a reservation whose end overflows must fail")
      .raw_os_error(),
    Some(ERROR_INVALID_PARAMETER as i32)
  );

  // A handle of a second loop is rejected by every operation of this one.
  let other = new_driver();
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

  // Closing through the wrong loop is rejected, yet the rejected handle is
  // consumed and its handle is released with the value. A second close of the
  // same handle cannot be expressed at all: `file_close` consumes it.
  let straggler = block_on(
    &other,
    other.file_open(vp(&path), OpenOpt::new().with_read(true)),
  )
  .expect("open another handle on the second driver");
  assert_eq!(
    block_on(&driver, driver.file_close(straggler))
      .expect_err("a foreign handle was closed")
      .kind(),
    io::ErrorKind::InvalidInput
  );
  block_on(&driver, driver.file_close(file)).expect("close the file");
}

#[path = "fs/cancel.rs"]
mod cancel;

#[path = "fs/link.rs"]
mod link;

#[cfg(feature = "tcp")]
#[path = "fs/send_file.rs"]
mod send_file;

#![cfg(all(target_os = "linux", feature = "fs"))]
#![cfg(not(miri))]

//! Linux `io_uring` file-system and send-file integration tests.
//!
//! Every test owns a private temporary directory but serializes on one lock:
//! several of them count the descriptors of the whole process, and a parallel
//! test opening its own files would make that count meaningless.

#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
pub mod support;

use std::{
  env, fs,
  future::Future,
  io,
  mem::MaybeUninit,
  path::{Path, PathBuf},
  pin::pin,
  process,
  slice::from_raw_parts_mut,
  task::{Context, Poll, Waker},
  time::Instant,
};

use hio_trait::{
  Advise, DriverCfg, FsDriver, IoBuf, IoBufMut, IoDriver, OpenOpt, SetLen, SyncMode,
};
#[cfg(feature = "uring")]
use support::pump_until_idle;
use support::{
  OP_TIMEOUT, WAIT_SLICE, block_on,
  fd::{fd_lock, open_fd_cnt},
  file::open_rw,
  new_driver, view,
};

/// Alignment an unbuffered transfer asks for.
const DIRECT_ALIGN: usize = 4096;

/// Candidate root directories for the per-test temporary trees.
///
/// A workspace `target` directory is preferred because it normally sits on a
/// filesystem that honours `O_DIRECT`; `/tmp` is often a `tmpfs`, which rejects
/// unbuffered opens outright.
fn base_dir() -> PathBuf {
  let mut cand_li = Vec::new();
  if let Some(dir) = env::var_os("CARGO_TARGET_DIR") {
    cand_li.push(PathBuf::from(dir));
  }
  if let Ok(cwd) = env::current_dir() {
    cand_li.push(cwd.join("target"));
  }
  cand_li.push(PathBuf::from("/var/tmp"));
  cand_li.push(PathBuf::from("/tmp"));
  for dir in cand_li {
    if fs::create_dir_all(&dir).is_ok() {
      return dir;
    }
  }
  env::temp_dir()
}

/// Directory removed when the test that created it ends.
struct TempDir {
  /// Root of the tree this guard owns.
  path: PathBuf,
}

impl TempDir {
  /// Creates one empty tree named after the test that owns it.
  fn new(tag: &str) -> Self {
    let path = base_dir().join(format!("hio_fs_{tag}_{}", process::id()));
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

/// Buffer whose data address meets the alignment an unbuffered transfer needs.
///
/// The visible capacity is exactly the size the test asked for, so the length
/// offered to an `O_DIRECT` entry keeps the alignment of that address instead of
/// growing by whatever slack the allocation happens to hold.
struct AlignedBuf {
  /// Backing allocation, oversized by one alignment unit plus the shift.
  data: Box<[u8]>,
  /// Offset of the first byte handed to the kernel.
  offset: usize,
  /// Capacity the caller requested, starting at the data address.
  cap: usize,
  /// Visible initialized length.
  len: usize,
}

impl AlignedBuf {
  /// Builds one aligned buffer with room for `cap` bytes and no visible length.
  fn new(cap: usize) -> Self {
    Self::with_shift(cap, 0)
  }

  /// Builds one buffer whose data address is one byte past an aligned one.
  fn misaligned(cap: usize) -> Self {
    Self::with_shift(cap, 1)
  }

  /// Builds one buffer whose data address carries `shift` extra bytes.
  fn with_shift(cap: usize, shift: usize) -> Self {
    let data = vec![0u8; cap + DIRECT_ALIGN + shift].into_boxed_slice();
    let offset = data.as_ptr().addr().wrapping_neg() % DIRECT_ALIGN + shift;
    Self {
      data,
      offset,
      cap,
      len: 0,
    }
  }

  /// Writable capacity from the data address.
  fn cap(&self) -> usize {
    self.cap
  }

  /// Address of the first byte handed to the kernel.
  fn data_ptr(&self) -> *const u8 {
    self.data.as_ptr().wrapping_add(self.offset)
  }

  /// Writable address of the first byte handed to the kernel.
  fn data_mut_ptr(&mut self) -> *mut u8 {
    self.data.as_mut_ptr().wrapping_add(self.offset)
  }

  /// Visible initialized bytes.
  fn as_slice(&self) -> &[u8] {
    &self.data[self.offset..self.offset + self.len]
  }
}

// SAFETY: the boxed allocation keeps the data address fixed for the whole life
// of the value, and the owner token is the value itself.
unsafe impl IoBuf for AlignedBuf {
  type Raw = AlignedBuf;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.as_slice()
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let ptr = self.data.as_ptr().wrapping_add(self.offset);
    let len = self.len;
    (self, ptr, len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    raw
  }
}

// SAFETY: any length up to the capacity is representable, and the caller
// guarantees that the bytes below it are initialized.
unsafe impl SetLen for AlignedBuf {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    self.len = len.min(self.cap());
  }
}

// SAFETY: `as_uninit` exposes the writable capacity from the same base address
// `as_init` uses, and that address does not move; `into_raw_mut` moves the whole
// owner into the token.
unsafe impl IoBufMut for AlignedBuf {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    let cap = self.cap();
    let ptr = self
      .data
      .as_mut_ptr()
      .wrapping_add(self.offset)
      .cast::<MaybeUninit<u8>>();
    // SAFETY: `ptr` addresses `cap` writable bytes of the boxed allocation.
    unsafe { from_raw_parts_mut(ptr, cap) }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.cap()
  }

  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let ptr = self.data.as_ptr().wrapping_add(self.offset).cast_mut();
    let cap = self.cap();
    (self, ptr, cap)
  }
}

/// Copies `payload` into the aligned buffer and advances its visible length.
fn fill_aligned(buf: &mut AlignedBuf, payload: &[u8]) {
  // SAFETY: the loop initializes exactly `0..payload.len()`, which `set_len`
  // publishes.
  for (dst, src) in unsafe { IoBufMut::as_uninit(buf) }.iter_mut().zip(payload) {
    dst.write(*src);
  }
  // SAFETY: every byte below `payload.len()` was just initialized.
  unsafe { SetLen::set_len(buf, payload.len()) };
}

/// Unbuffered transfers accept only aligned buffers and offsets.
#[test]
fn direct_io_alignment() {
  let _lock = fd_lock();
  let dir = TempDir::new("direct");
  let driver = new_driver(DriverCfg::new());
  assert!(driver.cap().direct_io, "the backend accepts O_DIRECT");
  let path = dir.path().join("direct.bin");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true)
    .with_truncate(true)
    .with_direct(true);
  let file = match block_on(&driver, driver.file_open(view(&path), opt)) {
    Ok(file) => file,
    // A `tmpfs` or a network mount refuses unbuffered access at open time; the
    // rejection itself is the documented fallback signal, so the aligned case
    // is skipped rather than failed.
    Err(err) if err.raw_os_error() == Some(libc::EINVAL) => {
      eprintln!("skipping aligned O_DIRECT assertions: {err}");
      return;
    }
    Err(err) => panic!("direct open failed: {err}"),
  };

  let payload: Vec<u8> = (0..DIRECT_ALIGN).map(|i| (i % 251) as u8).collect();
  let mut buf = AlignedBuf::new(DIRECT_ALIGN);
  fill_aligned(&mut buf, &payload);
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, buf, 0));
  assert_eq!(
    res.expect("aligned direct write failed"),
    DIRECT_ALIGN,
    "aligned direct write transferred the wrong length"
  );

  let (res, buf) = block_on(
    &driver,
    driver.file_read_at(&file, AlignedBuf::new(DIRECT_ALIGN), 0),
  );
  assert_eq!(res.expect("aligned direct read failed"), DIRECT_ALIGN);
  assert_eq!(buf.as_slice(), payload.as_slice(), "direct data changed");

  // A data address that is not aligned violates the device contract. Whether
  // the mount enforces it differs: `ext4` rejects the transfer with `EINVAL`,
  // while `btrfs` deliberately falls back to buffered I/O for it. The raw call
  // below reports which contract this mount follows, so the driver is compared
  // against the kernel instead of against an assumption.
  let mut probe = AlignedBuf::misaligned(DIRECT_ALIGN);
  fill_aligned(&mut probe, &payload);
  // SAFETY: `probe` owns `DIRECT_ALIGN` initialized bytes at its data address,
  // and `file` is an open descriptor this test owns for writing.
  let raw = unsafe { libc::pwrite(file.raw_fd(), probe.data_ptr().cast(), DIRECT_ALIGN, 0) };
  let probe_err = (raw < 0).then(io::Error::last_os_error);

  // The read side follows the same contract: an unaligned destination is either
  // rejected or served from the page cache, so probe it the same way instead of
  // assuming which contract this mount follows.
  let mut read_probe = AlignedBuf::misaligned(DIRECT_ALIGN);
  // SAFETY: `read_probe` owns `DIRECT_ALIGN` writable bytes at its data address,
  // and `file` is an open descriptor this test owns for reading.
  let raw_read = unsafe {
    libc::pread(
      file.raw_fd(),
      read_probe.data_mut_ptr().cast(),
      DIRECT_ALIGN,
      0,
    )
  };
  let read_probe_err = (raw_read < 0).then(io::Error::last_os_error);
  let (read_res, _buf) = block_on(
    &driver,
    driver.file_read_at(&file, AlignedBuf::misaligned(DIRECT_ALIGN), 0),
  );

  // A data address that is not aligned violates the device contract.
  let mut unaligned = AlignedBuf::misaligned(DIRECT_ALIGN);
  fill_aligned(&mut unaligned, &payload);
  let (buf_res, _buf) = block_on(&driver, driver.file_write_at(&file, unaligned, 0));

  // A file offset that is not aligned violates it as well.
  let mut aligned = AlignedBuf::new(DIRECT_ALIGN);
  fill_aligned(&mut aligned, &payload);
  let (off_res, _buf) = block_on(&driver, driver.file_write_at(&file, aligned, 1));

  match probe_err {
    Some(err) => {
      assert_eq!(
        err.raw_os_error(),
        Some(libc::EINVAL),
        "the raw alignment probe failed for another reason: {err}"
      );
      assert_eq!(
        buf_res
          .expect_err("unaligned direct buffer was accepted")
          .raw_os_error(),
        Some(libc::EINVAL)
      );
      assert_eq!(
        off_res
          .expect_err("unaligned direct offset was accepted")
          .raw_os_error(),
        Some(libc::EINVAL)
      );
    }
    None => {
      // The mount served the misaligned request from the page cache, so the
      // driver must report the same pass-through result instead of a rejection.
      assert_eq!(
        raw, DIRECT_ALIGN as isize,
        "the raw alignment probe wrote only part of the range"
      );
      assert_eq!(
        buf_res.expect("a buffered fallback rejected the unaligned buffer"),
        DIRECT_ALIGN
      );
      assert_eq!(
        off_res.expect("a buffered fallback rejected the unaligned offset"),
        DIRECT_ALIGN
      );
    }
  }

  match read_probe_err {
    Some(err) => {
      assert_eq!(
        err.raw_os_error(),
        Some(libc::EINVAL),
        "the raw read probe failed for another reason: {err}"
      );
      assert_eq!(
        read_res
          .expect_err("unaligned direct read buffer was accepted")
          .raw_os_error(),
        Some(libc::EINVAL)
      );
    }
    None => {
      assert_eq!(
        raw_read, DIRECT_ALIGN as isize,
        "the raw read probe read only part of the range"
      );
      assert_eq!(
        read_res.expect("a buffered fallback rejected the unaligned read buffer"),
        DIRECT_ALIGN
      );
    }
  }

  block_on(&driver, driver.file_close(file)).expect("close failed");
}

/// Positional transfers address explicit offsets and leave each other alone.
#[test]
fn positional_transfer_independent() {
  let _lock = fd_lock();
  let dir = TempDir::new("positional");
  let driver = new_driver(DriverCfg::new());
  let path = dir.path().join("positional.bin");
  let file = open_rw(&driver, &path);

  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, b"alpha".to_vec(), 0));
  assert_eq!(res.expect("first write failed"), 5);
  let (res, _buf) = block_on(
    &driver,
    driver.file_write_at(&file, b"omega".to_vec(), 4096),
  );
  assert_eq!(res.expect("second write failed"), 5);

  let (res, buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 5], 0));
  assert_eq!(res.expect("first read failed"), 5);
  assert_eq!(buf.as_slice(), b"alpha");
  // Spare capacity is offered to the read (16 > the 5 bytes left at EOF), but
  // the kernel stops at EOF, so the visible length is exactly what remains.
  let (res, buf) = block_on(
    &driver,
    driver.file_read_at(&file, Vec::with_capacity(16), 4096),
  );
  assert_eq!(res.expect("spare-capacity read failed"), 5);
  assert_eq!(buf.len(), 5, "the read left the visible length wrong");
  assert_eq!(buf.as_slice(), b"omega");
  let (res, buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 5], 4096));
  assert_eq!(res.expect("second read failed"), 5);
  assert_eq!(buf.as_slice(), b"omega");
  // A read that starts past the end transferred nothing.
  let (res, buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 16], 1 << 20));
  assert_eq!(res.expect("tail read failed"), 0);
  assert!(buf.is_empty(), "an empty tail read returned bytes");

  // A range outside the kernel offset type is rejected before submission.
  let (res, _buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 4], u64::MAX));
  assert_eq!(
    res.expect_err("oversized read offset was accepted").kind(),
    io::ErrorKind::InvalidInput
  );
  let (res, _buf) = block_on(
    &driver,
    driver.file_write_at(&file, b"x".to_vec(), u64::MAX),
  );
  assert_eq!(
    res.expect_err("oversized write offset was accepted").kind(),
    io::ErrorKind::InvalidInput
  );

  // Two positional operations in flight together enter one submission batch,
  // and neither waits for the other to finish first.
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut write_out = None;
  let mut read_out = None;
  {
    let mut write_fut = pin!(driver.file_write_at(&file, b"gamma".to_vec(), 4096));
    let mut read_fut = pin!(driver.file_read_at(&file, vec![0u8; 5], 0));
    if let Poll::Ready(out) = write_fut.as_mut().poll(&mut cx) {
      write_out = Some(out);
    }
    if let Poll::Ready(out) = read_fut.as_mut().poll(&mut cx) {
      read_out = Some(out);
    }
    let deadline = Instant::now() + OP_TIMEOUT;
    while write_out.is_none() || read_out.is_none() {
      driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
      if write_out.is_none()
        && let Poll::Ready(out) = write_fut.as_mut().poll(&mut cx)
      {
        write_out = Some(out);
      }
      if read_out.is_none()
        && let Poll::Ready(out) = read_fut.as_mut().poll(&mut cx)
      {
        read_out = Some(out);
      }
      assert!(
        Instant::now() < deadline,
        "concurrent positional operations did not complete"
      );
    }
  }
  let (res, _buf) = write_out.expect("concurrent write did not complete");
  assert_eq!(res.expect("concurrent write failed"), 5);
  let (res, buf) = read_out.expect("concurrent read did not complete");
  assert_eq!(res.expect("concurrent read failed"), 5);
  assert_eq!(buf.as_slice(), b"alpha");

  let stat = block_on(&driver, driver.file_stat(&file)).expect("stat failed");
  assert!(stat.is_file && !stat.is_dir);
  assert_eq!(stat.size, 4101, "positional writes changed the length");
  block_on(&driver, driver.file_close(file)).expect("close failed");
}

/// Every durability level reaches the kernel and reports success.
#[test]
fn sync_level() {
  let _lock = fd_lock();
  let dir = TempDir::new("sync");
  let driver = new_driver(DriverCfg::new());
  let path = dir.path().join("sync.bin");
  let file = open_rw(&driver, &path);
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, vec![9u8; 8192], 0));
  assert_eq!(res.expect("write failed"), 8192);
  for mode in [SyncMode::Data, SyncMode::Barrier, SyncMode::Full] {
    block_on(&driver, driver.file_sync(&file, mode)).unwrap_or_else(|err| {
      panic!("sync {mode:?} failed: {err}");
    });
  }
  block_on(&driver, driver.file_close(file)).expect("close failed");
}

/// Truncation extends and shrinks a file on either kernel path.
#[test]
fn set_len_extends_and_shrinks() {
  let _lock = fd_lock();
  let dir = TempDir::new("setlen");
  let driver = new_driver(DriverCfg::new());
  let path = dir.path().join("setlen.bin");
  let file = open_rw(&driver, &path);
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, vec![1u8; 100], 0));
  assert_eq!(res.expect("write failed"), 100);

  block_on(&driver, driver.file_set_len(&file, 200)).expect("extend failed");
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat failed")
      .size,
    200
  );

  block_on(&driver, driver.file_set_len(&file, 10)).expect("shrink failed");
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat failed")
      .size,
    10
  );
  let (res, buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 32], 0));
  assert_eq!(res.expect("read failed"), 10);
  assert_eq!(buf.as_slice(), [1u8; 10]);

  assert_eq!(
    block_on(&driver, driver.file_set_len(&file, u64::MAX))
      .expect_err("oversized length was accepted")
      .kind(),
    io::ErrorKind::InvalidInput
  );
  block_on(&driver, driver.file_close(file)).expect("close failed");
}

/// A reservation never changes the file length and rejects an impossible range.
#[test]
fn alloc_keeps_size_and_rejects_range() {
  let _lock = fd_lock();
  let dir = TempDir::new("alloc");
  let driver = new_driver(DriverCfg::new());
  let path = dir.path().join("alloc.bin");
  let file = open_rw(&driver, &path);

  block_on(&driver, driver.file_alloc(&file, 0, DIRECT_ALIGN as u64)).expect("reservation failed");
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat failed")
      .size,
    0,
    "a kept-size reservation extended the file"
  );

  for (off, len) in [(u64::MAX, 2), (0, u64::MAX), (i64::MAX as u64 + 1, 0)] {
    assert_eq!(
      block_on(&driver, driver.file_alloc(&file, off, len))
        .expect_err("impossible reservation was accepted")
        .kind(),
      io::ErrorKind::InvalidInput
    );
  }
  block_on(&driver, driver.file_close(file)).expect("close failed");
}

/// Every advice value is accepted, including a zero and an over-wide range.
#[test]
fn advise_mode() {
  let _lock = fd_lock();
  let dir = TempDir::new("advise");
  let driver = new_driver(DriverCfg::new());
  let path = dir.path().join("advise.bin");
  let file = open_rw(&driver, &path);
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, vec![3u8; 8192], 0));
  assert_eq!(res.expect("write failed"), 8192);

  for mode in [Advise::DontNeed, Advise::Sequential, Advise::Random] {
    block_on(&driver, driver.file_advise(&file, 0, 8192, mode))
      .unwrap_or_else(|err| panic!("advise {mode:?} failed: {err}"));
    // A zero length asks about the range that starts at the offset.
    block_on(&driver, driver.file_advise(&file, 0, 0, mode))
      .unwrap_or_else(|err| panic!("zero-length advise {mode:?} failed: {err}"));
  }
  // A range longer than the kernel length field is advised in chunks rather
  // than narrowed to a wrong length.
  block_on(
    &driver,
    driver.file_advise(&file, 0, u64::from(u32::MAX) + 1, Advise::Sequential),
  )
  .expect("chunked advise failed");
  // A range whose end escapes the kernel offset field advises the tail in one
  // entry instead of looping over billions of chunks.
  block_on(
    &driver,
    driver.file_advise(&file, 0, u64::MAX, Advise::Sequential),
  )
  .expect("open-ended advise failed");
  assert_eq!(
    block_on(
      &driver,
      driver.file_advise(&file, u64::MAX, 0, Advise::Random)
    )
    .expect_err("oversized advice offset was accepted")
    .kind(),
    io::ErrorKind::InvalidInput
  );
  block_on(&driver, driver.file_close(file)).expect("close failed");
}

/// Metadata, creation, rename, removal, listing and directory flush.
#[test]
fn stat_and_dir_op() {
  let _lock = fd_lock();
  let dir = TempDir::new("dirops");
  let driver = new_driver(DriverCfg::new());
  let root = dir.path();

  let a = root.join("a");
  block_on(&driver, driver.fs_mkdir(view(&a))).expect("mkdir failed");
  assert!(
    block_on(&driver, driver.fs_stat(view(&a)))
      .expect("stat failed")
      .is_dir
  );
  let err = block_on(&driver, driver.fs_mkdir(view(&a))).expect_err("duplicate mkdir succeeded");
  assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);

  let nested = root.join("b/c/d");
  block_on(&driver, driver.fs_mkdir_all(view(&nested))).expect("mkdir_all failed");
  let nested_stat = block_on(&driver, driver.fs_stat(view(&nested))).expect("stat failed");
  assert!(nested_stat.is_dir && !nested_stat.is_file);
  // Repeating the recursive creation is a no-op.
  block_on(&driver, driver.fs_mkdir_all(view(&nested))).expect("repeated mkdir_all failed");
  // The empty path names nothing and creates nothing.
  block_on(&driver, driver.fs_mkdir_all(view(Path::new("")))).expect("empty mkdir_all failed");

  let file_path = a.join("f.bin");
  let file = open_rw(&driver, &file_path);
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, b"data".to_vec(), 0));
  assert_eq!(res.expect("write failed"), 4);
  block_on(&driver, driver.file_sync(&file, SyncMode::Full)).expect("file sync failed");
  let stat = block_on(&driver, driver.file_stat(&file)).expect("file stat failed");
  assert!(stat.is_file && !stat.is_dir);
  assert_eq!(stat.size, 4);
  assert!(stat.mtime_ns > 0, "modification time was not reported");

  // A directory entry is durable after the flush of its parent.
  block_on(&driver, driver.fs_sync_dir(view(&a))).expect("directory sync failed");

  let entry_li = block_on(&driver, driver.fs_read_dir(view(&a))).expect("read_dir failed");
  assert_eq!(entry_li.len(), 1, "listing returned the wrong entries");
  assert_eq!(entry_li[0].name_str(), Some("f.bin"));
  assert!(entry_li[0].is_file && !entry_li[0].is_dir);

  let renamed = a.join("g.bin");
  block_on(&driver, driver.fs_rename(view(&file_path), view(&renamed))).expect("rename failed");
  assert!(
    block_on(&driver, driver.fs_stat(view(&renamed)))
      .expect("stat after rename failed")
      .is_file
  );
  block_on(&driver, driver.fs_unlink(view(&renamed))).expect("unlink failed");
  assert_eq!(
    block_on(&driver, driver.fs_stat(view(&renamed)))
      .expect_err("unlinked entry still exists")
      .kind(),
    io::ErrorKind::NotFound
  );
  assert_eq!(
    block_on(&driver, driver.fs_unlink(view(&renamed)))
      .expect_err("second unlink succeeded")
      .kind(),
    io::ErrorKind::NotFound
  );

  assert!(
    block_on(&driver, driver.fs_read_dir(view(&a)))
      .expect("read_dir failed")
      .is_empty()
  );
  block_on(&driver, driver.fs_rmdir(view(&a))).expect("rmdir failed");
  assert_eq!(
    block_on(&driver, driver.fs_stat(view(&a)))
      .expect_err("removed directory still exists")
      .kind(),
    io::ErrorKind::NotFound
  );

  block_on(&driver, driver.file_close(file)).expect("close failed");
}

#[path = "fs/cancel.rs"]
mod cancel;

#[cfg(feature = "tcp")]
#[expect(
  clippy::disallowed_methods,
  reason = "the receiver drains a real connection on another thread"
)]
#[path = "fs/send_file.rs"]
mod send_file;

#[cfg(feature = "uring")]
#[path = "fs/fixed_buf.rs"]
mod fixed_buf;

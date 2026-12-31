//! Contract coverage of [`FixedBufPool`], [`FixedBuf`] and [`SpillFile`].
//!
//! The mock half exercises registration invariants, capacity enforcement,
//! cancellation lifetime, strict alignment/bounds checks and large-block
//! round-trips without touching real descriptors. The Linux half drives the
//! same types over `io_uring` with `O_DIRECT` and registered buffer slots.

use std::{
  cell::{Cell, RefCell},
  io::{self, ErrorKind},
  path::Path,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use hio_buf::{AlignedBuf, Slice, io_align};
use hio_fs::{FixedBufPool, MAX_FIXED_BUF_SLOT, SpillFile, SpillRange, create_dir_all, write};
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf, IoBufMut,
  IoDriver, IoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut, OpenOpt as DriverOpenOpt,
  PathOwned, PathView, SyncMode,
};

#[cfg(all(not(miri), target_os = "linux"))]
#[path = "support/os.rs"]
mod os_driver;
mod support;

use support::block_on_mock;

/// Mock root directory created for each test driver.
const MOCK_ROOT: &str = "/spill";

/// Registered slot address range `(start, end, slot_index)`.
type SlotRange = (u64, u64, u16);

/// Wrapper around [`MockDriver`] that implements fixed-buffer registration and
/// records open/write flags and injected faults.
struct FixedMockDriver {
  inner: Rc<MockDriver>,
  registered: Cell<bool>,
  reg_cnt: Cell<usize>,
  unreg_cnt: Cell<usize>,
  range_li: RefCell<Vec<SlotRange>>,
  last_direct: Cell<bool>,
  open_cnt: Cell<usize>,
  write_cnt: Cell<usize>,
  read_cnt: Cell<usize>,
  write_fault: Cell<usize>,
  fixed_write_hit: Cell<usize>,
  fixed_read_hit: Cell<usize>,
}

impl FixedMockDriver {
  fn new() -> Rc<Self> {
    let (inner, _wake) = MockDriver::new(&DriverCfg::new()).expect("create mock driver");
    let driver = Rc::new(Self {
      inner,
      registered: Cell::new(false),
      reg_cnt: Cell::new(0),
      unreg_cnt: Cell::new(0),
      range_li: RefCell::new(Vec::new()),
      last_direct: Cell::new(false),
      open_cnt: Cell::new(0),
      write_cnt: Cell::new(0),
      read_cnt: Cell::new(0),
      write_fault: Cell::new(0),
      fixed_write_hit: Cell::new(0),
      fixed_read_hit: Cell::new(0),
    });
    driver.inner.set_direct_io(true);
    block_on_mock(&driver.inner, create_dir_all(&*driver, MOCK_ROOT))
      .expect("create mock spill root");
    driver
  }

  fn inside_slot(&self, ptr: *const u8, len: usize) -> bool {
    if !self.registered.get() || len == 0 {
      return false;
    }
    let start = ptr.addr() as u64;
    let end = start.saturating_add(len as u64);
    self
      .range_li
      .borrow()
      .iter()
      .any(|&(lo, hi, _)| start >= lo && end <= hi)
  }

  fn take_fault(cell: &Cell<usize>) -> bool {
    let cnt = cell.get();
    if cnt == 0 {
      return false;
    }
    cell.set(cnt - 1);
    true
  }
}

impl IoDriver for FixedMockDriver {
  type Wake = MockWake;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl FsDriver for FixedMockDriver {
  type File = MockFile;

  async fn file_open(&self, path: PathView<'_>, opt: DriverOpenOpt) -> IoResult<MockFile> {
    self.open_cnt.set(self.open_cnt.get() + 1);
    self.last_direct.set(opt.direct);
    self.inner.file_open(path, opt).await
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    file: &MockFile,
    mut buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.read_cnt.set(self.read_cnt.get() + 1);
    if self.inside_slot(buf.buf_mut_ptr().cast_const(), buf.buf_cap()) {
      self.fixed_read_hit.set(self.fixed_read_hit.get() + 1);
    }
    self.inner.file_read_at(file, buf, off).await
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.write_cnt.set(self.write_cnt.get() + 1);
    if Self::take_fault(&self.write_fault) {
      return (
        Err(IoError::from(io::Error::other("injected write failure"))),
        buf,
      );
    }
    if self.inside_slot(buf.buf_ptr(), buf.buf_len()) {
      self.fixed_write_hit.set(self.fixed_write_hit.get() + 1);
    }
    self.inner.file_write_at(file, buf, off).await
  }

  async fn file_sync(&self, file: &MockFile, mode: SyncMode) -> IoResult<()> {
    self.inner.file_sync(file, mode).await
  }

  async fn file_set_len(&self, file: &MockFile, len: u64) -> IoResult<()> {
    self.inner.file_set_len(file, len).await
  }

  async fn file_alloc(&self, file: &MockFile, off: u64, len: u64) -> IoResult<()> {
    self.inner.file_alloc(file, off, len).await
  }

  async fn file_advise(&self, file: &MockFile, off: u64, len: u64, mode: Advise) -> IoResult<()> {
    self.inner.file_advise(file, off, len, mode).await
  }

  async fn file_stat(&self, file: &MockFile) -> IoResult<FileStat> {
    self.inner.file_stat(file).await
  }

  async fn file_close(&self, file: MockFile) -> IoResult<()> {
    self.inner.file_close(file).await
  }

  fn file_drop(&self, file: MockFile) {
    self.inner.file_drop(file);
  }

  async fn fs_stat(&self, path: PathView<'_>) -> IoResult<FileStat> {
    self.inner.fs_stat(path).await
  }

  async fn fs_mkdir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_mkdir(path).await
  }

  async fn fs_mkdir_all(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_mkdir_all(path).await
  }

  async fn fs_unlink(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_unlink(path).await
  }

  async fn fs_rmdir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_rmdir(path).await
  }

  async fn fs_rename(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self.inner.fs_rename(src, dst).await
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_sync_dir(path).await
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    self.inner.fs_read_dir(path).await
  }
}

impl FsExtDriver for FixedMockDriver {
  type RawHandle = u64;

  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    if self.registered.get() {
      return Err(IoError::invalid_input("already registered"));
    }
    if buf_li.is_empty() || buf_li.len() > MAX_FIXED_BUF_SLOT {
      return Err(IoError::invalid_input("bad slot count"));
    }
    if buf_li
      .iter()
      .any(|entry| entry.ptr.is_null() || entry.len == 0)
    {
      return Err(IoError::invalid_input("bad buffer entry"));
    }
    let mut range_li = self.range_li.borrow_mut();
    range_li.clear();
    for (idx, entry) in buf_li.iter().enumerate() {
      let lo = entry.ptr.addr() as u64;
      range_li.push((lo, lo.saturating_add(entry.len as u64), idx as u16));
    }
    self.registered.set(true);
    self.reg_cnt.set(self.reg_cnt.get() + 1);
    Ok(())
  }

  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    if self.registered.get() {
      self.registered.set(false);
      self.range_li.borrow_mut().clear();
      self.unreg_cnt.set(self.unreg_cnt.get() + 1);
    }
    Ok(())
  }

  unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> IoResult<Self::File> {
    // SAFETY: forwarded to `MockDriver`.
    unsafe { self.inner.file_from_raw(raw) }
  }

  async fn file_readv_at<B: IoVecBufMut>(
    &self,
    file: &Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_readv_at(file, buf, off).await
  }

  async fn file_writev_at<B: IoVecBuf>(
    &self,
    file: &Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_writev_at(file, buf, off).await
  }

  async fn file_try_lock_range(
    &self,
    file: &Self::File,
    off: u64,
    len: u64,
    exclusive: bool,
  ) -> IoResult<bool> {
    self
      .inner
      .file_try_lock_range(file, off, len, exclusive)
      .await
  }

  async fn file_unlock_range(&self, file: &Self::File, off: u64, len: u64) -> IoResult<()> {
    self.inner.file_unlock_range(file, off, len).await
  }

  async fn fs_read_link(&self, path: PathView<'_>) -> IoResult<PathOwned> {
    self.inner.fs_read_link(path).await
  }

  async fn fs_symlink(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self.inner.fs_symlink(src, dst).await
  }

  async fn fs_hard_link(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self.inner.fs_hard_link(src, dst).await
  }

  async fn fs_set_time(
    &self,
    path: PathView<'_>,
    atime_ns: Option<i64>,
    mtime_ns: Option<i64>,
  ) -> IoResult<()> {
    self.inner.fs_set_time(path, atime_ns, mtime_ns).await
  }
}

/// Generates deterministic bytes keyed by `seed` and byte index.
fn pattern(len: usize, seed: u8) -> Vec<u8> {
  (0..len)
    .map(|idx| seed.wrapping_mul(31).wrapping_add((idx % 251) as u8))
    .collect()
}

#[test]
fn fixed_buf_pool_enforces_params_and_forwards_registration_error() {
  let driver = FixedMockDriver::new();
  let align = io_align();

  for slot_cnt in [0, MAX_FIXED_BUF_SLOT + 1] {
    let err = FixedBufPool::new(Rc::clone(&driver), slot_cnt, align)
      .expect_err("invalid slot count must fail");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
  }
  for block_size in [0, align - 1, align + 1, align / 2] {
    let err = FixedBufPool::new(Rc::clone(&driver), 2, block_size)
      .expect_err("unaligned block size must fail");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
  }
  assert_eq!(driver.reg_cnt.get(), 0);

  // Plain `MockDriver` does not override `register_buf_li`, so the pool must
  // surface `Unsupported` rather than silently running unregistered.
  let (plain, _wake) = MockDriver::new(&DriverCfg::new()).expect("create plain mock");
  let err = FixedBufPool::new(plain, 2, align).expect_err("unsupported registration must fail");
  assert_eq!(err.kind(), ErrorKind::Unsupported);

  // A second live pool against the same driver fails with `InvalidInput`.
  let first = FixedBufPool::new(Rc::clone(&driver), 2, align).expect("register first pool");
  let err =
    FixedBufPool::new(Rc::clone(&driver), 1, align).expect_err("duplicate registration must fail");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  drop(first);
  assert_eq!(driver.unreg_cnt.get(), 1);
}

#[test]
fn fixed_buf_pool_enforces_capacity_and_reclaims_slots() {
  let driver = FixedMockDriver::new();
  let block_size = io_align() * 2;
  let pool = FixedBufPool::new(Rc::clone(&driver), 3, block_size).expect("register pool");
  assert_eq!(pool.slot_cnt(), 3);
  assert_eq!(pool.block_size(), block_size);
  assert_eq!(pool.free_cnt(), 3);
  assert_eq!(pool.live_cnt(), 0);
  assert!(pool.is_registered());

  let mut b0 = pool.try_acquire().expect("slot 0");
  let b1 = pool.try_acquire().expect("slot 1");
  let b2 = pool.try_acquire().expect("slot 2");
  assert_eq!(b0.slot(), 0);
  assert_eq!(b1.slot(), 1);
  assert_eq!(b2.slot(), 2);
  assert_eq!(pool.free_cnt(), 0);
  assert_eq!(pool.live_cnt(), 3);
  assert!(pool.try_acquire().is_none(), "pool cap must be enforced");

  // Mutating helper methods honor capacity bounds.
  let payload = pattern(128, 7);
  b0.copy_from(&payload).expect("copy into slot");
  assert_eq!(b0.as_slice(), payload.as_slice());
  b0.zero_pad_to(io_align()).expect("pad to align");
  assert_eq!(b0.len(), io_align());
  assert!(b0.as_slice()[128..].iter().all(|&byte| byte == 0));
  assert_eq!(
    b0.zero_pad_to(64)
      .expect_err("shrink via pad must fail")
      .kind(),
    ErrorKind::InvalidInput
  );
  assert_eq!(
    b0.zero_pad_to(block_size + 1)
      .expect_err("pad beyond cap must fail")
      .kind(),
    ErrorKind::InvalidInput
  );
  assert_eq!(
    b0.copy_from(&vec![1u8; block_size + 1])
      .expect_err("oversized copy must fail")
      .kind(),
    ErrorKind::InvalidInput
  );

  // Explicit unregister fails while any clone or borrowed slot is live.
  let clone = pool.clone();
  let err = clone
    .unregister()
    .expect_err("live handle must block unregister");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  drop(b0);
  assert_eq!(pool.free_cnt(), 1);
  assert_eq!(pool.live_cnt(), 2);
  let reused = pool.try_acquire().expect("slot 0 returned");
  assert_eq!(reused.slot(), 0);
  assert!(reused.is_empty(), "returned slot must be cleared");

  drop((b1, b2, reused));
  assert_eq!(pool.free_cnt(), 3);
  assert_eq!(pool.live_cnt(), 0);
  pool.unregister().expect("unregister idle pool");
  assert_eq!(driver.unreg_cnt.get(), 1);
}

#[test]
fn fixed_buf_pool_holds_slot_alive_across_cancelled_read() {
  let driver = FixedMockDriver::new();
  let block_size = io_align();
  let path = Path::new("/spill/cancel.bin");
  let seed = pattern(block_size, 3);
  block_on_mock(&driver.inner, write(&driver, path, &seed)).expect("seed file");

  let pool = FixedBufPool::new(Rc::clone(&driver), 1, block_size).expect("register 1-slot pool");
  let spill = block_on_mock(&driver.inner, SpillFile::open(Rc::clone(&driver), path))
    .expect("open spill file");
  let range = SpillRange {
    off: 0,
    len: block_size as u64,
  };
  let buf = pool.try_acquire().expect("take sole slot");
  {
    let mut fut = pin!(spill.read_range(range, buf));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(pool.free_cnt(), 0, "in-flight read owns the slot");
  }
  // Even after dropping the future and our pool handle, the orphaned transfer
  // keeps the slot pinned until the backend finishes reaping it.
  let pool_ref = pool.clone();
  drop(pool);
  assert_eq!(driver.unreg_cnt.get(), 0);
  driver.inner.tick();
  assert_eq!(pool_ref.free_cnt(), 1, "completed cancel releases the slot");
  assert_eq!(pool_ref.live_cnt(), 0);
  drop(pool_ref);
  assert_eq!(driver.unreg_cnt.get(), 1);
  block_on_mock(&driver.inner, spill.close()).expect("close spill file");
}

#[test]
fn spill_file_appends_and_reads_random_ranges_with_fixed_bufs() {
  let driver = FixedMockDriver::new();
  let align = io_align();
  let block_size = align * 16; // e.g., 64 KiB on 4 KiB hosts
  let pool = FixedBufPool::new(Rc::clone(&driver), 2, block_size).expect("register pool");
  let path = Path::new("/spill/partition.bin");

  let mut spill = block_on_mock(&driver.inner, SpillFile::create(Rc::clone(&driver), path))
    .expect("create spill file");
  assert!(
    driver.last_direct.get(),
    "SpillFile must open with direct(true)"
  );
  assert_eq!(driver.open_cnt.get(), 1);
  assert_eq!(spill.align(), align);
  assert!(spill.is_empty());

  // Append 5 large blocks (alternating full slot and smaller aligned Slice).
  let specs = [
    (block_size, 11u8),
    (align * 3, 23u8),
    (block_size, 37u8),
    (align, 53u8),
    (align * 8, 71u8),
  ];
  let mut expected = Vec::new();
  let mut range_li = Vec::new();

  for (len, seed) in specs {
    let data = pattern(len, seed);
    let mut buf = pool.try_acquire().expect("borrow fixed buf");
    buf.copy_from(&data).expect("fill fixed buf");
    let (res, buf) = if len == block_size {
      block_on_mock(&driver.inner, spill.append(buf))
    } else {
      let view = Slice::new(buf, 0, len).expect("slice aligned prefix");
      let (res, view) = block_on_mock(&driver.inner, spill.append(view));
      (res, view.into_inner())
    };
    let range = res.expect("append aligned block");
    assert_eq!(range.len, len as u64);
    range_li.push(range);
    expected.push(data);
    drop(buf);
  }
  assert_eq!(driver.open_cnt.get(), 1, "no repeated open during appends");
  assert!(driver.fixed_write_hit.get() >= specs.len());
  assert_eq!(
    spill.len(),
    specs.iter().map(|&(l, _)| l as u64).sum::<u64>()
  );

  // Read back in scrambled order into borrowed FixedBuf slots.
  let order = [3usize, 0, 4, 1, 2];
  for idx in order {
    let buf = pool.try_acquire().expect("borrow read slot");
    let (res, buf) = block_on_mock(&driver.inner, spill.read_range(range_li[idx], buf));
    res.expect("read spill range");
    assert_eq!(buf.len(), expected[idx].len());
    assert_eq!(buf.as_slice(), expected[idx].as_slice());
  }
  assert_eq!(driver.open_cnt.get(), 1, "no repeated open during reads");
  assert!(driver.fixed_read_hit.get() >= order.len());

  // Reopen existing spill file and verify length and random read still match.
  block_on_mock(&driver.inner, spill.close()).expect("close spill file");
  let reopened = block_on_mock(&driver.inner, SpillFile::open(Rc::clone(&driver), path))
    .expect("reopen spill file");
  assert_eq!(reopened.len(), range_li.last().expect("last range").end());
  let buf = pool.try_acquire().expect("borrow reopen read slot");
  let (res, buf) = block_on_mock(&driver.inner, reopened.read_range(range_li[2], buf));
  res.expect("read from reopened file");
  assert_eq!(buf.as_slice(), expected[2].as_slice());
  block_on_mock(&driver.inner, reopened.close()).expect("close reopened file");
}

#[test]
fn spill_file_rejects_unaligned_and_out_of_bounds_requests() {
  let driver = FixedMockDriver::new();
  let align = io_align();
  let path = Path::new("/spill/validate.bin");

  // Invalid alignments are rejected before opening.
  for bad_align in [0, 1, align / 2, align + align / 2] {
    let err = block_on_mock(
      &driver.inner,
      SpillFile::create_with_align(Rc::clone(&driver), path, bad_align),
    )
    .expect_err("invalid align must fail");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
  }
  assert_eq!(driver.open_cnt.get(), 0);

  let mut spill = block_on_mock(&driver.inner, SpillFile::create(Rc::clone(&driver), path))
    .expect("create spill file");
  let writes_before = driver.write_cnt.get();
  let reads_before = driver.read_cnt.get();

  // Empty buffer append fails.
  let empty = AlignedBuf::with_cap(align);
  let (res, _) = block_on_mock(&driver.inner, spill.append(empty));
  assert_eq!(
    res.expect_err("empty append must fail").kind(),
    ErrorKind::InvalidInput
  );

  // Unaligned length append fails.
  let mut unaligned_len = AlignedBuf::with_cap(align);
  // SAFETY: initialized by zeroing the requested prefix.
  unsafe {
    unaligned_len.as_mut_ptr().write_bytes(0xab, align - 1);
    unaligned_len.set_len(align - 1);
  }
  let (res, _) = block_on_mock(&driver.inner, spill.append(unaligned_len));
  assert_eq!(
    res.expect_err("unaligned length append must fail").kind(),
    ErrorKind::InvalidInput
  );

  // Unaligned buffer address append fails.
  let mut base = AlignedBuf::with_zeroed(align * 2);
  let unaligned_ptr = Slice::new(base, 1, 1 + align).expect("slice unaligned addr");
  let (res, view) = block_on_mock(&driver.inner, spill.append(unaligned_ptr));
  assert_eq!(
    res.expect_err("unaligned address append must fail").kind(),
    ErrorKind::InvalidInput
  );
  base = view.into_inner();
  assert_eq!(
    driver.write_cnt.get(),
    writes_before,
    "no write may be issued"
  );

  // Commit one valid aligned block.
  let ok_slice = Slice::new(base, 0, align).expect("valid aligned slice");
  let (res, _) = block_on_mock(&driver.inner, spill.append(ok_slice));
  let valid = res.expect("valid append");
  assert_eq!(
    valid,
    SpillRange {
      off: 0,
      len: align as u64
    }
  );

  // Failed write leaves logical length unchanged.
  driver.write_fault.set(1);
  let (res, _) = block_on_mock(&driver.inner, spill.append(AlignedBuf::with_zeroed(align)));
  assert!(res.is_err());
  assert_eq!(
    spill.len(),
    align as u64,
    "failed append must not advance len"
  );

  // Read validation: empty, unaligned offset, unaligned len, out of bounds,
  // offset overflow, buffer too small, unaligned destination address.
  let bad_range_li = [
    SpillRange { off: 0, len: 0 },
    SpillRange {
      off: 1,
      len: align as u64,
    },
    SpillRange {
      off: 0,
      len: align as u64 - 1,
    },
    SpillRange {
      off: align as u64,
      len: align as u64,
    },
    SpillRange {
      off: u64::MAX - align as u64 + 1,
      len: align as u64,
    },
  ];
  for bad in bad_range_li {
    let dst = AlignedBuf::with_cap(align * 2);
    let (res, _) = block_on_mock(&driver.inner, spill.read_range(bad, dst));
    assert_eq!(
      res.expect_err("bad read range must fail").kind(),
      ErrorKind::InvalidInput,
      "range {bad:?} should fail"
    );
  }
  let tiny = AlignedBuf::with_cap(align / 2);
  let (res, _) = block_on_mock(&driver.inner, spill.read_range(valid, tiny));
  assert_eq!(
    res.expect_err("tiny destination must fail").kind(),
    ErrorKind::InvalidInput
  );
  let unaligned_dst =
    Slice::new_mut(AlignedBuf::with_zeroed(align * 2), 1, 1 + align).expect("slice unaligned dst");
  let (res, _) = block_on_mock(&driver.inner, spill.read_range(valid, unaligned_dst));
  assert_eq!(
    res.expect_err("unaligned destination must fail").kind(),
    ErrorKind::InvalidInput
  );
  assert_eq!(driver.read_cnt.get(), reads_before, "no read may be issued");

  // Unaligned existing file size is rejected on open.
  block_on_mock(&driver.inner, spill.close()).expect("close spill file");
  let bad_path = Path::new("/spill/bad_size.bin");
  block_on_mock(&driver.inner, write(&driver, bad_path, &[0u8; 13])).expect("seed bad file");
  let err = block_on_mock(&driver.inner, SpillFile::open(Rc::clone(&driver), bad_path))
    .expect_err("unaligned existing file must fail");
  assert_eq!(err.kind(), ErrorKind::InvalidData);
}

#[cfg(all(not(miri), target_os = "linux"))]
mod linux_uring {
  use std::{
    env, fs,
    path::{Path, PathBuf},
    process,
    rc::Rc,
  };

  use hio_buf::{Slice, io_align};
  use hio_fs::{FixedBufPool, SpillFile};
  use hio_linux::{LinuxBackend, LinuxDriver};
  use hio_trait::{DriverCfg, ErrorKind};

  use super::{os_driver::block_on_os, pattern};

  /// Tree removed when the test that owns it ends.
  struct TempDir {
    path: PathBuf,
  }

  impl TempDir {
    fn new(tag: &str) -> Self {
      let path = env::temp_dir().join(format!("hio_fs_spill_{tag}_{}", process::id()));
      let _ = fs::remove_dir_all(&path);
      fs::create_dir_all(&path).expect("create temp dir");
      Self { path }
    }

    fn path(&self) -> &Path {
      &self.path
    }
  }

  impl Drop for TempDir {
    fn drop(&mut self) {
      let _ = fs::remove_dir_all(&self.path);
    }
  }

  #[test]
  fn real_uring_fixed_buf_pool_and_direct_spill_roundtrip() {
    let Ok((driver, _wake)) = LinuxDriver::with_backend(&DriverCfg::new(), LinuxBackend::IoUring)
    else {
      return;
    };
    let align = io_align();
    let block_size = align * 16;
    let pool = FixedBufPool::new(Rc::clone(&driver), 2, block_size).expect("register fixed pool");
    let dir = TempDir::new("uring_direct");
    let path = dir.path().join("spill.bin");

    let mut spill = match block_on_os(&driver, SpillFile::create(Rc::clone(&driver), &path)) {
      Ok(file) => file,
      Err(err) => {
        // Some tmpfs/overlay mounts reject O_DIRECT; never fall back silently.
        assert!(
          matches!(err.kind(), ErrorKind::InvalidInput | ErrorKind::Unsupported),
          "unexpected O_DIRECT open failure: {err}"
        );
        return;
      }
    };

    let specs = [
      (block_size, 5u8),
      (align * 4, 19u8),
      (block_size, 41u8),
      (align, 83u8),
    ];
    let mut range_li = Vec::new();
    let mut data_li = Vec::new();
    for (len, seed) in specs {
      let bytes = pattern(len, seed);
      let mut buf = pool.try_acquire().expect("acquire fixed slot");
      buf.copy_from(&bytes).expect("fill fixed slot");
      let (res, buf) = if len == block_size {
        block_on_os(&driver, spill.append(buf))
      } else {
        let view = Slice::new(buf, 0, len).expect("slice aligned prefix");
        let (res, view) = block_on_os(&driver, spill.append(view));
        (res, view.into_inner())
      };
      let range = res.expect("append direct spill block");
      range_li.push(range);
      data_li.push(bytes);
      drop(buf);
    }

    for idx in [2usize, 0, 3, 1] {
      let buf = pool.try_acquire().expect("acquire read slot");
      let (res, buf) = block_on_os(&driver, spill.read_range(range_li[idx], buf));
      res.expect("read direct spill range");
      assert_eq!(buf.as_slice(), data_li[idx].as_slice());
    }

    block_on_os(&driver, spill.close()).expect("close direct spill file");
    assert_eq!(pool.free_cnt(), 2);
    pool.unregister().expect("unregister fixed pool");
  }
}

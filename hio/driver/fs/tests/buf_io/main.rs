//! Contract coverage of the sector-aligned direct writer, the pooled buffered
//! streams and the zero-copy file transfer.
//!
//! The mock half runs under Miri: every future is driven by a small single-core
//! loop over the simulated clock, so no descriptor and no socket is real. The
//! operating-system half runs the same scenarios against a real volume and a
//! loopback stream, and is skipped when Miri is the runner.

use std::{
  cell::Cell,
  future::Future,
  io::{self, ErrorKind},
  mem::MaybeUninit,
  path::Path,
  pin::{Pin, pin},
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use hio_buf::{BufPool, SizeClass, Slice, io_align};
use hio_fs::{
  DirectBufWriter, File, FileBufReader, FileBufWriter, FlushMode, OpenOpt, send_file,
  send_file_fallback, write as write_file,
};
use hio_mock::{ChaosCfg, MockDriver, MockFile, MockSock, MockWake};
use hio_trait::{
  Advise, AsDriverSock, AsyncWriteRent, BufResult, DirEntry, DriverCfg, FileStat, FsDriver, IoBuf,
  IoBufMut, IoDriver, IoError, IoResult, NetDriver, OpenOpt as DriverOpenOpt, PathView, SetLen,
  Shutdown, SyncMode, TcpDriver,
};

#[cfg(all(
  not(miri),
  any(target_os = "macos", target_os = "linux", target_os = "windows")
))]
#[path = "../support/os.rs"]
mod os_driver;
#[path = "../support/mod.rs"]
mod support;

use support::block_on_mock;

/// Directory the mock tests hang their trees under.
const MOCK_ROOT: &str = "/w";

/// Length of the first odd chunk.
const CHUNK_A: usize = 13;

/// Length of the second odd chunk.
const CHUNK_B: usize = 317;

/// Length of the third odd chunk, which crosses one sector boundary.
const CHUNK_C: usize = 5000;

/// Byte the first odd chunk is filled with.
const FILL_A: u8 = 0x11;

/// Byte the second odd chunk is filled with.
const FILL_B: u8 = 0x22;

/// Byte the third odd chunk is filled with.
const FILL_C: u8 = 0x33;

/// Byte the pre-existing sector is filled with.
const FILL_STORED: u8 = 0xaa;

/// Bytes staged or transferred by the pooled stream tests.
const STREAM_LEN: usize = 100 * 1024;

/// Creates one calm mock driver with its wake handle and its root directory.
fn new_driver() -> (Rc<MockDriver>, MockWake) {
  let (driver, wake) = MockDriver::new(&DriverCfg::new()).expect("create the mock driver");
  block_on_mock(&driver, hio_fs::create_dir_all(&*driver, MOCK_ROOT))
    .expect("create the mock root");
  (driver, wake)
}

/// Creates one calm mock driver whose stream pipe holds the whole test payload.
///
/// The copy tests fill the socket before the peer is drained, which a default
/// 64 KiB high-water mark rejects as a full window.
fn new_wide_pipe_driver() -> (Rc<MockDriver>, MockWake) {
  let (driver, wake) = MockDriver::with_chaos(
    &DriverCfg::new(),
    ChaosCfg::default().with_pipe_cap(STREAM_LEN * 2),
  )
  .expect("create the mock driver");
  block_on_mock(&driver, hio_fs::create_dir_all(&*driver, MOCK_ROOT))
    .expect("create the mock root");
  (driver, wake)
}

/// Polls `fut` once and reports whether it completed.
fn poll_once<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  let mut cx = Context::from_waker(Waker::noop());
  fut.poll(&mut cx)
}

/// Opens `path` for reading and writing, creating and truncating it.
fn open_rw(driver: &Rc<MockDriver>, path: &Path, direct: bool) -> File<MockDriver> {
  block_on_mock(
    driver,
    OpenOpt::new(Rc::clone(driver))
      .read(true)
      .write(true)
      .create(true)
      .truncate(true)
      .direct(direct)
      .open(path),
  )
  .expect("open the file")
}

/// Message carried by every injected transfer fault.
const TXT_INJECTED: &str = "injected transfer fault";

/// Mock driver wrapper that injects one deterministic transfer fault.
struct FaultDriver {
  /// Wrapped mock driver.
  inner: Rc<MockDriver>,
  /// Upcoming reads that fail with a plain error.
  read_fault: Cell<usize>,
  /// Upcoming reads that fail with [`ErrorKind::Interrupted`].
  read_interrupt: Cell<usize>,
  /// Bytes one read may deliver; zero keeps the full span.
  read_short: Cell<usize>,
  /// Whether a read leaves the whole block visible after a short completion.
  read_padded: Cell<usize>,
  /// Upcoming writes that fail with a plain error.
  write_fault: Cell<usize>,
  /// Upcoming writes that fail with [`ErrorKind::Interrupted`].
  write_interrupt: Cell<usize>,
  /// Bytes one write may accept; zero keeps the full span.
  write_short: Cell<usize>,
  /// Upcoming truncations that fail with a plain error.
  set_len_fault: Cell<usize>,
  /// Upcoming syncs that fail with a plain error.
  sync_fault: Cell<usize>,
  /// Reads issued so far.
  read_cnt: Cell<usize>,
  /// Writes issued so far.
  write_cnt: Cell<usize>,
  /// Syncs issued so far.
  sync_cnt: Cell<usize>,
}

impl FaultDriver {
  /// Creates one calm wrapper around a fresh mock driver.
  fn new() -> Rc<Self> {
    let (inner, _wake) = MockDriver::new(&DriverCfg::new()).expect("create the mock driver");
    Rc::new(Self {
      inner,
      read_fault: Cell::new(0),
      read_interrupt: Cell::new(0),
      read_short: Cell::new(0),
      read_padded: Cell::new(0),
      write_fault: Cell::new(0),
      write_interrupt: Cell::new(0),
      write_short: Cell::new(0),
      set_len_fault: Cell::new(0),
      sync_fault: Cell::new(0),
      read_cnt: Cell::new(0),
      write_cnt: Cell::new(0),
      sync_cnt: Cell::new(0),
    })
  }

  /// Consumes one pending fault from `cell`.
  fn take_one(&self, cell: &Cell<usize>) -> bool {
    let cnt = cell.get();
    if cnt == 0 {
      return false;
    }
    cell.set(cnt - 1);
    true
  }
}

impl IoDriver for FaultDriver {
  type Wake = MockWake;

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn local_wake(&self) -> MockWake {
    self.inner.local_wake()
  }
}

impl FsDriver for FaultDriver {
  type File = MockFile;

  async fn file_open(&self, path: PathView<'_>, opt: DriverOpenOpt) -> IoResult<MockFile> {
    self.inner.file_open(path, opt).await
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.read_cnt.set(self.read_cnt.get() + 1);
    if self.take_one(&self.read_fault) {
      return (Err(IoError::from(io::Error::other(TXT_INJECTED))), buf);
    }
    if self.take_one(&self.read_interrupt) {
      return (
        Err(IoError::from(io::Error::new(
          ErrorKind::Interrupted,
          TXT_INJECTED,
        ))),
        buf,
      );
    }
    let short = self.read_short.get();
    let padded = self.read_padded.get();
    let (res, mut back) = if short > 0 && short < buf.buf_cap() {
      let view =
        Slice::new_mut(buf, 0, short).expect("an injected short read stays inside the buffer");
      let (res, back) = self.inner.file_read_at(file, view, off).await;
      (res, back.into_inner())
    } else {
      self.inner.file_read_at(file, buf, off).await
    };
    if padded > 0
      && let Ok(cnt) = &res
    {
      // A buffer type that cannot express a shorter prefix, such as a boxed
      // array, leaves the whole capacity visible after a short completion. The
      // unused tail is zeroed first, so this driver publishes no uninitialized
      // byte either.
      let cap = back.buf_cap();
      // SAFETY: only the tail above `cnt` is overwritten with initialized
      // zeroes.
      unsafe { back.as_uninit()[*cnt..].fill(MaybeUninit::new(0)) };
      // SAFETY: every byte of the block is initialized after the fill above.
      unsafe { SetLen::set_len(&mut back, cap) };
    }
    (res, back)
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.write_cnt.set(self.write_cnt.get() + 1);
    if self.take_one(&self.write_fault) {
      return (Err(IoError::from(io::Error::other(TXT_INJECTED))), buf);
    }
    if self.take_one(&self.write_interrupt) {
      return (
        Err(IoError::from(io::Error::new(
          ErrorKind::Interrupted,
          TXT_INJECTED,
        ))),
        buf,
      );
    }
    let short = self.write_short.replace(0);
    if short > 0 && short < buf.buf_len() {
      let view =
        Slice::new(buf, 0, short).expect("an injected short write stays inside the buffer");
      let (res, back) = self.inner.file_write_at(file, view, off).await;
      return (res, back.into_inner());
    }
    self.inner.file_write_at(file, buf, off).await
  }

  async fn file_sync(&self, file: &MockFile, mode: SyncMode) -> IoResult<()> {
    self.sync_cnt.set(self.sync_cnt.get() + 1);
    if self.take_one(&self.sync_fault) {
      return Err(IoError::from(io::Error::other(TXT_INJECTED)));
    }
    self.inner.file_sync(file, mode).await
  }

  async fn file_set_len(&self, file: &MockFile, len: u64) -> IoResult<()> {
    if self.take_one(&self.set_len_fault) {
      return Err(IoError::from(io::Error::other(TXT_INJECTED)));
    }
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
    // Forward the synchronous release so a dropped wrapper does not leak the
    // mock handle owned by the wrapped driver.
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

/// Creates one calm fault-injecting driver with its root directory.
fn new_fault_driver() -> Rc<FaultDriver> {
  let driver = FaultDriver::new();
  block_on_fault(&driver, hio_fs::create_dir_all(&*driver, MOCK_ROOT))
    .expect("create the mock root");
  driver
}

/// Drives `fut` to completion over the wrapped mock driver.
fn block_on_fault<F: Future>(driver: &FaultDriver, fut: F) -> F::Output {
  block_on_mock(&driver.inner, fut)
}

/// Opens `path` for reading and writing under the fault-injecting driver.
fn open_rw_fault(driver: &Rc<FaultDriver>, path: &Path, direct: bool) -> File<FaultDriver> {
  block_on_fault(
    driver,
    OpenOpt::new(Rc::clone(driver))
      .read(true)
      .write(true)
      .create(true)
      .truncate(true)
      .direct(direct)
      .open(path),
  )
  .expect("open the file")
}

/// Payload produced by the odd-chunk tests.
fn odd_payload() -> Vec<u8> {
  let mut body = vec![FILL_A; CHUNK_A];
  body.extend_from_slice(&[FILL_B; CHUNK_B]);
  body.extend_from_slice(&[FILL_C; CHUNK_C]);
  body
}

/// Stream endpoint that offers only the sequential sink half of its driver.
struct SockWrite<'a> {
  /// Driver that owns the handle.
  driver: &'a MockDriver,
  /// Connected handle.
  sock: MockSock,
}

impl AsyncWriteRent for SockWrite<'_> {
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    self.driver.tcp_send(&self.sock, buf).await
  }

  async fn flush(&mut self) -> IoResult<()> {
    Ok(())
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    self.driver.tcp_shutdown(&self.sock, Shutdown::Write).await
  }
}

/// Socket wrapper that hands its driver and handle to [`send_file`].
struct SockBridge<D: NetDriver> {
  /// Driver that owns the handle.
  driver: Rc<D>,
  /// Connected handle.
  sock: D::Sock,
}

impl<D: NetDriver> AsDriverSock<D> for SockBridge<D> {
  #[inline]
  fn driver(&self) -> &Rc<D> {
    &self.driver
  }

  #[inline]
  fn driver_sock(&self) -> &D::Sock {
    &self.sock
  }
}

mod direct;
mod fault;
mod pooled;
mod send_file;

#[cfg(all(
  not(miri),
  any(target_os = "macos", target_os = "linux", target_os = "windows")
))]
mod os;

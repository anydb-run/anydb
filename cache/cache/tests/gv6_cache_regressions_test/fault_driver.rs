//! Fault-injecting `FsExtDriver` and region inspection helpers for `gv6_cache_regressions_test`.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{io::Error as IoError, rc::Rc};

use hio_cache::{REGION_HDR_LEN, REGION_MAGIC};
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, Clock, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError as HioIoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut,
  OpenOpt as DriverOpenOpt, PathOwned, PathView, SyncMode,
};

use crate::harness::IoGate;

pub(super) struct FaultFsDriver {
  inner: Rc<MockDriver>,
  pub(super) read_cnt: Cell<usize>,
  pub(super) write_fault: Cell<usize>,
  pub(super) rename_fault: Cell<usize>,
  pub(super) rename_gate: Rc<RefCell<IoGate>>,
}

impl FaultFsDriver {
  pub(super) fn new() -> Self {
    let (inner, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
    Self {
      inner,
      read_cnt: Cell::new(0),
      write_fault: Cell::new(0),
      rename_fault: Cell::new(0),
      rename_gate: IoGate::open(),
    }
  }
}

struct GateWait<'a> {
  gate: &'a Rc<RefCell<IoGate>>,
  counted: bool,
}

impl Future for GateWait<'_> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut notify_enter: Option<Waker> = None;
    let res = {
      let mut g = self.gate.borrow_mut();
      if !self.counted {
        g.entered += 1;
        self.counted = true;
        notify_enter = g.on_enter.take();
      }
      match g.permits {
        None => Poll::Ready(()),
        Some(n) if n > 0 => {
          g.permits = Some(n - 1);
          Poll::Ready(())
        }
        Some(_) => {
          g.wakers.push(cx.waker().clone());
          Poll::Pending
        }
      }
    };
    if let Some(w) = notify_enter {
      w.wake();
    }
    res
  }
}

impl Clock for FaultFsDriver {
  fn now_ns(&self) -> u64 {
    self.inner.now_ns()
  }
}

impl IoDriver for FaultFsDriver {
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

impl FsDriver for FaultFsDriver {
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
    self.inner.file_read_at(file, buf, off).await
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let fault = self.write_fault.get();
    if fault > 0 {
      self.write_fault.set(fault - 1);
      return (
        Err(HioIoError::from(IoError::other("injected write fault"))),
        buf,
      );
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
    if self.rename_gate.borrow().permits.is_some() {
      GateWait {
        gate: &self.rename_gate,
        counted: false,
      }
      .await;
    }
    let fault = self.rename_fault.get();
    if fault > 0 {
      self.rename_fault.set(fault - 1);
      return Err(HioIoError::from(IoError::other("injected rename fault")));
    }
    self.inner.fs_rename(src, dst).await
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_sync_dir(path).await
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    self.inner.fs_read_dir(path).await
  }
}

impl FsExtDriver for FaultFsDriver {
  type RawHandle = u64;

  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    // SAFETY: delegated to `MockDriver`.
    unsafe { self.inner.register_buf_li(buf_li) }
  }

  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    // SAFETY: delegated to `MockDriver`.
    unsafe { self.inner.unregister_buf_li() }
  }

  unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> IoResult<MockFile> {
    // SAFETY: delegated to `MockDriver`.
    unsafe { self.inner.file_from_raw(raw) }
  }

  async fn file_readv_at<B: IoVecBufMut>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_readv_at(file, buf, off).await
  }

  async fn file_writev_at<B: IoVecBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_writev_at(file, buf, off).await
  }

  async fn file_try_lock_range(
    &self,
    file: &MockFile,
    off: u64,
    len: u64,
    exclusive: bool,
  ) -> IoResult<bool> {
    self
      .inner
      .file_try_lock_range(file, off, len, exclusive)
      .await
  }

  async fn file_unlock_range(&self, file: &MockFile, off: u64, len: u64) -> IoResult<()> {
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

pub(super) async fn read_region_epoch_from_disk(driver: &FaultFsDriver, path: &str) -> u64 {
  let mut out = [0_u8; REGION_HDR_LEN];
  let f = driver
    .file_open(
      PathView::new(path.as_bytes()),
      DriverOpenOpt {
        read: true,
        ..DriverOpenOpt::new()
      },
    )
    .await
    .expect("open region");
  let (res, buf) = driver.file_read_at(&f, vec![0_u8; out.len()], 0).await;
  res.expect("read hdr");
  let n = out.len();
  out.copy_from_slice(&buf[..n]);
  driver.file_close(f).await.expect("close");
  assert_eq!(&out[0..4], &REGION_MAGIC);
  u64::from_le_bytes(out[12..20].try_into().expect("epoch bytes"))
}

pub(super) async fn truncate_region_file(driver: &FaultFsDriver, path: &str, new_len: u64) {
  let f = driver
    .file_open(
      PathView::new(path.as_bytes()),
      DriverOpenOpt {
        read: true,
        write: true,
        ..DriverOpenOpt::new()
      },
    )
    .await
    .expect("open region for resize");
  driver.file_set_len(&f, new_len).await.expect("set_len");
  driver.file_close(f).await.expect("close");
}

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  mem::take,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  io::{Error as IoError, ErrorKind as IoErrorKind},
  rc::Rc,
  time::Duration,
};

use hio_cache::RangeLoader;
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, Clock, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError as HioIoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut,
  OpenOpt as DriverOpenOpt, PathOwned, PathView, SyncMode,
};

use crate::common::{GateState, GateWait};

pub const MAX_FIXED_SLOTS: usize = 64;

pub struct IoGate {
  pub permits: Option<usize>,
  pub entered: usize,
  pub wakers: Vec<Waker>,
  pub on_enter: Option<Waker>,
}

impl IoGate {
  pub fn open() -> Rc<RefCell<Self>> {
    Rc::new(RefCell::new(Self {
      permits: None,
      entered: 0,
      wakers: Vec::new(),
      on_enter: None,
    }))
  }

  pub fn set_permits(gate: &Rc<RefCell<Self>>, permits: Option<usize>) {
    let wakers = {
      let mut g = gate.borrow_mut();
      g.permits = permits;
      take(&mut g.wakers)
    };
    for w in wakers {
      w.wake();
    }
  }

  pub async fn wait_entered(gate: &Rc<RefCell<Self>>, target: usize) {
    poll_fn(|cx| {
      let mut g = gate.borrow_mut();
      if g.entered >= target {
        Poll::Ready(())
      } else {
        g.on_enter = Some(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }
}

pub struct IoGateFut {
  gate: Rc<RefCell<IoGate>>,
  counted: bool,
}

impl Future for IoGateFut {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let this = self.as_mut().get_mut();
    let gate = Rc::clone(&this.gate);
    let mut notify_enter = None;
    let res = {
      let mut g = gate.borrow_mut();
      if !this.counted {
        g.entered += 1;
        this.counted = true;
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

pub struct FixedMockDriver {
  inner: Rc<MockDriver>,
  registered: Cell<bool>,
  pub read_cnt: Cell<usize>,
  pub write_cnt: Cell<usize>,
  pub read_fault: Cell<usize>,
  pub write_fault: Cell<usize>,
  pub read_gate: Rc<RefCell<IoGate>>,
  pub write_gate: Rc<RefCell<IoGate>>,
}

impl FixedMockDriver {
  pub fn new() -> Self {
    let (inner, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
    Self {
      inner,
      registered: Cell::new(false),
      read_cnt: Cell::new(0),
      write_cnt: Cell::new(0),
      read_fault: Cell::new(0),
      write_fault: Cell::new(0),
      read_gate: IoGate::open(),
      write_gate: IoGate::open(),
    }
  }
}

impl Clock for FixedMockDriver {
  fn now_ns(&self) -> u64 {
    self.inner.now_ns()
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
    self.inner.file_open(path, opt).await
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.read_cnt.set(self.read_cnt.get() + 1);
    if self.read_gate.borrow().permits.is_some() {
      IoGateFut {
        gate: Rc::clone(&self.read_gate),
        counted: false,
      }
      .await;
    }
    let fault = self.read_fault.get();
    if fault > 0 {
      self.read_fault.set(fault - 1);
      return (
        Err(HioIoError::from(IoError::other("injected read failure"))),
        buf,
      );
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
    if self.write_gate.borrow().permits.is_some() {
      IoGateFut {
        gate: Rc::clone(&self.write_gate),
        counted: false,
      }
      .await;
    }
    let fault = self.write_fault.get();
    if fault > 0 {
      self.write_fault.set(fault - 1);
      return (
        Err(HioIoError::from(IoError::other("injected write failure"))),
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
    if self.registered.get() || buf_li.is_empty() || buf_li.len() > MAX_FIXED_SLOTS {
      return Err(HioIoError::from(IoError::new(
        IoErrorKind::InvalidInput,
        "bad register",
      )));
    }
    self.registered.set(true);
    Ok(())
  }

  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    self.registered.set(false);
    Ok(())
  }

  unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> IoResult<MockFile> {
    // SAFETY: delegated to inner `MockDriver`.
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

#[derive(Clone)]
pub struct GatedLoader {
  pub calls: Rc<Cell<usize>>,
  gate: Rc<RefCell<GateState>>,
  val_len: usize,
}

impl GatedLoader {
  pub fn new(open: bool, val_len: usize) -> Self {
    Self {
      calls: Rc::new(Cell::new(0)),
      gate: GateState::new(open),
      val_len,
    }
  }

  pub fn open(&self) {
    GateState::open_all(&self.gate);
  }
}

impl RangeLoader for GatedLoader {
  type Err = IoError;

  async fn range_read(&self, _key: &[u8], off: u64, len: usize) -> Result<Vec<u8>, Self::Err> {
    self.calls.set(self.calls.get() + 1);
    GateWait {
      state: Rc::clone(&self.gate),
    }
    .await;
    Ok(vec![(off & 0xFF) as u8; len.max(self.val_len)])
  }
}

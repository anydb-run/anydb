//! Integration tests for `LR2_31` (truncated region files shorter than one aligned sector)
//! and `LR2_42` (K6: retaining `unconfirmed_direct` across rotation and recording cancelled
//! stage flushes so subsequent `remove` prevents resurrection on reopen).

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  mem::take,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{path::Path, rc::Rc};

use hio_buf::io_align;
use hio_cache::{DiskCacheErr, RecoverMode, RegionCache, RegionCfg};
use hio_exec::{Executor, spawn_local};
use hio_fs::OpenOpt;
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, Clock, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut, OpenOpt as DriverOpenOpt,
  PathOwned, PathView, SyncMode,
};

type TestRes = Result<(), String>;

struct IoGate {
  permits: Option<usize>,
  entered: usize,
  wakers: Vec<Waker>,
  on_enter: Option<Waker>,
}

impl IoGate {
  fn open() -> Rc<RefCell<Self>> {
    Rc::new(RefCell::new(Self {
      permits: None,
      entered: 0,
      wakers: Vec::new(),
      on_enter: None,
    }))
  }

  fn set_permits(gate: &Rc<RefCell<Self>>, permits: Option<usize>) {
    let wakers = {
      let mut g = gate.borrow_mut();
      g.permits = permits;
      take(&mut g.wakers)
    };
    for w in wakers {
      w.wake();
    }
  }

  async fn wait_entered(gate: &Rc<RefCell<Self>>, target: usize) {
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

struct IoGateFut {
  gate: Rc<RefCell<IoGate>>,
  counted: bool,
}

impl IoGateFut {
  fn new(gate: Rc<RefCell<IoGate>>) -> Self {
    Self {
      gate,
      counted: false,
    }
  }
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

struct CancelPersistDriver {
  inner: Rc<MockDriver>,
  persist_before_gate: Cell<bool>,
  write_gate: Rc<RefCell<IoGate>>,
}

impl CancelPersistDriver {
  fn new() -> Result<Self, String> {
    let (inner, _wake) =
      MockDriver::new(&DriverCfg::new()).map_err(|err| format!("mock driver init: {err}"))?;
    Ok(Self {
      inner,
      persist_before_gate: Cell::new(false),
      write_gate: IoGate::open(),
    })
  }
}

impl Clock for CancelPersistDriver {
  fn now_ns(&self) -> u64 {
    self.inner.now_ns()
  }
}

impl IoDriver for CancelPersistDriver {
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

impl FsDriver for CancelPersistDriver {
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
    self.inner.file_read_at(file, buf, off).await
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    if self.persist_before_gate.get() {
      // Commit bytes before gating so cancelling the caller simulates DMA landing on disk.
      let (res, buf) = self.inner.file_write_at(file, buf, off).await;
      if self.write_gate.borrow().permits.is_some() {
        IoGateFut::new(Rc::clone(&self.write_gate)).await;
      }
      return (res, buf);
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

impl FsExtDriver for CancelPersistDriver {
  type RawHandle = u64;

  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    // SAFETY: delegated to inner `MockDriver`.
    unsafe { self.inner.register_buf_li(buf_li) }
  }

  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    // SAFETY: delegated to inner `MockDriver`.
    unsafe { self.inner.unregister_buf_li() }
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

fn run_mock<F, Fut>(f: F)
where
  F: FnOnce(Rc<MockDriver>) -> Fut,
  Fut: Future<Output = TestRes>,
{
  let res: TestRes = match MockDriver::new(&DriverCfg::new()) {
    Err(err) => Err(format!("mock driver init failed: {err}")),
    Ok((driver, _wake)) => {
      let exec = Executor::with_driver_clock(Rc::clone(&driver));
      exec.block_on(hio_exec::cold_pin(|| f(driver)))
    }
  };
  assert_eq!(res, Ok(()));
}

fn run_gate<F, Fut>(f: F)
where
  F: FnOnce(Rc<CancelPersistDriver>) -> Fut,
  Fut: Future<Output = TestRes>,
{
  let res: TestRes = match CancelPersistDriver::new() {
    Err(err) => Err(err),
    Ok(driver) => {
      let driver = Rc::new(driver);
      let exec = Executor::with_driver_clock(Rc::clone(&driver));
      exec.block_on(hio_exec::cold_pin(|| f(driver)))
    }
  };
  assert_eq!(res, Ok(()));
}

async fn truncate_region(driver: &Rc<MockDriver>, path: &Path, len: u64) -> TestRes {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .write(true)
    .open(path)
    .await
    .map_err(|err| format!("open region for truncate: {err}"))?;
  file
    .set_len(len)
    .await
    .map_err(|err| format!("set_len({len}): {err}"))?;
  file
    .close()
    .await
    .map_err(|err| format!("close region after truncate: {err}"))?;
  Ok(())
}

#[test]
fn lr2_31_truncated_region_zero_and_sub_align_recover_safe_and_reject_strict() {
  run_mock(|driver| async move {
    let align = io_align();
    let sub_align = 512_u64.min((align / 2) as u64);
    let dir = Path::new("/lr2_31_truncated_region");
    let cfg = RegionCfg::new(dir, 2, (8 * align) as u64)
      .with_direct(true)
      .with_write_buf_byte(0);

    let seed = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::None),
    )
    .await
    .map_err(|err| format!("open seed: {err}"))?;
    seed
      .put(b"seed-key", b"seed-val")
      .await
      .map_err(|err| format!("put seed: {err}"))?;
    seed
      .close()
      .await
      .map_err(|err| format!("close seed: {err}"))?;

    let r0 = dir.join("region_0000.acache");
    for trunc_len in [0_u64, sub_align] {
      truncate_region(&driver, &r0, trunc_len).await?;

      let strict = RegionCache::open(
        Rc::clone(&driver),
        cfg.clone().with_recover_mode(RecoverMode::Strict),
      )
      .await;
      if !matches!(strict, Err(DiskCacheErr::Corrupt)) {
        return Err(format!("trunc_len={trunc_len}: Strict must return Corrupt"));
      }

      let safe = RegionCache::open(
        Rc::clone(&driver),
        cfg.clone().with_recover_mode(RecoverMode::Safe),
      )
      .await
      .map_err(|err| format!("trunc_len={trunc_len}: Safe open failed: {err}"))?;
      let key = format!("after-trunc-{trunc_len}");
      safe
        .put(key.as_bytes(), b"ok")
        .await
        .map_err(|err| format!("trunc_len={trunc_len}: put failed: {err}"))?;
      let got = safe
        .get_rc_checked(key.as_bytes())
        .await
        .map_err(|err| format!("trunc_len={trunc_len}: get failed: {err}"))?;
      if got.as_deref() != Some(b"ok".as_slice()) {
        return Err(format!("trunc_len={trunc_len}: readback mismatch"));
      }
      safe
        .close()
        .await
        .map_err(|err| format!("trunc_len={trunc_len}: close safe failed: {err}"))?;
    }
    Ok(())
  });
}

#[test]
fn lr2_42_k6a_rotation_retains_unconfirmed_direct_prevents_resurrection() {
  run_gate(|driver| async move {
    let dir = Path::new("/lr2_42_k6a_rotate_retain");
    let cfg = RegionCfg::new(dir, 2, 128 * 1024)
      .with_direct(false)
      .with_write_buf_byte(4096)
      .with_recover_mode(RecoverMode::None);

    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|err| format!("open: {err}"))?;
    let v_base = vec![0x11_u8; 8192];
    cache
      .put(b"base-key", &v_base)
      .await
      .map_err(|err| format!("put base: {err}"))?;

    driver.persist_before_gate.set(true);
    IoGate::set_permits(&driver.write_gate, Some(0));
    let c_put = cache.clone();
    let v_cancel = vec![0x22_u8; 8192];
    let put_task = spawn_local(async move { c_put.put(b"k1-direct", &v_cancel).await });
    IoGate::wait_entered(&driver.write_gate, 1).await;
    put_task.cancel();
    if put_task.await.is_ok() {
      return Err(String::from("expected cancelled direct put task"));
    }

    driver.persist_before_gate.set(false);
    IoGate::set_permits(&driver.write_gate, None);

    // Next write rotates from tainted region 0 to region 1 without clearing region 0 tracking.
    let v_rot = vec![0x33_u8; 8192];
    cache
      .put(b"k2-rot", &v_rot)
      .await
      .map_err(|err| format!("put k2-rot: {err}"))?;

    if !cache.remove(b"k1-direct") {
      return Err(String::from(
        "remove(k1-direct) must still match unconfirmed_direct entry from region 0",
      ));
    }
    cache.close().await.map_err(|err| format!("close: {err}"))?;

    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .map_err(|err| format!("strict reopen: {err}"))?;
    let got_base = reopened
      .get_rc_checked(b"base-key")
      .await
      .map_err(|err| format!("get base: {err}"))?;
    let got_rot = reopened
      .get_rc_checked(b"k2-rot")
      .await
      .map_err(|err| format!("get k2-rot: {err}"))?;
    let got_k1 = reopened
      .get_rc(b"k1-direct")
      .await
      .map_err(|err| format!("get k1-direct: {err}"))?;
    if got_base.as_deref() != Some(v_base.as_slice()) {
      return Err(String::from("base-key missing after reopen"));
    }
    if got_rot.as_deref() != Some(v_rot.as_slice()) {
      return Err(String::from("k2-rot missing after reopen"));
    }
    if got_k1.is_some() {
      return Err(String::from("k1-direct resurrected after reopen"));
    }
    reopened
      .close()
      .await
      .map_err(|err| format!("close reopened: {err}"))?;
    Ok(())
  });
}

#[test]
fn lr2_42_k6b_cancelled_stage_flush_records_unconfirmed_direct() {
  run_gate(|driver| async move {
    let dir = Path::new("/lr2_42_k6b_cancel_flush");
    let cfg = RegionCfg::new(dir, 2, 128 * 1024)
      .with_direct(false)
      .with_write_buf_byte(8192)
      .with_recover_mode(RecoverMode::None);

    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|err| format!("open: {err}"))?;
    let v_base = vec![0x11_u8; 256];
    cache
      .put(b"base-stage", &v_base)
      .await
      .map_err(|err| format!("put base-stage: {err}"))?;
    cache
      .flush()
      .await
      .map_err(|err| format!("flush base-stage: {err}"))?;

    let v_k1 = vec![0x44_u8; 256];
    cache
      .put(b"k1-stage", &v_k1)
      .await
      .map_err(|err| format!("put k1-stage: {err}"))?;
    if !cache.has_unflushed() {
      return Err(String::from("expected k1-stage to remain buffered"));
    }

    driver.persist_before_gate.set(true);
    IoGate::set_permits(&driver.write_gate, Some(0));
    let c_flush = cache.clone();
    let flush_task = spawn_local(async move { c_flush.flush().await });
    IoGate::wait_entered(&driver.write_gate, 1).await;
    flush_task.cancel();
    if flush_task.await.is_ok() {
      return Err(String::from("expected cancelled stage flush task"));
    }

    driver.persist_before_gate.set(false);
    IoGate::set_permits(&driver.write_gate, None);

    if !cache.remove(b"k1-stage") {
      return Err(String::from(
        "remove(k1-stage) must match unconfirmed_direct recorded by FlushFlagGuard",
      ));
    }
    cache.close().await.map_err(|err| format!("close: {err}"))?;

    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .map_err(|err| format!("strict reopen: {err}"))?;
    let got_base = reopened
      .get_rc_checked(b"base-stage")
      .await
      .map_err(|err| format!("get base-stage: {err}"))?;
    let got_k1 = reopened
      .get_rc(b"k1-stage")
      .await
      .map_err(|err| format!("get k1-stage: {err}"))?;
    if got_base.as_deref() != Some(v_base.as_slice()) {
      return Err(String::from("base-stage missing after reopen"));
    }
    if got_k1.is_some() {
      return Err(String::from("k1-stage resurrected after reopen"));
    }
    reopened
      .close()
      .await
      .map_err(|err| format!("close reopened: {err}"))?;
    Ok(())
  });
}

//! K04 verification suite: windowed recovery, per-region reverse-index reclaim,
//! fixed-buffer/scheduler injection, watermarked HybridCache drain, error propagation,
//! singleflight leader re-competition, and TinyLFU scan interception.

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  mem::take,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  io::{Error as IoError, ErrorKind as IoErrorKind},
  path::Path,
  rc::Rc,
  time::Duration,
};

use hio_cache::{
  AlwaysAdmit, BlockKey, BlockKind, CacheBytes, CacheHint, HybridCache, HybridCfg, RangeLoader,
  RecoverMode, RegionCache, RegionCfg, TinyLfuAdmit, WritePolicy,
};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_fs::{FixedBufPool, IoSched};
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, Clock, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError as HioIoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut,
  OpenOpt as DriverOpenOpt, PathOwned, PathView, SyncMode,
};

const MAX_FIXED_SLOTS: usize = 64;

fn mk_key(obj_id: u64, block_off: u64, block_len: u32) -> BlockKey {
  BlockKey {
    shard_id: 1,
    obj_id,
    block_off,
    block_len,
    block_kind: BlockKind::Data,
  }
}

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

struct FixedMockDriver {
  inner: Rc<MockDriver>,
  registered: Cell<bool>,
  write_fault: Cell<usize>,
  read_gate: Rc<RefCell<IoGate>>,
  write_gate: Rc<RefCell<IoGate>>,
}

impl FixedMockDriver {
  fn new() -> Self {
    let (inner, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
    Self {
      inner,
      registered: Cell::new(false),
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
    if self.read_gate.borrow().permits.is_some() {
      IoGateFut {
        gate: Rc::clone(&self.read_gate),
        counted: false,
      }
      .await;
    }
    self.inner.file_read_at(file, buf, off).await
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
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

struct Gate {
  open: bool,
  wakers: Vec<Waker>,
}

struct GateFut(Rc<RefCell<Gate>>);

impl Future for GateFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let mut g = self.0.borrow_mut();
    if g.open {
      return Poll::Ready(());
    }
    g.wakers.push(cx.waker().clone());
    Poll::Pending
  }
}

#[derive(Clone)]
struct GatedLoader {
  calls: Rc<Cell<usize>>,
  gate: Rc<RefCell<Gate>>,
  val_len: usize,
}

impl GatedLoader {
  fn new(open: bool, val_len: usize) -> Self {
    Self {
      calls: Rc::new(Cell::new(0)),
      gate: Rc::new(RefCell::new(Gate {
        open,
        wakers: Vec::new(),
      })),
      val_len,
    }
  }

  fn open(&self) {
    let wakers = {
      let mut g = self.gate.borrow_mut();
      g.open = true;
      take(&mut g.wakers)
    };
    for w in wakers {
      w.wake();
    }
  }
}

impl RangeLoader for GatedLoader {
  type Err = IoError;

  async fn range_read(&self, _key: &[u8], off: u64, len: usize) -> Result<Vec<u8>, Self::Err> {
    self.calls.set(self.calls.get() + 1);
    GateFut(Rc::clone(&self.gate)).await;
    Ok(vec![(off & 0xFF) as u8; len.max(self.val_len)])
  }
}

#[test]
fn recover_16x_region_stays_within_two_windows() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let win = 16 * 1024;
  let region_byte = (16 * win) as u64;
  let cfg = RegionCfg::new("/k04_win", 2, region_byte)
    .with_write_buf_byte(8192)
    .with_recover_window_byte(win)
    .with_recover_mode(RecoverMode::Strict);

  exec.block_on(async {
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    for i in 0_u32..40 {
      let key = format!("win-k-{i:03}");
      let val = vec![i as u8 + 1; 4000];
      cache.put(key.as_bytes(), &val).await.expect("put");
    }
    cache.close().await.expect("close");

    let reopened = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("reopen strict");
    assert!(
      reopened.last_recover_peak_bytes() <= 2 * win,
      "peak {} exceeded 2*win {}",
      reopened.last_recover_peak_bytes(),
      2 * win
    );
    for i in 0_u32..40 {
      let key = format!("win-k-{i:03}");
      assert_eq!(
        reopened.get(key.as_bytes()).await.expect("get"),
        Some(vec![i as u8 + 1; 4000])
      );
    }
    reopened.close().await.expect("close");
  });
}

#[test]
fn reclaim_is_o1_without_reverse_index_and_evicts_stale_region() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let cfg = RegionCfg::new("/k04_rev", 4, 16 * 1024)
    .with_direct(false)
    .with_write_buf_byte(8192)
    .with_recover_mode(RecoverMode::None);

  exec.block_on(async {
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    for i in 0_u32..10 {
      cache
        .put(format!("r0-{i}").as_bytes(), &[0_u8; 700])
        .await
        .expect("put r0");
    }
    for r in 1_u32..=3 {
      for i in 0_u32..40 {
        cache
          .put(format!("r{r}-{i}").as_bytes(), &[r as u8; 150])
          .await
          .expect("put r");
      }
      let _ = cache
        .put(format!("pad-{r}").as_bytes(), &[9_u8; 3000])
        .await;
    }
    cache.put(b"wrap", &[7_u8; 3500]).await.expect("wrap");
    assert!(cache.evicted_region_cnt() >= 1);
    assert_eq!(cache.get(b"r0-0").await.expect("evicted"), None);
    assert_eq!(
      cache.get(b"r2-1").await.expect("kept"),
      Some(vec![2_u8; 150])
    );
    cache.close().await.expect("close");
  });
}

#[test]
fn fixed_buf_pool_and_io_sched_injection_counts_gt_zero() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let sched = Rc::new(IoSched::with_default());

  exec.block_on(async {
    // Use 64 KiB fixed slots so alignment holds on both 4 KiB (Linux) and 16 KiB (Apple Silicon) hosts.
    let pool = FixedBufPool::new(Rc::clone(&driver), 4, 64 * 1024).expect("fixed pool");
    let cfg = RegionCfg::new(Path::new("/k04_fixed"), 2, 128 * 1024)
      .with_direct(true)
      .with_write_buf_byte(0)
      .with_io_sched(Rc::clone(&sched))
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open_with_pool(Rc::clone(&driver), cfg, Some(pool))
      .await
      .expect("open with pool");
    cache.put(b"alpha", &[0xAB; 2048]).await.expect("put");
    // Write > 16 KiB so flush advances `stage_base_off` past `alpha`'s sector on Apple Silicon pages.
    cache.put(b"beta", &[0xCD; 20_000]).await.expect("put2");
    cache.flush().await.expect("flush");
    assert_eq!(
      cache.get(b"alpha").await.expect("disk get"),
      Some(vec![0xAB; 2048])
    );
    assert!(cache.fixed_write_cnt() > 0, "expected fixed_write_cnt > 0");
    assert!(cache.fixed_read_cnt() > 0, "expected fixed_read_cnt > 0");
    cache.close().await.expect("close");
  });
}

#[test]
fn hybrid_single_block_aba_borrow_safety_drain_watermark_and_error() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));

  exec.block_on(async {
    let disk = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new("/k04_aba", 2, 64 * 1024)
        .with_direct(false)
        .with_write_buf_byte(0)
        .with_recover_mode(RecoverMode::None),
    )
    .await
    .expect("disk");
    let loader = GatedLoader::new(true, 4096);
    let cache = HybridCache::with_cfg(
      HybridCfg::new(4096)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(8, 64 * 1024),
      disk,
      loader,
      AlwaysAdmit,
    );
    let ka = mk_key(1, 0, 4096);
    let kb = mk_key(1, 4096, 4096);
    let kc = mk_key(1, 8192, 4096);

    // A -> B (evicts A to pending queue) -> A (hits pending queue and promotes, evicting B).
    let _ = cache.fetch_block_rc(b"obj", ka).await.expect("A1");
    let _ = cache.fetch_block_rc(b"obj", kb).await.expect("B1");
    let _ = cache.fetch_block_rc(b"obj", ka).await.expect("A2");
    assert!(cache.stats().queue_hit >= 1);

    let _ = cache.try_drain_writes().await.expect("drain");
    assert!(cache.stats().write_flushed >= 1);

    // Inject disk write failure and verify `try_drain_writes` surfaces it on a fresh evicted block.
    let kd = mk_key(1, 12288, 4096);
    let _ = cache.fetch_block_rc(b"obj", kc).await.expect("C1");
    driver.write_fault.set(1);
    let _ = cache.fetch_block_rc(b"obj", kd).await.expect("D1");
    let err = cache.try_drain_writes().await;
    assert!(err.is_err(), "expected write error propagation");
    assert!(cache.stats().write_failed >= 1);
  });
}

#[test]
fn singleflight_leader_cancel_100_waiters_at_most_one_replacement() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));

  exec.block_on(async {
    let disk = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new("/k04_sf", 2, 32 * 1024)
        .with_direct(false)
        .with_recover_mode(RecoverMode::None),
    )
    .await
    .expect("disk");
    let loader = GatedLoader::new(false, 256);
    let cache = HybridCache::new(4096, disk, loader.clone());
    let key = mk_key(42, 0, 256);

    let c_lead = cache.clone();
    let lead = spawn_local(async move { c_lead.fetch_block_rc(b"sf", key).await });
    for _ in 0..4 {
      yield_now().await;
      if loader.calls.get() >= 1 {
        break;
      }
    }
    assert_eq!(loader.calls.get(), 1, "leader must enter loader first");

    let mut waiters = Vec::with_capacity(100);
    for _ in 0..100 {
      let c = cache.clone();
      waiters.push(spawn_local(
        async move { c.fetch_block_rc(b"sf", key).await },
      ));
    }
    yield_now().await;
    drop(lead);
    yield_now().await;
    loader.open();

    for w in waiters {
      let res = w.await.expect("task join").expect("waiter ok");
      assert_eq!(res.len(), 256);
    }
    assert!(
      loader.calls.get() <= 2,
      "expected at most 1 replacement after leader cancel, got {}",
      loader.calls.get()
    );
  });
}

#[test]
fn tinylfu_scan_interception_and_bounded_memory() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));

  exec.block_on(async {
    let disk = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new("/k04_tlfu", 2, 512 * 1024)
        .with_direct(false)
        .with_recover_mode(RecoverMode::None),
    )
    .await
    .expect("disk");
    let admit = Rc::new(TinyLfuAdmit::new(64));
    let mem_before = admit.memory_bytes();
    let loader = GatedLoader::new(true, 128);
    let cache = HybridCache::with_cfg(
      HybridCfg::new(512).with_write_policy(WritePolicy::WriteThrough),
      disk,
      loader,
      admit.clone(),
    );

    // Warm 16 hot keys (4 accesses each).
    for _ in 0..4 {
      for i in 0_u64..16 {
        let k = mk_key(1, i * 128, 128);
        let _ = cache.fetch_block_rc(b"hot", k).await.expect("hot");
      }
    }
    // One-hit sequential scan of 1,000 cold keys.
    for i in 1000_u64..2000 {
      let k = mk_key(2, i * 128, 128);
      let _ = cache
        .fetch_block_rc_with(b"scan", k, CacheHint::Normal)
        .await
        .expect("scan");
    }
    let _ = cache.try_drain_writes().await.expect("drain");

    assert_eq!(
      admit.memory_bytes(),
      mem_before,
      "TinyLFU memory must stay constant"
    );
    let st = cache.stats();
    assert!(
      st.write_rejected >= 900,
      "expected >= 900 scan rejections out of 1000, got {}",
      st.write_rejected
    );
    assert!(st.write_flushed > 0, "hot blocks must be admitted");
    assert!(st.hit_rate() > 0.0);
    assert!(st.byte_hit_rate() > 0.0);
    assert!(st.write_amplification() < 1.0);
  });
}

#[test]
fn lazy_tombstone_remove_skips_invalidated_queued_writes() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_tombstone", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let loader = GatedLoader::new(true, 128);
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(4096, 8 * 1024 * 1024),
      disk,
      loader,
      AlwaysAdmit,
    );

    // Queue 4096 items, then invalidate 1000 of them in O(1) before draining.
    for i in 0_u64..4096 {
      let k = mk_key(7, i * 128, 128);
      let _ = cache
        .fetch_block_rc(b"queue-tombstone", k)
        .await
        .expect("fetch");
    }
    for i in 0_u64..1000 {
      assert!(cache.invalidate(mk_key(7, i * 128, 128)));
    }
    let _flushed = cache.try_drain_writes().await.expect("drain");
    for i in 0_u64..1000 {
      assert!(
        cache
          .get_cached_bytes(mk_key(7, i * 128, 128), CacheHint::Normal)
          .await
          .expect("lookup")
          .is_none(),
        "invalidated queued key {i} must not hit disk"
      );
    }
    assert!(
      cache
        .get_cached_bytes(mk_key(7, 1500 * 128, 128), CacheHint::Normal)
        .await
        .expect("lookup live")
        .is_some(),
      "non-invalidated queued key must be flushed to disk"
    );
  });
}

#[test]
fn singleflight_follower_returns_replaced_new_val_after_midflight_replace() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_sf_replace", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg).await.expect("open");
    let cache = HybridCache::new(64 * 1024, disk, GatedLoader::new(true, 128));
    let key = mk_key(9, 0, 128);
    let old_val = vec![0x11_u8; 128];
    let new_val = vec![0x99_u8; 128];

    let gate = Rc::new(RefCell::new(Gate {
      open: false,
      wakers: Vec::new(),
    }));
    let cache_a = cache.clone();
    let gate_a = Rc::clone(&gate);
    let old_a = old_val.clone();
    let task_a = spawn_local(async move {
      cache_a
        .get_or_load_with(
          key,
          CacheHint::Normal,
          || {
            let g = Rc::clone(&gate_a);
            let v = old_a.clone();
            async move {
              GateFut(g).await;
              Ok(CacheBytes::Slice(Rc::from(v)))
            }
          },
          |e| e.to_string().into_boxed_str(),
          |m| m,
        )
        .await
    });
    yield_now().await;
    assert!(cache.has_active_flight(key));

    let cache_b = cache.clone();
    let task_b = spawn_local(async move {
      cache_b
        .get_or_load_with(
          key,
          CacheHint::Normal,
          || async move { Err::<CacheBytes, Box<str>>(Box::from("follower must hit replaced cache")) },
          |e| e.to_string().into_boxed_str(),
          |m| m,
        )
        .await
    });
    yield_now().await;

    cache.replace_admitted_bytes(key, CacheBytes::Slice(Rc::from(new_val.clone())), CacheHint::Normal);

    {
      let mut g = gate.borrow_mut();
      g.open = true;
      for w in take(&mut g.wakers) {
        w.wake();
      }
    }

    let got_a = task_a.await.expect("join A").expect("load A");
    assert_eq!(got_a.as_slice(), old_val.as_slice());
    let got_b = task_b.await.expect("join B").expect("load B");
    assert_eq!(
      got_b.as_slice(),
      new_val.as_slice(),
      "follower must observe NEW_VAL instead of stale OLD_VAL"
    );
    let cached = cache
      .get_cached_bytes(key, CacheHint::Normal)
      .await
      .expect("cached")
      .expect("present");
    assert_eq!(cached.as_slice(), new_val.as_slice());
  });
}

#[test]
fn singleflight_follower_reloads_fresh_val_after_midflight_invalidate() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_sf_inv", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::new(64 * 1024, disk, GatedLoader::new(true, 128));
    let key = mk_key(10, 0, 128);
    let old_val = vec![0x22_u8; 128];
    let fresh_val = vec![0x77_u8; 128];

    let gate = Rc::new(RefCell::new(Gate {
      open: false,
      wakers: Vec::new(),
    }));
    let cache_a = cache.clone();
    let gate_a = Rc::clone(&gate);
    let old_a = old_val.clone();
    let task_a = spawn_local(async move {
      cache_a
        .get_or_load_with(
          key,
          CacheHint::Normal,
          || {
            let g = Rc::clone(&gate_a);
            let v = old_a.clone();
            async move {
              GateFut(g).await;
              Ok(CacheBytes::Slice(Rc::from(v)))
            }
          },
          |e| e.to_string().into_boxed_str(),
          |m| m,
        )
        .await
    });
    yield_now().await;

    let cache_b = cache.clone();
    let fresh_b = fresh_val.clone();
    let task_b = spawn_local(async move {
      cache_b
        .get_or_load_with(
          key,
          CacheHint::Normal,
          || {
            let v = fresh_b.clone();
            async move { Ok(CacheBytes::Slice(Rc::from(v))) }
          },
          |e| e.to_string().into_boxed_str(),
          |m| m,
        )
        .await
    });
    yield_now().await;

    let _ = cache.invalidate(key);

    {
      let mut g = gate.borrow_mut();
      g.open = true;
      for w in take(&mut g.wakers) {
        w.wake();
      }
    }

    let got_a = task_a.await.expect("join A").expect("load A");
    assert_eq!(got_a.as_slice(), old_val.as_slice());
    let got_b = task_b.await.expect("join B").expect("load B");
    assert_eq!(
      got_b.as_slice(),
      fresh_val.as_slice(),
      "follower after invalidate must re-load fresh generation instead of returning stale OLD_VAL"
    );
    let cached = cache
      .get_cached_bytes(key, CacheHint::Normal)
      .await
      .expect("cached")
      .expect("present");
    assert_eq!(cached.as_slice(), fresh_val.as_slice());
  });
}

#[test]
fn drain_cancel_after_invalidate_removes_stale_disk_entry() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_drain_cancel_inv", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(16, 1024 * 1024),
      disk,
      GatedLoader::new(true, 128),
      AlwaysAdmit,
    );

    let k0 = mk_key(50, 0, 128);
    let k1 = mk_key(50, 128, 128);
    let k2 = mk_key(50, 256, 128);
    let old_val = vec![0x33_u8; 128];

    cache.insert_admitted_bytes(
      k0,
      CacheBytes::Slice(Rc::from(vec![0x10_u8; 128])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k1,
      CacheBytes::Slice(Rc::from(old_val.clone())),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k2,
      CacheBytes::Slice(Rc::from(vec![0x50_u8; 128])),
      CacheHint::Normal,
    );

    // Pause writes so k0 suspends inside file_write_at while k1 & k2 wait on RegionCache::write_queue.
    IoGate::set_permits(&driver.write_gate, Some(0));
    {
      let mut drain_fut = pin!(cache.try_drain_writes());
      poll_fn(|cx| {
        if driver.write_gate.borrow().entered >= 1 {
          return Poll::Ready(());
        }
        assert!(drain_fut.as_mut().poll(cx).is_pending());
        if driver.write_gate.borrow().entered >= 1 {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
      assert_eq!(driver.write_gate.borrow().entered, 1);

      // Invalidate k1 before put_batch_if_live reaches k1, so k1 never writes to disk.
      assert!(cache.invalidate(k1));

      // Let k0 finish and k2 enter write_gate and suspend (k1 is skipped, so entered == 2).
      IoGate::set_permits(&driver.write_gate, Some(1));
      poll_fn(|cx| {
        let _ = drain_fut.as_mut().poll(cx);
        if driver.write_gate.borrow().entered >= 2 {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
      assert_eq!(driver.write_gate.borrow().entered, 2);
      // Cancel try_drain_writes via drop while k2 is still suspended inside flush_stage_locked.
    }

    assert!(
      cache
        .get_cached_bytes(k1, CacheHint::Normal)
        .await
        .expect("lookup")
        .is_none(),
      "invalidated k1 must not resurrect from disk after drain cancel"
    );

    IoGate::set_permits(&driver.write_gate, None);
    let _ = cache.try_drain_writes().await.expect("drain remaining");
    assert!(
      cache
        .get_cached_bytes(k0, CacheHint::Normal)
        .await
        .expect("k0")
        .is_some()
    );
    assert!(
      cache
        .get_cached_bytes(k2, CacheHint::Normal)
        .await
        .expect("k2")
        .is_some()
    );
    assert!(
      cache
        .get_cached_bytes(k1, CacheHint::Normal)
        .await
        .expect("k1")
        .is_none()
    );
  });
}

#[test]
fn singleflight_leader_invalidated_during_secondary_lookup_skips_load() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_sf_sec_inv", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::new(64 * 1024, disk, GatedLoader::new(true, 128));
    let key = mk_key(51, 0, 128);
    let disk_v0 = vec![0x11_u8; 128];
    let disk_v1 = vec![0x22_u8; 128];
    let new_val = vec![0x99_u8; 128];

    cache
      .disk()
      .put(&key.encode(), &disk_v0)
      .await
      .expect("seed v0");

    // Gate reads so leader first misses on stale v0 and then suspends in secondary get_cached_bytes.
    IoGate::set_permits(&driver.read_gate, Some(0));
    let load_calls = Rc::new(Cell::new(0_usize));
    let cache_a = cache.clone();
    let calls_a = Rc::clone(&load_calls);
    let task_a = spawn_local(async move {
      cache_a
        .get_or_load_with(
          key,
          CacheHint::Normal,
          || {
            calls_a.set(calls_a.get() + 1);
            async { Ok(CacheBytes::Slice(Rc::from(vec![0x44_u8; 128]))) }
          },
          |e| e.to_string().into_boxed_str(),
          |m| m,
        )
        .await
    });
    IoGate::wait_entered(&driver.read_gate, 1).await;
    assert_eq!(driver.read_gate.borrow().entered, 1);

    // Supersede disk_v0 with disk_v1 so first get_cached_bytes returns Ok(None) and enters leader.
    assert!(cache.invalidate(key));
    cache
      .disk()
      .put(&key.encode(), &disk_v1)
      .await
      .expect("seed v1");
    IoGate::set_permits(&driver.read_gate, Some(1));
    IoGate::wait_entered(&driver.read_gate, 2).await;

    assert_eq!(driver.read_gate.borrow().entered, 2);
    assert!(cache.has_active_flight(key));
    assert_eq!(load_calls.get(), 0);

    // Join a follower while leader is suspended in secondary lookup; both must observe NEW_VAL.
    let cache_b = cache.clone();
    let calls_b = Rc::clone(&load_calls);
    let task_b = spawn_local(async move {
      cache_b
        .get_or_load_with(
          key,
          CacheHint::Normal,
          || {
            calls_b.set(calls_b.get() + 1);
            async { Ok(CacheBytes::Slice(Rc::from(vec![0x55_u8; 128]))) }
          },
          |e| e.to_string().into_boxed_str(),
          |m| m,
        )
        .await
    });
    yield_now().await;

    // Replace while leader is suspended in secondary get_cached_bytes(key, hint).await.
    cache.replace_admitted_bytes(
      key,
      CacheBytes::Slice(Rc::from(new_val.clone())),
      CacheHint::Normal,
    );
    IoGate::set_permits(&driver.read_gate, None);

    let got = task_a.await.expect("join A").expect("load A");
    assert_eq!(got.as_slice(), new_val.as_slice());
    let got_b = task_b.await.expect("join B").expect("load B");
    assert_eq!(got_b.as_slice(), new_val.as_slice());
    assert_eq!(
      load_calls.get(),
      0,
      "invalidated leader and follower must not call load() after secondary lookup"
    );
    assert_eq!(
      cache.stats().obj_fetch,
      0,
      "invalidated leader must not increment obj_fetch"
    );
  });
}

#[test]
fn remove_during_inflight_preserves_queued_bytes_budget() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_inflight_bytes", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(8, 8192),
      disk,
      GatedLoader::new(true, 4096),
      AlwaysAdmit,
    );

    let ka = mk_key(60, 0, 4096);
    let kb = mk_key(60, 4096, 4096);
    let kc = mk_key(60, 8192, 4096);

    // Put A in-flight while suspended inside file_write_at.
    cache.insert_admitted_bytes(
      ka,
      CacheBytes::Slice(Rc::from(vec![0x11_u8; 4096])),
      CacheHint::Normal,
    );
    IoGate::set_permits(&driver.write_gate, Some(0));
    let mut drain_fut = pin!(cache.try_drain_writes());
    poll_fn(|cx| {
      if driver.write_gate.borrow().entered >= 1 {
        return Poll::Ready(());
      }
      assert!(drain_fut.as_mut().poll(cx).is_pending());
      if driver.write_gate.borrow().entered >= 1 {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;

    // Queue B (4096 B) while A (4096 B) is in-flight -> budget 8192 B is now full.
    cache.insert_admitted_bytes(
      kb,
      CacheBytes::Slice(Rc::from(vec![0x22_u8; 4096])),
      CacheHint::Normal,
    );
    assert_eq!(cache.stats().write_dropped, 0);

    // Invalidate in-flight A: must NOT double-subtract queued_bytes and admit C over budget.
    assert!(cache.invalidate(ka));
    cache.insert_admitted_bytes(
      kc,
      CacheBytes::Slice(Rc::from(vec![0x33_u8; 4096])),
      CacheHint::Normal,
    );
    assert_eq!(
      cache.stats().write_dropped,
      1,
      "queued B (4096B) + inflight A (4096B) must keep 8192B budget full so C is dropped"
    );

    IoGate::set_permits(&driver.write_gate, None);
    let _ = drain_fut.await.expect("drain");
    assert!(
      cache
        .get_cached_bytes(ka, CacheHint::Normal)
        .await
        .expect("ka")
        .is_none()
    );
    assert!(
      cache
        .get_cached_bytes(kb, CacheHint::Normal)
        .await
        .expect("kb")
        .is_some()
    );
    assert!(
      cache
        .get_cached_bytes(kc, CacheHint::Normal)
        .await
        .expect("kc")
        .is_none()
    );
  });
}

#[test]
fn inflight_items_are_not_double_counted_against_max_items() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_inflight_items", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(4, 64 * 1024),
      disk,
      GatedLoader::new(true, 128),
      AlwaysAdmit,
    );

    let k1 = mk_key(61, 0, 128);
    let k2 = mk_key(61, 128, 128);
    let k3 = mk_key(61, 256, 128);
    let k4 = mk_key(61, 384, 128);
    let k5 = mk_key(61, 512, 128);

    cache.insert_admitted_bytes(
      k1,
      CacheBytes::Slice(Rc::from(vec![1_u8; 128])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k2,
      CacheBytes::Slice(Rc::from(vec![2_u8; 128])),
      CacheHint::Normal,
    );

    IoGate::set_permits(&driver.write_gate, Some(0));
    let mut drain_fut = pin!(cache.try_drain_writes());
    poll_fn(|cx| {
      if driver.write_gate.borrow().entered >= 1 {
        return Poll::Ready(());
      }
      assert!(drain_fut.as_mut().poll(cx).is_pending());
      if driver.write_gate.borrow().entered >= 1 {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;

    // 2 items are in-flight out of max_items = 4; 2 more queued items must fit before dropping k5.
    cache.insert_admitted_bytes(
      k3,
      CacheBytes::Slice(Rc::from(vec![3_u8; 128])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k4,
      CacheBytes::Slice(Rc::from(vec![4_u8; 128])),
      CacheHint::Normal,
    );
    assert_eq!(
      cache.stats().write_dropped,
      0,
      "2 inflight + 2 pending == max_items (4) must not drop"
    );

    cache.insert_admitted_bytes(
      k5,
      CacheBytes::Slice(Rc::from(vec![5_u8; 128])),
      CacheHint::Normal,
    );
    assert_eq!(
      cache.stats().write_dropped,
      1,
      "5th item must be dropped when 2 inflight + 2 pending reach max_items (4)"
    );

    IoGate::set_permits(&driver.write_gate, None);
    let _ = drain_fut.await.expect("drain");
    assert!(
      cache
        .get_cached_bytes(k3, CacheHint::Normal)
        .await
        .expect("k3")
        .is_some()
    );
    assert!(
      cache
        .get_cached_bytes(k4, CacheHint::Normal)
        .await
        .expect("k4")
        .is_some()
    );
    assert!(
      cache
        .get_cached_bytes(k5, CacheHint::Normal)
        .await
        .expect("k5")
        .is_none()
    );
  });
}

#[test]
fn region_index_1m_entries_stay_within_48_bytes_per_entry() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    // Two 64 MiB regions easily hold 1,000,000 29B BlockKey + 8B val frames (~69 MiB) without evicting.
    let cfg = RegionCfg::new("/k04_1m_density", 2, 64 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(4 * 1024 * 1024)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let val = [0xab_u8; 8];
    for idx in 0_u64..1_000_000 {
      let raw = mk_key(idx / 1024 + 1, (idx % 1024) * 8, 8).encode();
      cache.put(&raw, &val).await.expect("put 1m");
    }
    assert_eq!(cache.len(), 1_000_000);
    let idx_bytes = cache.index_memory_bytes();
    assert!(
      idx_bytes <= 48 * 1_000_000,
      "index memory {idx_bytes} bytes exceeded 48 B/entry (48,000,000 B)"
    );
  });
}

#[test]
fn region_100k_hot_key_overwrites_keep_constant_index_memory() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_100k_overwrite", 4, 256 * 1024)
      .with_direct(false)
      .with_write_buf_byte(64 * 1024)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let key = mk_key(99, 0, 64).encode();
    cache.put(&key, &[0_u8; 64]).await.expect("seed");
    let baseline_bytes = cache.index_memory_bytes();

    for step in 1_u32..=100_000 {
      let val = [(step & 0xff) as u8; 64];
      cache.put(&key, &val).await.expect("overwrite");
    }
    assert_eq!(cache.len(), 1);
    assert_eq!(
      cache.index_memory_bytes(),
      baseline_bytes,
      "repeated hot-key overwrites must keep index memory O(1) constant"
    );
    assert_eq!(
      cache.get(&key).await.expect("get latest"),
      Some(vec![(100_000_u32 & 0xff) as u8; 64])
    );
  });
}

#[test]
fn region_write_mutex_serializes_and_recovers_on_waiter_cancel() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/k04_write_mutex_cancel", 2, 32 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let cache = Rc::new(
      RegionCache::open(Rc::clone(&driver), cfg)
        .await
        .expect("open"),
    );

    IoGate::set_permits(&driver.write_gate, Some(0));
    let c1 = Rc::clone(&cache);
    let w1 = spawn_local(async move { c1.put(b"w1", b"val-1").await });
    IoGate::wait_entered(&driver.write_gate, 1).await;

    // Enqueue w2 (then drop/cancel it while queued) and w3 behind w1 on hio_sync::Mutex.
    {
      let mut w2 = Box::pin(cache.put(b"w2", b"val-2"));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(w2.as_mut().poll(&mut cx).is_pending());

      let c3 = Rc::clone(&cache);
      let w3 = spawn_local(async move { c3.put(b"w3", b"val-3").await });
      yield_now().await;

      drop(w2);
      IoGate::set_permits(&driver.write_gate, None);

      w1.await.expect("join w1").expect("w1 ok");
      w3.await.expect("join w3").expect("w3 ok");
    }

    assert_eq!(
      cache.get(b"w1").await.expect("get w1").as_deref(),
      Some(b"val-1".as_slice())
    );
    assert_eq!(cache.get(b"w2").await.expect("get w2"), None);
    assert_eq!(
      cache.get(b"w3").await.expect("get w3").as_deref(),
      Some(b"val-3".as_slice())
    );
    cache
      .put(b"w4", b"val-4")
      .await
      .expect("lock must remain usable");
    assert_eq!(
      cache.get(b"w4").await.expect("get w4").as_deref(),
      Some(b"val-4".as_slice())
    );
  });
}

#[test]
fn os4_01_inflight_invalidate_fence_prevents_old_value_resurrection() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/os4_01_fence", 4, 256 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(4096)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(16, 1024 * 1024),
      disk,
      GatedLoader::new(true, 128),
      AlwaysAdmit,
    );

    let k_slow = mk_key(70, 0, 128);
    let k_target = mk_key(70, 128, 128);
    let k_after = mk_key(70, 256, 128);
    let stale_v1 = vec![0xab_u8; 128];

    cache.insert_admitted_bytes(
      k_slow,
      CacheBytes::Slice(Rc::from(vec![0x01_u8; 128])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k_target,
      CacheBytes::Slice(Rc::from(stale_v1)),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k_after,
      CacheBytes::Slice(Rc::from(vec![0x03_u8; 128])),
      CacheHint::Normal,
    );
    // Evict k_target from mem so concurrent lookup hits Tier 2 disk path if leaked.
    cache.set_mem_max_byte(0);
    cache.set_mem_max_byte(4096);

    IoGate::set_permits(&driver.write_gate, Some(0));
    let mut drain_fut = pin!(cache.try_drain_writes());
    poll_fn(|cx| {
      if driver.write_gate.borrow().entered >= 1 {
        return Poll::Ready(());
      }
      assert!(drain_fut.as_mut().poll(cx).is_pending());
      if driver.write_gate.borrow().entered >= 1 {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;

    // Invalidate k_target while k_slow holds the write lock in file_write_at.
    assert!(cache.invalidate(k_target));

    // Release k_slow and let the batch proceed until k_after suspends in file_write_at.
    IoGate::set_permits(&driver.write_gate, Some(1));
    poll_fn(|cx| {
      let _ = drain_fut.as_mut().poll(cx);
      if driver.write_gate.borrow().entered >= 2 {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;

    // While drain is still in-flight on k_after, concurrent read of k_target must NOT resurrect V1.
    let got = cache
      .get_cached_bytes(k_target, CacheHint::Normal)
      .await
      .expect("lookup");
    assert!(
      got.is_none(),
      "invalidated k_target must never resurrect stale V1 from disk/stage_buf during in-flight drain"
    );
    assert_eq!(cache.mem_used_byte(), 0);

    IoGate::set_permits(&driver.write_gate, None);
    let _ = drain_fut.await.expect("drain");
    assert!(
      cache
        .get_cached_bytes(k_target, CacheHint::Normal)
        .await
        .expect("post")
        .is_none()
    );
  });
}

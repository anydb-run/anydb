use core::{
  cell::{Cell, RefCell},
  str::from_utf8,
  time::Duration,
};
use std::{
  io::{Error as IoError, ErrorKind as IoErrorKind},
  rc::Rc,
};

use hio_cache::{
  AlwaysAdmit, BlockKey, CacheBytes, CacheHint, DiskCacheErr, HybridCache, HybridCfg,
  HybridLoadErr, RecoverMode, RegionCache, RegionCfg, WritePolicy,
};
use hio_exec::{Executor, spawn_local, timeout, yield_now};
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, Clock, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError as HioIoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut,
  OpenOpt as DriverOpenOpt, PathOwned, PathView, SyncMode,
};

use crate::{
  common::mk_key,
  gate::{GateState, GateWait},
  harness::{IoGate, IoGateFut},
};

const MAX_REGIONS: usize = 8;

fn parse_region_id(path: PathView<'_>) -> Option<usize> {
  let text = from_utf8(path.as_bytes()).ok()?;
  let tail = text.rsplit(['/', '\\']).next()?;
  let name = tail.strip_suffix(".tmp").unwrap_or(tail);
  let digits = name.strip_prefix("region_")?.strip_suffix(".acache")?;
  digits.parse::<usize>().ok()
}

struct TrackedFile {
  inner: MockFile,
  region_id: Option<usize>,
}

struct RegionFaultDriver {
  inner: Rc<MockDriver>,
  read_cnt: Cell<usize>,
  write_cnt: Cell<usize>,
  read_gate: Rc<RefCell<IoGate>>,
  read_eio: RefCell<[bool; MAX_REGIONS]>,
  read_short: RefCell<[bool; MAX_REGIONS]>,
  open_region_cnt: RefCell<[usize; MAX_REGIONS]>,
  reject_rename_while_open: Cell<bool>,
}

impl RegionFaultDriver {
  fn new() -> Self {
    let (inner, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
    Self {
      inner,
      read_cnt: Cell::new(0),
      write_cnt: Cell::new(0),
      read_gate: IoGate::open(),
      read_eio: RefCell::new([false; MAX_REGIONS]),
      read_short: RefCell::new([false; MAX_REGIONS]),
      open_region_cnt: RefCell::new([0; MAX_REGIONS]),
      reject_rename_while_open: Cell::new(false),
    }
  }

  fn set_read_eio(&self, rid: usize, armed: bool) {
    self.read_eio.borrow_mut()[rid] = armed;
  }

  fn set_read_short(&self, rid: usize, armed: bool) {
    self.read_short.borrow_mut()[rid] = armed;
  }

  fn track_open(&self, rid: Option<usize>, delta: isize) {
    if let Some(id) = rid
      && let Some(cnt) = self.open_region_cnt.borrow_mut().get_mut(id)
    {
      *cnt = cnt.saturating_add_signed(delta);
    }
  }
}

impl Clock for RegionFaultDriver {
  fn now_ns(&self) -> u64 {
    self.inner.now_ns()
  }
}

impl IoDriver for RegionFaultDriver {
  type Wake = MockWake;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, wait: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(wait)
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl FsDriver for RegionFaultDriver {
  type File = TrackedFile;

  async fn file_open(&self, path: PathView<'_>, opt: DriverOpenOpt) -> IoResult<TrackedFile> {
    let region_id = (!path.as_bytes().ends_with(b".tmp"))
      .then(|| parse_region_id(path))
      .flatten();
    let inner = self.inner.file_open(path, opt).await?;
    self.track_open(region_id, 1);
    Ok(TrackedFile { inner, region_id })
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    file: &TrackedFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.read_cnt.set(self.read_cnt.get() + 1);
    if self.read_gate.borrow().permits.is_some() {
      IoGateFut::new(Rc::clone(&self.read_gate)).await;
    }
    if let Some(rid) = file.region_id {
      if self.read_eio.borrow()[rid] {
        return (
          Err(HioIoError::from(IoError::other("injected region EIO"))),
          buf,
        );
      }
      if self.read_short.borrow()[rid] {
        return (Ok(0), buf);
      }
    }
    self.inner.file_read_at(&file.inner, buf, off).await
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &TrackedFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.write_cnt.set(self.write_cnt.get() + 1);
    self.inner.file_write_at(&file.inner, buf, off).await
  }

  async fn file_sync(&self, file: &TrackedFile, mode: SyncMode) -> IoResult<()> {
    self.inner.file_sync(&file.inner, mode).await
  }

  async fn file_set_len(&self, file: &TrackedFile, len: u64) -> IoResult<()> {
    self.inner.file_set_len(&file.inner, len).await
  }

  async fn file_alloc(&self, file: &TrackedFile, off: u64, len: u64) -> IoResult<()> {
    self.inner.file_alloc(&file.inner, off, len).await
  }

  async fn file_advise(
    &self,
    file: &TrackedFile,
    off: u64,
    len: u64,
    mode: Advise,
  ) -> IoResult<()> {
    self.inner.file_advise(&file.inner, off, len, mode).await
  }

  async fn file_stat(&self, file: &TrackedFile) -> IoResult<FileStat> {
    self.inner.file_stat(&file.inner).await
  }

  async fn file_close(&self, file: TrackedFile) -> IoResult<()> {
    self.track_open(file.region_id, -1);
    self.inner.file_close(file.inner).await
  }

  fn file_drop(&self, file: TrackedFile) {
    self.track_open(file.region_id, -1);
    self.inner.file_drop(file.inner);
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
    let busy = self.reject_rename_while_open.get()
      && !dst.as_bytes().ends_with(b".tmp")
      && parse_region_id(dst).is_some_and(|id| self.open_region_cnt.borrow().get(id) > Some(&0));
    if busy {
      return Err(HioIoError::from(IoError::new(
        IoErrorKind::PermissionDenied,
        "open",
      )));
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

impl FsExtDriver for RegionFaultDriver {
  type RawHandle = u64;

  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    // SAFETY: delegated to inner MockDriver.
    unsafe { self.inner.register_buf_li(buf_li) }
  }

  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    // SAFETY: delegated to inner MockDriver.
    unsafe { self.inner.unregister_buf_li() }
  }

  unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> IoResult<TrackedFile> {
    // SAFETY: delegated to inner MockDriver.
    let inner = unsafe { self.inner.file_from_raw(raw) }?;
    Ok(TrackedFile {
      inner,
      region_id: None,
    })
  }

  async fn file_readv_at<B: IoVecBufMut>(
    &self,
    file: &TrackedFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_readv_at(&file.inner, buf, off).await
  }

  async fn file_writev_at<B: IoVecBuf>(
    &self,
    file: &TrackedFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_writev_at(&file.inner, buf, off).await
  }

  async fn file_try_lock_range(
    &self,
    file: &TrackedFile,
    off: u64,
    len: u64,
    exclusive: bool,
  ) -> IoResult<bool> {
    self
      .inner
      .file_try_lock_range(&file.inner, off, len, exclusive)
      .await
  }

  async fn file_unlock_range(&self, file: &TrackedFile, off: u64, len: u64) -> IoResult<()> {
    self.inner.file_unlock_range(&file.inner, off, len).await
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

struct OriginMock {
  calls: Cell<usize>,
  gate: Rc<RefCell<GateState>>,
  fail_next: RefCell<Option<HybridLoadErr>>,
}

impl OriginMock {
  fn new(open: bool) -> Rc<Self> {
    Rc::new(Self {
      calls: Cell::new(0),
      gate: GateState::new(open),
      fail_next: RefCell::new(None),
    })
  }

  fn open_gate(&self) {
    GateState::open_all(&self.gate);
  }

  async fn fetch(&self, key: BlockKey, fill: u8) -> Result<CacheBytes, HybridLoadErr> {
    self.calls.set(self.calls.get() + 1);
    GateWait {
      state: Rc::clone(&self.gate),
    }
    .await;
    if let Some(err) = self.fail_next.borrow_mut().take() {
      return Err(err);
    }
    Ok(CacheBytes::Slice(Rc::from(vec![
      fill;
      key.block_len as usize
    ])))
  }
}

async fn seed_two_regions(
  disk: &RegionCache<RegionFaultDriver>,
  k0: BlockKey,
  k1: BlockKey,
  align: usize,
) {
  let fill_len = align.saturating_sub(128).max(512);
  disk
    .put(&k0.encode(), &vec![0x11_u8; k0.block_len as usize])
    .await
    .expect("put k0");
  // Fill region 0 so the next put rotates into region 1.
  for seq in 1_u64..=3 {
    let filler = mk_key(500, seq * 4096, fill_len as u32);
    disk
      .put(&filler.encode(), &vec![0x55_u8; fill_len])
      .await
      .expect("fill r0");
  }
  disk
    .put(&k1.encode(), &vec![0x22_u8; k1.block_len as usize])
    .await
    .expect("put k1");
}

#[test]
fn st1_10_singleflight_evicted_read_eio_and_short_read_quarantines_bad_region() {
  let driver = Rc::new(RegionFaultDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = hio_buf::io_align();
    let cfg = RegionCfg::new("/st1_10_sf_eio", 2, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = Rc::new(HybridCache::with_cfg(
      HybridCfg::new(4096).with_write_policy(WritePolicy::WriteThrough),
      disk,
      AlwaysAdmit,
    ));

    let k0 = mk_key(10, 0, 512);
    let k1 = mk_key(11, 0, 512);
    seed_two_regions(cache.disk(), k0, k1, align).await;

    let origin = OriginMock::new(false);
    driver.set_read_eio(0, true);
    let writes_before = driver.write_cnt.get();

    // 16 concurrent singleflight callers on k0 hit EIO in region 0 -> load ONCE, zero Disk(Io) broadcast.
    let mut waiters = Vec::with_capacity(16);
    for _ in 0..16 {
      let c = Rc::clone(&cache);
      let o = Rc::clone(&origin);
      waiters.push(spawn_local(async move {
        c.get_or_load_with(k0, CacheHint::Normal, || o.fetch(k0, 0xa1))
          .await
      }));
    }
    yield_now().await;
    assert_eq!(origin.calls.get(), 1);
    origin.open_gate();
    for w in waiters {
      let got = w
        .await
        .expect("join")
        .expect("must recover from origin on disk EIO");
      assert_eq!(got.as_slice(), &[0xa1_u8; 512]);
    }
    assert_eq!(origin.calls.get(), 1);
    assert_eq!(
      driver.write_cnt.get(),
      writes_before,
      "fault fallback load must skip disk writeback"
    );

    // Evict memory: k0 must not hit quarantined region 0 (zero disk reads), while k1 hits healthy region 1.
    cache.set_mem_max_byte(0);
    cache.set_mem_max_byte(4096);
    let reads_before = driver.read_cnt.get();
    assert!(
      cache
        .get_fenced_bytes(k0)
        .await
        .expect("fenced k0")
        .is_none(),
      "quarantined region 0 must return miss without IO"
    );
    assert_eq!(driver.read_cnt.get(), reads_before);

    let hit_k1 = cache
      .get_fenced_bytes(k1)
      .await
      .expect("fenced k1")
      .expect("healthy region 1 must still hit");
    assert_eq!(hit_k1.as_slice(), &[0x22_u8; 512]);
    assert_eq!(origin.calls.get(), 1);

    // Inject short read on healthy region 1 -> singleflight heals once and quarantines region 1.
    cache.set_mem_max_byte(0);
    cache.set_mem_max_byte(4096);
    driver.set_read_short(1, true);
    let origin2 = OriginMock::new(false);
    let mut waiters2 = Vec::with_capacity(8);
    for _ in 0..8 {
      let c = Rc::clone(&cache);
      let o = Rc::clone(&origin2);
      waiters2.push(spawn_local(async move {
        c.get_or_load_with(k1, CacheHint::Normal, || o.fetch(k1, 0xb2))
          .await
      }));
    }
    yield_now().await;
    origin2.open_gate();
    for w in waiters2 {
      let got = w.await.expect("join").expect("must recover on short read");
      assert_eq!(got.as_slice(), &[0xb2_u8; 512]);
    }
    assert_eq!(origin2.calls.get(), 1);

    timeout(Duration::from_secs(2), cache.close())
      .await
      .expect("close timeout")
      .expect("close ok");
  }));
}

#[test]
fn st1_10_all_regions_quarantined_zero_disk_io_matches_nocache_and_closes_cleanly() {
  let driver = Rc::new(RegionFaultDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = hio_buf::io_align();
    let cfg = RegionCfg::new("/st1_10_all_quarantined", 2, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let disk_handle = disk.clone();
    let cache = HybridCache::with_cfg(
      HybridCfg::new(1024).with_write_policy(WritePolicy::WriteOnEviction),
      disk,
      AlwaysAdmit,
    );

    let k0 = mk_key(20, 0, 512);
    let k1 = mk_key(21, 0, 512);
    seed_two_regions(cache.disk(), k0, k1, align).await;

    driver.set_read_eio(0, true);
    driver.set_read_eio(1, true);
    let origin = OriginMock::new(true);

    // Fault both regions so cache enters all-quarantined mode.
    assert_eq!(
      cache
        .get_or_load_with(k0, CacheHint::Normal, || origin.fetch(k0, 0x31))
        .await
        .expect("k0 fallback")
        .as_slice(),
      &[0x31_u8; 512]
    );
    assert_eq!(
      cache
        .get_or_load_with(k1, CacheHint::Normal, || origin.fetch(k1, 0x32))
        .await
        .expect("k1 fallback")
        .as_slice(),
      &[0x32_u8; 512]
    );

    let reads_frozen = driver.read_cnt.get();
    let writes_frozen = driver.write_cnt.get();

    // Subsequent misses, evictions, puts, and drain issue zero disk reads or writes.
    for idx in 0_u64..8 {
      let k = mk_key(30, idx * 512, 512);
      let tag = (idx as u8).wrapping_add(0x40);
      let got = cache
        .get_or_load_with(k, CacheHint::Normal, || origin.fetch(k, tag))
        .await
        .expect("load matches no-cache origin");
      assert_eq!(got.as_slice(), vec![tag; 512].as_slice());
    }
    cache.set_mem_max_byte(0);
    assert_eq!(cache.try_drain_writes().await.expect("drain ok"), 0);
    assert!(cache.get_fenced_bytes(k0).await.expect("get k0").is_none());
    assert!(cache.get_fenced_bytes(k1).await.expect("get k1").is_none());

    assert_eq!(
      driver.read_cnt.get(),
      reads_frozen,
      "all-quarantined mode must issue zero further disk reads"
    );
    assert_eq!(
      driver.write_cnt.get(),
      writes_frozen,
      "all-quarantined mode must issue zero further disk writebacks"
    );

    timeout(Duration::from_secs(2), cache.close())
      .await
      .expect("close must not hang")
      .expect("all-quarantined close must exit cleanly");
    assert_eq!(disk_handle.open_handle_cnt(), 0);
  }));
}

#[test]
fn st1_10_double_fault_disk_io_and_origin_err_propagates_origin_once() {
  let driver = Rc::new(RegionFaultDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = hio_buf::io_align();
    let cfg = RegionCfg::new("/st1_10_double_fault", 2, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = Rc::new(HybridCache::new(4096, disk));

    let k = mk_key(40, 0, 512);
    cache
      .disk()
      .put(&k.encode(), &[0x11_u8; 512])
      .await
      .expect("seed");
    driver.set_read_eio(0, true);

    let origin = OriginMock::new(false);
    *origin.fail_next.borrow_mut() = Some(HybridLoadErr::OriginUnavailable("origin down".into()));

    let mut waiters = Vec::with_capacity(8);
    for _ in 0..8 {
      let c = Rc::clone(&cache);
      let o = Rc::clone(&origin);
      waiters.push(spawn_local(async move {
        c.get_or_load_with(k, CacheHint::Normal, || o.fetch(k, 0x99))
          .await
      }));
    }
    yield_now().await;
    assert_eq!(origin.calls.get(), 1);
    origin.open_gate();

    for w in waiters {
      let err = w
        .await
        .expect("join")
        .expect_err("origin error must propagate");
      assert!(
        matches!(err, HybridLoadErr::OriginUnavailable(ref msg) if msg.as_ref() == "origin down"),
        "expected OriginUnavailable verbatim, got {err:?}"
      );
    }
    assert_eq!(origin.calls.get(), 1);
    assert_eq!(cache.tracked_flight_cnt(), 0);

    // Bad region stays quarantined; once origin recovers, retry succeeds cleanly.
    let reads_before = driver.read_cnt.get();
    let recovered = cache
      .get_or_load_with(k, CacheHint::Normal, || origin.fetch(k, 0x77))
      .await
      .expect("retry after origin recovery");
    assert_eq!(recovered.as_slice(), &[0x77_u8; 512]);
    assert_eq!(driver.read_cnt.get(), reads_before);
    assert_eq!(origin.calls.get(), 2);
  }));
}

#[test]
fn st1_10_leader_cancel_during_disk_read_fault_100_waiters_no_hang() {
  let driver = Rc::new(RegionFaultDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = hio_buf::io_align();
    let cfg = RegionCfg::new("/st1_10_cancel_100", 2, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = Rc::new(HybridCache::new(4096, disk));

    let k0 = mk_key(60, 0, 256);
    let k1 = mk_key(61, 0, 256);
    seed_two_regions(cache.disk(), k0, k1, align).await;

    // Case 1: leader cancelled while awaiting origin fallback after region 0 read EIO.
    driver.set_read_eio(0, true);
    let origin0 = OriginMock::new(false);
    let lead0 = {
      let c = Rc::clone(&cache);
      let o = Rc::clone(&origin0);
      spawn_local(async move {
        c.get_or_load_with(k0, CacheHint::Normal, || o.fetch(k0, 0xc1))
          .await
      })
    };
    for _ in 0..4 {
      yield_now().await;
      if origin0.calls.get() >= 1 {
        break;
      }
    }
    assert_eq!(origin0.calls.get(), 1);

    let mut waiters0 = Vec::with_capacity(100);
    for _ in 0..100 {
      let c = Rc::clone(&cache);
      let o = Rc::clone(&origin0);
      waiters0.push(spawn_local(async move {
        c.get_or_load_with(k0, CacheHint::Normal, || o.fetch(k0, 0xc1))
          .await
      }));
    }
    yield_now().await;
    drop(lead0);
    yield_now().await;
    origin0.open_gate();

    timeout(Duration::from_secs(2), async {
      for w in waiters0 {
        let got = w.await.expect("join").expect("waiter ok");
        assert_eq!(got.as_slice(), &[0xc1_u8; 256]);
      }
    })
    .await
    .expect("100 waiters must not hang");
    assert!(
      origin0.calls.get() <= 2,
      "expected <= 1 replacement load, got {}",
      origin0.calls.get()
    );
    assert_eq!(cache.tracked_flight_cnt(), 0);

    // Case 2: leader cancelled while suspended inside gated disk read on region 1 with EIO armed.
    driver.set_read_eio(1, true);
    IoGate::set_permits(&driver.read_gate, Some(0));
    let origin1 = OriginMock::new(false);
    let lead1 = {
      let c = Rc::clone(&cache);
      let o = Rc::clone(&origin1);
      spawn_local(async move {
        c.get_or_load_with(k1, CacheHint::Normal, || o.fetch(k1, 0xd2))
          .await
      })
    };
    IoGate::wait_entered(&driver.read_gate, 1).await;

    let mut waiters1 = Vec::with_capacity(100);
    for _ in 0..100 {
      let c = Rc::clone(&cache);
      let o = Rc::clone(&origin1);
      waiters1.push(spawn_local(async move {
        c.get_or_load_with(k1, CacheHint::Normal, || o.fetch(k1, 0xd2))
          .await
      }));
    }
    yield_now().await;
    drop(lead1);
    IoGate::set_permits(&driver.read_gate, None);
    origin1.open_gate();

    timeout(Duration::from_secs(2), async {
      for w in waiters1 {
        let got = w.await.expect("join").expect("waiter ok");
        assert_eq!(got.as_slice(), &[0xd2_u8; 256]);
      }
    })
    .await
    .expect("100 waiters must not hang after disk read cancel");
    assert_eq!(origin1.calls.get(), 1);
    assert_eq!(cache.tracked_flight_cnt(), 0);
  }));
}

#[test]
fn st1_10_error_not_masked_on_non_io_errors() {
  let driver = Rc::new(RegionFaultDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = hio_buf::io_align();
    let cfg = RegionCfg::new("/st1_10_no_mask", 2, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    // Ensure EntryTooLarge is still surfaced by RegionCache and never masked.
    let err = disk
      .put(b"too-big", &vec![0xaa_u8; 8 * align])
      .await
      .expect_err("oversized entry must fail with EntryTooLarge");
    assert_eq!(err.to_string(), DiskCacheErr::EntryTooLarge.to_string());
    assert!(!IoErrorKind::UnexpectedEof.to_string().is_empty());
  }));
}

#[test]
fn st1_10_windows_path_parse_and_fresh_reclaim_closes_target_before_rename() {
  for (p, id) in [
    (b"/a/region_0002.acache".as_slice(), 2),
    (b"C:\\a\\region_0003.acache", 3),
    (b"D:\\a\\region_0004.acache.tmp", 4),
  ] {
    assert_eq!(parse_region_id(PathView::new(p)), Some(id));
  }
  let drv = Rc::new(RegionFaultDriver::new());
  drv.reject_rename_while_open.set(true);
  Executor::with_driver_clock(Rc::clone(&drv)).block_on(hio_exec::cold_pin(|| async {
    let a = hio_buf::io_align();
    let cfg = RegionCfg::new("/st1_10_win", 2, (8 * a) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&drv), cfg).await.expect("open");
    let big = vec![0x33_u8; 6 * a];
    for (k, v) in [
      (b"k0".as_slice(), vec![0x11_u8; a / 2]),
      (b"k1", vec![0x22_u8; 6 * a]),
      (b"k2", big.clone()),
    ] {
      disk.put(k, &v).await.expect("put");
    }
    assert!(disk.get_rc_checked(b"k0").await.expect("old").is_none());
    let got = disk.get_rc_checked(b"k2").await.expect("new");
    assert_eq!(got.as_deref(), Some(big.as_slice()));
    disk.close().await.expect("close");
  }));
}

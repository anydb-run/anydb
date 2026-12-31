//! K05 verification tests covering both `WriteOnEviction` and `WriteThrough`:
//! dequeued-inflight writes, cancellation, flush failure propagation, close/reopen
//! checksum verification from disk, zero bypass writes, and bounded queue drop counts.

use hio::Runtime;
mod common;

use core::{
  cell::Cell,
  task::{Context, Waker},
  time::Duration,
};
use std::{
  cell::RefCell,
  fs,
  io::{Error as StdIoError, ErrorKind as StdIoErrorKind},
  pin::pin,
  rc::Rc,
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_spi_cache::{BlockCache, BlockKey, BlockLoader, CacheHint, CachePayload, CacheResult};
use common::{GateState, GateWait, make_key, run_async, temp_dir};
use hio::PlatDriver;
use hio_cache::{
  AlwaysAdmit, CacheStats, DiskCacheErr, HybridCfg, RecoverMode, RegionCache, RegionCfg,
  WritePolicy,
};
use hio_exec::spawn_local;
use hio_trait::{
  Advise, BufResult, Cap, DirEntry, FileStat, FsDriver, FsExtDriver, IoBuf, IoBufMut, IoDriver,
  IoError as HioIoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut, OpenOpt as DriverOpenOpt,
  PathOwned, PathView, SyncMode,
};

struct FaultDriver {
  inner: Rc<PlatDriver>,
  gate: Rc<RefCell<GateState>>,
  gate_writes: Cell<bool>,
  fail_writes: Cell<usize>,
  fail_sync: Cell<usize>,
}

impl FaultDriver {
  fn new(inner: Rc<PlatDriver>) -> Self {
    Self {
      inner,
      gate: GateState::new(true),
      gate_writes: Cell::new(false),
      fail_writes: Cell::new(0),
      fail_sync: Cell::new(0),
    }
  }

  fn pause_writes(&self) {
    let mut g = self.gate.borrow_mut();
    g.open = false;
    g.entered = false;
    self.gate_writes.set(true);
  }

  fn resume_writes(&self) {
    self.gate_writes.set(false);
    GateState::open_all(&self.gate);
  }
}

impl IoDriver for FaultDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;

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

impl FsDriver for FaultDriver {
  type File = <PlatDriver as FsDriver>::File;

  async fn file_open(&self, path: PathView<'_>, opt: DriverOpenOpt) -> IoResult<Self::File> {
    self.inner.file_open(path, opt).await
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    file: &Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_read_at(file, buf, off).await
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    if self.gate_writes.get() {
      GateWait {
        state: Rc::clone(&self.gate),
      }
      .await;
    }
    let f = self.fail_writes.get();
    if f > 0 {
      self.fail_writes.set(f - 1);
      return (
        Err(HioIoError::from(StdIoError::other(
          "injected write failure",
        ))),
        buf,
      );
    }
    self.inner.file_write_at(file, buf, off).await
  }

  async fn file_sync(&self, file: &Self::File, mode: SyncMode) -> IoResult<()> {
    let f = self.fail_sync.get();
    if f > 0 {
      self.fail_sync.set(f - 1);
      return Err(HioIoError::from(StdIoError::other("injected sync failure")));
    }
    self.inner.file_sync(file, mode).await
  }

  async fn file_set_len(&self, file: &Self::File, len: u64) -> IoResult<()> {
    self.inner.file_set_len(file, len).await
  }

  async fn file_alloc(&self, file: &Self::File, off: u64, len: u64) -> IoResult<()> {
    self.inner.file_alloc(file, off, len).await
  }

  async fn file_advise(&self, file: &Self::File, off: u64, len: u64, mode: Advise) -> IoResult<()> {
    self.inner.file_advise(file, off, len, mode).await
  }

  async fn file_stat(&self, file: &Self::File) -> IoResult<FileStat> {
    self.inner.file_stat(file).await
  }

  async fn file_close(&self, file: Self::File) -> IoResult<()> {
    self.inner.file_close(file).await
  }

  fn file_drop(&self, file: Self::File) {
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

impl FsExtDriver for FaultDriver {
  type RawHandle = <PlatDriver as FsExtDriver>::RawHandle;

  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    // SAFETY: delegated to underlying `PlatDriver`.
    unsafe { self.inner.register_buf_li(buf_li) }
  }

  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    // SAFETY: The caller has reaped all fixed transfers, including cancelled ones.
    unsafe { FsExtDriver::unregister_buf_li(&*self.inner) }
  }

  unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> IoResult<Self::File> {
    // SAFETY: delegated to underlying `PlatDriver`.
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

struct FillLoader {
  byte: u8,
}

impl FillLoader {
  fn fill_bytes(&self, key: BlockKey) -> Vec<u8> {
    vec![self.byte; key.block_len as usize]
  }
}

impl BlockLoader for FillLoader {
  async fn load_payload(&self, key: BlockKey) -> CacheResult<CachePayload> {
    let bytes = self.fill_bytes(key);
    Ok(CachePayload::Slice(Rc::from(bytes)))
  }
}

struct PolicyLifecycleOutcome {
  bypass_stats: CacheStats,
  live_stats: CacheStats,
  reopened_stats: CacheStats,
  tracked_flight_cnt: usize,
}

async fn verify_policy_lifecycle(policy: WritePolicy, tag: &str) -> PolicyLifecycleOutcome {
  let dir = temp_dir("anydb-k05", tag);
  let base_driver = hio::try_current_driver().expect("active hio driver");
  let driver = Rc::new(FaultDriver::new(base_driver));

  let region_cfg = RegionCfg::new(&dir, 4, 8 * hio_buf::io_align() as u64)
    .with_direct(false)
    .with_write_buf_byte(0)
    .with_recover_mode(RecoverMode::Strict);
  let disk = open_region_cache(Rc::clone(&driver), region_cfg.clone())
    .await
    .unwrap();
  let cfg = HybridCfg::new(4096)
    .with_write_policy(policy)
    .with_write_queue_bounds(4, 16 * 1024);
  let cache = HybridCache::with_cfg(cfg, disk, AlwaysAdmit);

  // 1. LowBypass writes zero bytes to disk/queue.
  let bypass_loader = FillLoader { byte: 0x11 };
  let k_bypass = make_key(1, 0, 4096);
  let got_bypass = cache
    .get_or_load(k_bypass, &bypass_loader, CacheHint::LowBypass)
    .await
    .unwrap();
  assert_eq!(&*got_bypass, &[0x11_u8; 4096]);
  let bypass_stats = cache.stats();
  assert_eq!(bypass_stats.write_queued, 0);
  assert_eq!(bypass_stats.disk_write_bytes, 0);

  // 2. Dequeued inflight write does not block reads or fail on cancellation.
  driver.pause_writes();
  let k1 = make_key(2, 0, 4096);
  let k2 = make_key(2, 4096, 4096);
  let l1 = FillLoader { byte: 0x22 };
  let l2 = FillLoader { byte: 0x33 };
  let _ = cache.get_or_load(k1, &l1, CacheHint::Normal).await.unwrap();
  let _ = cache.get_or_load(k2, &l2, CacheHint::Normal).await.unwrap();
  hio::yield_now().await;

  // Cancel a drain future mid-flight while write I/O is paused, then resume writes cleanly.
  {
    let mut drain_fut = pin!(cache.try_drain_writes());
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let _ = drain_fut.as_mut().poll(&mut cx);
  }
  assert_eq!(&*cache.get(k1).await.unwrap().unwrap(), &[0x22_u8; 4096]);
  driver.resume_writes();
  cache.try_drain_writes().await.unwrap();
  assert!(cache.stats().write_flushed >= 1);

  // 3. Flush / write failure propagates cleanly from `try_drain_writes`.
  driver.fail_writes.set(1);
  let k3 = make_key(3, 0, 4096);
  let l3 = FillLoader { byte: 0x44 };
  let _ = cache.get_or_load(k3, &l3, CacheHint::Normal).await.unwrap();
  if policy == WritePolicy::WriteOnEviction {
    // Evict k3 to enqueue it under WriteOnEviction.
    let k4 = make_key(3, 4096, 4096);
    let _ = cache
      .get_or_load(k4, &FillLoader { byte: 0x55 }, CacheHint::Normal)
      .await
      .unwrap();
  }
  let err = cache.try_drain_writes().await;
  assert!(
    matches!(err, Err(DiskCacheErr::Io(_))),
    "{policy:?}: expected DiskCacheErr::Io propagation, got {err:?}"
  );
  assert!(cache.stats().write_failed >= 1);

  // 4. Bounded queue drops overflow writes and increments `write_dropped`.
  driver.pause_writes();
  for idx in 0_u64..12 {
    let k = make_key(10, idx * 4096, 4096);
    let _ = cache
      .get_or_load(
        k,
        &FillLoader {
          byte: (idx + 1) as u8,
        },
        CacheHint::Normal,
      )
      .await
      .unwrap();
  }
  assert!(
    cache.stats().write_dropped > 0,
    "{policy:?}: expected bounded queue write_dropped > 0"
  );
  let live_stats = cache.stats();
  driver.resume_writes();
  let _ = cache.try_drain_writes().await;

  // 5. Write a clean durable entry, close RegionCache, reopen with Strict recovery,
  //    and read directly from disk (no in-memory/queue hit substitution).
  let k_durable = make_key(99, 0, 4096);
  let _ = cache
    .get_or_load(k_durable, &FillLoader { byte: 0x9a }, CacheHint::Normal)
    .await
    .unwrap();
  if policy == WritePolicy::WriteOnEviction {
    let _ = cache
      .get_or_load(
        make_key(99, 4096, 4096),
        &FillLoader { byte: 0x9b },
        CacheHint::Normal,
      )
      .await
      .unwrap();
  }
  cache.try_drain_writes().await.unwrap();
  let disk_ref = cache.disk().clone();
  drop(cache);
  disk_ref.close().await.unwrap();

  let reopened_disk = open_region_cache(Rc::clone(&driver), region_cfg)
    .await
    .unwrap();
  let reopened_cache = HybridCache::with_cfg(
    HybridCfg::new(4096).with_write_policy(policy),
    reopened_disk,
    AlwaysAdmit,
  );
  let from_disk = reopened_cache.get(k_durable).await.unwrap().unwrap();
  assert_eq!(&*from_disk, &[0x9a_u8; 4096]);
  let reopened_stats = reopened_cache.stats();
  assert_eq!(reopened_stats.disk_hit, 1);
  assert_eq!(reopened_stats.queue_hit, 0);

  // Cancel concurrent task cleanly with zero tracked singleflight residue.
  let c_task = reopened_cache.clone();
  let k_cancel = make_key(100, 0, 4096);
  let handle = spawn_local(async move {
    let _ = c_task
      .get_or_load(k_cancel, &FillLoader { byte: 0xaa }, CacheHint::Normal)
      .await;
  });
  drop(handle);
  let tracked_flight_cnt = reopened_cache.tracked_flight_cnt();
  assert_eq!(tracked_flight_cnt, 0);

  drop(reopened_cache);
  let _ = fs::remove_dir_all(&dir);
  PolicyLifecycleOutcome {
    bypass_stats,
    live_stats,
    reopened_stats,
    tracked_flight_cnt,
  }
}

#[test]
fn k05_both_write_policies_cover_inflight_cancel_flush_error_and_reopen() {
  let (evict, through) = run_async(|| async {
    let evict = verify_policy_lifecycle(WritePolicy::WriteOnEviction, "evict").await;
    let through = verify_policy_lifecycle(WritePolicy::WriteThrough, "through").await;
    (evict, through)
  });
  for (label, outcome) in [("WriteOnEviction", evict), ("WriteThrough", through)] {
    assert_eq!(
      outcome.bypass_stats.write_queued, 0,
      "{label}: bypass write_queued"
    );
    assert_eq!(
      outcome.bypass_stats.disk_write_bytes, 0,
      "{label}: bypass disk_write_bytes"
    );
    assert!(
      outcome.live_stats.write_flushed >= 1,
      "{label}: write_flushed >= 1"
    );
    assert!(
      outcome.live_stats.write_failed >= 1,
      "{label}: write_failed >= 1"
    );
    assert!(
      outcome.live_stats.write_dropped > 0,
      "{label}: write_dropped > 0"
    );
    assert_eq!(outcome.reopened_stats.disk_hit, 1, "{label}: disk_hit");
    assert_eq!(outcome.reopened_stats.queue_hit, 0, "{label}: queue_hit");
    assert_eq!(outcome.tracked_flight_cnt, 0, "{label}: tracked_flight_cnt");
  }
}

#[test]
fn k05_real_plat_direct_recovers_zero_tail_and_513b_torn_tail() {
  let rt = Runtime::new().unwrap();
  let dir = temp_dir("anydb-k05", "plat-direct-recover");
  rt.block_on(hio_exec::cold_pin(|| async {
    let driver = hio::try_current_driver().expect("active hio driver");
    let align = hio_buf::io_align().max(4096) as u64;
    let region_byte = align * 8;
    let cfg = RegionCfg::new(&dir, 2, region_byte).with_write_buf_byte(0);
    let cache = match RegionCache::open(Rc::clone(&driver), cfg.clone()).await {
      Ok(c) => c,
      Err(DiskCacheErr::Io(err))
        if matches!(
          err.kind(),
          StdIoErrorKind::InvalidInput | StdIoErrorKind::Unsupported
        ) =>
      {
        return;
      }
      Err(err) => panic!("open plat direct failed: {err}"),
    };
    cache.put(b"plat-k1", b"plat-v1").await.unwrap();
    cache.put(b"plat-k2", b"plat-v2").await.unwrap();
    cache.close().await.unwrap();

    // 1. Preallocate zero-padded aligned tail up to `region_byte` and reopen Safe & Strict.
    let r0 = dir.join("region_0000.acache");
    let f = fs::OpenOptions::new().write(true).open(&r0).unwrap();
    f.set_len(region_byte).unwrap();
    drop(f);

    for mode in [RecoverMode::Safe, RecoverMode::Strict] {
      let reopened = RegionCache::open(Rc::clone(&driver), cfg.clone().with_recover_mode(mode))
        .await
        .expect("plat O_DIRECT zero-tail recovery must succeed");
      assert_eq!(
        reopened.get_rc(b"plat-k1").await.unwrap().as_deref(),
        Some(b"plat-v1".as_slice())
      );
      assert_eq!(
        reopened.get_rc(b"plat-k2").await.unwrap().as_deref(),
        Some(b"plat-v2".as_slice())
      );
      reopened.close().await.unwrap();
    }

    // 2. Truncate back to 2 committed batches + 513 unaligned torn bytes and reopen Safe & Strict.
    let f2 = fs::OpenOptions::new().write(true).open(&r0).unwrap();
    f2.set_len(align * 3 + 513).unwrap();
    drop(f2);

    let strict_err = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .err()
    .expect("strict must reject 513B unaligned tail");
    assert!(matches!(strict_err, DiskCacheErr::Corrupt));

    let safe = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("safe must recover and truncate 513B unaligned tail under O_DIRECT");
    assert_eq!(
      safe.get_rc(b"plat-k1").await.unwrap().as_deref(),
      Some(b"plat-v1".as_slice())
    );
    assert_eq!(
      safe.get_rc(b"plat-k2").await.unwrap().as_deref(),
      Some(b"plat-v2".as_slice())
    );
    safe.close().await.unwrap();
  }));
  let _ = fs::remove_dir_all(&dir);
}

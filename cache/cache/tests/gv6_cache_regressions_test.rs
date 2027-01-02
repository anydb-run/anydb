//! Regression tests for GV6_20, GV6_22, and GV6_51 in `hio_cache`.

mod common;
#[path = "k04_reclaim_hybrid/harness.rs"]
mod harness;

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  mem::take,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{io::Error as IoError, rc::Rc};

use common::mk_key;
use hio_buf::io_align;
use hio_cache::{
  AlwaysAdmit, CacheBytes, CacheHint, HybridCache, HybridCfg, REGION_HDR_LEN, REGION_MAGIC,
  RecoverMode, RegionCache, RegionCfg, WritePolicy,
};
use hio_exec::Executor;
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, Clock, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError as HioIoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut,
  OpenOpt as DriverOpenOpt, PathOwned, PathView, SyncMode,
};

use crate::harness::{FixedMockDriver, IoGate};

struct FaultFsDriver {
  inner: Rc<MockDriver>,
  read_cnt: Cell<usize>,
  write_fault: Cell<usize>,
  rename_fault: Cell<usize>,
  rename_gate: Rc<RefCell<IoGate>>,
}

impl FaultFsDriver {
  fn new() -> Self {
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

async fn read_region_epoch_from_disk(driver: &FaultFsDriver, path: &str) -> u64 {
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

#[test]
fn gv6_20_flush_cancel_does_not_requeue_failed_entries() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let region_byte = (4 * align) as u64;
    let cfg = RegionCfg::new("/gv6_20_flush_cancel", 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(align * 2)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(64, 16 * 1024 * 1024),
      disk,
      AlwaysAdmit,
    );

    // First item fails with EntryTooLarge; second item succeeds into stage_buf so flush() runs.
    let k_bad = mk_key(20, 0, 128);
    let k_ok = mk_key(20, 128, 128);
    cache.insert_admitted_bytes(
      k_bad,
      CacheBytes::Slice(Rc::from(vec![0x11_u8; region_byte as usize])),
      CacheHint::Normal,
    );
    cache.insert_admitted_bytes(
      k_ok,
      CacheBytes::Slice(Rc::from(vec![0x22_u8; 128])),
      CacheHint::Normal,
    );

    // Pause flush() write so try_drain_writes is cancelled while flush is pending.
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
    }

    IoGate::set_permits(&driver.write_gate, None);
    let stats = cache.stats();
    assert_eq!(stats.write_failed, 1);
    assert_eq!(stats.write_queued, 2);

    // Must converge immediately without re-trying k_bad or livelocking; k_ok was rolled back
    // from stage_buf on flush cancel and is requeued once here.
    let second = cache.try_drain_writes().await.expect("subsequent drain");
    assert_eq!(second, 1);
    let after = cache.stats();
    assert_eq!(after.write_failed, 1);
    assert_eq!(after.write_queued, 2);
    assert_eq!(after.write_flushed, 1);
    assert!(
      cache
        .get_cached_bytes(k_ok, CacheHint::Normal)
        .await
        .expect("lookup k_ok")
        .is_some()
    );
    cache.close().await.expect("close");
  }));
}

#[test]
fn gv6_20_closed_sink_cancel_keeps_fifo_empty() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let cfg = RegionCfg::new("/gv6_20_closed_cancel", 2, (8 * align) as u64)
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
      AlwaysAdmit,
    );

    let k = mk_key(21, 0, 128);
    cache.insert_admitted_bytes(
      k,
      CacheBytes::Slice(Rc::from(vec![0x33_u8; 128])),
      CacheHint::Normal,
    );
    IoGate::set_permits(&driver.write_gate, Some(0));
    {
      let mut close_fut = pin!(cache.close());
      let mut wait_fut = pin!(IoGate::wait_entered(&driver.write_gate, 1));
      poll_fn(|cx| {
        if wait_fut.as_mut().poll(cx).is_ready() {
          return Poll::Ready(());
        }
        assert!(close_fut.as_mut().poll(cx).is_pending());
        wait_fut.as_mut().poll(cx)
      })
      .await;
    }

    IoGate::set_permits(&driver.write_gate, None);
    let stats = cache.stats();
    assert_eq!(stats.write_queued, 1);
    assert_eq!(stats.write_flushed, 0);
    assert_eq!(
      cache
        .try_drain_writes()
        .await
        .expect("drain after closed cancel"),
      0
    );
  }));
}

#[test]
fn gv6_22_in_place_reclaim_failure_advances_next_gen() {
  let driver = Rc::new(FaultFsDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let region_byte = (4 * align) as u64;
    let payload_cap = (3 * align) as usize;
    let cfg = RegionCfg::new("/gv6_22_inplace", 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(payload_cap)
      .with_reclaim_invalid_ratio_pct(0)
      .with_reinsert_max_bytes(0)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");

    let big = vec![0x5a_u8; payload_cap - 128];
    // Region 0 (epoch 1) -> flush -> Region 1 (epoch 2).
    cache.put(b"k0", &big).await.expect("put r0");
    cache.flush().await.expect("flush r0");
    cache.put(b"k1", &big).await.expect("put r1");
    cache.flush().await.expect("flush r1");

    // Next put forces reclaim of Region 0 (would use new_gen = 3); inject write fault on sector 0 write.
    driver.write_fault.set(1);
    let err = cache.put(b"k2", &big).await;
    assert!(err.is_err(), "expected reclaim write fault");

    // Retry must advance to new_gen = 4 instead of reusing 3.
    cache.put(b"k2", &big).await.expect("retry put");
    cache.flush().await.expect("flush r0");
    let epoch = read_region_epoch_from_disk(&driver, "/gv6_22_inplace/region_0000.acache").await;
    assert_eq!(epoch, 4, "failed new_gen=3 must never be reused");
    cache.close().await.expect("close");
  }));
}

async fn truncate_region_file(driver: &FaultFsDriver, path: &str, new_len: u64) {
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

#[test]
fn gv6_22_size_replace_rename_failure_quarantines_and_recovers() {
  let driver = Rc::new(FaultFsDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let large_byte = (8 * align) as u64;
    let small_byte = (4 * align) as u64;
    let cfg = RegionCfg::new("/gv6_22_resize", 2, large_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_reclaim_invalid_ratio_pct(0)
      .with_reinsert_max_bytes(0)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");

    let chunk = vec![2_u8; (3 * align) - 64];
    // Write to region 0, then fill region 1 so next reclaim targets region 0.
    cache.put(b"seed-0a", &chunk).await.expect("seed 0a");
    cache.put(b"seed-0b", &chunk).await.expect("seed 0b");
    cache.put(b"fill-1a", &chunk).await.expect("fill 1a");
    cache.put(b"fill-1b", &chunk).await.expect("fill 1b");

    // Force size mismatch on region 0's open file so reclaim enters size-replace branch.
    truncate_region_file(&driver, "/gv6_22_resize/region_0000.acache", small_byte).await;

    driver.rename_fault.set(1);
    let err = cache.put(b"trigger-replace", &chunk).await;
    assert!(err.is_err(), "expected rename fault during replace");

    // Ensure no `.tmp` leaked on disk.
    let entries = driver
      .fs_read_dir(PathView::new(b"/gv6_22_resize"))
      .await
      .expect("readdir");
    assert!(
      entries
        .iter()
        .all(|e| !e.name.as_bytes().ends_with(b".tmp")),
      "stale .tmp file must be cleaned up on commit_tmp_region failure"
    );

    // Subsequent put must deterministically recover the region via init_region instead of getting stuck.
    cache
      .put(b"after-recover", &chunk)
      .await
      .expect("recover and write");
    assert_eq!(
      cache
        .get_rc(b"after-recover")
        .await
        .expect("get after recover")
        .as_deref(),
      Some(chunk.as_slice())
    );
    cache.close().await.expect("close");
  }));
}

#[test]
fn gv6_22_size_replace_cancel_cleans_tmp_and_recovers() {
  let driver = Rc::new(FaultFsDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let large_byte = (8 * align) as u64;
    let small_byte = (4 * align) as u64;
    let cfg = RegionCfg::new("/gv6_22_cancel", 2, large_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_reclaim_invalid_ratio_pct(0)
      .with_reinsert_max_bytes(0)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let chunk = vec![3_u8; (3 * align) - 64];
    cache.put(b"seed-0a", &chunk).await.expect("seed 0a");
    cache.put(b"seed-0b", &chunk).await.expect("seed 0b");
    cache.put(b"fill-1a", &chunk).await.expect("fill 1a");
    cache.put(b"fill-1b", &chunk).await.expect("fill 1b");

    truncate_region_file(&driver, "/gv6_22_cancel/region_0000.acache", small_byte).await;

    // Pause during fs_rename and drop the put future.
    {
      let mut g = driver.rename_gate.borrow_mut();
      g.permits = Some(0);
    }
    {
      let mut put_fut = pin!(cache.put(b"cancel-replace", &chunk));
      poll_fn(|cx| {
        if driver.rename_gate.borrow().entered >= 1 {
          return Poll::Ready(());
        }
        assert!(put_fut.as_mut().poll(cx).is_pending());
        if driver.rename_gate.borrow().entered >= 1 {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
    }
    {
      let wakers = {
        let mut g = driver.rename_gate.borrow_mut();
        g.permits = None;
        take(&mut g.wakers)
      };
      for w in wakers {
        w.wake();
      }
    }

    // Subsequent put recovers cleanly and cleans up the `.tmp` file.
    cache
      .put(b"recovered", &chunk)
      .await
      .expect("recover write");
    let entries = driver
      .fs_read_dir(PathView::new(b"/gv6_22_cancel"))
      .await
      .expect("readdir");
    assert!(
      entries
        .iter()
        .all(|e| !e.name.as_bytes().ends_with(b".tmp")),
      "cancelled .tmp file must be unlinked on next reclaim"
    );
    assert_eq!(
      cache.get_rc(b"recovered").await.expect("get").as_deref(),
      Some(chunk.as_slice())
    );
    cache.close().await.expect("close");
  }));
}

#[test]
fn gv6_51_reinsert_coalesces_adjacent_hot_reads() {
  let driver = Rc::new(FaultFsDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = io_align();
    let region_byte = (8 * align) as u64;
    let payload_cap = (7 * align) as usize;
    let cfg = RegionCfg::new("/gv6_51_coalesce", 3, region_byte)
      .with_direct(false)
      .with_write_buf_byte(payload_cap)
      .with_reclaim_invalid_ratio_pct(0)
      .with_reinsert_max_bytes(payload_cap / 2)
      .with_hot_hit_threshold(2)
      .with_recover_mode(RecoverMode::None);
    let cache = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");

    // Seed 8 adjacent small hot items in Region 0 and warm them up (>= 2 hits each).
    for i in 0_u32..8 {
      let key = format!("hot-{i:02}");
      cache
        .put(key.as_bytes(), &[i as u8 + 1; 256])
        .await
        .expect("put hot");
    }
    cache.flush().await.expect("flush r0");
    for _ in 0..2 {
      for i in 0_u32..8 {
        let key = format!("hot-{i:02}");
        assert!(cache.get_rc(key.as_bytes()).await.expect("hit").is_some());
      }
    }

    // Fill Regions 1 & 2 so Region 0 is reclaimed.
    let filler = vec![0x77_u8; payload_cap - align];
    cache.put(b"fill-1", &filler).await.expect("fill1");
    cache.flush().await.expect("flush1");
    cache.put(b"fill-2", &filler).await.expect("fill2");
    cache.flush().await.expect("flush2");

    driver.read_cnt.set(0);
    // Trigger reclaim of Region 0 while leaving ample reserve room for hot reinserts.
    cache
      .put(b"trigger", &[0x88_u8; 256])
      .await
      .expect("trigger");
    let reclaim_reads = driver.read_cnt.get();

    assert!(cache.reinserted_entry_cnt() >= 8);
    assert!(
      reclaim_reads <= 2,
      "expected coalesced span read (<= 2 reads for 8 adjacent entries), got {reclaim_reads}"
    );
    for i in 0_u32..8 {
      let key = format!("hot-{i:02}");
      assert_eq!(
        cache
          .get_rc(key.as_bytes())
          .await
          .expect("after")
          .as_deref(),
        Some([i as u8 + 1; 256].as_slice())
      );
    }
    cache.close().await.expect("close");
  }));
}

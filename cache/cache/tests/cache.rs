//! Integration tests for Foyer-aligned `RegionCache` and `HybridCache` (`hio_cache`).

use core::{
  cell::RefCell,
  future::Future,
  mem::take,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  env, fs,
  io::{Error as IoError, ErrorKind as IoErrorKind},
  path::{Path, PathBuf},
  process,
  rc::Rc,
};

use hio_cache::{
  BlockKey, BlockKind, CacheHint, DiskCacheErr, HybridCache, HybridCfg, ProbabilisticAdmit,
  RangeLoader, RecoverMode, RegionCache, RegionCfg, RejectAllAdmit, Throttle, WritePolicy,
};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, Clock, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError as HioIoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut,
  OpenOpt as DriverOpenOpt, PathOwned, PathView, SyncMode,
};

fn temp_dir(tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("hio-cache-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  dir
}

struct GateState {
  open: bool,
  waker_li: Vec<Waker>,
}

struct GateWait {
  state: Rc<RefCell<GateState>>,
}

impl Future for GateWait {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let mut state = self.state.borrow_mut();
    if state.open {
      return Poll::Ready(());
    }
    state.waker_li.push(cx.waker().clone());
    Poll::Pending
  }
}

type CallLog = Rc<RefCell<Vec<(Vec<u8>, u64, usize)>>>;

#[derive(Clone)]
struct MemLoader {
  data: Rc<Vec<u8>>,
  calls: CallLog,
  gate: Rc<RefCell<GateState>>,
}

impl MemLoader {
  fn new(data: Vec<u8>, open: bool) -> Self {
    Self {
      data: Rc::new(data),
      calls: Rc::new(RefCell::new(Vec::new())),
      gate: Rc::new(RefCell::new(GateState {
        open,
        waker_li: Vec::new(),
      })),
    }
  }

  fn open_gate(&self) {
    let wakers = {
      let mut g = self.gate.borrow_mut();
      g.open = true;
      take(&mut g.waker_li)
    };
    for w in wakers {
      w.wake();
    }
  }
}

impl RangeLoader for MemLoader {
  type Err = IoError;

  async fn range_read(&self, key: &[u8], off: u64, len: usize) -> Result<Vec<u8>, Self::Err> {
    self.calls.borrow_mut().push((key.to_vec(), off, len));
    GateWait {
      state: Rc::clone(&self.gate),
    }
    .await;
    let start = off as usize;
    let end = start + len;
    if end > self.data.len() {
      return Err(IoError::new(IoErrorKind::UnexpectedEof, "out of bounds"));
    }
    Ok(self.data[start..end].to_vec())
  }
}

#[test]
fn region_append_reclaim_flush_and_recover_modes() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/region_test");

  exec.block_on(async {
    // 2 regions x 16 KiB with batched write buffer + direct/fixed buffer path.
    let cfg = RegionCfg::new(dir, 2, 16 * 1024)
      .with_write_buf_byte(8192)
      .with_recover_mode(RecoverMode::Safe);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open region cache");

    for i in 0_u32..8 {
      let key = format!("k{i}");
      let val = vec![i as u8 + 1; 4500];
      cache.put(key.as_bytes(), &val).await.expect("put");
      // Staged entries are immediately readable before disk flush.
      assert_eq!(cache.get(key.as_bytes()).await.expect("get"), Some(val));
    }
    assert!(cache.evicted_region_cnt() >= 1);
    assert_eq!(cache.get(b"k0").await.expect("evicted"), None);
    assert_eq!(
      cache.get(b"k7").await.expect("live"),
      Some(vec![8_u8; 4500])
    );

    cache.flush().await.expect("flush staged");
    assert_eq!(cache.buffered_bytes(), 0);
    cache.close().await.expect("close");

    // Reopen under Strict mode cleanly verifies aligned zero-padded sector tail.
    let strict_cfg = cfg.clone().with_recover_mode(RecoverMode::Strict);
    let reopened = RegionCache::open(Rc::clone(&driver), strict_cfg)
      .await
      .expect("strict reopen");
    assert_eq!(
      reopened.get(b"k7").await.expect("get reopened"),
      Some(vec![8_u8; 4500])
    );
    reopened.close().await.expect("close strict");

    // RecoverMode::None skips replay and starts clean.
    let none_cfg = cfg.with_recover_mode(RecoverMode::None);
    let empty = RegionCache::open(Rc::clone(&driver), none_cfg)
      .await
      .expect("none reopen");
    assert!(empty.is_empty());
    empty.close().await.expect("close none");
  });
}

#[test]
fn region_key_bitflip_rejected_on_read_and_recover() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = temp_dir("key-bitflip");
  let dir_clone = dir.clone();

  exec.block_on(async move {
    let cfg = RegionCfg::new(&dir_clone, 2, 16 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    cache
      .put(b"hot-block-alpha", b"clean-payload-a")
      .await
      .expect("put a");
    cache
      .put(b"hot-block-beta", b"clean-payload-b")
      .await
      .expect("put b");
    cache.close().await.expect("close");

    // Flip 1 bit inside the first entry's on-disk key bytes (leaving value untouched).
    let r0 = dir_clone.join("region_0000.acache");
    let file = hio_fs::OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .expect("open raw");
    let stat = file.stat().await.expect("stat");
    let (r, mut buf) = file.read_exact_at(vec![0u8; stat.size as usize], 0).await;
    r.expect("read raw");
    let key_pos = buf
      .windows(b"hot-block-alpha".len())
      .position(|w| w == b"hot-block-alpha")
      .expect("key in batch");
    buf[key_pos + 2] ^= 0x01;
    let (wr, _) = file.write_all_at(buf, 0).await;
    wr.expect("write key flip");
    file.close().await.expect("close raw");

    // Both Safe and Strict recovery must reject the corrupted key frame without remapping.
    for mode in [RecoverMode::Safe, RecoverMode::Strict] {
      let err = RegionCache::open(Rc::clone(&driver), cfg.clone().with_recover_mode(mode))
        .await
        .err()
        .expect("key bitflip must fail recovery");
      assert!(matches!(err, DiskCacheErr::Corrupt));
    }

    // Point-read path must also reject a 1-bit disk key flip with Corrupt.
    let dir2 = temp_dir("key-bitflip-read");
    let cfg2 = RegionCfg::new(&dir2, 2, 16 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache2 = RegionCache::open(Rc::clone(&driver), cfg2)
      .await
      .expect("open2");
    cache2
      .put(b"point-key-alpha", b"point-val-a")
      .await
      .expect("put2");
    let r0_2 = dir2.join("region_0000.acache");
    let f2 = hio_fs::OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0_2)
      .await
      .expect("open raw2");
    let s2 = f2.stat().await.expect("stat2");
    let (r2, mut b2) = f2.read_exact_at(vec![0u8; s2.size as usize], 0).await;
    r2.expect("read raw2");
    let kpos2 = b2
      .windows(b"point-key-alpha".len())
      .position(|w| w == b"point-key-alpha")
      .expect("key2");
    b2[kpos2] ^= 0x01;
    let (wr2, _) = f2.write_all_at(b2, 0).await;
    wr2.expect("write key flip2");
    f2.close().await.expect("close raw2");

    let err2 = cache2
      .get_rc_checked(b"point-key-alpha")
      .await
      .expect_err("point read must detect key flip");
    assert!(matches!(err2, DiskCacheErr::Corrupt));
    assert_eq!(cache2.corrupt_cnt(), 1);
  });
}

#[test]
fn region_sector0_and_tail_tear_preserve_committed_batches() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = temp_dir("tear-safe");
  let dir_clone = dir.clone();

  exec.block_on(async move {
    let cfg = RegionCfg::new(&dir_clone, 2, 32 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    cache.put(b"batch-1", b"val-1").await.expect("put1");

    let r0 = dir_clone.join("region_0000.acache");
    let snap_before_b2 = {
      let f = hio_fs::OpenOpt::new(Rc::clone(&driver))
        .read(true)
        .open(&r0)
        .await
        .expect("open r0");
      let st = f.stat().await.expect("stat");
      let (r, b) = f.read_exact_at(vec![0u8; st.size as usize], 0).await;
      r.expect("read");
      f.close().await.expect("close");
      b
    };

    cache.put(b"batch-2", b"val-2").await.expect("put2");
    cache.put(b"batch-3", b"val-3").await.expect("put3");
    cache.close().await.expect("close");

    // Sector 0 (RegionHdr) and Batch 1 must never be overwritten by subsequent flushes.
    let f = hio_fs::OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .expect("open r0");
    let st = f.stat().await.expect("stat");
    let (r, mut full) = f.read_exact_at(vec![0u8; st.size as usize], 0).await;
    r.expect("read full");
    assert_eq!(
      &full[..snap_before_b2.len()],
      snap_before_b2.as_slice(),
      "sector 0 and prior committed batches must remain untouched"
    );

    // Simulate power-loss tail tear inside Batch 3 (truncate mid-sector).
    full.truncate(4096 * 3 + 512);
    f.set_len(0).await.expect("reset len");
    let (wr, _) = f.write_all_at(full, 0).await;
    wr.expect("write torn tail");
    f.close().await.expect("close raw");

    let strict_err = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .err()
    .expect("strict must fail on torn tail");
    assert!(matches!(strict_err, DiskCacheErr::Corrupt));

    // Default Safe mode preserves Batch 1 & Batch 2 and truncates torn Batch 3 cleanly.
    let safe = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("safe reopen");
    assert_eq!(
      safe.get(b"batch-1").await.expect("b1").as_deref(),
      Some(b"val-1".as_slice())
    );
    assert_eq!(
      safe.get(b"batch-2").await.expect("b2").as_deref(),
      Some(b"val-2".as_slice())
    );
    assert_eq!(safe.get(b"batch-3").await.expect("b3"), None);

    // Subsequent writes append cleanly after truncated tail.
    safe.put(b"batch-4", b"val-4").await.expect("put4");
    safe.close().await.expect("close safe");
    let strict_after = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict after safe truncate");
    assert_eq!(
      strict_after.get(b"batch-4").await.expect("b4").as_deref(),
      Some(b"val-4".as_slice())
    );
  });
}

#[test]
fn region_reclaim_rejects_injected_old_epoch_frames() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = temp_dir("old-epoch");
  let dir_clone = dir.clone();

  exec.block_on(async move {
    let cfg = RegionCfg::new(&dir_clone, 2, 16 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    cache
      .put(b"old-epoch-key", &[0x55_u8; 4096])
      .await
      .expect("put old");

    let r0 = dir_clone.join("region_0000.acache");
    let saved_epoch1_batch = {
      let f = hio_fs::OpenOpt::new(Rc::clone(&driver))
        .read(true)
        .open(&r0)
        .await
        .expect("open r0");
      let st = f.stat().await.expect("stat");
      let (r, raw) = f.read_exact_at(vec![0u8; st.size as usize], 0).await;
      r.expect("read r0");
      f.close().await.expect("close");
      raw[4096..].to_vec()
    };

    // Advance into region 1 and reclaim region 0 onto epoch 3.
    cache
      .put(b"r1-fill", &[0x66_u8; 4096])
      .await
      .expect("put r1");
    cache
      .put(b"r0-new", &[0x77_u8; 4096])
      .await
      .expect("reclaim r0");
    assert!(cache.evicted_region_cnt() >= 1);
    cache.close().await.expect("close");

    // Inject the saved valid epoch-1 batch into reclaimed region 0 right after sector 0.
    let f = hio_fs::OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .expect("open r0 inject");
    let (wr, _) = f.write_all_at(saved_epoch1_batch, 4096).await;
    wr.expect("inject old epoch batch");
    f.close().await.expect("close inject");

    for mode in [RecoverMode::Safe, RecoverMode::Strict] {
      let err = RegionCache::open(Rc::clone(&driver), cfg.clone().with_recover_mode(mode))
        .await
        .err()
        .expect("injected old-epoch batch must be rejected");
      assert!(matches!(err, DiskCacheErr::Corrupt));
    }
  });
}

#[test]
fn region_open_rejects_unaligned_region_byte() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    for bad in [4096_u64, 8193_u64, 16 * 1024 + 512] {
      let err = RegionCache::open(
        Rc::clone(&driver),
        RegionCfg::new("/bad_align", 2, bad).with_direct(false),
      )
      .await
      .err()
      .expect("unaligned or too-small region_byte must fail");
      assert!(matches!(err, DiskCacheErr::InvalidCfg));
    }
  });
}

#[test]
fn hybrid_zero_copy_singleflight_eviction_write_and_hints() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let payload: Vec<u8> = (0_usize..16_384).map(|i| (i % 251) as u8).collect();
    let loader = MemLoader::new(payload.clone(), false);
    let disk = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new("/hybrid_test", 2, 32 * 1024).with_write_buf_byte(4096),
    )
    .await
    .expect("open disk");

    // Memory cap holds only 1 block of 4096 bytes -> inserting second evicts first into WriteOnEviction queue.
    let cfg = HybridCfg::new(4096)
      .with_write_policy(WritePolicy::WriteOnEviction)
      .with_write_queue_bounds(8, 128 * 1024);
    let cache = HybridCache::with_cfg(
      cfg,
      disk.clone(),
      loader.clone(),
      ProbabilisticAdmit::new(10_000),
    );

    let k1 = BlockKey {
      shard_id: 1,
      obj_id: 9,
      block_off: 0,
      block_len: 4096,
      block_kind: BlockKind::Meta,
    };
    let k2 = BlockKey {
      shard_id: 1,
      obj_id: 9,
      block_off: 4096,
      block_len: 4096,
      block_kind: BlockKind::Data,
    };
    let k_bypass = BlockKey {
      shard_id: 1,
      obj_id: 9,
      block_off: 8192,
      block_len: 4096,
      block_kind: BlockKind::Data,
    };

    // Concurrent singleflight coalescing onto one RangeLoader call.
    let c1 = cache.clone();
    let c2 = cache.clone();
    let f1 = spawn_local(async move {
      c1.fetch_block_rc_with(b"sst/1", k1, CacheHint::MetaHigh)
        .await
    });
    let f2 = spawn_local(async move {
      c2.fetch_block_rc_with(b"sst/1", k1, CacheHint::MetaHigh)
        .await
    });
    yield_now().await;
    assert_eq!(loader.calls.borrow().len(), 1);
    loader.open_gate();

    let b1 = f1.await.expect("f1 join").expect("b1");
    let b2 = f2.await.expect("f2 join").expect("b2");
    assert_eq!(&*b1, &payload[0..4096]);
    assert!(
      Rc::ptr_eq(&b1, &b2),
      "singleflight followers must share Rc allocation"
    );
    assert_eq!(cache.stats().obj_fetch, 1);
    assert_eq!(cache.stats().coalesced_hit, 1);
    // WriteOnEviction keeps disk untouched while block sits in S3-FIFO memory.
    assert!(disk.is_empty());

    // Zero-copy S3Fifo memory hit returns exact same Rc allocation.
    let hit = cache.fetch_block_rc(b"sst/1", k1).await.expect("mem hit");
    assert!(Rc::ptr_eq(&b1, &hit));
    assert_eq!(cache.stats().mem_hit, 1);

    // LowBypass skips both memory and disk tiers without evicting MetaHigh k1.
    let bypass = cache
      .fetch_block_rc_with(b"sst/1", k_bypass, CacheHint::LowBypass)
      .await
      .expect("bypass");
    assert_eq!(&*bypass, &payload[8192..12_288]);
    assert_eq!(cache.stats().bypass_cnt, 1);
    let _hit_after_bypass = cache
      .fetch_block_rc(b"sst/1", k1)
      .await
      .expect("still in mem");
    assert_eq!(cache.stats().mem_hit, 2);

    // Evicting k1 queues it onto bounded async write queue -> try_drain_writes flushes to disk.
    let b_k2 = cache.fetch_block_rc(b"sst/1", k2).await.expect("k2");
    assert_eq!(&*b_k2, &payload[4096..8192]);
    let _flushed = cache.try_drain_writes().await.expect("drain_writes");
    assert!(cache.stats().write_flushed >= 1);
    assert!(!disk.is_empty());

    // Shrink memory to 0 and fetch k1: must serve from disk without touching RangeLoader!
    cache.set_mem_max_byte(0);
    let calls_before = loader.calls.borrow().len();
    let disk_hit = cache.fetch_block_rc(b"sst/1", k1).await.expect("disk hit");
    assert_eq!(&*disk_hit, &payload[0..4096]);
    assert_eq!(loader.calls.borrow().len(), calls_before);
    assert!(cache.stats().disk_hit >= 1);
  });
}

#[test]
fn admission_reject_and_throttle_bound_nvme_writes() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let payload = vec![0x7au8; 8192];
    let loader = MemLoader::new(payload, true);
    let disk = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new("/throttle_test", 2, 16 * 1024),
    )
    .await
    .expect("disk");

    // RejectAllAdmit blocks all NVMe writes on WriteThrough.
    let reject_cache = HybridCache::with_cfg(
      HybridCfg::new(4096).with_write_policy(WritePolicy::WriteThrough),
      disk.clone(),
      loader.clone(),
      RejectAllAdmit,
    );
    let k_data = BlockKey {
      shard_id: 2,
      obj_id: 1,
      block_off: 0,
      block_len: 4096,
      block_kind: BlockKind::Data,
    };
    let _ = reject_cache
      .fetch_block(b"sst", k_data)
      .await
      .expect("fetch");
    assert_eq!(reject_cache.stats().write_rejected, 1);
    assert_eq!(reject_cache.stats().write_queued, 0);

    // Throttle limits write burst cleanly.
    let throttled = HybridCache::with_cfg(
      HybridCfg::new(4096)
        .with_write_policy(WritePolicy::WriteThrough)
        .with_write_throttle(1000, 4096),
      disk,
      loader,
      ProbabilisticAdmit::new(10_000),
    );
    let k2 = BlockKey {
      shard_id: 2,
      obj_id: 2,
      block_off: 4096,
      block_len: 4096,
      block_kind: BlockKind::Data,
    };
    let _ = throttled
      .fetch_block(b"sst", k_data)
      .await
      .expect("first burst");
    let _ = throttled
      .fetch_block(b"sst", k2)
      .await
      .expect("second exceeds burst");
    assert_eq!(throttled.stats().write_queued, 1);
    assert_eq!(throttled.stats().write_throttled, 1);

    let th = Throttle::new(1000, 1000);
    assert!(th.try_consume(600, 1_000_000_000));
    assert!(!th.try_consume(600, 1_000_000_000));
    // After 500 ms (+500 tokens => 900 tokens total), 600 succeeds!
    assert!(th.try_consume(600, 1_500_000_000));
  });
}

struct DirectEnforcingDriver {
  inner: Rc<MockDriver>,
}

impl DirectEnforcingDriver {
  fn new() -> Self {
    let (inner, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
    Self { inner }
  }
}

impl Clock for DirectEnforcingDriver {
  fn now_ns(&self) -> u64 {
    self.inner.now_ns()
  }
}

impl IoDriver for DirectEnforcingDriver {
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

impl FsDriver for DirectEnforcingDriver {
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
    let align = hio_buf::io_align().max(4096);
    let len = buf.buf_len();
    if !off.is_multiple_of(align as u64) || len == 0 || !len.is_multiple_of(align) {
      return (
        Err(HioIoError::from(IoError::new(
          IoErrorKind::InvalidInput,
          "unaligned O_DIRECT read",
        ))),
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
    let align = hio_buf::io_align().max(4096);
    let len = buf.buf_len();
    if !off.is_multiple_of(align as u64) || len == 0 || !len.is_multiple_of(align) {
      return (
        Err(HioIoError::from(IoError::new(
          IoErrorKind::InvalidInput,
          "unaligned O_DIRECT write",
        ))),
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

impl FsExtDriver for DirectEnforcingDriver {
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

#[test]
fn region_default_direct_recovers_zero_padded_tail_strict_and_safe() {
  let driver = Rc::new(DirectEnforcingDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/direct_zero_tail");

  exec.block_on(async move {
    let align = hio_buf::io_align().max(4096) as u64;
    let region_byte = align * 8;
    let cfg = RegionCfg::new(dir, 2, region_byte).with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open direct");
    cache.put(b"dk-1", b"dv-1").await.expect("put 1");
    cache.put(b"dk-2", b"dv-2").await.expect("put 2");
    cache.close().await.expect("close");

    // Preallocate / extend region_0000 with sector-aligned zero tail up to full `region_byte`.
    let r0 = dir.join("region_0000.acache");
    let raw_file = hio_fs::OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .expect("open raw");
    raw_file.set_len(region_byte).await.expect("extend zeroes");
    raw_file.close().await.expect("close raw");

    for mode in [RecoverMode::Safe, RecoverMode::Strict] {
      let reopened = RegionCache::open(Rc::clone(&driver), cfg.clone().with_recover_mode(mode))
        .await
        .expect("direct zero-tail recovery must succeed");
      assert_eq!(reopened.get(b"dk-1").await.expect("get1").as_deref(), Some(b"dv-1".as_slice()));
      assert_eq!(reopened.get(b"dk-2").await.expect("get2").as_deref(), Some(b"dv-2".as_slice()));
      reopened.close().await.expect("close reopened");
    }
  });
}

#[test]
fn region_default_direct_recovers_unaligned_513b_torn_tail_safe() {
  let driver = Rc::new(DirectEnforcingDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/direct_torn_tail");

  exec.block_on(async move {
    let align = hio_buf::io_align().max(4096) as u64;
    let region_byte = align * 8;
    let cfg = RegionCfg::new(dir, 2, region_byte).with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open direct");
    cache.put(b"dk-a", b"dv-a").await.expect("put a");
    cache.put(b"dk-b", b"dv-b").await.expect("put b");
    cache.close().await.expect("close");

    // Append 513 unaligned torn bytes at EOF using unbuffered-off raw handle.
    let r0 = dir.join("region_0000.acache");
    let raw_file = hio_fs::OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .expect("open raw");
    let st = raw_file.stat().await.expect("stat");
    raw_file.set_len(st.size + 513).await.expect("append torn 513b");
    raw_file.close().await.expect("close raw");

    let strict_err = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .err()
    .expect("strict must reject unaligned tail");
    assert!(matches!(strict_err, DiskCacheErr::Corrupt));

    let safe = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("safe must truncate 513b torn tail without unaligned O_DIRECT read");
    assert_eq!(safe.get(b"dk-a").await.expect("a").as_deref(), Some(b"dv-a".as_slice()));
    assert_eq!(safe.get(b"dk-b").await.expect("b").as_deref(), Some(b"dv-b".as_slice()));
    safe.put(b"dk-c", b"dv-c").await.expect("put c after truncate");
    safe.close().await.expect("close safe");

    let strict_after = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict after safe truncate");
    assert_eq!(
      strict_after.get(b"dk-c").await.expect("c").as_deref(),
      Some(b"dv-c".as_slice())
    );
  });
}

#[test]
fn os4_01_remove_persists_tombstone_preventing_restart_resurrection() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/os4_01_tombstone");

  exec.block_on(async move {
    let cfg = RegionCfg::new(dir, 2, 32 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    cache.put(b"k-del", b"stale-v1").await.expect("put del");
    cache.put(b"k-keep", b"live-v2").await.expect("put keep");
    cache.flush().await.expect("flush");

    assert!(cache.remove(b"k-del"));
    assert!(!cache.remove(b"k-del"));
    cache.flush().await.expect("flush tombstone");
    cache.close().await.expect("close");

    for mode in [RecoverMode::Safe, RecoverMode::Strict] {
      let reopened = RegionCache::open(Rc::clone(&driver), cfg.clone().with_recover_mode(mode))
        .await
        .expect("reopen with tombstone");
      assert_eq!(
        reopened.get(b"k-del").await.expect("get del"),
        None,
        "deleted key must not resurrect after reopen ({mode:?})"
      );
      assert_eq!(
        reopened.get(b"k-keep").await.expect("get keep").as_deref(),
        Some(b"live-v2".as_slice())
      );
      reopened.close().await.expect("close reopened");
    }
  });
}

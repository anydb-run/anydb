//! Integration tests for Foyer-aligned `RegionCache` and `HybridCache` (`hio_cache`).

use core::{
  cell::RefCell,
  future::Future,
  mem::take,
  pin::Pin,
  task::{Context, Poll, Waker},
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
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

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
      .with_recover_mode(RecoverMode::Quiet);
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
fn region_bitrot_quiet_miss_vs_strict_error() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = temp_dir("bitrot");
  let dir_clone = dir.clone();

  exec.block_on(async move {
    let cfg = RegionCfg::new(&dir_clone, 2, 4096)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open");
    cache
      .put(b"hot-block", b"clean-payload")
      .await
      .expect("put");
    cache.flush().await.expect("flush");
    assert_eq!(
      cache.get(b"hot-block").await.expect("get").as_deref(),
      Some(b"clean-payload".as_slice())
    );
    cache.close().await.expect("close");

    // Flip last payload byte on real filesystem via host std::fs vs mock: note
    // MockDriver keeps virtual FS in-memory; verify bitrot via corrupted buffer
    // write or real FS test if using Host! Wait: MockDriver is virtual FS!
    // Check Strict recovery error directly by corrupting a region file via File::open!
    let r0 = dir_clone.join("region_0000.acache");
    let file = hio_fs::OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .expect("open raw region");
    let stat = file.stat().await.expect("stat");
    let (r, mut buf) = file.read_exact_at(vec![0u8; stat.size as usize], 0).await;
    r.expect("read raw");
    let last = buf.len() - 1;
    buf[last] ^= 0xff;
    let (wr, _) = file.write_all_at(buf, 0).await;
    wr.expect("write corrupt byte");
    file.close().await.expect("close raw");

    let err = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .err()
    .expect("strict must fail on bitrot");
    assert!(matches!(err, DiskCacheErr::Corrupt));

    let quiet = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Quiet),
    )
    .await
    .expect("quiet ignores torn/corrupt tail");
    assert_eq!(quiet.get(b"hot-block").await.expect("get quiet"), None);
    assert!(quiet.is_empty());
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
      Rc::new(ProbabilisticAdmit::new(10_000)),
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
      Rc::new(RejectAllAdmit),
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
      Rc::new(ProbabilisticAdmit::new(10_000)),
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

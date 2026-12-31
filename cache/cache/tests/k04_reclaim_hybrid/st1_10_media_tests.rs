use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{path::Path, rc::Rc};

use hio_cache::{
  AlwaysAdmit, BlockKey, CacheBytes, CacheHint, HybridCache, HybridCfg, HybridLoadErr, RecoverMode,
  RegionCache, RegionCfg, WritePolicy,
};
use hio_exec::{Executor, spawn_local, timeout, yield_now};
use hio_fs::OpenOpt;

use crate::{
  common::mk_key,
  gate::{GateState, GateWait},
  harness::FixedMockDriver,
};

struct MediaOrigin {
  calls: Cell<usize>,
  gate: Rc<RefCell<GateState>>,
  fail_next: RefCell<Option<HybridLoadErr>>,
}

impl MediaOrigin {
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

/// Yields until the loader has been entered, bounded by the executor's
/// cooperative harvest window.
///
/// The spawned leader must first complete a positional read through the mock
/// driver, which only advances inside `submit_wait`. The executor reaches that
/// harvest once its cooperative poll budget of `COOP_BUDGET` (61) self-waking
/// root polls runs out, so a shorter yield loop observes `calls == 0` while the
/// read is merely still queued in the driver.
async fn wait_origin_calls(origin: &MediaOrigin) {
  for _ in 0..256 {
    if origin.calls.get() >= 1 {
      return;
    }
    yield_now().await;
  }
  panic!("origin loader was never entered");
}

async fn seed_two_regions(
  disk: &RegionCache<FixedMockDriver>,
  k0: BlockKey,
  k1: BlockKey,
  align: usize,
) {
  let fill_len = align.saturating_sub(128).max(512);
  disk
    .put(&k0.encode(), &vec![0x11_u8; k0.block_len as usize])
    .await
    .expect("put k0");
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

async fn corrupt_region_entry(
  driver: &Rc<FixedMockDriver>,
  root: &Path,
  file_name: &str,
  key: &[u8],
) {
  let path = root.join(file_name);
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .write(true)
    .open(&path)
    .await
    .expect("open raw region");
  let stat = file.stat().await.expect("stat raw region");
  let (res, mut raw) = file.read_exact_at(vec![0_u8; stat.size as usize], 0).await;
  res.expect("read raw region");
  let pos = raw
    .windows(key.len())
    .position(|w| w == key)
    .expect("entry key in raw region");
  raw[pos + key.len()] ^= 0xff;
  let (write_res, _) = file.write_all_at(raw, 0).await;
  write_res.expect("write corrupt region");
  file.close().await.expect("close raw region");
}

#[test]
fn st1_10_corrupt_frame_singleflight_falls_back_once_and_quarantines_region() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = hio_buf::io_align();
    let root = Path::new("/st1_10_corrupt_once");
    let cfg = RegionCfg::new(root, 2, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let k0 = mk_key(10, 0, 512);
    let k1 = mk_key(11, 0, 512);
    seed_two_regions(&disk, k0, k1, align).await;
    disk.flush().await.expect("flush");
    corrupt_region_entry(&driver, root, "region_0000.acache", &k0.encode()).await;

    let cache = Rc::new(HybridCache::with_cfg(
      HybridCfg::new(4096).with_write_policy(WritePolicy::WriteThrough),
      disk,
      AlwaysAdmit,
    ));
    let origin = MediaOrigin::new(false);
    let writes_before = driver.write_cnt.get();

    let mut waiters = Vec::with_capacity(16);
    for _ in 0..16 {
      let c = Rc::clone(&cache);
      let o = Rc::clone(&origin);
      waiters.push(spawn_local(async move {
        c.get_or_load_with(k0, CacheHint::Normal, || o.fetch(k0, 0xa5))
          .await
      }));
    }
    wait_origin_calls(&origin).await;
    assert_eq!(origin.calls.get(), 1);
    origin.open_gate();
    for waiter in waiters {
      let got = waiter
        .await
        .expect("join")
        .expect("corrupt local frame must fall back to origin once");
      assert_eq!(got.as_slice(), &[0xa5_u8; 512]);
    }
    assert_eq!(origin.calls.get(), 1);
    assert_eq!(
      driver.write_cnt.get(),
      writes_before,
      "corrupt fallback must not write back into the quarantined region"
    );

    cache.set_mem_max_byte(0);
    cache.set_mem_max_byte(4096);
    let reads_before = driver.read_cnt.get();
    assert!(
      cache
        .get_fenced_bytes(k0)
        .await
        .expect("fenced k0")
        .is_none(),
      "quarantined region 0 must miss without disk IO"
    );
    assert_eq!(driver.read_cnt.get(), reads_before);
    let hit_k1 = cache
      .get_fenced_bytes(k1)
      .await
      .expect("fenced k1")
      .expect("healthy region 1 must still hit");
    assert_eq!(hit_k1.as_slice(), &[0x22_u8; 512]);
    assert_eq!(origin.calls.get(), 1);

    timeout(Duration::from_secs(2), cache.close())
      .await
      .expect("close timeout")
      .expect("close ok");
  }));
}

#[test]
fn st1_10_corrupt_frame_propagates_authority_corrupt_once_without_retry() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = hio_buf::io_align();
    let root = Path::new("/st1_10_corrupt_origin_err");
    let cfg = RegionCfg::new(root, 2, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let k0 = mk_key(20, 0, 512);
    disk
      .put(&k0.encode(), &vec![0x11_u8; 512])
      .await
      .expect("put k0");
    disk.flush().await.expect("flush");
    corrupt_region_entry(&driver, root, "region_0000.acache", &k0.encode()).await;

    let cache = Rc::new(HybridCache::new(4096, disk));
    let origin = MediaOrigin::new(false);
    *origin.fail_next.borrow_mut() = Some(HybridLoadErr::CorruptChecksum);

    let mut waiters = Vec::with_capacity(8);
    for _ in 0..8 {
      let c = Rc::clone(&cache);
      let o = Rc::clone(&origin);
      waiters.push(spawn_local(async move {
        c.get_or_load_with(k0, CacheHint::Normal, || o.fetch(k0, 0x99))
          .await
      }));
    }
    wait_origin_calls(&origin).await;
    assert_eq!(origin.calls.get(), 1);
    origin.open_gate();
    for waiter in waiters {
      let err = waiter
        .await
        .expect("join")
        .expect_err("authority corruption must propagate");
      assert!(
        matches!(err, HybridLoadErr::CorruptChecksum),
        "expected CorruptChecksum verbatim, got {err:?}"
      );
    }
    assert_eq!(origin.calls.get(), 1);
    assert_eq!(cache.tracked_flight_cnt(), 0);

    let reads_before = driver.read_cnt.get();
    assert!(
      cache
        .get_fenced_bytes(k0)
        .await
        .expect("fenced k0")
        .is_none(),
      "corrupt region must stay quarantined after origin failure"
    );
    assert_eq!(driver.read_cnt.get(), reads_before);

    timeout(Duration::from_secs(2), cache.close())
      .await
      .expect("close timeout")
      .expect("close ok");
  }));
}

#[test]
fn st1_10_corrupt_leader_cancel_does_not_hang_100_waiters() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let align = hio_buf::io_align();
    let root = Path::new("/st1_10_corrupt_cancel");
    let cfg = RegionCfg::new(root, 2, (4 * align) as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let k0 = mk_key(60, 0, 256);
    disk
      .put(&k0.encode(), &vec![0x11_u8; 256])
      .await
      .expect("put k0");
    disk.flush().await.expect("flush");
    corrupt_region_entry(&driver, root, "region_0000.acache", &k0.encode()).await;

    let cache = Rc::new(HybridCache::new(4096, disk));
    let origin = MediaOrigin::new(false);
    let lead = {
      let c = Rc::clone(&cache);
      let o = Rc::clone(&origin);
      spawn_local(async move {
        c.get_or_load_with(k0, CacheHint::Normal, || o.fetch(k0, 0xc1))
          .await
      })
    };
    wait_origin_calls(&origin).await;
    assert_eq!(origin.calls.get(), 1);

    let mut waiters = Vec::with_capacity(100);
    for _ in 0..100 {
      let c = Rc::clone(&cache);
      let o = Rc::clone(&origin);
      waiters.push(spawn_local(async move {
        c.get_or_load_with(k0, CacheHint::Normal, || o.fetch(k0, 0xc1))
          .await
      }));
    }
    yield_now().await;
    drop(lead);
    yield_now().await;
    origin.open_gate();

    timeout(Duration::from_secs(2), async {
      for waiter in waiters {
        let got = waiter.await.expect("join").expect("waiter ok");
        assert_eq!(got.as_slice(), &[0xc1_u8; 256]);
      }
    })
    .await
    .expect("100 waiters must not hang after corrupt-fault leader cancel");
    assert!(
      origin.calls.get() <= 2,
      "expected at most 1 replacement load, got {}",
      origin.calls.get()
    );
    assert_eq!(cache.tracked_flight_cnt(), 0);

    timeout(Duration::from_secs(2), cache.close())
      .await
      .expect("close timeout")
      .expect("close ok");
  }));
}

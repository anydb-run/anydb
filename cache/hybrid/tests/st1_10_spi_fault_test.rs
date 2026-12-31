mod common;

use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  task::{Poll, Waker},
  time::Duration,
};
use std::{fs, fs::OpenOptions, rc::Rc};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_spi_cache::{
  BlockCache, BlockKey, BlockLoader, CacheErr, CacheHint, CachePayload, CacheResult,
};
use common::{GateState, GateWait, make_key, run_async, temp_dir};
use hio::{Runtime, spawn_local, try_current_driver, yield_now};
use hio_buf::AlignedBuf;
use hio_cache::{AlwaysAdmit, ENTRY_HDR_LEN, HybridCfg, RegionCfg, WritePolicy};
use hio_exec::timeout;

struct FaultSpiLoader {
  calls: Cell<u32>,
  payload: RefCell<Vec<u8>>,
  fail_next: RefCell<Option<CacheErr>>,
  gate: Rc<RefCell<GateState>>,
  call_waker: RefCell<Option<Waker>>,
}

impl FaultSpiLoader {
  fn new(payload: Vec<u8>, open: bool) -> Self {
    Self {
      calls: Cell::new(0),
      payload: RefCell::new(payload),
      fail_next: RefCell::new(None),
      gate: GateState::new(open),
      call_waker: RefCell::new(None),
    }
  }

  fn open_gate(&self) {
    GateState::open_all(&self.gate);
  }

  async fn wait_for_calls(&self, target: u32) {
    poll_fn(|cx| {
      if self.calls.get() >= target {
        Poll::Ready(())
      } else {
        *self.call_waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }
}

impl FaultSpiLoader {
  async fn load_vec(&self, _key: BlockKey) -> CacheResult<Vec<u8>> {
    self.calls.set(self.calls.get() + 1);
    if let Some(waker) = self.call_waker.borrow_mut().take() {
      waker.wake();
    }
    GateWait {
      state: Rc::clone(&self.gate),
    }
    .await;
    if let Some(err) = self.fail_next.borrow_mut().take() {
      return Err(err);
    }
    Ok(self.payload.borrow().clone())
  }
}

impl BlockLoader for FaultSpiLoader {
  async fn load_payload(&self, key: BlockKey) -> CacheResult<CachePayload> {
    let bytes = self.load_vec(key).await?;
    Ok(CachePayload::Slice(Rc::from(bytes)))
  }
}

#[test]
fn st1_10_spi_get_short_read_returns_none_while_corrupt_returns_corrupt_checksum() {
  let rt = Runtime::new().unwrap();
  let dir_corrupt = temp_dir("anydb-hybrid-spi", "st1-10-corrupt");
  let dir_short = temp_dir("anydb-hybrid-spi", "st1-10-short");

  rt.block_on(hio_exec::cold_pin(|| async {
    let driver = try_current_driver().expect("active hio driver");
    let align = hio_buf::io_align();
    let region_byte = (4 * align) as u64;

    // 1. Checksum corruption on BlockCache::get must continue returning CorruptChecksum.
    let disk_corrupt = open_region_cache(
      Rc::clone(&driver),
      RegionCfg::new(&dir_corrupt, 2, region_byte)
        .with_write_buf_byte(0)
        .with_direct(false),
    )
    .await
    .unwrap();
    let cache_corrupt = HybridCache::with_cfg(
      HybridCfg::new(8192).with_write_policy(WritePolicy::WriteThrough),
      disk_corrupt,
      AlwaysAdmit,
    );
    let k1 = make_key(1, 0, 4096);
    cache_corrupt
      .put(
        k1,
        AlignedBuf::from_slice(&[0x5a_u8; 4096]),
        CacheHint::Normal,
      )
      .unwrap();
    cache_corrupt.try_drain_writes().await.unwrap();
    cache_corrupt.set_mem_max_byte(1);
    cache_corrupt.set_mem_max_byte(8192);

    let r0_corrupt = dir_corrupt.join("region_0000.acache");
    let mut raw = fs::read(&r0_corrupt).unwrap();
    let entry_off = raw
      .windows(4)
      .rposition(|w| w == b"ACCH")
      .expect("entry frame");
    raw[entry_off + ENTRY_HDR_LEN + 29] ^= 0xff;
    fs::write(&r0_corrupt, raw).unwrap();

    let corrupt_err = cache_corrupt
      .get(k1)
      .await
      .expect_err("checksum mismatch must still return CorruptChecksum");
    assert!(matches!(corrupt_err, CacheErr::CorruptChecksum));
    cache_corrupt.close().await.unwrap();

    // 2. Real OS short read on BlockCache::get degrades to Ok(None) cleanly without masking key errors.
    let disk_short = open_region_cache(
      driver,
      RegionCfg::new(&dir_short, 2, region_byte)
        .with_write_buf_byte(0)
        .with_direct(false),
    )
    .await
    .unwrap();
    let cache_short = HybridCache::with_cfg(
      HybridCfg::new(8192).with_write_policy(WritePolicy::WriteThrough),
      disk_short,
      AlwaysAdmit,
    );
    let k2 = make_key(2, 0, 4096);
    cache_short
      .put(
        k2,
        AlignedBuf::from_slice(&[0x7b_u8; 4096]),
        CacheHint::Normal,
      )
      .unwrap();
    cache_short.try_drain_writes().await.unwrap();
    cache_short.set_mem_max_byte(1);
    cache_short.set_mem_max_byte(8192);

    let r0_short = dir_short.join("region_0000.acache");
    let f = OpenOptions::new().write(true).open(&r0_short).unwrap();
    f.set_len(align as u64 + 16).unwrap();
    drop(f);

    let got = cache_short
      .get(k2)
      .await
      .expect("short read on BlockCache::get must degrade to Ok(None)");
    assert!(got.is_none());

    let zero_key = make_key(2, 0, 0);
    assert!(matches!(
      cache_short.get(zero_key).await,
      Err(CacheErr::BlockTooLarge { byte_len: 0 })
    ));
    assert!(matches!(
      cache_short.put(k2, AlignedBuf::from_slice(&[0_u8; 64]), CacheHint::Normal),
      Err(CacheErr::InvalidKey)
    ));
    cache_short.close().await.unwrap();
  }));

  let _ = fs::remove_dir_all(&dir_corrupt);
  let _ = fs::remove_dir_all(&dir_short);
}

#[test]
fn st1_10_spi_get_or_load_short_read_singleflight_once_and_origin_error() {
  run_async(|| async move {
    let dir_ok = temp_dir("anydb-hybrid-spi", "st1-10-spi-sf");
    let dir_err = temp_dir("anydb-hybrid-spi", "st1-10-spi-err");
    let driver = try_current_driver().expect("active hio driver");
    let align = hio_buf::io_align();
    let region_byte = (4 * align) as u64;

    // 1. Short read during BlockCache::get_or_load coalesces 8 waiters into 1 origin fetch.
    let disk_ok = open_region_cache(
      Rc::clone(&driver),
      RegionCfg::new(&dir_ok, 2, region_byte)
        .with_write_buf_byte(0)
        .with_direct(false),
    )
    .await
    .unwrap();
    let cache_ok = Rc::new(HybridCache::with_cfg(
      HybridCfg::new(8192).with_write_policy(WritePolicy::WriteThrough),
      disk_ok,
      AlwaysAdmit,
    ));
    let k1 = make_key(10, 0, 4096);
    cache_ok
      .put(
        k1,
        AlignedBuf::from_slice(&[0x11_u8; 4096]),
        CacheHint::Normal,
      )
      .unwrap();
    cache_ok.try_drain_writes().await.unwrap();
    cache_ok.set_mem_max_byte(1);
    cache_ok.set_mem_max_byte(8192);

    let r0_ok = dir_ok.join("region_0000.acache");
    let f_ok = OpenOptions::new().write(true).open(&r0_ok).unwrap();
    f_ok.set_len(align as u64 + 8).unwrap();
    drop(f_ok);

    let expected = vec![0x9c_u8; 4096];
    let loader_ok = Rc::new(FaultSpiLoader::new(expected.clone(), false));
    let mut tasks = Vec::with_capacity(8);
    for _ in 0..8 {
      let c = Rc::clone(&cache_ok);
      let l = Rc::clone(&loader_ok);
      tasks.push(spawn_local(async move {
        c.get_or_load(k1, &*l, CacheHint::Normal).await
      }));
    }
    yield_now().await;
    timeout(Duration::from_secs(2), loader_ok.wait_for_calls(1))
      .await
      .expect("leader must invoke origin loader after disk short read");
    assert_eq!(loader_ok.calls.get(), 1);
    loader_ok.open_gate();

    let mut ptrs = Vec::with_capacity(8);
    for t in tasks {
      let blk = t.await.unwrap().expect("all waiters must succeed");
      assert_eq!(&*blk, expected.as_slice());
      ptrs.push(blk.as_ptr());
    }
    assert!(ptrs.iter().all(|&p| p == ptrs[0]));
    assert_eq!(loader_ok.calls.get(), 1);
    cache_ok.close().await.unwrap();

    // 2. Short read + origin failure propagates origin error verbatim once across singleflight waiters.
    let disk_err = open_region_cache(
      driver,
      RegionCfg::new(&dir_err, 2, region_byte)
        .with_write_buf_byte(0)
        .with_direct(false),
    )
    .await
    .unwrap();
    let cache_err = Rc::new(HybridCache::with_cfg(
      HybridCfg::new(8192).with_write_policy(WritePolicy::WriteThrough),
      disk_err,
      AlwaysAdmit,
    ));
    let k2 = make_key(11, 0, 4096);
    cache_err
      .put(
        k2,
        AlignedBuf::from_slice(&[0x22_u8; 4096]),
        CacheHint::Normal,
      )
      .unwrap();
    cache_err.try_drain_writes().await.unwrap();
    cache_err.set_mem_max_byte(1);
    cache_err.set_mem_max_byte(8192);

    let r0_err = dir_err.join("region_0000.acache");
    let f_err = OpenOptions::new().write(true).open(&r0_err).unwrap();
    f_err.set_len(align as u64 + 8).unwrap();
    drop(f_err);

    let loader_err = Rc::new(FaultSpiLoader::new(expected, false));
    *loader_err.fail_next.borrow_mut() = Some(CacheErr::OriginUnavailable("remote down".into()));
    let mut err_tasks = Vec::with_capacity(4);
    for _ in 0..4 {
      let c = Rc::clone(&cache_err);
      let l = Rc::clone(&loader_err);
      err_tasks.push(spawn_local(async move {
        c.get_or_load(k2, &*l, CacheHint::Normal).await
      }));
    }
    yield_now().await;
    timeout(Duration::from_secs(2), loader_err.wait_for_calls(1))
      .await
      .expect("leader must invoke origin loader after disk short read");
    assert_eq!(loader_err.calls.get(), 1);
    loader_err.open_gate();

    for t in err_tasks {
      let err = t.await.unwrap().expect_err("origin error must propagate");
      assert_eq!(err, CacheErr::OriginUnavailable("remote down".into()));
    }
    assert_eq!(loader_err.calls.get(), 1);
    cache_err.close().await.unwrap();
    let _ = fs::remove_dir_all(&dir_ok);
    let _ = fs::remove_dir_all(&dir_err);
  });
}

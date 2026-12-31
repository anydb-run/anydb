use std::{path::Path, rc::Rc};

use hio_buf::AlignedBuf;
use hio_cache::{
  AlwaysAdmit, BlockKey, BlockKind, CacheBytes, CacheHint, DiskCacheErr, HybridCache, HybridCfg,
  PutOutcome, RecoverMode, RegionCache, RegionCfg, RejectAllAdmit, Throttle, WritePolicy,
};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

use super::MemLoader;
use crate::common::mk_key;

#[test]
fn hybrid_zero_copy_singleflight_eviction_write_and_hints() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async move {
    let payload: Vec<u8> = (0_usize..16_384).map(|i| (i % 251) as u8).collect();
    let loader = MemLoader::new(payload.clone(), false);
    let disk = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new("/hybrid_test", 2, 8 * hio_buf::io_align() as u64).with_write_buf_byte(4096),
    )
    .await
    .expect("open disk");

    // Memory cap holds only 1 block of 4096 bytes -> inserting second evicts first into WriteOnEviction queue.
    let cfg = HybridCfg::new(4096)
      .with_write_policy(WritePolicy::WriteOnEviction)
      .with_write_queue_bounds(8, 128 * 1024);
    let cache = HybridCache::with_cfg(cfg, disk.clone(), AlwaysAdmit);

    let k1 = BlockKey {
      shard_id: 1,
      obj_id: 9,
      block_off: 0,
      block_len: 4096,
      block_kind: BlockKind::Meta,
    };
    let k2 = mk_key(9, 4096, 4096);
    let k_bypass = mk_key(9, 8192, 4096);

    // Concurrent singleflight coalescing onto one origin load.
    let c1 = cache.clone();
    let c2 = cache.clone();
    let l1 = loader.clone();
    let l2 = loader.clone();
    let f1 = spawn_local(async move {
      l1.fetch_block_rc_with(&c1, b"sst/1", k1, CacheHint::MetaHigh)
        .await
    });
    let f2 = spawn_local(async move {
      l2.fetch_block_rc_with(&c2, b"sst/1", k1, CacheHint::MetaHigh)
        .await
    });
    yield_now().await;
    assert_eq!(loader.calls.borrow().len(), 1);
    loader.open_gate();

    let b1 = f1.await.expect("f1 join").expect("b1");
    let b2 = f2.await.expect("f2 join").expect("b2");
    assert_eq!(&*b1, &payload[0..4096]);
    assert!(
      CacheBytes::ptr_eq(&b1, &b2),
      "singleflight followers must share Rc allocation"
    );
    assert_eq!(cache.stats().obj_fetch, 1);
    assert_eq!(cache.stats().coalesced_hit, 1);
    // WriteOnEviction keeps disk untouched while block sits in S3-FIFO memory.
    assert!(disk.is_empty());

    // Zero-copy S3Fifo memory hit returns exact same Rc allocation.
    let hit = loader
      .fetch_block_rc(&cache, b"sst/1", k1)
      .await
      .expect("mem hit");
    assert!(CacheBytes::ptr_eq(&b1, &hit));
    assert_eq!(cache.stats().mem_hit, 1);

    // LowBypass skips both memory and disk tiers without evicting MetaHigh k1.
    let bypass = loader
      .fetch_block_rc_with(&cache, b"sst/1", k_bypass, CacheHint::LowBypass)
      .await
      .expect("bypass");
    assert_eq!(&*bypass, &payload[8192..12_288]);
    assert_eq!(cache.stats().bypass_cnt, 1);
    let _hit_after_bypass = loader
      .fetch_block_rc(&cache, b"sst/1", k1)
      .await
      .expect("still in mem");
    assert_eq!(cache.stats().mem_hit, 2);

    // Evicting k1 queues it onto bounded async write queue -> try_drain_writes flushes to disk.
    let b_k2 = loader
      .fetch_block_rc(&cache, b"sst/1", k2)
      .await
      .expect("k2");
    assert_eq!(&*b_k2, &payload[4096..8192]);
    let _flushed = cache.try_drain_writes().await.expect("drain_writes");
    assert!(cache.stats().write_flushed >= 1);
    assert!(!disk.is_empty());

    // Shrink memory to 0 and fetch k1: must serve from disk without touching origin loader!
    cache.set_mem_max_byte(0);
    let calls_before = loader.calls.borrow().len();
    let disk_hit = loader
      .fetch_block_rc(&cache, b"sst/1", k1)
      .await
      .expect("disk hit");
    assert_eq!(&*disk_hit, &payload[0..4096]);
    assert_eq!(loader.calls.borrow().len(), calls_before);
    assert!(cache.stats().disk_hit >= 1);
  }));
}

#[test]
fn admission_reject_and_throttle_bound_nvme_writes() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async move {
    let payload = vec![0x7au8; 8192];
    let loader = MemLoader::new(payload, true);
    let disk = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new("/throttle_test", 2, 4 * hio_buf::io_align() as u64),
    )
    .await
    .expect("disk");

    // RejectAllAdmit blocks all NVMe writes on WriteThrough.
    let reject_cache = HybridCache::with_cfg(
      HybridCfg::new(4096).with_write_policy(WritePolicy::WriteThrough),
      disk.clone(),
      RejectAllAdmit,
    );
    let k_data = BlockKey {
      shard_id: 2,
      obj_id: 1,
      block_off: 0,
      block_len: 4096,
      block_kind: BlockKind::Data,
    };
    let _ = loader
      .fetch_block_rc(&reject_cache, b"sst", k_data)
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
      AlwaysAdmit,
    );
    let k2 = BlockKey {
      shard_id: 2,
      obj_id: 2,
      block_off: 4096,
      block_len: 4096,
      block_kind: BlockKind::Data,
    };
    let _ = loader
      .fetch_block_rc(&throttled, b"sst", k_data)
      .await
      .expect("first burst");
    let _ = loader
      .fetch_block_rc(&throttled, b"sst", k2)
      .await
      .expect("second exceeds burst");
    assert_eq!(throttled.stats().write_queued, 1);
    assert_eq!(throttled.stats().write_throttled, 1);

    let th = Throttle::new(1000, 1000);
    assert!(th.try_consume(600, 1_000_000_000));
    assert!(!th.try_consume(600, 1_000_000_000));
    // After 500 ms (+500 tokens => 900 tokens total), 600 succeeds!
    assert!(th.try_consume(600, 1_500_000_000));
  }));
}

#[test]
fn os4_01_remove_persists_tombstone_preventing_restart_resurrection() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/os4_01_tombstone");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let cfg = RegionCfg::new(dir, 2, 8 * hio_buf::io_align() as u64)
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
        reopened.get_rc(b"k-del").await.expect("get del"),
        None,
        "deleted key must not resurrect after reopen ({mode:?})"
      );
      assert_eq!(
        reopened
          .get_rc(b"k-keep")
          .await
          .expect("get keep")
          .as_deref(),
        Some(b"live-v2".as_slice())
      );
      reopened.close().await.expect("close reopened");
    }
  }));
}

#[test]
fn rl6_05_recover_none_removes_stale_region_files_preventing_strict_resurrection() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/rl6_05_recover_none_stale");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let cfg = RegionCfg::new(dir, 2, 4 * hio_buf::io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0);

    // Phase 1: write across both regions so region_0001 gets epoch=2 with stale key.
    let c1 = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::None),
    )
    .await
    .expect("open phase1");
    for i in 0_u8..4 {
      let mut key = [0_u8; 8];
      key[0] = i;
      c1.put(&key, &[0xaa_u8; 3072]).await.expect("put fill p1");
    }
    c1.put(b"old-r1", b"stale-region1")
      .await
      .expect("put old-r1");
    assert!(c1.contains(b"old-r1"));
    c1.close().await.expect("close p1");

    // Phase 2: reopen with RecoverMode::None, write only fresh key in region_0000, close.
    let c2 = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::None),
    )
    .await
    .expect("open phase2");
    c2.put(b"fresh-r0", b"new-val").await.expect("put fresh");
    c2.close().await.expect("close p2");

    // Phase 3: reopen with RecoverMode::Strict — stale region_0001 must NOT resurrect.
    let c3 = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("open strict");
    assert_eq!(
      c3.get_rc(b"old-r1").await.expect("get old-r1"),
      None,
      "RecoverMode::None must unlink stale region files so old epochs cannot resurrect"
    );
    assert_eq!(
      c3.get_rc(b"fresh-r0")
        .await
        .expect("get fresh-r0")
        .as_deref(),
      Some(b"new-val".as_slice())
    );
    c3.close().await.expect("close p3");
  }));
}

#[test]
fn r2l6_01_tombstone_staging_bounded_by_write_buf_byte_and_flushes() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/r2l6_01_tombstone_budget");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let write_buf_byte = 64 * 1024;
    let cfg = RegionCfg::new(dir, 2, 4 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(write_buf_byte);
    let cache = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::None),
    )
    .await
    .expect("open");

    let item_cnt = 4_000_u32;
    let val = [0x5a_u8; 64];
    for idx in 0..item_cnt {
      let key = idx.to_le_bytes();
      cache.put(&key, &val).await.expect("put seed");
    }
    cache.flush().await.expect("flush seeds");

    for idx in 0..item_cnt {
      assert!(cache.remove(&idx.to_le_bytes()));
    }
    assert!(
      cache.buffered_bytes() <= write_buf_byte,
      "staged tombstone bytes {} must stay within write_buf_byte {}",
      cache.buffered_bytes(),
      write_buf_byte
    );
    assert!(cache.has_unflushed());

    cache.flush().await.expect("flush tombstones");
    assert!(!cache.has_unflushed());
    cache.close().await.expect("close");

    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("reopen strict");
    for idx in 0..item_cnt {
      assert_eq!(
        reopened.get_rc(&idx.to_le_bytes()).await.expect("get del"),
        None,
        "key {idx} must not resurrect after bounded tombstone flush"
      );
    }
    reopened.close().await.expect("close reopened");
  }));
}

#[test]
fn r2l6_02_reject_empty_key_or_val_and_ignore_empty_remove() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/r2l6_02_empty_frames");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let cfg = RegionCfg::new(dir, 2, 4 * hio_buf::io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0);
    let cache = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::None),
    )
    .await
    .expect("open");

    assert!(matches!(
      cache.put(b"", b"nonempty").await,
      Err(DiskCacheErr::InvalidCfg)
    ));
    assert!(matches!(
      cache.put(b"nonempty", b"").await,
      Err(DiskCacheErr::InvalidCfg)
    ));
    assert!(!cache.remove(b""));

    cache.put(b"valid", b"ok").await.expect("valid put");
    cache.close().await.expect("close");

    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("reopen");
    assert_eq!(
      reopened
        .get_rc(b"valid")
        .await
        .expect("get valid")
        .as_deref(),
      Some(b"ok".as_slice())
    );
    reopened.close().await.expect("close reopened");
  }));
}

#[test]
fn r2l6_05_throttle_allows_bounded_debt_at_zero_ns_and_computes_retry_ms() {
  let throttle = Throttle::new(32 * 1024, 0);
  assert_eq!(throttle.try_consume_or_retry_ms(64 * 1024, 0), None);
  assert_eq!(
    throttle.try_consume_or_retry_ms(64 * 1024, 1_000_000_000),
    Some(1000)
  );
  assert_eq!(
    throttle.try_consume_or_retry_ms(64 * 1024, 2_000_000_000),
    None
  );

  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let disk = exec.block_on(hio_exec::cold_pin(|| async move {
    RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(
        "/r2l6_05_hybrid_throttle",
        2,
        4 * hio_buf::io_align() as u64,
      )
      .with_direct(false)
      .with_recover_mode(RecoverMode::None),
    )
    .await
    .expect("open")
  }));
  let cfg = HybridCfg::new(4096)
    .with_write_policy(WritePolicy::WriteThrough)
    .with_write_throttle(32 * 1024, 0);
  let cache = HybridCache::with_cfg(cfg, disk, AlwaysAdmit);
  let k_big1 = mk_key(77, 0, 64 * 1024);
  let k_big2 = mk_key(77, 64 * 1024, 64 * 1024);
  assert_eq!(
    cache.put_bytes(
      k_big1,
      CacheBytes::Slice(Rc::from(vec![0_u8; 64 * 1024])),
      CacheHint::Normal,
    ),
    PutOutcome::Admit
  );
  let PutOutcome::Throttled { retry_ms } = cache.put_bytes(
    k_big2,
    CacheBytes::Slice(Rc::from(vec![0_u8; 64 * 1024])),
    CacheHint::Normal,
  ) else {
    panic!("oversized debt must throttle second immediate put");
  };
  assert!(
    retry_ms >= 900,
    "expected ~1000ms debt payback wait, got {retry_ms}"
  );
}

#[test]
fn os4_04_aligned_cache_bytes_fetch_is_zero_copy() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async move {
    let disk = RegionCache::open(
      Rc::clone(&driver),
      RegionCfg::new(
        "/os4_04_aligned_zero_copy",
        2,
        4 * hio_buf::io_align() as u64,
      )
      .with_direct(false)
      .with_recover_mode(RecoverMode::None),
    )
    .await
    .expect("open");
    let loader = MemLoader::new(vec![0_u8; 4096], false);
    let cache = HybridCache::new(16 * 1024, disk);
    let key = mk_key(404, 0, 4096);
    let abuf = Rc::new(AlignedBuf::from_slice(&vec![0xab_u8; 4096]));
    let expected_ptr = abuf.as_ptr();
    let expected_handle = CacheBytes::Aligned(Rc::clone(&abuf));
    cache.insert_admitted_bytes(key, CacheBytes::Aligned(abuf), CacheHint::Normal);

    let got = loader
      .fetch_block_rc(&cache, b"obj", key)
      .await
      .expect("mem hit");
    assert!(CacheBytes::ptr_eq(&expected_handle, &got));
    assert_eq!(got.as_ptr(), expected_ptr);
    assert_eq!(&*got, &[0xab_u8; 4096]);
  }));
}

#[test]
fn os4_04_direct_batch_put_bypasses_stage_buf_with_single_copy() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/os4_04_direct_batch_stage_bypass");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let cfg = RegionCfg::new(dir, 2, 8 * hio_buf::io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(8192)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open region cache");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(64 * 1024).with_write_policy(WritePolicy::WriteThrough),
      disk.clone(),
      AlwaysAdmit,
    );

    // One drain batch of four 3072 B slices crosses write_buf_byte, so the leading entries
    // take the single-copy direct batch path while only the tail entry stays staged.
    let key_li: Vec<BlockKey> = (0..4_u64).map(|i| mk_key(405, i * 4096, 3072)).collect();
    for (idx, &key) in key_li.iter().enumerate() {
      let payload = vec![0x30 + idx as u8; 3072];
      assert_eq!(
        cache.put_bytes(key, CacheBytes::Slice(Rc::from(payload)), CacheHint::Normal),
        PutOutcome::Admit
      );
    }
    cache.try_drain_writes().await.expect("drain writes");
    assert!(cache.disk().direct_write_cnt() >= 1);
    assert_eq!(cache.disk().buffered_bytes(), 0);
    assert_eq!(cache.stats().write_flushed, 4);
    cache.close().await.expect("close");
    drop(cache);
    drop(disk);

    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict reopen");
    for (idx, &key) in key_li.iter().enumerate() {
      let expected = vec![0x30 + idx as u8; 3072];
      let got = reopened
        .get_rc(&key.encode())
        .await
        .expect("get direct entry")
        .expect("direct entry present");
      assert_eq!(got.as_ref(), expected.as_slice());
    }
    reopened.close().await.expect("close reopened");
  }));
}

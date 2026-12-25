use core::{future::poll_fn, pin::pin, task::Poll};
use std::{cell::Cell, path::Path, rc::Rc};

use hio_cache::{
  AlwaysAdmit, CacheBytes, CacheHint, DiskCacheErr, HybridCache, HybridCfg, RangeLoader,
  RecoverMode, RegionCache, RegionCfg, WritePolicy,
};
use hio_exec::{Executor, spawn_local, yield_now};

use crate::{
  common::mk_key,
  harness::{FixedMockDriver, GatedLoader, IoGate},
};

#[test]
fn os4_02_cold_disk_read_coalesces_under_singleflight() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/os4_02_disk_coalesce", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = Rc::new(HybridCache::with_cfg(
      HybridCfg::new(4096).with_write_policy(WritePolicy::WriteThrough),
      disk,
      GatedLoader::new(true, 128),
      AlwaysAdmit,
    ));

    let k = mk_key(701, 0, 128);
    let expected = vec![0x7a_u8; 128];
    cache.insert_admitted_bytes(
      k,
      CacheBytes::Slice(Rc::from(expected.clone())),
      CacheHint::Normal,
    );
    cache.try_drain_writes().await.expect("drain");

    // Evict memory so all concurrent callers miss memory and require disk lookup.
    cache.set_mem_max_byte(0);
    cache.set_mem_max_byte(4096);
    driver.read_cnt.set(0);
    IoGate::set_permits(&driver.read_gate, Some(0));

    let mut tasks = Vec::with_capacity(16);
    for _ in 0..16 {
      let c = Rc::clone(&cache);
      tasks.push(spawn_local(async move {
        c.get_or_load_with(
          k,
          CacheHint::Normal,
          || async { Err::<CacheBytes, Box<str>>("unexpected origin load".into()) },
          |e| e.to_string().into(),
        )
        .await
      }));
    }
    yield_now().await;
    IoGate::set_permits(&driver.read_gate, None);
    for t in tasks {
      let bytes = t.await.expect("join").expect("hit from disk");
      assert_eq!(bytes.as_slice(), expected.as_slice());
    }
    assert_eq!(
      driver.read_cnt.get(),
      1,
      "16 concurrent cold-mem/warm-disk lookups must coalesce to 1 disk read"
    );
    assert_eq!(cache.stats().disk_hit, 1);
    assert_eq!(cache.stats().coalesced_hit, 15);
    assert_eq!(cache.stats().obj_fetch, 0);
  });
}

#[test]
fn os4_02_low_bypass_leader_upgrades_when_normal_follower_coalesces() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/os4_02_bypass_upgrade", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let loader = GatedLoader::new(false, 256);
    let cache = Rc::new(HybridCache::with_cfg(
      HybridCfg::new(4096).with_write_policy(WritePolicy::WriteThrough),
      disk,
      loader.clone(),
      AlwaysAdmit,
    ));

    let k = mk_key(702, 0, 256);
    let leader_started = Rc::new(Cell::new(false));
    let ls = Rc::clone(&leader_started);
    let c1 = Rc::clone(&cache);
    let l1 = loader.clone();
    let leader = spawn_local(async move {
      ls.set(true);
      c1.get_or_load_with(
        k,
        CacheHint::LowBypass,
        || async {
          l1.range_read(b"obj", k.block_off, k.block_len as usize)
            .await
            .map(|b| CacheBytes::Slice(Rc::from(b)))
            .map_err(|e| e.to_string().into_boxed_str())
        },
        |e| e.to_string().into(),
      )
      .await
    });
    while !leader_started.get() {
      yield_now().await;
    }

    let follower_started = Rc::new(Cell::new(false));
    let fs_flag = Rc::clone(&follower_started);
    let c2 = Rc::clone(&cache);
    let l2 = loader.clone();
    let follower = spawn_local(async move {
      fs_flag.set(true);
      c2.get_or_load_with(
        k,
        CacheHint::Normal,
        || async {
          l2.range_read(b"obj", k.block_off, k.block_len as usize)
            .await
            .map(|b| CacheBytes::Slice(Rc::from(b)))
            .map_err(|e| e.to_string().into_boxed_str())
        },
        |e| e.to_string().into(),
      )
      .await
    });
    while !follower_started.get() {
      yield_now().await;
    }
    yield_now().await;

    loader.open();
    let a = leader.await.expect("join leader").expect("leader ok");
    let b = follower.await.expect("join follower").expect("follower ok");
    assert_eq!(a.as_slice(), b.as_slice());
    assert_eq!(loader.calls.get(), 1);
    assert_eq!(cache.stats().bypass_cnt, 0);
    assert!(
      cache
        .get_cached_bytes(k, CacheHint::Normal)
        .await
        .expect("cached")
        .is_some(),
      "Normal follower must upgrade LowBypass flight to cache loaded bytes"
    );
  });
}

#[test]
fn rl6_01_fifo_compact_does_not_skip_active_items_in_drain_to_watermark() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/rl6_01_compact_seq", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(256, 4 * 1024 * 1024),
      disk,
      GatedLoader::new(true, 128),
      AlwaysAdmit,
    );

    // Pause background drain on K_0 in file_write_at so q.fifo accumulates cleanly.
    IoGate::set_permits(&driver.write_gate, Some(0));
    let k0 = mk_key(800, 0, 128);
    cache.insert_admitted_bytes(
      k0,
      CacheBytes::Slice(Rc::from(vec![0x01_u8; 128])),
      CacheHint::Normal,
    );
    yield_now().await;

    for i in 1_u64..=128 {
      cache.insert_admitted_bytes(
        mk_key(801, i * 128, 128),
        CacheBytes::Slice(Rc::from(vec![0x22_u8; 128])),
        CacheHint::Normal,
      );
    }
    let k_hot = mk_key(802, 0, 128);
    for r in 0_u64..130 {
      cache.replace_admitted_bytes(
        k_hot,
        CacheBytes::Slice(Rc::from(vec![(r & 0xff) as u8; 128])),
        CacheHint::Normal,
      );
    }
    assert!(cache.invalidate(k_hot));

    IoGate::set_permits(&driver.write_gate, None);
    let _drained = cache.try_drain_writes().await.expect("drain all live");
    assert!(
      cache.stats().write_flushed >= 129,
      "try_drain_writes must not exit before active K_1..K_128 are flushed (flushed={})",
      cache.stats().write_flushed
    );
    for i in 1_u64..=128 {
      assert!(
        cache.disk().contains(&mk_key(801, i * 128, 128).encode()),
        "missing active key {i} on disk after drain"
      );
    }
  });
}

#[test]
fn rl6_02_concurrent_reclaim_during_read_returns_none_without_corrupt() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/rl6_02_reclaim_read", 2, 32 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");

    let k0 = b"k-old-region0";
    disk.put(k0, &[0x11_u8; 2048]).await.expect("put k0");
    // Fill region 0 and roll into region 1 without reclaiming region 0 yet.
    for i in 1_u8..=8 {
      let mut k = [0_u8; 16];
      k[0] = i;
      disk.put(&k, &[i; 2048]).await.expect("put fill");
    }
    assert!(disk.contains(k0));

    // Suspend read of k0 inside file_read_at before reclaim truncates region 0.
    IoGate::set_permits(&driver.read_gate, Some(0));
    let disk_r = disk.clone();
    let mut read_fut = pin!(disk_r.get_rc_checked(k0));
    poll_fn(|cx| {
      if driver.read_gate.borrow().entered >= 1 {
        return Poll::Ready(());
      }
      assert!(read_fut.as_mut().poll(cx).is_pending());
      if driver.read_gate.borrow().entered >= 1 {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;

    // Trigger region 0 reclaim while read_fut is suspended.
    for i in 10_u8..=20 {
      let mut k = [0_u8; 16];
      k[0] = i;
      disk.put(&k, &[i; 2048]).await.expect("put reclaim");
    }
    assert!(!disk.contains(k0));

    IoGate::set_permits(&driver.read_gate, None);
    let res = read_fut.await;
    assert_eq!(
      res.expect("stale concurrent reclaim must yield Ok(None)"),
      None
    );
    assert_eq!(disk.corrupt_cnt(), 0);
  });
}

#[test]
fn rl6_02_live_slot_io_err_propagates_without_deleting_index() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/rl6_02_io_err", 2, 32 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");

    disk
      .put(b"k-io-err", b"healthy-payload")
      .await
      .expect("put");
    driver.read_fault.set(1);
    let err = disk
      .get_rc_checked(b"k-io-err")
      .await
      .expect_err("live slot IO error must propagate instead of returning Ok(None)");
    assert!(matches!(err, DiskCacheErr::Io(_)));
    assert!(
      disk.contains(b"k-io-err"),
      "transient IO error must not delete live index entry"
    );
    assert_eq!(
      disk
        .get_rc_checked(b"k-io-err")
        .await
        .expect("retry hit")
        .as_deref(),
      Some(b"healthy-payload".as_slice())
    );
  });
}

#[test]
fn rl6_03_invalidated_write_item_releases_payload_immediately_before_compact() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/rl6_03_release_rc", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(0)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(256, 4 * 1024 * 1024),
      disk,
      GatedLoader::new(true, 128),
      AlwaysAdmit,
    );

    // Hold drain on K_0 in file_write_at so subsequent items sit in q.pending/q.fifo.
    IoGate::set_permits(&driver.write_gate, Some(0));
    cache.insert_admitted_bytes(
      mk_key(810, 0, 128),
      CacheBytes::Slice(Rc::from(vec![0x01_u8; 128])),
      CacheHint::Normal,
    );
    yield_now().await;

    let k = mk_key(811, 0, 64 * 1024);
    let payload: Rc<[u8]> = Rc::from(vec![0x5a_u8; 64 * 1024]);
    let weak = Rc::downgrade(&payload);
    cache.insert_admitted_bytes(k, CacheBytes::Slice(payload), CacheHint::Normal);
    assert_eq!(weak.strong_count(), 1);

    assert!(cache.invalidate(k));
    assert_eq!(
      weak.strong_count(),
      0,
      "WriteItem in q.fifo must not retain strong Rc to invalidated payload"
    );

    IoGate::set_permits(&driver.write_gate, None);
    let _ = cache.try_drain_writes().await.expect("drain");
  });
}

#[test]
fn rl6_04_concurrent_disk_fill_preserves_live_mem_entry_without_fake_evict() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/rl6_04_fill_preserve", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(64 * 1024).with_write_policy(WritePolicy::WriteOnEviction),
      disk,
      GatedLoader::new(true, 128),
      AlwaysAdmit,
    );

    let k = mk_key(820, 0, 128);
    let v_disk = vec![0x11_u8; 128];
    let v_hot = vec![0x99_u8; 128];
    cache
      .disk()
      .put(&k.encode(), &v_disk)
      .await
      .expect("seed disk");

    // Suspend coroutine A inside disk read for k.
    IoGate::set_permits(&driver.read_gate, Some(0));
    let mut fill_fut = pin!(cache.get_cached_bytes(k, CacheHint::Normal));
    poll_fn(|cx| {
      if driver.read_gate.borrow().entered >= 1 {
        return Poll::Ready(());
      }
      assert!(fill_fut.as_mut().poll(cx).is_pending());
      if driver.read_gate.borrow().entered >= 1 {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;

    // While coroutine A awaits disk, insert fresh hot MetaHigh entry in mem.
    cache.insert_admitted_bytes(
      k,
      CacheBytes::Slice(Rc::from(v_hot.clone())),
      CacheHint::MetaHigh,
    );
    let queued_before = cache.stats().write_queued;

    IoGate::set_permits(&driver.read_gate, None);
    let _ = fill_fut.await.expect("disk fill");

    assert_eq!(
      cache.stats().mem_evicted,
      0,
      "must not fire MemVal::drop eviction"
    );
    assert_eq!(
      cache.stats().write_queued,
      queued_before,
      "must not spuriously enqueue live mem"
    );
    let live = cache
      .get_cached_bytes(k, CacheHint::Normal)
      .await
      .expect("live mem")
      .expect("present");
    assert_eq!(live.as_slice(), v_hot.as_slice());
  });
}

#[test]
fn rl6_06_singleflight_coalesced_followers_count_hits_and_hit_rate() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = RegionCfg::new("/rl6_06_hit_rate", 4, 2 * 1024 * 1024)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .expect("open");
    let loader = GatedLoader::new(false, 4096);
    let cache = Rc::new(HybridCache::with_cfg(
      HybridCfg::new(64 * 1024).with_write_policy(WritePolicy::WriteThrough),
      disk,
      loader.clone(),
      AlwaysAdmit,
    ));

    let k = mk_key(830, 0, 4096);
    let mut tasks = Vec::with_capacity(10);
    for _ in 0..10 {
      let c = Rc::clone(&cache);
      let l = loader.clone();
      tasks.push(spawn_local(async move {
        c.get_or_load_with(
          k,
          CacheHint::Normal,
          || async {
            l.range_read(b"obj", k.block_off, k.block_len as usize)
              .await
              .map(|b| CacheBytes::Slice(Rc::from(b)))
              .map_err(|e| e.to_string().into_boxed_str())
          },
          |e| e.to_string().into(),
        )
        .await
      }));
    }
    yield_now().await;
    loader.open();
    for t in tasks {
      assert!(t.await.expect("join").is_ok());
    }
    let st = cache.stats();
    assert_eq!(st.req_cnt, 10);
    assert_eq!(st.coalesced_hit, 9);
    assert_eq!(st.hits, 9);
    assert_eq!(st.hit_bytes, 9 * 4096);
    assert!((st.hit_rate() - 0.9).abs() < 1e-6);
    assert!((st.byte_hit_rate() - 0.9).abs() < 1e-6);
  });
}

#[test]
fn rl6_04_close_flushes_pending_writes_and_tombstones_cleanly() {
  let driver = Rc::new(FixedMockDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/rl6_04_close_flush");
  exec.block_on(async {
    let cfg = RegionCfg::new(dir, 2, 128 * 1024)
      .with_direct(false)
      .with_write_buf_byte(8192);
    let disk = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::None),
    )
    .await
    .expect("open");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(4096).with_write_policy(WritePolicy::WriteThrough),
      disk,
      GatedLoader::new(true, 256),
      AlwaysAdmit,
    );

    let k_keep = mk_key(840, 0, 256);
    let k_del = mk_key(841, 0, 256);
    let keep_val = vec![0x6b_u8; 256];
    cache.insert_admitted_bytes(
      k_del,
      CacheBytes::Slice(Rc::from(vec![0x11_u8; 256])),
      CacheHint::Normal,
    );
    cache.try_drain_writes().await.expect("flush del v1");
    assert!(cache.invalidate(k_del));
    cache.insert_admitted_bytes(
      k_keep,
      CacheBytes::Slice(Rc::from(keep_val.clone())),
      CacheHint::Normal,
    );

    cache.close().await.expect("hybrid close");
    drop(cache);

    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("reopen strict");
    assert_eq!(reopened.get_rc(&k_del.encode()).await.expect("del"), None);
    assert_eq!(
      reopened
        .get_rc(&k_keep.encode())
        .await
        .expect("keep")
        .as_deref(),
      Some(keep_val.as_slice())
    );
    reopened.close().await.expect("close");
  });
}

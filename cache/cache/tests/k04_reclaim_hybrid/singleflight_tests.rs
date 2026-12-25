use core::cell::Cell;
use std::rc::Rc;

use hio_cache::{
  AlwaysAdmit, CacheBytes, CacheHint, HybridCache, HybridCfg, RecoverMode, RegionCache, RegionCfg,
  WritePolicy,
};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

use crate::{
  common::{GateState, GateWait, mk_key},
  harness::{FixedMockDriver, GatedLoader, IoGate},
};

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

    let gate = GateState::new(false);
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
              GateWait { state: g }.await;
              Ok(CacheBytes::Slice(Rc::from(v)))
            }
          },
          |e| e.to_string().into_boxed_str(),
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
        )
        .await
    });
    yield_now().await;

    cache.replace_admitted_bytes(key, CacheBytes::Slice(Rc::from(new_val.clone())), CacheHint::Normal);

    GateState::open_all(&gate);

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

    let gate = GateState::new(false);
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
              GateWait { state: g }.await;
              Ok(CacheBytes::Slice(Rc::from(v)))
            }
          },
          |e| e.to_string().into_boxed_str(),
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
        )
        .await
    });
    yield_now().await;

    let _ = cache.invalidate(key);

    GateState::open_all(&gate);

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
    let new_val = vec![0x99_u8; 128];

    cache
      .disk()
      .put(&key.encode(), &disk_v0)
      .await
      .expect("seed v0");

    // Gate reads so leader suspends inside SingleFlight secondary get_cached_bytes.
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
        )
        .await
    });
    IoGate::wait_entered(&driver.read_gate, 1).await;
    assert_eq!(driver.read_gate.borrow().entered, 1);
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

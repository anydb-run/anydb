use super::*;

#[test]
fn negative_cache_capacity_extreme() {
  let host = Some("unknown.example.com");
  for cap in [usize::MAX, usize::MAX / 2 - 31, 0] {
    let loader = TestLoader::new();
    let cfg = CertStoreCfg::new().with_max_neg_cnt(cap);
    let store = store(&loader, &TestClock::new(BASE_SEC), cfg);
    run(async {
      assert!(store.resolve_tcp(host).await.is_none());
      assert!(store.resolve_quic(host).await.is_none());
    });
    assert_eq!(loader.load_cnt(), if cap == 0 { 2 } else { 1 });
    assert_eq!(store.neg_cnt(), usize::from(cap != 0));
  }
}

#[test]
fn the_negative_cache_is_bounded() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let cfg = CertStoreCfg::new().with_max_neg_cnt(2);
  let store = store(&loader, &clock, cfg);

  run(async {
    for idx in 0..5 {
      let host = format!("miss{idx}.example.com");
      assert!(store.resolve_tcp(Some(&host)).await.is_none());
    }
  });
  assert!(store.neg_cnt() <= 2);
}

#[test]
fn a_reinserted_negative_answer_survives_stale_queue_eviction() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let cfg = CertStoreCfg::new()
    .with_max_neg_cnt(2)
    .with_neg_ttl(Duration::from_secs(10));
  let store = store(&loader, &clock, cfg);

  run(async {
    assert!(store.resolve_tcp(Some("a.example.com")).await.is_none());
    assert!(store.resolve_tcp(Some("b.example.com")).await.is_none());
    let before = loader.load_cnt();
    clock.advance(11);
    // A expires and is reinserted, leaving its stale queue item behind.
    assert!(store.resolve_tcp(Some("a.example.com")).await.is_none());
    assert_eq!(loader.load_cnt(), before + 1);
    // C evicts the oldest live answer, which is B rather than the reinserted A.
    assert!(store.resolve_tcp(Some("c.example.com")).await.is_none());
    let after = loader.load_cnt();
    assert!(store.resolve_tcp(Some("a.example.com")).await.is_none());
    assert_eq!(loader.load_cnt(), after, "A stays cached");
    assert!(store.resolve_tcp(Some("b.example.com")).await.is_none());
    assert_eq!(loader.load_cnt(), after + 1, "B was evicted");
  });
}

#[test]
fn the_negative_cache_is_bounded_without_a_sweep() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let cfg = CertStoreCfg::new()
    .with_max_neg_cnt(2)
    .with_neg_ttl(Duration::from_secs(1));
  let store = store(&loader, &clock, cfg);

  run(async {
    for _ in 0..200 {
      assert!(store.resolve_tcp(Some("hot.example.com")).await.is_none());
      clock.advance(2);
    }
  });
  assert!(store.neg_cnt() <= 2);
}

#[test]
fn the_background_sweep_evicts_a_soon_expiring_entry() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2026, None);
  loader.add("tick.example.com", leaf.bundle);
  let cfg = CertStoreCfg::new().with_sweep_interval(Duration::from_millis(10));
  let store = store(&loader, &clock, cfg);

  run(async {
    assert!(store.resolve_tcp(Some("tick.example.com")).await.is_some());
    let sweep = store.spawn_sweep(ShutdownFlag::new());
    sleep(Duration::from_millis(80)).await;
    sweep.stop();
    assert_eq!(store.cert_cnt(), 0, "the background task swept the entry");
  });
}

#[test]
fn a_slot_release_wakes_every_waiter_behind_a_cache_hit() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2027, Some(CertScope::Wildcard));
  loader.add("a.example.test", leaf.bundle);
  // The wildcard load yields once so the two other requests queue for the slot.
  loader.yield_next();
  let cfg = CertStoreCfg::new().with_max_inflight_load(1);
  let store = store(&loader, &clock, cfg);

  run(async {
    let out = timeout(
      Duration::from_secs(5),
      join(
        join(
          store.resolve_tcp(Some("a.example.test")),
          store.resolve_tcp(Some("b.example.test")),
        ),
        store.resolve_tcp(Some("other.test")),
      ),
    )
    .await
    .expect("every waiter wakes after the slot release");
    let ((a, b), c) = out;
    assert!(a.is_some(), "the wildcard owner resolves");
    assert!(b.is_some(), "the sibling answers from the wildcard cache");
    assert!(
      c.is_none(),
      "the unknown host finishes its own load instead of parking"
    );
  });
  assert_eq!(
    loader.load_cnt(),
    2,
    "only the wildcard and the unknown host reach the loader"
  );
}

#[test]
fn a_cancelled_slot_waiter_does_not_strand_the_queue() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2027, Some(CertScope::Wildcard));
  loader.add("a.example.test", leaf.bundle);
  // The owner parks in the loader, keeping the only slot occupied.
  loader.hang_next();
  let cfg = CertStoreCfg::new().with_max_inflight_load(1);
  let store = store(&loader, &clock, cfg);

  run(async {
    let mut cx = Context::from_waker(Waker::noop());
    let mut a = Box::pin(store.resolve_tcp(Some("a.example.test")));
    assert!(
      a.as_mut().poll(&mut cx).is_pending(),
      "the hung owner holds the slot"
    );
    let mut b = Box::pin(store.resolve_tcp(Some("b.example.test")));
    assert!(
      b.as_mut().poll(&mut cx).is_pending(),
      "the sibling queues for the only slot"
    );
    let mut c = pin!(store.resolve_tcp(Some("other.test")));
    assert!(
      c.as_mut().poll(&mut cx).is_pending(),
      "the unknown host queues behind the sibling"
    );
    // Cancelling the owner broadcasts the freed slot to both waiters.
    drop(a);
    // Drop the sibling after it was woken: the wakeup must reach the host
    // queued behind it instead of being consumed by a task that never claims.
    drop(b);
    match c.as_mut().poll(&mut cx) {
      Poll::Ready(out) => assert!(out.is_none(), "the unknown host resolves absent"),
      Poll::Pending => panic!("the queued task lost the slot wakeup"),
    }
  });
  assert_eq!(
    loader.load_cnt(),
    2,
    "the unknown host still reaches the loader"
  );
}

#[test]
fn hundred_rotations_keep_old_and_new_sessions_isolated() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf_a = cert(LEAF_2027, None);
  let leaf_b = cert(LEAF_2026, None);
  loader.add("rotate.example.com", leaf_a.bundle.clone());
  let store = store(&loader, &clock, CertStoreCfg::new());

  let mut versions = Vec::with_capacity(101);
  run(async {
    let initial = store
      .resolve_tcp(Some("rotate.example.com"))
      .await
      .expect("initial load");
    versions.push(initial);

    for round in 1..=100_usize {
      let next_bundle = if round % 2 == 1 {
        leaf_b.bundle.clone()
      } else {
        leaf_a.bundle.clone()
      };
      loader.add("rotate.example.com", next_bundle);
      store.invalidate("rotate.example.com");
      let rotated = store
        .resolve_tcp(Some("rotate.example.com"))
        .await
        .expect("rotated load");
      let cached = store
        .resolve_tcp(Some("rotate.example.com"))
        .await
        .expect("cached load");
      assert!(SharedCfg::ptr_eq(&rotated, &cached));
      assert!(!SharedCfg::ptr_eq(versions.last().expect("prev"), &rotated));
      versions.push(rotated);
    }
  });

  // Every retained old session handle remains distinct from its successor and
  // from the latest rotated version.
  assert_eq!(versions.len(), 101);
  assert_eq!(loader.load_cnt(), 101);
  for pair in versions.windows(2) {
    assert!(!SharedCfg::ptr_eq(&pair[0], &pair[1]));
  }
}

#[test]
fn an_unrepresentable_negative_ttl_is_not_cached() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let cfg = CertStoreCfg::new()
    .with_max_neg_cnt(2)
    .with_neg_ttl(Duration::MAX);
  let store = store(&loader, &clock, cfg);

  run(async {
    assert!(store.resolve_tcp(Some("h.example")).await.is_none());
    assert_eq!(store.neg_cnt(), 0, "the deadline is not representable");
    assert!(store.resolve_tcp(Some("h.example")).await.is_none());
    assert_eq!(loader.load_cnt(), 2);
  });
}

#[test]
fn high_churn_evictions_invalidations_and_sweeps_stay_bounded() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let live = cert(LEAF_2027, None);
  let expired = cert(LEAF_2026, None);
  let cfg = CertStoreCfg::new()
    .with_max_cert_cnt(64)
    .with_evict_lead(Duration::from_secs(60));
  let store = store(&loader, &clock, cfg);

  run(async {
    for round in 1..=512_usize {
      let host = format!("h{round}.example");
      let bundle = if round % 32 == 0 {
        expired.bundle.clone()
      } else {
        live.bundle.clone()
      };
      loader.add(&host, bundle);
      assert!(store.resolve_tcp(Some(&host)).await.is_some());
      assert!(store.cert_cnt() <= 64);
      if round % 5 == 0 {
        let stale = format!("h{}.example", round - 1);
        store.invalidate(&stale);
      }
      if round % 64 == 0 {
        store.sweep().await;
      }
    }
    assert!(store.cert_cnt() <= 64);
    assert!(store.resolve_tcp(Some("h511.example")).await.is_some());
  });
}

fn counting_waker(cnt: &Cell<usize>) -> Waker {
  unsafe fn clone(ptr: *const ()) -> RawWaker {
    RawWaker::new(ptr, &VTABLE)
  }
  unsafe fn wake(ptr: *const ()) {
    // SAFETY: `ptr` comes from `core::ptr::from_ref(cnt)` which outlives all wakes in the test.
    let cnt = unsafe { &*ptr.cast::<Cell<usize>>() };
    cnt.set(cnt.get() + 1);
  }
  unsafe fn drop(_ptr: *const ()) {}
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake, drop);
  let raw = RawWaker::new(from_ref(cnt).cast::<()>(), &VTABLE);
  // SAFETY: `cnt` stays pinned on the test stack until after all waiters are dropped.
  unsafe { Waker::from_raw(raw) }
}

#[test]
fn slot_release_wakes_only_one_waiter_without_thundering_herd() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  loader.hang_next();
  let cfg = CertStoreCfg::new().with_max_inflight_load(1);
  let store = store(&loader, &clock, cfg);

  run(async {
    let mut cx_noop = Context::from_waker(Waker::noop());
    let mut owner = Box::pin(store.resolve_tcp(Some("lead.example")));
    assert!(owner.as_mut().poll(&mut cx_noop).is_pending());

    let hosts: Vec<String> = (0..256_usize)
      .map(|idx| format!("w{idx}.example"))
      .collect();
    let wake_cnt = Cell::new(0usize);
    let waker = counting_waker(&wake_cnt);
    let mut cx = Context::from_waker(&waker);
    let mut waiters: Vec<_> = hosts
      .iter()
      .map(|host| {
        let mut fut = Box::pin(store.resolve_tcp(Some(host)));
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        fut
      })
      .collect();
    assert_eq!(wake_cnt.get(), 0);

    // Dropping the hung owner frees 1 slot and must wake exactly 1 waiter.
    drop(owner);
    assert_eq!(
      wake_cnt.get(),
      1,
      "releasing one slot must wake only 1 of 256 queued waiters"
    );

    // Drive the first woken waiter to completion; each completion relays 1 slot.
    let first = waiters.remove(0);
    assert!(first.await.is_some());
    assert_eq!(wake_cnt.get(), 2);

    // Clean up remaining waiters before `wake_cnt` leaves scope.
    drop(waiters);
  });
}

#[test]
fn slot_relay_wakes_subsequent_waiters_after_cache_hit_and_singleflight_join() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let wild = cert(LEAF_2027, Some(CertScope::Wildcard));
  loader.add("a.example.test", wild.bundle);
  loader.add("other.test", cert(LEAF_2027, None).bundle);
  loader.yield_next();
  let cfg = CertStoreCfg::new().with_max_inflight_load(2);
  let store = store(&loader, &clock, cfg);

  run(async {
    let mut cx = Context::from_waker(Waker::noop());
    // Claim both slots: `lead_a` yields for wildcard `*.example.test`; `lead_c` hangs.
    let mut lead_a = Box::pin(store.resolve_tcp(Some("a.example.test")));
    poll_pending(lead_a.as_mut()).await;
    loader.hang_next();
    let mut lead_c = Box::pin(store.resolve_tcp(Some("c.example.test")));
    assert!(lead_c.as_mut().poll(&mut cx).is_pending());

    // Queue 4 waiters on `slot`:
    // 1. `hit_wild`: will hit wildcard cache populated by `lead_a`.
    // 2. `join_first`: will claim the slot relayed by `hit_wild` for `"join.test"`.
    // 3. `join_second`: will join `join_first`'s Flight::Wait once `lead_c` drops.
    // 4. `tail`: needs `join_second` to relay the freed slot to resolve.
    let wake_tail = Cell::new(0usize);
    let waker_tail = counting_waker(&wake_tail);
    let mut cx_tail = Context::from_waker(&waker_tail);

    let mut hit_wild = Box::pin(store.resolve_tcp(Some("b.example.test")));
    assert!(hit_wild.as_mut().poll(&mut cx).is_pending());
    let mut join_first = Box::pin(store.resolve_tcp(Some("join.test")));
    assert!(join_first.as_mut().poll(&mut cx).is_pending());
    let mut join_second = Box::pin(store.resolve_tcp(Some("join.test")));
    assert!(join_second.as_mut().poll(&mut cx).is_pending());
    let mut tail = Box::pin(store.resolve_tcp(Some("other.test")));
    assert!(tail.as_mut().poll(&mut cx_tail).is_pending());

    // `lead_a` completes: caches wildcard `*.example.test` and wakes `hit_wild`.
    assert!(lead_a.await.is_some());
    assert_eq!(wake_tail.get(), 0, "tail is still queued");

    // `hit_wild` hits cache without claiming a slot and relays wakeup to `join_first`.
    assert!(hit_wild.await.is_some());
    assert_eq!(wake_tail.get(), 0, "tail is still queued");

    // `join_first` claims the freed slot for `"join.test"` and hangs.
    loader.hang_next();
    assert!(join_first.as_mut().poll(&mut cx).is_pending());
    assert_eq!(wake_tail.get(), 0, "both slots are occupied again");

    // Dropping `lead_c` frees 1 slot and wakes `join_second`.
    drop(lead_c);
    assert_eq!(wake_tail.get(), 0, "tail is still behind join_second");

    // `join_second` joins `join_first`'s Flight::Wait without claiming a slot
    // and must relay the freed slot wakeup to `tail`.
    assert!(join_second.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
      wake_tail.get(),
      1,
      "join_second must relay the slot wakeup to tail"
    );

    // `tail` now resolves immediately without waiting for `join_first`.
    assert!(tail.await.is_some());

    // Ensure no stale permit accumulates after the queue drains: filling both
    // slots again must make a new waiter park cleanly without spurious wakes.
    drop(join_second);
    drop(join_first);
    loader.hang_next();
    let mut hold_1 = Box::pin(store.resolve_tcp(Some("hold1.test")));
    assert!(hold_1.as_mut().poll(&mut cx).is_pending());
    loader.hang_next();
    let mut hold_2 = Box::pin(store.resolve_tcp(Some("hold2.test")));
    assert!(hold_2.as_mut().poll(&mut cx).is_pending());
    let mut parked = Box::pin(store.resolve_tcp(Some("parked.test")));
    assert!(parked.as_mut().poll(&mut cx).is_pending());
    drop((parked, hold_2, hold_1));
  });
}

#[test]
fn slot_wait_has_no_stale_permit_or_spurious_wakeup_across_races() {
  let cfg = CertStoreCfg::new().with_max_inflight_load(2);
  let mut cx = Context::from_waker(Waker::noop());

  // 1. Continuous release: L1 and L2 both complete while W1 is woken and unpolled.
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  let s1 = store(&loader, &clock, cfg.clone());
  run(async {
    loader.hang_next();
    let mut l1 = Box::pin(s1.resolve_tcp(Some("l1.example")));
    assert!(l1.as_mut().poll(&mut cx).is_pending());
    loader.hang_next();
    let mut l2 = Box::pin(s1.resolve_tcp(Some("l2.example")));
    assert!(l2.as_mut().poll(&mut cx).is_pending());

    let mut w1 = Box::pin(s1.resolve_tcp(Some("w1.example")));
    assert!(w1.as_mut().poll(&mut cx).is_pending());

    drop(l1);
    drop(l2);

    loader.hang_next();
    let mut h1 = Box::pin(s1.resolve_tcp(Some("h1.example")));
    assert!(h1.as_mut().poll(&mut cx).is_pending());
    loader.hang_next();
    let mut h2 = Box::pin(s1.resolve_tcp(Some("h2.example")));
    assert!(h2.as_mut().poll(&mut cx).is_pending());

    let reads_before = clock.reads();
    let mut parked = Box::pin(s1.resolve_tcp(Some("parked.example")));
    assert!(parked.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
      clock.reads() - reads_before,
      1,
      "continuous release must leave zero stale permits on slot"
    );
    drop((parked, h2, h1, w1));
  });

  // 2. Woken-then-dropped cancellation with empty queue.
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  let s2 = store(
    &loader,
    &clock,
    CertStoreCfg::new().with_max_inflight_load(1),
  );
  run(async {
    loader.hang_next();
    let mut l1 = Box::pin(s2.resolve_tcp(Some("l1.example")));
    assert!(l1.as_mut().poll(&mut cx).is_pending());
    let mut w1 = Box::pin(s2.resolve_tcp(Some("w1.example")));
    assert!(w1.as_mut().poll(&mut cx).is_pending());

    // L1 wakes W1; W1 is dropped before its next poll while no other waiter is queued.
    drop(l1);
    drop(w1);

    loader.hang_next();
    let mut h1 = Box::pin(s2.resolve_tcp(Some("h1.example")));
    assert!(h1.as_mut().poll(&mut cx).is_pending());

    let reads_before = clock.reads();
    let mut parked = Box::pin(s2.resolve_tcp(Some("parked.example")));
    assert!(parked.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
      clock.reads() - reads_before,
      1,
      "cancelling a woken sole waiter must not leave a stale permit for later waiters"
    );
    drop((parked, h1));
  });

  // 3. Double wake followed by cache-hit relay.
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.add(
    "a.example.test",
    cert(LEAF_2027, Some(CertScope::Wildcard)).bundle,
  );
  let s3 = store(&loader, &clock, cfg);
  run(async {
    loader.hang_next();
    let mut l1 = Box::pin(s3.resolve_tcp(Some("l1.other")));
    assert!(l1.as_mut().poll(&mut cx).is_pending());
    loader.hang_next();
    let mut l2 = Box::pin(s3.resolve_tcp(Some("l2.other")));
    assert!(l2.as_mut().poll(&mut cx).is_pending());

    let mut w1 = Box::pin(s3.resolve_tcp(Some("b.example.test")));
    assert!(w1.as_mut().poll(&mut cx).is_pending());
    let mut w2 = Box::pin(s3.resolve_tcp(Some("w2.other")));
    assert!(w2.as_mut().poll(&mut cx).is_pending());

    // Populate wildcard `*.example.test` so W1 hits cache on retry; drop L1 and L2 to wake W1 and W2.
    drop((l1, l2));
    assert!(s3.resolve_tcp(Some("a.example.test")).await.is_some());
    // W1 polls, hits wildcard cache, and calls `notify_slot()` while W2 is already woken.
    assert!(w1.await.is_some());

    loader.hang_next();
    let mut h1 = Box::pin(s3.resolve_tcp(Some("h1.other")));
    assert!(h1.as_mut().poll(&mut cx).is_pending());
    loader.hang_next();
    let mut h2 = Box::pin(s3.resolve_tcp(Some("h2.other")));
    assert!(h2.as_mut().poll(&mut cx).is_pending());

    let reads_before = clock.reads();
    let mut parked = Box::pin(s3.resolve_tcp(Some("parked.other")));
    assert!(parked.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
      clock.reads() - reads_before,
      1,
      "double wake followed by cache-hit relay must leave zero stale permits"
    );
    drop((parked, h2, h1, w2));
  });
}

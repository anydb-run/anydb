use super::*;

#[test]
fn a_cache_hit_that_stays_expired_returns_none_without_looping() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let stale = cert(LEAF_2026, None);
  loader.add("stay.example.com", stale.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(Some("stay.example.com")).await.is_some());
  });
  clock.advance(48 * 3600);
  run(async {
    assert!(store.resolve_tcp(Some("stay.example.com")).await.is_none());
  });
  assert_eq!(loader.removed(), 2, "both the hit and the reload reported");
  assert_eq!(store.neg_cnt(), 1);
}

#[test]
fn a_transient_failure_uses_a_short_negative_answer_and_never_removes() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  loader.fail_next();
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(Some("err.example.com")).await.is_none());
  });
  assert_eq!(loader.removed(), 0, "a transient error is not an expiry");
  assert_eq!(store.neg_cnt(), 1);

  run(async {
    let before = loader.load_cnt();
    assert!(store.resolve_tcp(Some("err.example.com")).await.is_none());
    assert_eq!(loader.load_cnt(), before, "the short answer is reused");
  });
  clock.advance(6);
  run(async {
    let before = loader.load_cnt();
    assert!(store.resolve_tcp(Some("err.example.com")).await.is_some());
    assert_eq!(loader.load_cnt(), before + 1, "the retry succeeds");
  });
}

#[test]
fn a_mixed_case_host_shares_the_normalized_key() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let raw = "MiXeD.Example.COM";
  loader.add("mixed.example.com", cert(LEAF_2027, None).bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(Some(raw)).await.is_some());
    assert_eq!(
      loader.load_hosts(),
      vec![Some("mixed.example.com".to_owned())]
    );
    let before = loader.load_cnt();
    assert!(
      store.resolve_tcp(Some("mixed.example.com")).await.is_some(),
      "the lower-case host hits the same entry"
    );
    assert!(
      store
        .resolve_tcp(Some("Mixed.Example.COM."))
        .await
        .is_some(),
      "a trailing-dot variant shares the normalized entry"
    );
    assert_eq!(loader.load_cnt(), before, "no second load");
  });
  store.invalidate("mixed.EXAMPLE.com");
  assert_eq!(store.cert_cnt(), 0, "invalidate drops the entry");
}

#[test]
fn concurrent_case_and_trailing_dot_variants_share_one_normalized_load() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.add("api.example.com", cert(LEAF_2027, None).bundle);
  loader.yield_next();
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    let ((a, b), c) = join(
      join(
        store.resolve_tcp(Some("Api.Example.COM")),
        store.resolve_tcp(Some("api.example.com")),
      ),
      store.resolve_tcp(Some("Api.Example.COM.")),
    )
    .await;
    assert!(a.is_some() && b.is_some() && c.is_some());
  });
  assert_eq!(loader.load_cnt(), 1);
  assert_eq!(
    loader.load_hosts(),
    vec![Some("api.example.com".to_owned())]
  );
}

#[test]
fn invalid_host_is_rejected_without_touching_loader_or_negative_cache() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, Some(CertScope::Default)).bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  let overlong = format!("{}.example.com", "a".repeat(250));
  run(async {
    for invalid in [
      "",
      ".",
      ".example.com",
      "a..example.com",
      "bad\0.com",
      "127.0.0.1",
      "0.0.0.0",
      "999.999.999.999",
      "12345",
      &overlong,
    ] {
      assert!(
        store.resolve_tcp(Some(invalid)).await.is_none(),
        "{invalid:?}"
      );
    }
  });
  assert_eq!(loader.load_cnt(), 0);
  assert_eq!(store.neg_cnt(), 0);
}

#[test]
fn a_pem_bundle_loads_like_a_der_bundle() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.add(
    "pem.example.com",
    CertBundle::pem(hio_fixture::LOCALHOST_CERT_PEM, hio_fixture::KEY_PEM),
  );
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(Some("pem.example.com")).await.is_some());
  });
  assert_eq!(loader.load_cnt(), 1);
  assert_eq!(store.cert_cnt(), 1);
}

#[test]
fn max_inflight_load_bounds_concurrent_loads() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  loader.track();
  let cfg = CertStoreCfg::new().with_max_inflight_load(1);
  let store = store(&loader, &clock, cfg);

  run(async {
    let (a, b) = join(
      store.resolve_tcp(Some("cap-a.example.com")),
      store.resolve_tcp(Some("cap-b.example.com")),
    )
    .await;
    assert!(a.is_some() && b.is_some());
  });
  assert_eq!(loader.peak(), 1, "the second load waits for a slot");
  assert_eq!(loader.load_cnt(), 2);
}

#[test]
fn a_zero_inflight_bound_answers_misses_as_absent() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  let cfg = CertStoreCfg::new().with_max_inflight_load(0);
  let store = store(&loader, &clock, cfg);

  run(async {
    assert!(store.resolve_tcp(Some("none.example.com")).await.is_none());
  });
  assert_eq!(loader.load_cnt(), 0, "zero slots never start a load");
  assert_eq!(store.cert_cnt(), 0);
}

thread_local! {
  // The callback runs on the owner thread. Keep the single-core store there.
  static WAKE_STORE: Cell<Option<CertStore<TestLoader, TestClock>>> = const { Cell::new(None) };
}

/// Reads the cache from the synchronous wake callback.
struct ReadStore;

impl Wake for ReadStore {
  #[expect(
    clippy::disallowed_types,
    reason = "Wake requires Arc for its receiver"
  )]
  fn wake(self: Arc<Self>) {
    let store = WAKE_STORE.take().expect("registered store");
    let _ = store.cert_cnt();
  }
}

#[test]
fn a_flight_waiter_can_read_the_cache_when_woken() {
  #[expect(clippy::disallowed_types, reason = "Waker::from requires Arc for Wake")]
  let waker = Waker::from(Arc::new(ReadStore));
  let host = Some("wake.example.com");
  for cancel in [false, true] {
    let loader = TestLoader::new();
    loader.set_fallback(cert(LEAF_2027, None).bundle);
    loader.yield_next();
    let store = store(&loader, &TestClock::new(BASE_SEC), CertStoreCfg::new());

    run(async {
      let mut owner = Box::pin(store.resolve_tcp(host));
      poll_pending(owner.as_mut()).await;
      let mut waiter = pin!(store.resolve_quic(host));
      WAKE_STORE.set(Some(store.clone()));
      assert!(
        waiter
          .as_mut()
          .poll(&mut Context::from_waker(&waker))
          .is_pending()
      );
      if cancel {
        drop(owner);
      } else {
        assert!(owner.await.is_some());
      }
      assert!(WAKE_STORE.take().is_none(), "the waiter was woken");
      assert!(waiter.await.is_some());
    });
  }
}

#[test]
fn a_cancelled_owner_releases_the_flight() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  loader.hang_next();
  let cfg = CertStoreCfg::new().with_load_timeout(Duration::from_secs(3600));
  let store = store(&loader, &clock, cfg);

  run(async {
    {
      let mut fut = pin!(store.resolve_tcp(Some("cancel.example.com")));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(
        fut.as_mut().poll(&mut cx).is_pending(),
        "the hung load keeps the resolve pending"
      );
      // Dropping the future must release the flight for the next request.
    }
    let out = timeout(
      Duration::from_secs(2),
      store.resolve_tcp(Some("cancel.example.com")),
    )
    .await;
    assert!(
      out.expect("the released flight loads again").is_some(),
      "the second request resolves"
    );
  });
  assert_eq!(loader.load_cnt(), 2);
}

#[test]
fn a_hung_load_times_out_into_the_error_cache() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.hang_next();
  let cfg = CertStoreCfg::new().with_load_timeout(Duration::from_millis(20));
  let store = store(&loader, &clock, cfg);

  let start = Instant::now();
  run(async {
    assert!(store.resolve_tcp(Some("hang.example.com")).await.is_none());
  });
  assert!(start.elapsed() < Duration::from_secs(5));
  assert_eq!(store.neg_cnt(), 1, "the timeout is a transient failure");
}

#[test]
fn an_idle_entry_is_swept_after_its_ttl() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  let cfg = CertStoreCfg::new().with_idle_ttl(Duration::from_secs(3600));
  let store = store(&loader, &clock, cfg);

  run(async {
    assert!(store.resolve_tcp(Some("idle.example.com")).await.is_some());
  });
  clock.advance(7200);
  run(store.sweep());
  assert_eq!(store.cert_cnt(), 0);
  assert_eq!(loader.removed(), 0);
}

#[test]
fn invalidate_drops_the_entry_and_the_next_request_reloads() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2027, None);
  loader.add("gone.example.com", leaf.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(Some("gone.example.com")).await.is_some());
  });
  store.invalidate("gone.example.com");
  assert_eq!(store.cert_cnt(), 0);
  run(async {
    let before = loader.load_cnt();
    assert!(store.resolve_tcp(Some("gone.example.com")).await.is_some());
    assert_eq!(loader.load_cnt(), before + 1);
  });
}

#[test]
fn invalidate_blocks_only_an_overlapping_flight_result() {
  let host = "a.example.com";
  let sibling = "b.example.com";
  let other = "a.other.com";
  for (loading, scope, invalidated, reload) in [
    (Some(host), None, host, true),
    (Some(sibling), Some(CertScope::Wildcard), host, true),
    (None, None, host, true),
    (Some(other), Some(CertScope::Default), host, true),
    (
      Some("localhost"),
      Some(CertScope::Wildcard),
      "localhost",
      true,
    ),
    (Some(sibling), Some(CertScope::Exact), host, false),
    (Some(other), Some(CertScope::Wildcard), host, false),
    (
      Some("localhost"),
      Some(CertScope::Wildcard),
      "example.com",
      false,
    ),
  ] {
    let loader = TestLoader::new();
    loader.set_fallback(cert(LEAF_2026, scope).bundle);
    loader.yield_next();
    let store = store(&loader, &TestClock::new(BASE_SEC), CertStoreCfg::new());
    run(async {
      let mut owner = pin!(store.resolve_tcp(loading));
      poll_pending(owner.as_mut()).await;
      store.invalidate(&invalidated.to_ascii_uppercase());
      store.invalidate("unrelated.test");
      assert!(owner.await.is_some());
      loader.set_fallback(cert(LEAF_2027, None).bundle);
      let next = if reload { Some(invalidated) } else { loading };
      assert!(store.resolve_quic(next).await.is_some());
      assert!(store.resolve_tcp(next).await.is_some());
      assert_eq!(loader.load_cnt(), 1 + usize::from(reload), "{loading:?}");
    });
  }
}

#[test]
fn invalidate_checks_negative_answer_after_load_or_expired_removal() {
  let host = "miss.example.com";
  for (fail, expired, invalidate) in [
    (false, false, host),
    (true, false, host),
    (false, true, host),
    (false, false, "other.example.com"),
  ] {
    let loader = TestLoader::new();
    if expired {
      loader.set_fallback(cert(LEAF_2026, None).bundle);
    } else {
      loader.yield_next();
    }
    if fail {
      loader.fail_next();
    }
    let store = store(
      &loader,
      &TestClock::new(LEAF_2026.secs + 1),
      CertStoreCfg::new(),
    );
    run(async {
      let mut owner = pin!(store.resolve_tcp(Some(host)));
      poll_pending(owner.as_mut()).await;
      store.invalidate(invalidate);
      assert!(owner.await.is_none());
      assert_eq!(loader.removed(), usize::from(expired));
      assert_eq!(store.neg_cnt(), usize::from(invalidate != host));
      loader.set_fallback(cert(LEAF_2027, None).bundle);
      assert_eq!(
        store.resolve_quic(Some(host)).await.is_some(),
        invalidate == host
      );
      assert_eq!(
        store.resolve_tcp(Some(host)).await.is_some(),
        invalidate == host
      );
      assert_eq!(loader.load_cnt(), 1 + usize::from(invalidate == host));
    });
  }
}

#[test]
fn invalidate_keeps_same_key_and_slot_waiters_live() {
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  loader.yield_next();
  let cfg = CertStoreCfg::new().with_max_inflight_load(1);
  let store = store(&loader, &TestClock::new(BASE_SEC), cfg);
  run(async {
    let host = "a.example.com";
    let mut owner = pin!(store.resolve_tcp(Some(host)));
    let mut same = pin!(store.resolve_quic(Some(host)));
    let mut slot = pin!(store.resolve_tcp(Some("b.example.com")));
    poll_pending(owner.as_mut()).await;
    poll_pending(same.as_mut()).await;
    poll_pending(slot.as_mut()).await;
    store.invalidate(host);
    assert!(owner.await.is_some());
    assert!(same.await.is_some());
    assert!(slot.await.is_some());
    assert_eq!(loader.load_cnt(), 3);
  });
}

#[test]
fn tcp_and_quic_share_one_entry_but_keep_their_alpn_lists() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2027, None);
  loader.add("alpn.example.com", leaf.bundle);
  let cfg = CertStoreCfg::new()
    .with_alpn_tcp(vec![b"h2".to_vec(), b"http/1.1".to_vec()])
    .with_alpn_quic(vec![b"h3".to_vec()]);
  let store = store(&loader, &clock, cfg);

  run(async {
    let tcp = store
      .resolve_tcp(Some("alpn.example.com"))
      .await
      .expect("tcp configuration");
    let quic = store
      .resolve_quic(Some("alpn.example.com"))
      .await
      .expect("quic configuration");
    assert_eq!(tcp.alpn_protocols, [b"h2".to_vec(), b"http/1.1".to_vec()]);
    assert_eq!(quic.alpn_protocols, [b"h3".to_vec()]);
  });
  assert_eq!(loader.load_cnt(), 1);
}

#[test]
fn a_default_bundle_answers_a_hostless_request_and_every_host() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2027, Some(CertScope::Default));
  loader.set_fallback(leaf.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(None).await.is_some());
    assert!(store.resolve_tcp(Some("any.example.com")).await.is_some());
  });
  assert_eq!(loader.load_cnt(), 1, "one default entry answers both");
}

#[test]
fn invalidate_drops_the_default_entry_that_answered_a_host() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2027, Some(CertScope::Default));
  loader.set_fallback(leaf.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    // A host-less load populates the default entry, which then answers any
    // host without another load.
    assert!(store.resolve_tcp(None).await.is_some());
    assert!(
      store
        .resolve_quic(Some("renew.example.com"))
        .await
        .is_some()
    );
    assert_eq!(loader.load_cnt(), 1, "the default entry answered both");

    // Invalidating the host also drops the shared default entry, so the next
    // QUIC resolution reloads instead of serving the stale bundle.
    store.invalidate("renew.example.com");
    assert!(
      store
        .resolve_quic(Some("renew.example.com"))
        .await
        .is_some()
    );
    assert_eq!(loader.load_cnt(), 2, "the invalidated host reloads");

    // TCP reuses the entry the reload produced.
    assert!(store.resolve_tcp(Some("renew.example.com")).await.is_some());
    assert_eq!(loader.load_cnt(), 2, "tcp reuses the reloaded entry");
  });
}

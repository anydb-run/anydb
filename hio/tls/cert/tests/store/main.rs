//! Cache behaviour under a controllable clock and a recording loader.

use core::alloc::{GlobalAlloc, Layout};
pub(crate) use core::{
  future::{Future, poll_fn},
  ptr::from_ref,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
  time::Duration,
};
use std::alloc::System;
pub(crate) use std::{
  cell::{Cell, RefCell},
  pin::{Pin, pin},
  rc::Rc,
  sync::Arc,
  task::Wake,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

pub(crate) use graviola_quic::hashing::{Hash, HashOutput, Sha256};
pub(crate) use hio_cert::{CertStore, CertStoreCfg, Clock, SharedCfg};
pub(crate) use hio_cert_trait::{CertBundle, CertLoader, CertScope, ExpiredCert};
pub(crate) use hio_exec::{Executor, join, sleep, timeout, yield_now};
#[cfg(target_os = "linux")]
pub(crate) use hio_linux::{LinuxDriver as PlatDriver, LinuxWake as PlatWake};
#[cfg(target_os = "macos")]
pub(crate) use hio_mac::{MacDriver as PlatDriver, MacWake as PlatWake};
pub(crate) use hio_signal::ShutdownFlag;
pub(crate) use hio_tls::SniResolve;
pub(crate) use hio_trait::{DriverCfg, IoResult};
#[cfg(target_os = "windows")]
pub(crate) use hio_win::{WinDriver as PlatDriver, WinWake as PlatWake};
pub(crate) use ihash::{HashMap, HashMapExt};

struct CountingAlloc;

thread_local! {
  static KEY_ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
  static KEY_ALLOC_SIZE: Cell<usize> = const { Cell::new(0) };
  static KEY_ALLOC_TRACK: Cell<bool> = const { Cell::new(false) };
}

fn record_key_alloc(size: usize) {
  let tracked = KEY_ALLOC_TRACK.try_with(|flag| flag.get()).unwrap_or(false);
  if tracked && KEY_ALLOC_SIZE.try_with(|target| target.get()).ok() == Some(size) {
    let _ = KEY_ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
  }
}

// SAFETY: CountingAlloc forwards every allocation call directly to System with identical layout and alignment.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record_key_alloc(layout.size());
    // SAFETY: delegating to the system allocator with the requested layout.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` was allocated by the system allocator with `layout`.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record_key_alloc(new_size);
    // SAFETY: `ptr` was allocated by the system allocator with `layout`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

/// Counts heap allocations of exactly `size` bytes performed on this thread by `f`.
pub(crate) fn count_allocations_of_size(size: usize, f: impl FnOnce()) -> usize {
  KEY_ALLOC_CNT.with(|cnt| cnt.set(0));
  KEY_ALLOC_SIZE.with(|target| target.set(size));
  KEY_ALLOC_TRACK.with(|tracked| tracked.set(true));
  f();
  KEY_ALLOC_TRACK.with(|tracked| tracked.set(false));
  KEY_ALLOC_CNT.with(Cell::get)
}

/// Minimal single-core runtime wrapper backed by the native platform driver.
pub(crate) struct Runtime {
  driver: Rc<PlatDriver>,
  _wake: PlatWake,
}

impl Runtime {
  fn new() -> IoResult<Self> {
    let (driver, wake) = PlatDriver::new(&DriverCfg::new())?;
    Ok(Self {
      driver,
      _wake: wake,
    })
  }

  fn block_on<F: Future>(&self, fut: F) -> F::Output {
    Executor::new(Rc::clone(&self.driver)).block_on(fut)
  }
}

/// Mock wall clock that only moves when a test advances it.
#[derive(Clone)]
pub(crate) struct TestClock {
  /// Current instant.
  now: Rc<Cell<SystemTime>>,
  /// Total number of `Clock::now` calls observed.
  reads: Rc<Cell<usize>>,
}

impl TestClock {
  /// Starts at `secs` seconds after the Unix epoch.
  fn new(secs: u64) -> Self {
    Self {
      now: Rc::new(Cell::new(UNIX_EPOCH + Duration::from_secs(secs))),
      reads: Rc::new(Cell::new(0)),
    }
  }

  /// Moves the clock forward by `secs`.
  fn advance(&self, secs: u64) {
    self.now.set(self.now.get() + Duration::from_secs(secs));
  }

  /// Number of `Clock::now` observations recorded so far.
  fn reads(&self) -> usize {
    self.reads.get()
  }
}

impl Clock for TestClock {
  #[inline]
  fn now(&self) -> SystemTime {
    self.reads.set(self.reads.get() + 1);
    self.now.get()
  }
}

/// One removal report the loader observed.
pub(crate) struct Removed {
  /// Host the bundle was loaded for.
  host: Option<String>,
  /// Reported expiry.
  not_after: SystemTime,
  /// Reported leaf digest.
  sha256: [u8; 32],
}

/// State shared by the loader and the test that inspects it.
pub(crate) struct LoaderInner {
  /// Bundles keyed by host.
  bundle_map: RefCell<HashMap<Box<str>, CertBundle>>,
  /// Bundle returned for any host without an exact entry, and for a host-less
  /// load.
  fallback: RefCell<Option<CertBundle>>,
  /// Load calls.
  load_cnt: Cell<usize>,
  /// Recorded host arguments passed to `CertLoader::load`.
  load_hosts: RefCell<Vec<Option<String>>>,
  /// Removal reports.
  removed: RefCell<Vec<Removed>>,
  /// Whether the next load fails.
  fail: Cell<bool>,
  /// Whether the next load never answers.
  hang: Cell<bool>,
  /// Whether the next load yields once before answering.
  yield_once: Cell<bool>,
  /// Whether every load yields while tracking concurrency.
  track: Cell<bool>,
  /// Loads currently inside the loader.
  active: Cell<usize>,
  /// Highest concurrent load count observed.
  peak: Cell<usize>,
}

/// Recording certificate loader.
#[derive(Clone)]
pub(crate) struct TestLoader {
  /// Shared state.
  inner: Rc<LoaderInner>,
}

impl TestLoader {
  /// Builds an empty loader.
  fn new() -> Self {
    Self {
      inner: Rc::new(LoaderInner {
        bundle_map: RefCell::new(HashMap::new()),
        fallback: RefCell::new(None),
        load_cnt: Cell::new(0),
        load_hosts: RefCell::new(Vec::new()),
        removed: RefCell::new(Vec::new()),
        fail: Cell::new(false),
        hang: Cell::new(false),
        yield_once: Cell::new(false),
        track: Cell::new(false),
        active: Cell::new(0),
        peak: Cell::new(0),
      }),
    }
  }

  /// Registers `bundle` for `host`.
  fn add(&self, host: &str, bundle: CertBundle) {
    self
      .inner
      .bundle_map
      .borrow_mut()
      .insert(host.into(), bundle);
  }

  /// Answers every unknown host with `bundle`.
  fn set_fallback(&self, bundle: CertBundle) {
    *self.inner.fallback.borrow_mut() = Some(bundle);
  }

  /// Number of load calls so far.
  fn load_cnt(&self) -> usize {
    self.inner.load_cnt.get()
  }

  /// Recorded host arguments passed to `CertLoader::load`.
  fn load_hosts(&self) -> Vec<Option<String>> {
    self.inner.load_hosts.borrow().clone()
  }

  /// Removal reports so far.
  fn removed(&self) -> usize {
    self.inner.removed.borrow().len()
  }

  /// Makes the next load fail.
  fn fail_next(&self) {
    self.inner.fail.set(true);
  }

  /// Makes the next load never answer.
  fn hang_next(&self) {
    self.inner.hang.set(true);
  }

  /// Makes every load yield while tracking concurrent entries.
  fn track(&self) {
    self.inner.track.set(true);
  }

  /// Highest concurrent load count observed.
  fn peak(&self) -> usize {
    self.inner.peak.get()
  }

  /// Makes the next load yield once, so a second resolver joins the flight.
  fn yield_next(&self) {
    self.inner.yield_once.set(true);
  }
}

impl CertLoader for TestLoader {
  type Err = &'static str;

  fn load(
    &self,
    host: Option<&str>,
  ) -> impl Future<Output = Result<Option<CertBundle>, Self::Err>> {
    let host = host.map(str::to_owned);
    let inner = Rc::clone(&self.inner);
    let yield_once = inner.yield_once.replace(false);
    let fail = inner.fail.replace(false);
    let hang = inner.hang.replace(false);
    let track = inner.track.get();
    async move {
      inner.load_cnt.set(inner.load_cnt.get() + 1);
      inner.load_hosts.borrow_mut().push(host.clone());
      if hang {
        sleep(Duration::from_secs(3600)).await;
      }
      if track {
        let active = inner.active.get() + 1;
        inner.active.set(active);
        inner.peak.set(inner.peak.get().max(active));
        yield_now().await;
        inner.active.set(active - 1);
      }
      if yield_once {
        yield_now().await;
      }
      if fail {
        return Err("store down");
      }
      let exact = host
        .as_deref()
        .and_then(|host| inner.bundle_map.borrow().get(host).cloned());
      Ok(exact.or_else(|| inner.fallback.borrow().clone()))
    }
  }

  fn remove(&self, cert: &ExpiredCert<'_>) -> impl Future<Output = Result<(), Self::Err>> {
    let inner = Rc::clone(&self.inner);
    let host = cert.host.map(str::to_owned);
    let not_after = cert.not_after;
    let sha256 = cert.sha256;
    async move {
      yield_now().await;
      inner.removed.borrow_mut().push(Removed {
        host,
        not_after,
        sha256,
      });
      Ok(())
    }
  }
}

/// One generated certificate bundle and its leaf facts.
pub(crate) struct TestCert {
  /// Bundle handed to the loader.
  bundle: CertBundle,
  /// Leaf expiry.
  expiry: SystemTime,
  /// Leaf DER digest.
  sha256: [u8; 32],
}

/// One fixture leaf and its Unix expiry.
#[derive(Clone, Copy)]
pub(crate) struct Leaf {
  /// Leaf certificate DER.
  der: &'static [u8],
  /// Expiry in seconds since the Unix epoch.
  secs: u64,
}

/// Leaf expiring 2026-01-02, short enough to cross the renewal window.
pub(crate) const LEAF_2026: Leaf = Leaf {
  der: hio_fixture::EXPIRING_2026_CERT_DER,
  secs: hio_fixture::EXPIRING_2026_SECS,
};

/// Leaf expiring 2027-01-01, outside the renewal window at test start.
pub(crate) const LEAF_2027: Leaf = Leaf {
  der: hio_fixture::EXPIRING_2027_CERT_DER,
  secs: hio_fixture::EXPIRING_2027_SECS,
};

/// Builds a bundle from a fixture leaf, valid from 2025-01-01 to its expiry.
pub(crate) fn cert(leaf: Leaf, scope: Option<CertScope>) -> TestCert {
  let expiry = UNIX_EPOCH + Duration::from_secs(leaf.secs);
  let sha256 = match Sha256::hash(leaf.der) {
    HashOutput::Sha256(digest) => digest,
    HashOutput::Sha384(_) | HashOutput::Sha512(_) => panic!("SHA-256 output"),
  };
  let mut bundle = CertBundle::der(
    vec![leaf.der.to_vec().into_boxed_slice()],
    hio_fixture::KEY_DER.to_vec().into_boxed_slice(),
  );
  if let Some(scope) = scope {
    bundle = bundle.with_scope(scope);
  }
  TestCert {
    bundle,
    expiry,
    sha256,
  }
}

/// 2026-01-01 12:00 UTC in seconds since the epoch.
pub(crate) const BASE_SEC: u64 = 1_767_225_600 + 43_200;

/// Runs one future on a fresh host runtime.
pub(crate) fn run<F: Future>(fut: F) -> F::Output {
  Runtime::new().expect("host runtime").block_on(fut)
}

/// Polls once with the runtime waker so the loader can yield.
pub(crate) async fn poll_pending<F: Future>(mut fut: Pin<&mut F>) {
  poll_fn(|cx| {
    assert!(fut.as_mut().poll(cx).is_pending());
    Poll::Ready(())
  })
  .await;
}

/// Builds the cache under test.
pub(crate) fn store(
  loader: &TestLoader,
  clock: &TestClock,
  cfg: CertStoreCfg,
) -> CertStore<TestLoader, TestClock> {
  CertStore::new(loader.clone(), clock.clone(), cfg)
}

#[test]
fn sni_resolver_caches_per_host() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2027, None);
  loader.add("a.example.com", leaf.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(
      SniResolve::resolve(&store, Some("a.example.com"))
        .await
        .is_some()
    );
    assert!(
      SniResolve::resolve(&store, Some("a.example.com"))
        .await
        .is_some()
    );
  });
  assert_eq!(loader.load_cnt(), 1, "the resolver reuses the cache");
}

#[test]
fn sni_resolver_sync_cache_hit_answers_without_a_future() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2027, None);
  loader.add("a.example.com", leaf.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  assert!(
    SniResolve::resolve_cached(&store, Some("a.example.com")).is_none(),
    "a cold cache has no synchronous answer"
  );
  run(async {
    assert!(
      SniResolve::resolve(&store, Some("a.example.com"))
        .await
        .is_some()
    );
  });
  assert!(
    matches!(
      SniResolve::resolve_cached(&store, Some("A.Example.COM.")),
      Some(Some(_))
    ),
    "a warm cache answers synchronously and normalizes the host"
  );
  assert!(
    SniResolve::resolve_cached(&store, Some("missing.example.com")).is_none(),
    "an unknown host still needs the async path"
  );
  assert!(
    matches!(
      SniResolve::resolve_cached(&store, Some("bad host!")),
      Some(None)
    ),
    "an invalid SNI answers definitively with Some(None) without boxing a future"
  );
  assert_eq!(loader.load_cnt(), 1, "the synchronous hit loads nothing");
}

#[test]
fn a_cold_host_loads_once_and_serves_the_cache_afterwards() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2027, None);
  loader.add("a.example.com", leaf.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(Some("a.example.com")).await.is_some());
    assert!(store.resolve_tcp(Some("a.example.com")).await.is_some());
    assert!(store.resolve_quic(Some("a.example.com")).await.is_some());
  });
  assert_eq!(loader.load_cnt(), 1);
  assert_eq!(store.cert_cnt(), 1);
}

#[test]
fn concurrent_misses_share_one_load() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  loader.yield_next();
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    let (a, b) = join(
      store.resolve_tcp(Some("sf.example.com")),
      store.resolve_tcp(Some("sf.example.com")),
    )
    .await;
    assert!(a.is_some(), "the owner resolves");
    assert!(b.is_some(), "the waiter reuses the owner's result");
  });
  assert_eq!(loader.load_cnt(), 1, "one load serves both requests");
}

#[test]
fn a_wildcard_bundle_answers_sibling_hosts() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2027, Some(CertScope::Wildcard));
  loader.add("a.example.com", leaf.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(Some("a.example.com")).await.is_some());
    assert!(store.resolve_tcp(Some("b.example.com")).await.is_some());
    assert!(
      store
        .resolve_tcp(Some("deep.b.example.com"))
        .await
        .is_none(),
      "a two-label child is outside the wildcard"
    );
  });
  assert_eq!(
    loader.load_cnt(),
    2,
    "one wildcard entry serves the siblings"
  );
  assert_eq!(store.cert_cnt(), 1, "no duplicate entry per subdomain");
}

#[test]
fn the_apex_is_not_served_by_its_wildcard() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2027, Some(CertScope::Wildcard));
  loader.add("a.example.com", leaf.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(Some("a.example.com")).await.is_some());
    assert!(store.resolve_tcp(Some("example.com")).await.is_none());
  });
  assert_eq!(loader.load_cnt(), 2, "the apex triggers its own lookup");
}

#[test]
fn s3fifo_keeps_a_reused_entry_through_a_scan() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  let cfg = CertStoreCfg::new().with_max_cert_cnt(10);
  let store = store(&loader, &clock, cfg);

  run(async {
    for _ in 0..4 {
      assert!(store.resolve_tcp(Some("hot.example.com")).await.is_some());
    }
    let before = loader.load_cnt();
    for idx in 0..30 {
      let host = format!("scan{idx}.example.com");
      assert!(store.resolve_tcp(Some(&host)).await.is_some());
    }
    assert!(
      store.resolve_tcp(Some("hot.example.com")).await.is_some(),
      "the reused entry survives the scan"
    );
    assert_eq!(loader.load_cnt(), before + 30, "the scan never reloads hot");
  });
  assert!(store.cert_cnt() <= 10);
}

#[test]
fn a_reentered_key_survives_the_single_slot_cache() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  let cfg = CertStoreCfg::new().with_max_cert_cnt(1);
  let store = store(&loader, &clock, cfg);

  run(async {
    assert!(store.resolve_tcp(Some("a.example.com")).await.is_some());
    assert!(store.resolve_tcp(Some("b.example.com")).await.is_some());
    assert!(store.resolve_tcp(Some("a.example.com")).await.is_some());
    assert_eq!(loader.load_cnt(), 3);
    assert!(
      store.resolve_tcp(Some("a.example.com")).await.is_some(),
      "the re-entered key owns the only slot"
    );
    assert_eq!(
      loader.load_cnt(),
      3,
      "a ghost admission must not evict itself"
    );
  });
  assert_eq!(store.cert_cnt(), 1);
}

#[test]
fn max_cert_cnt_bounds_the_cache() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  loader.set_fallback(cert(LEAF_2027, None).bundle);
  let cfg = CertStoreCfg::new().with_max_cert_cnt(4);
  let store = store(&loader, &clock, cfg);

  run(async {
    for idx in 0..10 {
      let host = format!("c{idx}.example.com");
      assert!(store.resolve_tcp(Some(&host)).await.is_some());
    }
    assert_eq!(store.cert_cnt(), 4, "the bound holds after ten misses");
    let before = loader.load_cnt();
    assert!(store.resolve_tcp(Some("c9.example.com")).await.is_some());
    assert_eq!(loader.load_cnt(), before, "the newest entry is cached");
    assert!(store.resolve_tcp(Some("c0.example.com")).await.is_some());
    assert_eq!(
      loader.load_cnt(),
      before + 1,
      "the oldest entry was evicted"
    );
  });
}

#[test]
fn a_sweep_drops_soon_expiring_entries_without_removing_them() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  // Midnight after the 12:00 base leaves twelve hours of validity.
  let leaf = cert(LEAF_2026, None);
  loader.add("soon.example.com", leaf.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(Some("soon.example.com")).await.is_some());
    store.sweep().await;
  });
  assert_eq!(store.cert_cnt(), 0, "the entry was evicted");
  assert_eq!(
    loader.removed(),
    0,
    "a near-expiry eviction keeps the store"
  );
}

#[test]
fn a_sweep_reports_an_expired_entry_and_negatively_caches_the_reload() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let leaf = cert(LEAF_2026, None);
  let expiry = leaf.expiry;
  let sha256 = leaf.sha256;
  loader.add("exp.example.com", leaf.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(Some("exp.example.com")).await.is_some());
  });
  clock.advance(48 * 3600);
  run(store.sweep());
  assert_eq!(store.cert_cnt(), 0, "the expired entry left the cache");
  assert_eq!(loader.removed(), 1, "the loader saw the expiry");
  {
    let removed = loader.inner.removed.borrow();
    assert_eq!(removed[0].host.as_deref(), Some("exp.example.com"));
    assert_eq!(removed[0].not_after, expiry);
    assert_eq!(removed[0].sha256, sha256);
  }

  run(async {
    assert!(
      store.resolve_tcp(Some("exp.example.com")).await.is_none(),
      "the stale certificate is rejected on load"
    );
    assert_eq!(loader.removed(), 2, "the stale load reports expiry again");
    let before = loader.load_cnt();
    assert!(store.resolve_tcp(Some("exp.example.com")).await.is_none());
    assert_eq!(loader.load_cnt(), before, "the negative answer is reused");
  });
  assert_eq!(store.neg_cnt(), 1);

  clock.advance(61);
  run(async {
    let before = loader.load_cnt();
    assert!(store.resolve_tcp(Some("exp.example.com")).await.is_none());
    assert_eq!(loader.load_cnt(), before + 1, "the negative answer expired");
  });
}

#[test]
fn a_cache_hit_past_expiry_removes_and_reloads_once() {
  let clock = TestClock::new(BASE_SEC);
  let loader = TestLoader::new();
  let stale = cert(LEAF_2026, None);
  loader.add("renew.example.com", stale.bundle);
  let store = store(&loader, &clock, CertStoreCfg::new());

  run(async {
    assert!(store.resolve_tcp(Some("renew.example.com")).await.is_some());
  });
  let fresh = cert(LEAF_2027, None);
  loader.add("renew.example.com", fresh.bundle);
  clock.advance(48 * 3600);
  run(async {
    assert!(
      store.resolve_tcp(Some("renew.example.com")).await.is_some(),
      "the hit reloaded a fresh certificate"
    );
  });
  assert_eq!(loader.removed(), 1, "the stale hit was reported once");
  assert_eq!(store.cert_cnt(), 1);
}

mod managed;
mod part2;
mod part3;

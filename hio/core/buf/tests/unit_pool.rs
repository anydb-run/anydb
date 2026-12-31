//! Dead-pool header cache behaviour.

use hio_buf::{BufPool, SizeClass};

/// A header returning after the last handle vanished is freed, not cached.
#[test]
fn dead_pool_frees_a_returning_shared_header() {
  let pool = BufPool::new();
  let probe = pool.__probe();
  let mut buf = pool.alloc(SizeClass::K1);
  // SAFETY: only the first byte is written and then published.
  unsafe { buf.as_uninit_mut()[0].write(1) };
  // SAFETY: the write above initialized the first byte.
  unsafe { buf.set_len(1) };
  let frozen = buf.freeze();
  drop(pool);

  // The frozen buffer still holds the pool state, so the weak probe upgrades
  // even though every user handle is gone.
  let inner = probe
    .upgrade()
    .expect("the frozen buffer keeps the pool alive");
  assert_eq!(inner.handle_cnt(), 0);
  assert_eq!(inner.cached_hdr_cnt(), 0);
  drop(frozen);
  // Without the guard the returning header would re-grow the cache; the pool
  // only releases it again when its own allocation drops.
  assert_eq!(
    inner.cached_hdr_cnt(),
    0,
    "a dead pool must not cache the header"
  );
}

#[test]
fn free_hdr_cache_respects_upper_bound() {
  let pool = BufPool::new();
  let probe = pool.__probe();
  let mut frozen_li = Vec::with_capacity(512);
  for _ in 0..512 {
    let mut buf = pool.alloc(SizeClass::K1);
    // SAFETY: only the first byte is written and then published.
    unsafe { buf.as_uninit_mut()[0].write(9) };
    // SAFETY: the write above initialized the first byte.
    unsafe { buf.set_len(1) };
    frozen_li.push(buf.freeze());
  }
  drop(frozen_li);
  let inner = probe.upgrade().expect("live pool");
  assert!(
    inner.cached_hdr_cnt() <= 256,
    "free header cache grew past cap: {}",
    inner.cached_hdr_cnt()
  );
}

#[test]
fn free_hdr_cache_stays_bounded_across_repeated_waves() {
  let pool = BufPool::new();
  let probe = pool.__probe();
  for _ in 0..8 {
    let mut frozen_li = Vec::with_capacity(384);
    for _ in 0..384 {
      let mut buf = pool.alloc(SizeClass::K1);
      // SAFETY: only the first byte is written and then published.
      unsafe { buf.as_uninit_mut()[0].write(7) };
      // SAFETY: the write above initialized the first byte.
      unsafe { buf.set_len(1) };
      frozen_li.push(buf.freeze());
    }
    drop(frozen_li);
    let inner = probe
      .upgrade()
      .expect("the live pool keeps a strong handle");
    let cached = inner.cached_hdr_cnt();
    assert!(cached <= 256, "free header cache grew past cap: {cached}");
  }
}

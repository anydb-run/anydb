//! Trait-only async conformance checks for `anydb_spi_cache` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  mem,
  pin::{Pin, pin},
  result::Result as CoreResult,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheErr, CacheHint, CachePayload, CacheResult,
  MAX_BLOCK_BYTE,
};
use hio_buf::AlignedBuf;

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}

fn poll_once<F: Future + ?Sized>(fut: Pin<&mut F>) -> Poll<F::Output> {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  fut.poll(&mut cx)
}

struct GateState {
  released: bool,
  payload: Vec<u8>,
  waker_li: Vec<Waker>,
}

struct GatedLoader {
  gate: Rc<RefCell<GateState>>,
}

impl GatedLoader {
  fn new(payload: &[u8]) -> (Self, Rc<RefCell<GateState>>) {
    let gate = Rc::new(RefCell::new(GateState {
      released: false,
      payload: payload.to_vec(),
      waker_li: Vec::new(),
    }));
    (
      Self {
        gate: Rc::clone(&gate),
      },
      gate,
    )
  }

  /// Waits until the test gate opens and returns the shared payload slice.
  async fn released_payload(&self) -> CacheResult<Rc<[u8]>> {
    let gate = Rc::clone(&self.gate);
    poll_fn(move |cx| {
      let mut g = gate.borrow_mut();
      if g.released {
        return Poll::Ready(Ok(Rc::from(g.payload.as_slice())));
      }
      g.waker_li.push(cx.waker().clone());
      Poll::Pending
    })
    .await
  }
}

impl BlockLoader for GatedLoader {
  async fn load_payload(&self, _key: BlockKey) -> CacheResult<CachePayload> {
    Ok(CachePayload::Slice(self.released_payload().await?))
  }
}

fn reset_gate(gate: &RefCell<GateState>, payload: &[u8]) {
  let mut g = gate.borrow_mut();
  g.released = false;
  g.payload.clear();
  g.payload.extend_from_slice(payload);
  g.waker_li.clear();
}

fn release_gate(gate: &RefCell<GateState>) {
  let waker_li = {
    let mut g = gate.borrow_mut();
    g.released = true;
    mem::take(&mut g.waker_li)
  };
  for w in waker_li {
    w.wake();
  }
}

/// Verifies miss/put/get/validation/invalidate/LowBypass behavior on [`BlockCache`].
pub async fn verify_block_cache<C: BlockCache>(
  cache: &C,
  key: BlockKey,
  data: &[u8],
) -> CoreResult<(), Box<str>> {
  let zero_key = BlockKey {
    block_len: 0,
    ..key
  };
  let over_key = BlockKey {
    block_len: MAX_BLOCK_BYTE + 1,
    ..key
  };
  check(
    matches!(
      cache.get(zero_key).await,
      Err(CacheErr::BlockTooLarge { byte_len: 0 })
    ),
    "get must reject zero-length block key",
  )?;
  check(
    matches!(
      cache.get(over_key).await,
      Err(CacheErr::BlockTooLarge { .. })
    ),
    "get must reject oversized block key",
  )?;
  check(
    matches!(
      cache.invalidate(zero_key),
      Err(CacheErr::BlockTooLarge { byte_len: 0 })
    ),
    "invalidate must reject zero-length block key",
  )?;
  check(
    matches!(
      cache.invalidate(over_key),
      Err(CacheErr::BlockTooLarge { .. })
    ),
    "invalidate must reject oversized block key",
  )?;
  check(
    matches!(
      cache.put(zero_key, AlignedBuf::from_slice(&[]), CacheHint::Normal),
      Err(CacheErr::BlockTooLarge { byte_len: 0 })
    ),
    "put must reject zero-length payload",
  )?;
  let mismatch_slice: &[u8] = if key.block_len == 1 { &[0, 0] } else { &[0] };
  check(
    matches!(
      cache.put(
        key,
        AlignedBuf::from_slice(mismatch_slice),
        CacheHint::Normal
      ),
      Err(CacheErr::InvalidKey)
    ),
    "put must reject mismatched payload length",
  )?;

  let miss_before = cache.stat().misses;
  let absent = cache
    .get(key)
    .await
    .map_err(|err| format!("initial get failed: {err}"))?;
  check(absent.is_none(), "expected cache miss for fresh key")?;
  check(
    cache.stat().misses > miss_before,
    "miss counter did not advance on cache miss",
  )?;

  let decision = cache
    .put(key, AlignedBuf::from_slice(data), CacheHint::Normal)
    .map_err(|err| format!("put failed: {err}"))?;
  check(
    decision == AdmitDecision::Admit,
    "expected CacheHint::Normal block to be admitted",
  )?;

  let hit_before = cache.stat().hits;
  let got = cache
    .get(key)
    .await
    .map_err(|err| format!("get after put failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("get after put returned None"))?;
  check(&*got == data, "get returned mismatched bytes")?;
  check(
    cache.stat().hits > hit_before,
    "hit counter did not advance on cache hit",
  )?;

  let got_again = cache
    .get(key)
    .await
    .map_err(|err| format!("second get failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("second get returned None"))?;
  check(
    got.as_ptr() == got_again.as_ptr(),
    "repeated cache get copied instead of sharing resident slice",
  )?;

  let removed = cache
    .invalidate(key)
    .map_err(|err| format!("first invalidate failed: {err}"))?;
  check(removed, "invalidate returned false for present entry")?;
  let removed_again = cache
    .invalidate(key)
    .map_err(|err| format!("second invalidate failed: {err}"))?;
  check(!removed_again, "second invalidate returned true")?;

  let after = cache
    .get(key)
    .await
    .map_err(|err| format!("get after invalidate failed: {err}"))?;
  check(after.is_none(), "entry remained visible after invalidate")?;

  let reject_before = cache.stat().admit_reject_cnt;
  let throttle_before = cache.stat().throttle_cnt;
  let bypass = cache
    .put(key, AlignedBuf::from_slice(data), CacheHint::LowBypass)
    .map_err(|err| format!("put LowBypass failed: {err}"))?;
  check(
    bypass == AdmitDecision::Reject,
    "CacheHint::LowBypass was not rejected",
  )?;
  check(
    cache.stat().admit_reject_cnt > reject_before,
    "CacheHint::LowBypass did not increment admit_reject_cnt",
  )?;
  check(
    cache.stat().throttle_cnt == throttle_before,
    "CacheHint::LowBypass must not increment throttle_cnt",
  )?;
  Ok(())
}

/// Verifies `LowBypass` rejects and increments `admit_reject_cnt` without touching `throttle_cnt`
/// even when the cache instance has backpressure active.
pub fn verify_low_bypass_over_backpressure<C: BlockCache>(
  cache: &C,
  key: BlockKey,
  data: &[u8],
) -> CoreResult<(), Box<str>> {
  let reject_before = cache.stat().admit_reject_cnt;
  let throttle_before = cache.stat().throttle_cnt;
  let bypass = cache
    .put(key, AlignedBuf::from_slice(data), CacheHint::LowBypass)
    .map_err(|err| format!("put LowBypass under backpressure failed: {err}"))?;
  check(
    bypass == AdmitDecision::Reject,
    "LowBypass under backpressure must return AdmitDecision::Reject",
  )?;
  check(
    cache.stat().admit_reject_cnt > reject_before,
    "LowBypass under backpressure must advance admit_reject_cnt",
  )?;
  check(
    cache.stat().throttle_cnt == throttle_before,
    "LowBypass under backpressure must not advance throttle_cnt",
  )?;
  Ok(())
}

/// Verifies in-flight `get`, failed `put` generation stability, and valid `put` override rules.
pub async fn verify_block_cache_inflight_contract<C: BlockCache>(
  cache: &C,
  key_a: BlockKey,
  key_b: BlockKey,
  data_a: &[u8],
  data_b: &[u8],
  override_b: &[u8],
) -> CoreResult<(), Box<str>> {
  let (loader, gate) = GatedLoader::new(data_a);

  // 1. In-flight `get` misses cleanly, and an invalid `put` does not poison the active flight.
  let mut fut_a = pin!(cache.get_or_load(key_a, &loader, CacheHint::Normal));
  check(
    poll_once(fut_a.as_mut()).is_pending(),
    "expected initial get_or_load to suspend in loader",
  )?;

  let miss_before = cache.stat().misses;
  let inflight_get = cache
    .get(key_a)
    .await
    .map_err(|err| format!("in-flight get failed: {err}"))?;
  check(
    inflight_get.is_none(),
    "in-flight get must return None while origin load is pending",
  )?;
  check(
    cache.stat().misses > miss_before,
    "in-flight get must advance miss counter",
  )?;

  let mismatch_slice: &[u8] = if key_a.block_len == 1 { &[0, 0] } else { &[0] };
  let bad_put = cache.put(
    key_a,
    AlignedBuf::from_slice(mismatch_slice),
    CacheHint::Normal,
  );
  check(
    matches!(bad_put, Err(CacheErr::InvalidKey)),
    "mismatched put length must fail with InvalidKey",
  )?;

  let bypass_payload = vec![0x7f_u8; key_a.block_len as usize];
  let bypass_put = cache
    .put(
      key_a,
      AlignedBuf::from_slice(&bypass_payload),
      CacheHint::LowBypass,
    )
    .map_err(|err| format!("LowBypass put failed: {err}"))?;
  check(
    bypass_put == AdmitDecision::Reject,
    "LowBypass put must return Reject",
  )?;

  release_gate(&gate);
  let loaded_a = match poll_once(fut_a.as_mut()) {
    Poll::Ready(res) => res.map_err(|err| format!("get_or_load key_a failed: {err}"))?,
    Poll::Pending => return Err("get_or_load key_a remained pending after gate open".into()),
  };
  check(&*loaded_a == data_a, "loaded_a bytes mismatch")?;

  let cached_a = cache
    .get(key_a)
    .await
    .map_err(|err| format!("post-load get key_a failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("invalid put fenced valid in-flight fill"))?;
  check(&*cached_a == data_a, "cached_a bytes mismatch")?;

  // 2. Valid `put` advances generation so `get` immediately reads fresh bytes and stale flight loses.
  reset_gate(&gate, data_b);
  let mut fut_b = pin!(cache.get_or_load(key_b, &loader, CacheHint::Normal));
  check(
    poll_once(fut_b.as_mut()).is_pending(),
    "expected get_or_load key_b to suspend in loader",
  )?;

  let put_decision = cache
    .put(key_b, AlignedBuf::from_slice(override_b), CacheHint::Normal)
    .map_err(|err| format!("override put failed: {err}"))?;
  check(
    put_decision == AdmitDecision::Admit,
    "override put was not admitted",
  )?;

  let immediate = cache
    .get(key_b)
    .await
    .map_err(|err| format!("get after override put failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("get after override put suppressed by stale flight"))?;
  check(&*immediate == override_b, "override put bytes mismatch")?;

  release_gate(&gate);
  let _ = poll_once(fut_b.as_mut());

  let after_stale = cache
    .get(key_b)
    .await
    .map_err(|err| format!("get after stale flight completion failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("key_b vanished after stale flight completed"))?;
  check(
    &*after_stale == override_b,
    "stale in-flight load overwrote newer put value",
  )?;

  let k_upgrade = BlockKey {
    sst_id: key_b.sst_id.saturating_add(1),
    ..key_b
  };
  verify_low_bypass_inflight_upgrade(cache, k_upgrade, data_b).await?;
  Ok(())
}

/// Verifies that a `LowBypass` leader upgrades to populate the cache when a `Normal`
/// follower coalesces onto the same in-flight load.
pub async fn verify_low_bypass_inflight_upgrade<C: BlockCache>(
  cache: &C,
  key: BlockKey,
  data: &[u8],
) -> CoreResult<(), Box<str>> {
  let (loader, gate) = GatedLoader::new(data);
  let mut fut_leader = pin!(cache.get_or_load(key, &loader, CacheHint::LowBypass));
  check(
    poll_once(fut_leader.as_mut()).is_pending(),
    "expected LowBypass leader get_or_load to suspend in loader",
  )?;

  let mut fut_follower = pin!(cache.get_or_load(key, &loader, CacheHint::Normal));
  check(
    poll_once(fut_follower.as_mut()).is_pending(),
    "expected Normal follower get_or_load to coalesce onto active flight",
  )?;

  release_gate(&gate);
  let leader_blk = match poll_once(fut_leader.as_mut()) {
    Poll::Ready(res) => res.map_err(|err| format!("LowBypass leader load failed: {err}"))?,
    Poll::Pending => return Err("LowBypass leader remained pending after gate open".into()),
  };
  let follower_blk = match poll_once(fut_follower.as_mut()) {
    Poll::Ready(res) => res.map_err(|err| format!("Normal follower load failed: {err}"))?,
    Poll::Pending => return Err("Normal follower remained pending after leader finished".into()),
  };
  check(&*leader_blk == data, "LowBypass leader bytes mismatch")?;
  check(&*follower_blk == data, "Normal follower bytes mismatch")?;

  let cached = cache
    .get(key)
    .await
    .map_err(|err| format!("post-upgrade get failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("Normal follower must upgrade LowBypass flight into cache"))?;
  check(&*cached == data, "post-upgrade cached bytes mismatch")?;
  Ok(())
}

/// Verifies `get_or_load` heals a corrupted stored entry by falling back to `loader`.
pub async fn verify_corrupt_fallback<C: BlockCache, L: BlockLoader>(
  cache: &C,
  key: BlockKey,
  loader: &L,
  expected: &[u8],
) -> CoreResult<(), Box<str>> {
  let corrupt_before = cache.stat().corrupt_cnt;
  let healed = cache
    .get_or_load(key, loader, CacheHint::Normal)
    .await
    .map_err(|err| format!("get_or_load failed on corrupt entry: {err}"))?;
  check(
    &*healed == expected,
    "get_or_load returned wrong bytes while healing corrupt entry",
  )?;
  check(
    cache.stat().corrupt_cnt > corrupt_before,
    "corrupt_cnt did not increment during get_or_load corruption recovery",
  )?;

  let cached = cache
    .get(key)
    .await
    .map_err(|err| format!("get after corruption healing failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("healed entry missing from cache"))?;
  check(&*cached == expected, "healed cached entry bytes mismatch")?;
  Ok(())
}

/// Write policy semantics tested by [`verify_write_policy_put_contract`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConformanceWritePolicy {
  /// First-time `Normal` `put` matches `get_or_load` by admitting into memory before eviction checks.
  WriteOnEviction,
  /// Entry admission rejects `Normal` synchronously before queueing onto disk.
  WriteThrough,
}

/// Verifies `BlockCache::put` vs `get_or_load` admission contract parameterized by write policy.
pub async fn verify_write_policy_put_contract<C: BlockCache, L: BlockLoader>(
  cache: &C,
  loader: &L,
  policy: ConformanceWritePolicy,
  k_put: BlockKey,
  k_load: BlockKey,
  data: &[u8],
) -> CoreResult<(), Box<str>> {
  verify_low_bypass_over_backpressure(cache, k_put, data)?;
  let put_decision = cache
    .put(k_put, AlignedBuf::from_slice(data), CacheHint::Normal)
    .map_err(|err| format!("policy put failed: {err}"))?;
  let loaded = cache
    .get_or_load(k_load, loader, CacheHint::Normal)
    .await
    .map_err(|err| format!("policy get_or_load failed: {err}"))?;
  check(&*loaded == data, "policy get_or_load bytes mismatch")?;
  match policy {
    ConformanceWritePolicy::WriteOnEviction => {
      check(
        put_decision == AdmitDecision::Admit,
        "WriteOnEviction must admit fresh Normal put into memory like get_or_load",
      )?;
      let got_put = cache
        .get(k_put)
        .await
        .map_err(|err| format!("WriteOnEviction get_put failed: {err}"))?;
      check(
        got_put.as_deref() == Some(data),
        "WriteOnEviction Normal put must reside in memory immediately",
      )?;
    }
    ConformanceWritePolicy::WriteThrough => {
      check(
        matches!(
          put_decision,
          AdmitDecision::Admit | AdmitDecision::Reject | AdmitDecision::Throttled { .. }
        ),
        "WriteThrough put returned invalid AdmitDecision",
      )?;
    }
  }
  Ok(())
}

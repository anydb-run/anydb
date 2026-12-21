//! Single-threaded hybrid block cache with singleflight request coalescing.

use std::{
  cell::RefCell,
  future::Future,
  mem,
  pin::Pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_cache_disk::RegionCache;
use anydb_cache_mem::S3Fifo;
use anydb_obj_api::{ObjErr, ObjKey, ObjStore, RangeSpec};
use ihash::{HashMap, HashMapExt};
use thiserror::Error;

use crate::key::BlockKey;

/// Errors returned by [`HybridCache::fetch_block`].
#[derive(Debug, Clone, Error)]
pub enum HybridErr {
  /// Underlying object storage error.
  #[error("object store error: {0}")]
  Obj(Box<str>),
}

impl From<ObjErr> for HybridErr {
  fn from(err: ObjErr) -> Self {
    Self::Obj(err.to_string().into())
  }
}

/// Convenience result alias for hybrid cache calls.
pub type HybridResult<T> = Result<T, HybridErr>;

/// Read-path hit and coalescing counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CacheStats {
  /// Requests satisfied directly from `S3Fifo` memory cache.
  pub mem_hit: u64,
  /// Requests satisfied from local NVMe `RegionCache` and promoted to memory.
  pub disk_hit: u64,
  /// Exact byte-range fetches sent to `ObjStore`.
  pub obj_fetch: u64,
  /// Concurrent same-key misses coalesced onto an active fetch.
  pub coalesced_hit: u64,
}

struct FlightState {
  done: Option<HybridResult<Vec<u8>>>,
  waker_li: Vec<Waker>,
}

struct FlightWaiter {
  state: Rc<RefCell<FlightState>>,
}

impl Future for FlightWaiter {
  type Output = HybridResult<Vec<u8>>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut state = self.state.borrow_mut();
    if let Some(res) = state.done.clone() {
      return Poll::Ready(res);
    }
    state.waker_li.push(cx.waker().clone());
    Poll::Pending
  }
}

type FlightMap = HashMap<BlockKey, Rc<RefCell<FlightState>>>;

struct Inner<B> {
  mem: RefCell<S3Fifo<BlockKey, Vec<u8>>>,
  disk: RegionCache,
  obj: B,
  inflight: RefCell<FlightMap>,
  stats: RefCell<CacheStats>,
}

/// Per-core `!Send` two-tier cache over `ObjStore` with exact `range_read` refill.
#[derive(Clone)]
pub struct HybridCache<B> {
  inner: Rc<Inner<B>>,
}

impl<B: ObjStore> HybridCache<B> {
  /// Constructs a hybrid cache combining memory `S3Fifo`, disk `RegionCache`, and `obj`.
  pub fn new(mem_max_byte: usize, disk: RegionCache, obj: B) -> Self {
    Self {
      inner: Rc::new(Inner {
        mem: RefCell::new(S3Fifo::new(mem_max_byte)),
        disk,
        obj,
        inflight: RefCell::new(HashMap::new()),
        stats: RefCell::new(CacheStats::default()),
      }),
    }
  }

  /// Snapshot of hit, fetch, and singleflight coalescing counters.
  pub fn stats(&self) -> CacheStats {
    *self.inner.stats.borrow()
  }

  /// Resizes the in-memory `S3Fifo` budget, evicting cold entries immediately if shrunk.
  pub fn set_mem_max_byte(&self, max_byte: usize) {
    self.inner.mem.borrow_mut().set_max_byte(max_byte);
  }

  /// Fetches an exact SST block: memory -> local region disk -> coalesced `ObjStore::range_read`.
  pub async fn fetch_block(&self, obj_key: &ObjKey, key: BlockKey) -> HybridResult<Vec<u8>> {
    // Tier 1: memory hit.
    if let Some(buf) = self.inner.mem.borrow_mut().get(&key).cloned() {
      self.inner.stats.borrow_mut().mem_hit += 1;
      return Ok(buf);
    }

    // Tier 2: local NVMe region cache hit (corruption treated transparently as miss).
    let raw_key = key.encode();
    if let Ok(Some(buf)) = self.inner.disk.get(&raw_key).await {
      let weight = buf.len();
      let _ = self.inner.mem.borrow_mut().insert(key, buf.clone(), weight);
      self.inner.stats.borrow_mut().disk_hit += 1;
      return Ok(buf);
    }

    // Tier 3: singleflight coalescing so concurrent same-key misses fetch once.
    let existing = self.inner.inflight.borrow().get(&key).cloned();
    if let Some(flight) = existing {
      self.inner.stats.borrow_mut().coalesced_hit += 1;
      return FlightWaiter { state: flight }.await;
    }

    let flight = Rc::new(RefCell::new(FlightState {
      done: None,
      waker_li: Vec::new(),
    }));
    self
      .inner
      .inflight
      .borrow_mut()
      .insert(key, Rc::clone(&flight));
    self.inner.stats.borrow_mut().obj_fetch += 1;

    let range = RangeSpec {
      off: key.block_off,
      len: key.block_len,
    };
    let fetch_res = self
      .inner
      .obj
      .range_read(obj_key, range)
      .await
      .map_err(HybridErr::from);

    if let Ok(buf) = &fetch_res {
      let weight = buf.len();
      let _ = self.inner.mem.borrow_mut().insert(key, buf.clone(), weight);
      let _ = self.inner.disk.put(&raw_key, buf).await;
    }

    self.inner.inflight.borrow_mut().remove(&key);
    let waker_li = {
      let mut state = flight.borrow_mut();
      state.done = Some(fetch_res.clone());
      mem::take(&mut state.waker_li)
    };
    for waker in waker_li {
      waker.wake();
    }
    fetch_res
  }
}

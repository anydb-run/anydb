//! Single-threaded two-tier hybrid block cache with singleflight coalescing,
//! watermarked async NVMe writes, TinyLFU/hint admission, and throttling.

use core::{cell::RefCell, fmt::Display, future::Future};
use std::{
  collections::VecDeque,
  io::Error as StdIoError,
  rc::{Rc, Weak},
  time::Instant,
};

use hio_ctrl::SingleFlight;
use hio_exec::{try_now_ns, try_spawn_local};
use hio_sync::Notify;
use hio_trait::FsExtDriver;
use ihash::{HashMap, HashMapExt};
use s3fifo::S3Fifo;
use thiserror::Error;

use crate::{
  key::{BLOCK_KEY_LEN, BlockKey},
  policy::{AdmissionPicker, AlwaysAdmit, CacheHint, Throttle, WritePolicy},
  region::{DiskCacheErr, DiskCacheResult, RegionCache},
};

const DEFAULT_QUEUE_MAX_ITEMS: usize = 256;
const DEFAULT_QUEUE_MAX_BYTES: usize = 16 * 1024 * 1024;
const FLUSH_BATCH_LIMIT: usize = 32;

/// Asynchronous exact byte-range loader backing [`HybridCache`] on cache misses.
pub trait RangeLoader {
  /// Error surfaced by the loader.
  type Err: Display;

  /// Reads `len` bytes starting at `off` from object `key`.
  fn range_read(
    &self,
    key: &[u8],
    off: u64,
    len: usize,
  ) -> impl Future<Output = Result<Vec<u8>, Self::Err>>;
}

/// Errors returned by [`HybridCache`] lookups.
#[derive(Debug, Clone, Error)]
pub enum HybridErr {
  /// Underlying loader returned an error.
  #[error("range loader error: {0}")]
  Loader(Box<str>),
}

/// Convenience result alias for hybrid cache calls.
pub type HybridResult<T> = Result<T, HybridErr>;

/// Read-path hit, byte-hit, coalescing, admission, write-amplification, and tail-latency counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CacheStats {
  /// Total lookup requests issued.
  pub req_cnt: u64,
  /// Total requested bytes across all lookups.
  pub req_bytes: u64,
  /// Total bytes served from memory, pending queue, or NVMe cache.
  pub hit_bytes: u64,
  /// Requests satisfied directly from `S3Fifo` memory cache (`Rc` clone).
  pub mem_hit: u64,
  /// Requests satisfied from pending async NVMe write queue before flush.
  pub queue_hit: u64,
  /// Requests satisfied from local NVMe `RegionCache` and promoted to memory.
  pub disk_hit: u64,
  /// Exact byte-range fetches sent to `RangeLoader`.
  pub obj_fetch: u64,
  /// Concurrent same-key misses coalesced onto an active fetch.
  pub coalesced_hit: u64,
  /// Requests that bypassed cache insertion (`CacheHint::LowBypass`).
  pub bypass_cnt: u64,
  /// Blocks queued onto the bounded async NVMe write queue.
  pub write_queued: u64,
  /// Queued blocks successfully flushed to `RegionCache`.
  pub write_flushed: u64,
  /// Total payload bytes written to `RegionCache`.
  pub disk_write_bytes: u64,
  /// Queued blocks or flushes that returned an I/O error.
  pub write_failed: u64,
  /// Blocks dropped because the bounded async write queue (plus in-flight) was full.
  pub write_dropped: u64,
  /// Blocks rejected by [`AdmissionPicker`].
  pub write_rejected: u64,
  /// Blocks skipped due to [`Throttle`] write bandwidth saturation.
  pub write_throttled: u64,
  /// Maximum observed admission reset/halving tail latency in nanoseconds.
  pub admission_reset_max_ns: u64,
}

impl CacheStats {
  /// Fraction of requests satisfied from cache (`0.0..=1.0`).
  #[must_use]
  pub fn hit_rate(&self) -> f64 {
    if self.req_cnt == 0 {
      return 0.0;
    }
    let hits = self.mem_hit + self.queue_hit + self.disk_hit;
    hits as f64 / self.req_cnt as f64
  }

  /// Fraction of requested bytes served from cache (`0.0..=1.0`).
  #[must_use]
  pub fn byte_hit_rate(&self) -> f64 {
    if self.req_bytes == 0 {
      return 0.0;
    }
    self.hit_bytes as f64 / self.req_bytes as f64
  }

  /// Ratio of NVMe cache write bytes to requested bytes.
  #[must_use]
  pub fn write_amplification(&self) -> f64 {
    if self.req_bytes == 0 {
      return 0.0;
    }
    self.disk_write_bytes as f64 / self.req_bytes as f64
  }
}

/// Configuration for [`HybridCache`].
#[derive(Clone)]
pub struct HybridCfg {
  /// In-memory `S3Fifo` capacity in bytes.
  pub mem_max_byte: usize,
  /// Policy controlling when fetched blocks enter NVMe (`WriteOnEviction` by default).
  pub write_policy: WritePolicy,
  /// Bounded number of pending plus in-flight blocks in the async NVMe write queue.
  pub write_queue_max_items: usize,
  /// Bounded payload bytes queued plus in-flight in the async NVMe write queue.
  pub write_queue_max_bytes: usize,
  /// Sustained NVMe cache write rate limit in bytes/sec (`0` = unlimited).
  pub write_rate_limit_bps: u64,
  /// Token-bucket burst allowance in bytes (`0` defaults to `write_rate_limit_bps`).
  pub write_burst_byte: u64,
}

impl HybridCfg {
  /// Creates a hybrid cache configuration with Foyer-aligned defaults.
  #[must_use]
  pub fn new(mem_max_byte: usize) -> Self {
    Self {
      mem_max_byte,
      write_policy: WritePolicy::WriteOnEviction,
      write_queue_max_items: DEFAULT_QUEUE_MAX_ITEMS,
      write_queue_max_bytes: DEFAULT_QUEUE_MAX_BYTES,
      write_rate_limit_bps: 0,
      write_burst_byte: 0,
    }
  }

  /// Sets NVMe write policy (`WriteOnEviction` vs `WriteThrough`).
  #[must_use]
  pub fn with_write_policy(mut self, policy: WritePolicy) -> Self {
    self.write_policy = policy;
    self
  }

  /// Sets bounded async write queue capacities (`items`, `bytes`).
  #[must_use]
  pub fn with_write_queue_bounds(mut self, max_items: usize, max_bytes: usize) -> Self {
    self.write_queue_max_items = max_items;
    self.write_queue_max_bytes = max_bytes;
    self
  }

  /// Sets NVMe cache write bandwidth throttle (`bytes_per_sec`, `burst_byte`).
  #[must_use]
  pub fn with_write_throttle(mut self, bytes_per_sec: u64, burst_byte: u64) -> Self {
    self.write_rate_limit_bps = bytes_per_sec;
    self.write_burst_byte = burst_byte;
    self
  }
}

struct WriteItem {
  seq: u64,
  raw_key: [u8; BLOCK_KEY_LEN],
  val: Rc<[u8]>,
}

struct WriteQueueState {
  fifo: VecDeque<WriteItem>,
  pending: HashMap<[u8; BLOCK_KEY_LEN], Rc<[u8]>>,
  queued_bytes: usize,
  inflight_items: usize,
  inflight_bytes: usize,
  next_seq: u64,
  completed_seq: u64,
  draining: bool,
  last_err: Option<(u64, Box<str>)>,
  closed: bool,
}

struct WriteSink<D: FsExtDriver> {
  disk: RegionCache<D>,
  admission: Rc<dyn AdmissionPicker>,
  throttle: Throttle,
  stats: RefCell<CacheStats>,
  queue: RefCell<WriteQueueState>,
  notify: Notify,
  drain_done: Notify,
  max_items: usize,
  max_bytes: usize,
  epoch_base: Instant,
}

struct DrainGuard<'a, D: FsExtDriver> {
  sink: &'a WriteSink<D>,
  batch: VecDeque<WriteItem>,
  active: bool,
}

impl<D: FsExtDriver> Drop for DrainGuard<'_, D> {
  fn drop(&mut self) {
    if !self.active {
      return;
    }
    let mut q = self.sink.queue.borrow_mut();
    while let Some(item) = self.batch.pop_front() {
      q.pending.remove(&item.raw_key);
      q.inflight_items = q.inflight_items.saturating_sub(1);
      q.inflight_bytes = q.inflight_bytes.saturating_sub(item.val.len());
      q.completed_seq = q.completed_seq.max(item.seq);
    }
    q.draining = false;
    drop(q);
    self.sink.drain_done.notify_waiter_li();
  }
}

impl<D: FsExtDriver> WriteSink<D> {
  #[inline]
  fn now_ns(&self) -> u64 {
    try_now_ns()
      .unwrap_or_else(|_| u64::try_from(self.epoch_base.elapsed().as_nanos()).unwrap_or(u64::MAX))
  }

  fn enqueue(&self, key: BlockKey, val: Rc<[u8]>, hint: CacheHint) {
    if hint == CacheHint::LowBypass {
      return;
    }
    let raw_key = key.encode();
    if self.disk.contains(&raw_key) {
      return;
    }
    if !self.admission.admit(key, val.len(), hint) {
      self.stats.borrow_mut().write_rejected += 1;
      return;
    }
    let now_ns = self.now_ns();
    if !self.throttle.try_consume(val.len(), now_ns) {
      self.stats.borrow_mut().write_throttled += 1;
      return;
    }
    let mut q = self.queue.borrow_mut();
    if q.closed || q.pending.contains_key(&raw_key) {
      return;
    }
    let len = val.len();
    let total_items = q.fifo.len().saturating_add(q.inflight_items);
    let total_bytes = q
      .queued_bytes
      .saturating_add(q.inflight_bytes)
      .saturating_add(len);
    if total_items >= self.max_items || total_bytes > self.max_bytes {
      self.stats.borrow_mut().write_dropped += 1;
      return;
    }
    q.next_seq = q.next_seq.saturating_add(1);
    let seq = q.next_seq;
    q.pending.insert(raw_key, Rc::clone(&val));
    q.fifo.push_back(WriteItem { seq, raw_key, val });
    q.queued_bytes = q.queued_bytes.saturating_add(len);
    drop(q);
    self.stats.borrow_mut().write_queued += 1;
    self.notify.notify_waiter_li();
  }

  async fn drain_one_pass(&self, flush_disk: bool) -> DiskCacheResult<usize> {
    let batch = {
      let mut q = self.queue.borrow_mut();
      if q.draining {
        return Ok(0);
      }
      let mut batch = VecDeque::with_capacity(FLUSH_BATCH_LIMIT);
      while batch.len() < FLUSH_BATCH_LIMIT
        && let Some(item) = q.fifo.pop_front()
      {
        let len = item.val.len();
        q.queued_bytes = q.queued_bytes.saturating_sub(len);
        q.inflight_items = q.inflight_items.saturating_add(1);
        q.inflight_bytes = q.inflight_bytes.saturating_add(len);
        batch.push_back(item);
      }
      if batch.is_empty() {
        return Ok(0);
      }
      q.draining = true;
      batch
    };

    let mut guard = DrainGuard {
      sink: self,
      batch,
      active: true,
    };
    let mut wrote = 0_usize;
    let mut max_seq = 0_u64;
    let mut first_err: Option<DiskCacheErr> = None;

    while let Some(item) = guard.batch.pop_front() {
      let len = item.val.len();
      let seq = item.seq;
      max_seq = max_seq.max(seq);
      let res = self.disk.put(&item.raw_key, &item.val).await;
      {
        let mut q = self.queue.borrow_mut();
        q.pending.remove(&item.raw_key);
        q.inflight_items = q.inflight_items.saturating_sub(1);
        q.inflight_bytes = q.inflight_bytes.saturating_sub(len);
        q.completed_seq = q.completed_seq.max(seq);
        if let Err(err) = &res {
          q.last_err = Some((seq, err.to_string().into()));
        }
      }
      match res {
        Ok(()) => {
          wrote += 1;
          let mut st = self.stats.borrow_mut();
          st.write_flushed += 1;
          st.disk_write_bytes = st.disk_write_bytes.saturating_add(len as u64);
        }
        Err(err) => {
          self.stats.borrow_mut().write_failed += 1;
          if first_err.is_none() {
            first_err = Some(err);
          }
        }
      }
    }

    if flush_disk
      && wrote > 0
      && let Err(err) = self.disk.flush().await
    {
      self.queue.borrow_mut().last_err = Some((max_seq, err.to_string().into()));
      self.stats.borrow_mut().write_failed += 1;
      if first_err.is_none() {
        first_err = Some(err);
      }
    }

    guard.active = false;
    self.queue.borrow_mut().draining = false;
    self.drain_done.notify_waiter_li();

    match first_err {
      Some(err) => Err(err),
      None => Ok(wrote),
    }
  }

  async fn drain_to_watermark(&self) -> DiskCacheResult<usize> {
    let target_seq = self.queue.borrow().next_seq;
    let mut total_wrote = 0_usize;
    let mut first_err: Option<DiskCacheErr> = None;

    loop {
      let (done, should_drain) = {
        let q = self.queue.borrow();
        let done = q.completed_seq >= target_seq && !q.draining;
        let should_drain = !q.draining && !q.fifo.is_empty();
        (done, should_drain)
      };
      if done {
        break;
      }
      if should_drain {
        match self.drain_one_pass(true).await {
          Ok(n) => total_wrote += n,
          Err(err) => {
            if first_err.is_none() {
              first_err = Some(err);
            }
          }
        }
      } else {
        self.drain_done.notified().await;
      }
    }

    if let Some(err) = first_err {
      return Err(err);
    }
    let err_msg = {
      let q = self.queue.borrow();
      q.last_err
        .as_ref()
        .filter(|(seq, _)| *seq <= target_seq)
        .map(|(_, msg)| msg.clone())
    };
    if let Some(msg) = err_msg {
      return Err(DiskCacheErr::Io(Box::new(StdIoError::other(
        msg.to_string(),
      ))));
    }
    Ok(total_wrote)
  }
}

struct MemVal<D: FsExtDriver> {
  key: BlockKey,
  val: Rc<[u8]>,
  hint: CacheHint,
  on_evict: Option<Weak<WriteSink<D>>>,
}

impl<D: FsExtDriver> Drop for MemVal<D> {
  fn drop(&mut self) {
    if let Some(sink_weak) = self.on_evict.take()
      && let Some(sink) = sink_weak.upgrade()
    {
      sink.enqueue(self.key, Rc::clone(&self.val), self.hint);
    }
  }
}

type FlightSlot = Rc<RefCell<Option<HybridResult<Rc<[u8]>>>>>;

struct Inner<B, D: FsExtDriver> {
  mem: RefCell<S3Fifo<BlockKey, MemVal<D>>>,
  sink: Rc<WriteSink<D>>,
  loader: B,
  write_policy: WritePolicy,
  flight: SingleFlight<BlockKey>,
  flight_slots: RefCell<HashMap<BlockKey, FlightSlot>>,
}

impl<B, D: FsExtDriver> Drop for Inner<B, D> {
  fn drop(&mut self) {
    self.sink.queue.borrow_mut().closed = true;
    self.sink.notify.notify_waiter_li();
  }
}

/// Per-core `!Send` two-tier cache over generic [`RangeLoader`] with zero-copy
/// `Rc<[u8]>` memory hits, singleflight coalescing, and watermarked NVMe admission.
pub struct HybridCache<B, D: FsExtDriver> {
  inner: Rc<Inner<B, D>>,
}

impl<B, D: FsExtDriver> Clone for HybridCache<B, D> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      inner: Rc::clone(&self.inner),
    }
  }
}

impl<B: RangeLoader, D: FsExtDriver> HybridCache<B, D> {
  /// Constructs a hybrid cache with default Foyer-aligned policies.
  pub fn new(mem_max_byte: usize, disk: RegionCache<D>, loader: B) -> Self {
    Self::with_cfg(
      HybridCfg::new(mem_max_byte),
      disk,
      loader,
      Rc::new(AlwaysAdmit),
    )
  }

  /// Constructs a hybrid cache with explicit configuration and [`AdmissionPicker`].
  pub fn with_cfg(
    cfg: HybridCfg,
    disk: RegionCache<D>,
    loader: B,
    admission: Rc<dyn AdmissionPicker>,
  ) -> Self {
    let sink = Rc::new(WriteSink {
      disk,
      admission,
      throttle: Throttle::new(cfg.write_rate_limit_bps, cfg.write_burst_byte),
      stats: RefCell::new(CacheStats::default()),
      queue: RefCell::new(WriteQueueState {
        fifo: VecDeque::new(),
        pending: HashMap::new(),
        queued_bytes: 0,
        inflight_items: 0,
        inflight_bytes: 0,
        next_seq: 0,
        completed_seq: 0,
        draining: false,
        last_err: None,
        closed: false,
      }),
      notify: Notify::new(),
      drain_done: Notify::new(),
      max_items: cfg.write_queue_max_items,
      max_bytes: cfg.write_queue_max_bytes,
      epoch_base: Instant::now(),
    });
    let bg_sink = Rc::downgrade(&sink);
    let _ = try_spawn_local(async move {
      while let Some(sink) = bg_sink.upgrade() {
        let (closed, empty, draining) = {
          let q = sink.queue.borrow();
          (q.closed, q.fifo.is_empty(), q.draining)
        };
        if empty {
          if closed {
            break;
          }
          sink.notify.notified().await;
          continue;
        }
        if draining {
          sink.drain_done.notified().await;
          continue;
        }
        let _ = sink.drain_one_pass(true).await;
      }
    });
    Self {
      inner: Rc::new(Inner {
        mem: RefCell::new(S3Fifo::new(cfg.mem_max_byte)),
        sink,
        loader,
        write_policy: cfg.write_policy,
        flight: SingleFlight::new(),
        flight_slots: RefCell::new(HashMap::new()),
      }),
    }
  }

  /// Snapshot of hit, byte-hit, coalescing, admission, write-amplification, and latency counters.
  #[must_use]
  pub fn stats(&self) -> CacheStats {
    let mut st = *self.inner.sink.stats.borrow();
    st.admission_reset_max_ns = st
      .admission_reset_max_ns
      .max(self.inner.sink.admission.reset_max_ns());
    st
  }

  /// Underlying NVMe [`RegionCache`] reference.
  #[must_use]
  pub fn disk(&self) -> &RegionCache<D> {
    &self.inner.sink.disk
  }

  /// Resizes the in-memory `S3Fifo` budget, evicting cold entries immediately if shrunk.
  pub fn set_mem_max_byte(&self, max_byte: usize) {
    self.inner.mem.borrow_mut().set_max_byte(max_byte);
  }

  /// Waits until all writes queued before this call reach disk, propagating I/O errors.
  pub async fn try_drain_writes(&self) -> DiskCacheResult<usize> {
    self.inner.sink.drain_to_watermark().await
  }

  /// Drains all pending async NVMe writes up to the current commit sequence watermark.
  pub async fn drain_writes(&self) -> usize {
    self.try_drain_writes().await.unwrap_or(0)
  }

  /// Fetches an exact block with default [`CacheHint::Normal`], returning zero-copy `Rc<[u8]>`.
  pub async fn fetch_block_rc(&self, obj_key: &[u8], key: BlockKey) -> HybridResult<Rc<[u8]>> {
    self
      .fetch_block_rc_with(obj_key, key, CacheHint::Normal)
      .await
  }

  /// Fetches an exact block with an explicit [`CacheHint`], returning zero-copy `Rc<[u8]>`.
  pub async fn fetch_block_rc_with(
    &self,
    obj_key: &[u8],
    key: BlockKey,
    hint: CacheHint,
  ) -> HybridResult<Rc<[u8]>> {
    self.inner.sink.admission.record_access(key);
    {
      let mut st = self.inner.sink.stats.borrow_mut();
      st.req_cnt += 1;
      st.req_bytes = st.req_bytes.saturating_add(key.block_len as u64);
      st.admission_reset_max_ns = st
        .admission_reset_max_ns
        .max(self.inner.sink.admission.reset_max_ns());
    }

    // Tier 1: S3Fifo memory hit (zero-copy Rc clone).
    if let Some(entry) = self.inner.mem.borrow_mut().get(&key) {
      let val = Rc::clone(&entry.val);
      let mut st = self.inner.sink.stats.borrow_mut();
      st.mem_hit += 1;
      st.hit_bytes = st.hit_bytes.saturating_add(val.len() as u64);
      return Ok(val);
    }

    if hint == CacheHint::LowBypass {
      self.inner.sink.stats.borrow_mut().bypass_cnt += 1;
    }

    // Tier 1.5: pending async write queue hit. Release queue borrow BEFORE promoting into mem.
    let raw_key = key.encode();
    let queued = {
      self
        .inner
        .sink
        .queue
        .borrow()
        .pending
        .get(&raw_key)
        .cloned()
    };
    if let Some(queued) = queued {
      {
        let mut st = self.inner.sink.stats.borrow_mut();
        st.queue_hit += 1;
        st.hit_bytes = st.hit_bytes.saturating_add(queued.len() as u64);
      }
      if hint != CacheHint::LowBypass {
        self.insert_mem(key, Rc::clone(&queued), hint, false);
      }
      return Ok(queued);
    }

    // Tier 2: NVMe RegionCache hit (single positional read; never blocks on write).
    if let Ok(Some(val)) = self.inner.sink.disk.get_rc(&raw_key).await {
      {
        let mut st = self.inner.sink.stats.borrow_mut();
        st.disk_hit += 1;
        st.hit_bytes = st.hit_bytes.saturating_add(val.len() as u64);
      }
      if hint != CacheHint::LowBypass {
        self.insert_mem(key, Rc::clone(&val), hint, true);
      }
      return Ok(val);
    }

    // Tier 3: singleflight coalesced RangeLoader read with leader-cancel re-competition.
    let mut counted_coalesce = false;
    loop {
      if let Some(lead) = self.inner.flight.enter(key) {
        let slot: FlightSlot = Rc::new(RefCell::new(None));
        self
          .inner
          .flight_slots
          .borrow_mut()
          .insert(key, Rc::clone(&slot));
        self.inner.sink.stats.borrow_mut().obj_fetch += 1;

        struct Cleanup<'a, B, D: FsExtDriver> {
          inner: &'a Inner<B, D>,
          key: BlockKey,
        }
        impl<B, D: FsExtDriver> Drop for Cleanup<'_, B, D> {
          fn drop(&mut self) {
            self.inner.flight_slots.borrow_mut().remove(&self.key);
          }
        }
        let _cleanup = Cleanup {
          inner: &self.inner,
          key,
        };

        let res = self
          .inner
          .loader
          .range_read(obj_key, key.block_off, key.block_len as usize)
          .await
          .map(Rc::<[u8]>::from)
          .map_err(|err| HybridErr::Loader(err.to_string().into()));

        if let Ok(val) = &res
          && hint != CacheHint::LowBypass
        {
          match self.inner.write_policy {
            WritePolicy::WriteOnEviction => {
              self.insert_mem(key, Rc::clone(val), hint, false);
            }
            WritePolicy::WriteThrough => {
              self.insert_mem(key, Rc::clone(val), hint, true);
              self.inner.sink.enqueue(key, Rc::clone(val), hint);
            }
          }
        }

        *slot.borrow_mut() = Some(res.clone());
        drop(_cleanup);
        drop(lead);
        return res;
      }

      if !counted_coalesce {
        self.inner.sink.stats.borrow_mut().coalesced_hit += 1;
        counted_coalesce = true;
      }
      let slot = self.inner.flight_slots.borrow().get(&key).cloned();
      self.inner.flight.wait(&key).await;
      if let Some(slot) = slot
        && let Some(res) = slot.borrow().clone()
      {
        return res;
      }
      // Leader was cancelled before publishing a result: re-check memory/queue, then re-compete.
      if let Some(entry) = self.inner.mem.borrow_mut().get(&key) {
        return Ok(Rc::clone(&entry.val));
      }
      let queued = self
        .inner
        .sink
        .queue
        .borrow()
        .pending
        .get(&raw_key)
        .cloned();
      if let Some(queued) = queued {
        return Ok(queued);
      }
    }
  }

  /// Fetches an exact block, returning an owned `Vec<u8>`.
  pub async fn fetch_block(&self, obj_key: &[u8], key: BlockKey) -> HybridResult<Vec<u8>> {
    self
      .fetch_block_rc(obj_key, key)
      .await
      .map(|rc| rc.as_ref().to_vec())
  }

  /// Fetches an exact block with explicit [`CacheHint`], returning an owned `Vec<u8>`.
  pub async fn fetch_block_with(
    &self,
    obj_key: &[u8],
    key: BlockKey,
    hint: CacheHint,
  ) -> HybridResult<Vec<u8>> {
    self
      .fetch_block_rc_with(obj_key, key, hint)
      .await
      .map(|rc| rc.as_ref().to_vec())
  }

  fn insert_mem(&self, key: BlockKey, val: Rc<[u8]>, hint: CacheHint, from_disk: bool) {
    let weight = val.len();
    let on_evict = if !from_disk && self.inner.write_policy == WritePolicy::WriteOnEviction {
      Some(Rc::downgrade(&self.inner.sink))
    } else {
      None
    };
    let mut mem = self.inner.mem.borrow_mut();
    let inserted = mem.insert(
      key,
      MemVal {
        key,
        val,
        hint,
        on_evict,
      },
      weight,
    );
    if inserted && hint == CacheHint::MetaHigh {
      // Bump S3-FIFO frequency immediately so metadata blocks survive Small eviction.
      let _ = mem.get(&key);
    }
  }
}

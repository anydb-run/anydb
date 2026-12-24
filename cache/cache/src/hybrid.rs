//! Single-threaded two-tier hybrid block cache with singleflight coalescing,
//! watermarked async NVMe writes, TinyLFU/hint admission, and throttling.

use core::cell::RefCell;
use std::{
  collections::VecDeque,
  rc::{Rc, Weak},
  time::Instant,
};

use hio_ctrl::SingleFlight;
use hio_exec::try_spawn_local;
use hio_sync::Notify;
use hio_trait::FsExtDriver;
use ihash::{HashMap, HashMapExt};
use s3fifo::S3Fifo;

use crate::{
  key::BlockKey,
  policy::{AdmissionPicker, AlwaysAdmit, CacheHint, Throttle, WritePolicy},
  region::{DiskCacheResult, RegionCache},
};

mod sink;
mod types;

use sink::{WriteQueueState, WriteSink};
pub use types::{CacheBytes, CacheStats, HybridCfg, HybridErr, HybridResult, RangeLoader};

struct MemVal<D: FsExtDriver> {
  key: BlockKey,
  val: CacheBytes,
  hint: CacheHint,
  on_evict: Option<Weak<WriteSink<D>>>,
  track_evict: Option<Weak<WriteSink<D>>>,
}

impl<D: FsExtDriver> MemVal<D> {
  #[inline]
  fn suppress_evict(&mut self) {
    self.on_evict = None;
    self.track_evict = None;
  }
}

impl<D: FsExtDriver> Drop for MemVal<D> {
  fn drop(&mut self) {
    if let Some(sink_weak) = self.track_evict.take()
      && let Some(sink) = sink_weak.upgrade()
    {
      sink.stats.borrow_mut().mem_evicted += 1;
    }
    if let Some(sink_weak) = self.on_evict.take()
      && let Some(sink) = sink_weak.upgrade()
    {
      sink.enqueue(self.key, self.val.clone(), self.hint);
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

impl<B, D: FsExtDriver> HybridCache<B, D> {
  /// Snapshot of hit, byte-hit, coalescing, admission, write-amplification, and latency counters.
  #[must_use]
  pub fn stats(&self) -> CacheStats {
    let mut st = *self.inner.sink.stats.borrow();
    st.admission_reset_max_ns = st
      .admission_reset_max_ns
      .max(self.inner.sink.admission.reset_max_ns());
    st.mem_byte = self.inner.mem.borrow().used_byte() as u64;
    st.corrupt_cnt = self.inner.sink.disk.corrupt_cnt();
    st
  }

  /// Current resident payload bytes in `S3Fifo` memory cache.
  #[must_use]
  pub fn mem_used_byte(&self) -> usize {
    self.inner.mem.borrow().used_byte()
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

  /// Records a cache access in the configured [`AdmissionPicker`].
  pub fn record_access(&self, key: BlockKey) {
    self.inner.sink.admission.record_access(key);
    let mut st = self.inner.sink.stats.borrow_mut();
    st.req_cnt += 1;
    st.req_bytes = st.req_bytes.saturating_add(u64::from(key.block_len));
    st.admission_reset_max_ns = st
      .admission_reset_max_ns
      .max(self.inner.sink.admission.reset_max_ns());
  }

  /// Increments the `LowBypass` counter for callers managing their own loader.
  pub fn record_bypass(&self) {
    self.inner.sink.stats.borrow_mut().bypass_cnt += 1;
  }

  /// Increments the `obj_fetch` counter for callers managing their own loader.
  pub fn record_obj_fetch(&self) {
    self.inner.sink.stats.borrow_mut().obj_fetch += 1;
  }

  /// Evaluates admission for a direct `put` without writing to disk.
  pub fn admit_for_put(&self, key: BlockKey, byte_len: usize, hint: CacheHint) -> bool {
    self.inner.sink.admission.record_access(key);
    let reset_ns = self.inner.sink.admission.reset_max_ns();
    if reset_ns > 0 {
      let mut st = self.inner.sink.stats.borrow_mut();
      st.admission_reset_max_ns = st.admission_reset_max_ns.max(reset_ns);
    }
    self.inner.sink.admission.admit(key, byte_len, hint)
  }

  /// Checks write-through bandwidth throttling for a direct `put`, returning retry delay in ms when throttled.
  pub fn try_throttle_for_put(&self, byte_len: usize) -> Option<u64> {
    if self.inner.write_policy != WritePolicy::WriteThrough {
      return None;
    }
    let now_ns = self.inner.sink.now_ns();
    if self.inner.sink.throttle.try_consume(byte_len, now_ns) {
      return None;
    }
    self.inner.sink.stats.borrow_mut().write_throttled += 1;
    let bps = self.inner.sink.throttle.bytes_per_sec();
    let retry_ms = if bps > 0 {
      (byte_len as u64).saturating_mul(1000).div_ceil(bps).max(1)
    } else {
      1
    };
    Some(retry_ms)
  }

  /// Looks up `key` across memory, pending write queue, and NVMe disk without invoking `RangeLoader`.
  pub async fn get_cached_bytes(
    &self,
    key: BlockKey,
    hint: CacheHint,
  ) -> DiskCacheResult<Option<CacheBytes>> {
    // Tier 1: S3Fifo memory hit (zero-copy Rc clone).
    if let Some(entry) = self.inner.mem.borrow_mut().get(&key) {
      let val = entry.val.clone();
      let mut st = self.inner.sink.stats.borrow_mut();
      st.mem_hit += 1;
      st.hit_bytes = st.hit_bytes.saturating_add(val.len() as u64);
      return Ok(Some(val));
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
        .map(|p| p.val.clone())
    };
    if let Some(queued) = queued {
      {
        let mut st = self.inner.sink.stats.borrow_mut();
        st.queue_hit += 1;
        st.hit_bytes = st.hit_bytes.saturating_add(queued.len() as u64);
      }
      if hint != CacheHint::LowBypass {
        self.insert_mem(key, queued.clone(), hint, false);
      }
      return Ok(Some(queued));
    }

    // Tier 2: NVMe RegionCache hit (single positional read; never blocks on write).
    if let Some(val) = self.inner.sink.disk.get_rc_checked(&raw_key).await? {
      let bytes = CacheBytes::Slice(val);
      {
        let mut st = self.inner.sink.stats.borrow_mut();
        st.disk_hit += 1;
        st.hit_bytes = st.hit_bytes.saturating_add(bytes.len() as u64);
      }
      if hint != CacheHint::LowBypass {
        self.insert_mem(key, bytes.clone(), hint, true);
      }
      return Ok(Some(bytes));
    }

    Ok(None)
  }

  /// Inserts loaded `val` into memory/disk according to the configured write policy.
  pub fn insert_bytes(&self, key: BlockKey, val: CacheBytes, hint: CacheHint) {
    if hint == CacheHint::LowBypass {
      return;
    }
    self.remove_mem_no_evict(key);
    match self.inner.write_policy {
      WritePolicy::WriteOnEviction => {
        if val.len() <= self.inner.mem.borrow().max_byte() {
          self.insert_mem(key, val, hint, false);
        } else {
          self.inner.sink.enqueue(key, val, hint);
        }
      }
      WritePolicy::WriteThrough => {
        self.insert_mem(key, val.clone(), hint, true);
        self.inner.sink.enqueue(key, val, hint);
      }
    }
  }

  /// Inserts an already-admitted and throttle-checked `val` into memory/disk.
  pub fn insert_admitted_bytes(&self, key: BlockKey, val: CacheBytes, hint: CacheHint) {
    self.remove_mem_no_evict(key);
    let raw_key = key.encode();
    match self.inner.write_policy {
      WritePolicy::WriteOnEviction => {
        if val.len() <= self.inner.mem.borrow().max_byte() {
          self.insert_mem(key, val, hint, false);
        } else {
          self.inner.sink.enqueue_admitted(raw_key, val);
        }
      }
      WritePolicy::WriteThrough => {
        self.insert_mem(key, val.clone(), hint, true);
        self.inner.sink.enqueue_admitted(raw_key, val);
      }
    }
  }

  /// Removes `key` from memory (without triggering spill), pending write queue, and disk index.
  pub fn invalidate(&self, key: BlockKey) -> bool {
    let was_mem = self.remove_mem_no_evict(key);
    let was_disk = self.inner.sink.remove(&key.encode());
    was_mem || was_disk
  }

  fn remove_mem_no_evict(&self, key: BlockKey) -> bool {
    let removed = self.inner.mem.borrow_mut().remove(&key);
    if let Some(mut old) = removed {
      old.suppress_evict();
      drop(old);
      true
    } else {
      false
    }
  }

  fn insert_mem(&self, key: BlockKey, val: CacheBytes, hint: CacheHint, from_disk: bool) {
    let weight = val.len();
    let on_evict = if !from_disk && self.inner.write_policy == WritePolicy::WriteOnEviction {
      Some(Rc::downgrade(&self.inner.sink))
    } else {
      None
    };
    let track_evict = Some(Rc::downgrade(&self.inner.sink));
    let mut mem = self.inner.mem.borrow_mut();
    let inserted = mem.insert(
      key,
      MemVal {
        key,
        val,
        hint,
        on_evict,
        track_evict,
      },
      weight,
    );
    if inserted && hint == CacheHint::MetaHigh {
      // Bump S3-FIFO frequency immediately so metadata blocks survive Small eviction.
      let _ = mem.get(&key);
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
    self.record_access(key);
    if hint == CacheHint::LowBypass {
      self.record_bypass();
    }

    if let Ok(Some(bytes)) = self.get_cached_bytes(key, hint).await {
      return Ok(bytes.to_rc());
    }

    let raw_key = key.encode();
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
          self.insert_bytes(key, CacheBytes::Slice(Rc::clone(val)), hint);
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
        return Ok(entry.val.to_rc());
      }
      let queued = {
        self
          .inner
          .sink
          .queue
          .borrow()
          .pending
          .get(&raw_key)
          .map(|p| p.val.to_rc())
      };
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
}

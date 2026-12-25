//! Single-threaded two-tier hybrid block cache with singleflight coalescing,
//! watermarked async NVMe writes, TinyLFU/hint admission, and throttling.

use core::cell::RefCell;
use std::{
  collections::VecDeque,
  future::Future,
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
  region::{DiskCacheErr, DiskCacheResult, RegionCache},
};

mod sink;
mod types;

use sink::{WriteQueueState, WriteSink};
pub use types::{CacheBytes, CacheStats, HybridCfg, HybridErr, HybridResult, RangeLoader};

struct MemVal<D: FsExtDriver, A: AdmissionPicker> {
  key: BlockKey,
  val: CacheBytes,
  hint: CacheHint,
  on_evict: Option<Weak<WriteSink<D, A>>>,
  track_evict: Option<Weak<WriteSink<D, A>>>,
}

impl<D: FsExtDriver, A: AdmissionPicker> MemVal<D, A> {
  #[inline]
  fn suppress_evict(&mut self) {
    self.on_evict = None;
    self.track_evict = None;
  }
}

impl<D: FsExtDriver, A: AdmissionPicker> Drop for MemVal<D, A> {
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

type FlightKey = (BlockKey, u64);
type FlightSlot = Rc<RefCell<Option<Result<CacheBytes, Box<str>>>>>;

struct ActiveFlight {
  slot: FlightSlot,
  invalidated: bool,
}

struct KeyFlightState {
  cur_gen: u64,
  active_cnt: usize,
}

struct FlightState {
  key_flights: HashMap<BlockKey, KeyFlightState>,
  active_flights: HashMap<FlightKey, ActiveFlight>,
  next_gen: u64,
}

impl FlightState {
  fn new() -> Self {
    Self {
      key_flights: HashMap::new(),
      active_flights: HashMap::new(),
      next_gen: 0,
    }
  }

  fn bump_gen(&mut self, key: BlockKey) {
    let next = self.next_gen.wrapping_add(1).max(1);
    if let Some(kf) = self.key_flights.get_mut(&key) {
      let old_gen = kf.cur_gen;
      kf.cur_gen = next;
      self.next_gen = next;
      if let Some(entry) = self.active_flights.get_mut(&(key, old_gen)) {
        entry.invalidated = true;
      }
    }
  }
}

struct FlightActiveGuard<'a> {
  state: &'a RefCell<FlightState>,
  flight_key: FlightKey,
}

impl Drop for FlightActiveGuard<'_> {
  fn drop(&mut self) {
    let mut fs = self.state.borrow_mut();
    fs.active_flights.remove(&self.flight_key);
    let remove_kf = if let Some(kf) = fs.key_flights.get_mut(&self.flight_key.0) {
      kf.active_cnt = kf.active_cnt.saturating_sub(1);
      kf.active_cnt == 0
    } else {
      false
    };
    if remove_kf {
      fs.key_flights.remove(&self.flight_key.0);
    }
  }
}

type MemCache<D, A> = RefCell<S3Fifo<BlockKey, MemVal<D, A>>>;

struct Inner<B, D: FsExtDriver, A: AdmissionPicker = AlwaysAdmit> {
  mem: MemCache<D, A>,
  sink: Rc<WriteSink<D, A>>,
  loader: B,
  write_policy: WritePolicy,
  flight: SingleFlight<FlightKey>,
  flight_state: RefCell<FlightState>,
}

impl<B, D: FsExtDriver, A: AdmissionPicker> Drop for Inner<B, D, A> {
  fn drop(&mut self) {
    self.sink.queue.borrow_mut().closed = true;
    self.sink.notify.notify_waiter_li();
  }
}

/// Per-core `!Send` two-tier cache over generic [`RangeLoader`] with zero-copy
/// `Rc<[u8]>` memory hits, singleflight coalescing, and watermarked NVMe admission.
pub struct HybridCache<B, D: FsExtDriver, A: AdmissionPicker = AlwaysAdmit> {
  inner: Rc<Inner<B, D, A>>,
}

impl<B, D: FsExtDriver, A: AdmissionPicker> Clone for HybridCache<B, D, A> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      inner: Rc::clone(&self.inner),
    }
  }
}

impl<B, D: FsExtDriver, A: AdmissionPicker> HybridCache<B, D, A> {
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

  /// Increments `admit_reject_cnt` when a direct `put` is rejected by policy or admission.
  pub fn record_admit_reject(&self) {
    self.inner.sink.stats.borrow_mut().admit_reject_cnt += 1;
  }

  /// Number of active generation-tracked singleflight entries currently resident.
  #[must_use]
  pub fn tracked_flight_cnt(&self) -> usize {
    let fs = self.inner.flight_state.borrow();
    fs.key_flights.len().max(fs.active_flights.len())
  }

  /// Whether an active non-invalidated singleflight is currently executing for `key`.
  #[must_use]
  pub fn has_active_flight(&self, key: BlockKey) -> bool {
    let fs = self.inner.flight_state.borrow();
    fs.key_flights
      .get(&key)
      .is_some_and(|kf| fs.active_flights.contains_key(&(key, kf.cur_gen)))
  }

  /// Point lookup honoring active-flight fencing and updating unified hit/miss stats.
  pub async fn get_fenced_bytes(&self, key: BlockKey) -> DiskCacheResult<Option<CacheBytes>> {
    self.record_access(key);
    if self.has_active_flight(key) {
      self.inner.sink.stats.borrow_mut().misses += 1;
      return Ok(None);
    }
    match self.get_cached_bytes(key, CacheHint::Normal).await? {
      Some(bytes) => {
        self.inner.sink.stats.borrow_mut().hits += 1;
        Ok(Some(bytes))
      }
      None => {
        self.inner.sink.stats.borrow_mut().misses += 1;
        Ok(None)
      }
    }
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

    // Tier 1.5: pending/inflight async write queue hit. Release queue borrow BEFORE promoting into mem.
    let raw_key = key.encode();
    let queued = {
      let q = self.inner.sink.queue.borrow();
      q.pending.get(&raw_key).map(|p| p.val.clone()).or_else(|| {
        q.inflight
          .get(&raw_key)
          .filter(|e| !e.invalidated)
          .map(|e| e.val.clone())
      })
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

  fn insert_with_policy(&self, key: BlockKey, val: CacheBytes, hint: CacheHint, admitted: bool) {
    self.remove_mem_no_evict(key);
    let enqueue_disk = |v: CacheBytes| {
      if admitted {
        self.inner.sink.enqueue_admitted(key.encode(), v);
      } else {
        self.inner.sink.enqueue(key, v, hint);
      }
    };
    match self.inner.write_policy {
      WritePolicy::WriteOnEviction => {
        if val.len() <= self.inner.mem.borrow().max_byte() {
          self.insert_mem(key, val, hint, false);
        } else {
          enqueue_disk(val);
        }
      }
      WritePolicy::WriteThrough => {
        self.insert_mem(key, val.clone(), hint, true);
        enqueue_disk(val);
      }
    }
  }

  /// Inserts loaded `val` into memory/disk according to the configured write policy.
  pub fn insert_bytes(&self, key: BlockKey, val: CacheBytes, hint: CacheHint) {
    if hint == CacheHint::LowBypass {
      return;
    }
    self.insert_with_policy(key, val, hint, false);
  }

  /// Inserts an already-admitted and throttle-checked `val` into memory/disk.
  pub fn insert_admitted_bytes(&self, key: BlockKey, val: CacheBytes, hint: CacheHint) {
    self.insert_with_policy(key, val, hint, true);
  }

  /// Atomically invalidates any active flight, disk/queue state, and replaces memory with `val`.
  pub fn replace_admitted_bytes(&self, key: BlockKey, val: CacheBytes, hint: CacheHint) {
    self.inner.flight_state.borrow_mut().bump_gen(key);
    let raw_key = key.encode();
    self.inner.sink.remove(&raw_key);
    self.insert_admitted_bytes(key, val, hint);
  }

  /// Removes `key` from memory (without triggering spill), pending write queue, and disk index,
  /// fencing any active singleflight for `key`.
  pub fn invalidate(&self, key: BlockKey) -> bool {
    self.inner.flight_state.borrow_mut().bump_gen(key);
    let was_mem = self.remove_mem_no_evict(key);
    let was_disk = self.inner.sink.remove(&key.encode());
    was_mem || was_disk
  }

  /// Coalesced lookup-or-load over the unified generation-fenced [`SingleFlight`].
  pub async fn get_or_load_with<E, F, Fut>(
    &self,
    key: BlockKey,
    hint: CacheHint,
    mut load: F,
    map_disk_err: fn(DiskCacheErr) -> E,
    map_flight_err: fn(Box<str>) -> E,
  ) -> Result<CacheBytes, E>
  where
    E: ToString,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<CacheBytes, E>>,
  {
    self.record_access(key);
    loop {
      if !self.has_active_flight(key) {
        match self.get_cached_bytes(key, hint).await {
          Ok(Some(bytes)) => {
            self.inner.sink.stats.borrow_mut().hits += 1;
            return Ok(bytes);
          }
          Ok(None) | Err(DiskCacheErr::Corrupt) => {}
          Err(err) => return Err(map_disk_err(err)),
        }
      }

      let cur_gen = self
        .inner
        .flight_state
        .borrow()
        .key_flights
        .get(&key)
        .map_or(0, |kf| kf.cur_gen);
      let flight_key = (key, cur_gen);
      match self.inner.flight.enter(flight_key) {
        Some(lead) => {
          let slot: FlightSlot = Rc::new(RefCell::new(None));
          {
            let mut fs = self.inner.flight_state.borrow_mut();
            let kf = fs.key_flights.entry(key).or_insert(KeyFlightState {
              cur_gen,
              active_cnt: 0,
            });
            kf.active_cnt += 1;
            fs.active_flights.insert(
              flight_key,
              ActiveFlight {
                slot: Rc::clone(&slot),
                invalidated: false,
              },
            );
          }
          let guard = FlightActiveGuard {
            state: &self.inner.flight_state,
            flight_key,
          };

          let is_still_valid = || {
            self
              .inner
              .flight_state
              .borrow()
              .active_flights
              .get(&flight_key)
              .is_some_and(|entry| !entry.invalidated)
          };

          let cached_res = self.get_cached_bytes(key, hint).await;
          if !is_still_valid() {
            drop(guard);
            drop(lead);
            continue;
          }
          match cached_res {
            Ok(Some(bytes)) => {
              self.inner.sink.stats.borrow_mut().hits += 1;
              *slot.borrow_mut() = Some(Ok(bytes.clone()));
              drop(guard);
              drop(lead);
              return Ok(bytes);
            }
            Ok(None) | Err(DiskCacheErr::Corrupt) => {}
            Err(err) => {
              drop(guard);
              drop(lead);
              return Err(map_disk_err(err));
            }
          }

          {
            let mut st = self.inner.sink.stats.borrow_mut();
            st.misses += 1;
            st.obj_fetch += 1;
          }
          let loaded = match load().await {
            Ok(bytes) => bytes,
            Err(err) => {
              if is_still_valid() {
                let msg: Box<str> = err.to_string().into();
                *slot.borrow_mut() = Some(Err(msg));
              }
              drop(guard);
              drop(lead);
              return Err(err);
            }
          };

          let still_valid = is_still_valid();
          if still_valid {
            if hint != CacheHint::LowBypass {
              self.insert_bytes(key, loaded.clone(), hint);
            } else {
              self.record_bypass();
            }
            *slot.borrow_mut() = Some(Ok(loaded.clone()));
          }
          drop(guard);
          drop(lead);
          return Ok(loaded);
        }
        None => {
          let slot = self
            .inner
            .flight_state
            .borrow()
            .active_flights
            .get(&flight_key)
            .map(|entry| Rc::clone(&entry.slot));
          self.inner.sink.stats.borrow_mut().coalesced_hit += 1;
          self.inner.flight.wait(&flight_key).await;
          if let Some(slot_rc) = slot
            && let Some(outcome) = slot_rc.borrow().clone()
          {
            return outcome.map_err(map_flight_err);
          }
        }
      }
    }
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
      mem.get(&key);
    }
  }
}

impl<B: RangeLoader, D: FsExtDriver> HybridCache<B, D, AlwaysAdmit> {
  /// Constructs a hybrid cache with default Foyer-aligned policies and static zero-vtable admission.
  pub fn new(mem_max_byte: usize, disk: RegionCache<D>, loader: B) -> Self {
    Self::with_cfg(HybridCfg::new(mem_max_byte), disk, loader, AlwaysAdmit)
  }
}

impl<B: RangeLoader, D: FsExtDriver, A: AdmissionPicker + 'static> HybridCache<B, D, A> {
  /// Constructs a hybrid cache with explicit configuration and static [`AdmissionPicker`].
  pub fn with_cfg(cfg: HybridCfg, disk: RegionCache<D>, loader: B, admission: A) -> Self {
    let sink = Rc::new(WriteSink {
      disk,
      admission,
      throttle: Throttle::new(cfg.write_rate_limit_bps, cfg.write_burst_byte),
      stats: RefCell::new(CacheStats::default()),
      queue: RefCell::new(WriteQueueState {
        fifo: VecDeque::new(),
        pending: HashMap::new(),
        inflight: HashMap::new(),
        queued_bytes: 0,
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
    if let Ok(handle) = try_spawn_local(async move {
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
        // `drain_one_pass` records write errors in `queue.last_err` and `stats.write_failed`
        // for `try_drain_writes` callers to observe.
        if let Err(err) = sink.drain_one_pass(true).await {
          drop(err);
        }
      }
    }) {
      drop(handle);
    }
    Self {
      inner: Rc::new(Inner {
        mem: RefCell::new(S3Fifo::new(cfg.mem_max_byte)),
        sink,
        loader,
        write_policy: cfg.write_policy,
        flight: SingleFlight::new(),
        flight_state: RefCell::new(FlightState::new()),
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
    self
      .get_or_load_with(
        key,
        hint,
        || async {
          self
            .inner
            .loader
            .range_read(obj_key, key.block_off, key.block_len as usize)
            .await
            .map(|buf| CacheBytes::Slice(Rc::<[u8]>::from(buf)))
            .map_err(|err| HybridErr::Loader(err.to_string().into()))
        },
        |err| HybridErr::Loader(err.to_string().into()),
        HybridErr::Loader,
      )
      .await
      .map(|bytes| bytes.to_rc())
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

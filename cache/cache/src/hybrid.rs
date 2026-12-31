//! Single-threaded two-tier hybrid block cache with singleflight coalescing,
//! watermarked async NVMe writes, TinyLFU/hint admission, and throttling.

use core::{cell::RefCell, mem::size_of};
use std::{
  collections::VecDeque,
  future::Future,
  io::Error as StdIoError,
  rc::{Rc, Weak},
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

pub use sink::SinkClock;
use sink::{WriteQueueState, WriteSink};
pub use types::{CacheBytes, CacheStats, HybridCfg, HybridLoadErr, PutOutcome};

struct MemVal<D: FsExtDriver, A: AdmissionPicker> {
  key: BlockKey,
  val: CacheBytes,
  hint: CacheHint,
  spill_on_evict: bool,
  sink: Option<Weak<WriteSink<D, A>>>,
}

impl<D: FsExtDriver, A: AdmissionPicker> MemVal<D, A> {
  #[inline]
  fn suppress_evict(&mut self) {
    self.spill_on_evict = false;
    self.sink = None;
  }
}

impl<D: FsExtDriver, A: AdmissionPicker> Drop for MemVal<D, A> {
  fn drop(&mut self) {
    let Some(sink_weak) = self.sink.take() else {
      return;
    };
    let Some(sink) = sink_weak.upgrade() else {
      return;
    };
    if sink.queue.borrow().closed {
      return;
    }
    sink.stats.borrow_mut().mem_evicted += 1;
    if self.spill_on_evict {
      sink.enqueue(self.key, self.val.clone(), self.hint);
    }
  }
}

type FlightKey = (BlockKey, u64);
type FlightSlot = Rc<RefCell<Option<Result<CacheBytes, HybridLoadErr>>>>;

struct ActiveFlight {
  slot: FlightSlot,
  invalidated: bool,
  cache_hint: Option<CacheHint>,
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

struct Inner<D: FsExtDriver, A: AdmissionPicker = AlwaysAdmit> {
  mem: MemCache<D, A>,
  sink: Rc<WriteSink<D, A>>,
  write_policy: WritePolicy,
  flight: SingleFlight<FlightKey>,
  flight_state: RefCell<FlightState>,
}

impl<D: FsExtDriver, A: AdmissionPicker> Drop for Inner<D, A> {
  fn drop(&mut self) {
    self.sink.queue.borrow_mut().closed = true;
    self.sink.notify.notify_waiter_li();
  }
}

/// Per-core `!Send` two-tier cache with zero-copy `Rc<[u8]>`/`AlignedBuf` memory hits,
/// singleflight coalescing via [`HybridCache::get_or_load_with`], and watermarked NVMe admission.
pub struct HybridCache<D: FsExtDriver, A: AdmissionPicker = AlwaysAdmit> {
  inner: Rc<Inner<D, A>>,
}

impl<D: FsExtDriver, A: AdmissionPicker> Clone for HybridCache<D, A> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      inner: Rc::clone(&self.inner),
    }
  }
}

impl<D: FsExtDriver, A: AdmissionPicker> HybridCache<D, A> {
  /// Snapshot of hit, byte-hit, coalescing, admission, write-amplification, and latency counters.
  #[must_use]
  pub fn stats(&self) -> CacheStats {
    let mut st = *self.inner.sink.stats.borrow();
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

  /// Flushes all pending/in-flight writes, disk staging buffers, and region handles for clean shutdown.
  pub async fn close(&self) -> DiskCacheResult<()> {
    let sink_res = self.inner.sink.close().await;
    let close_res = if sink_res.is_ok() {
      self.disk().close_handles().await
    } else {
      self.disk().close_handles_only().await
    };
    sink_res?;
    close_res
  }

  /// Records a cache access in the configured [`AdmissionPicker`].
  pub fn record_access(&self, key: BlockKey) {
    self.inner.sink.admission.record_access(key);
    self.record_req_stats(key);
  }

  /// Updates unified request counters without touching the admission picker.
  fn record_req_stats(&self, key: BlockKey) {
    let mut st = self.inner.sink.stats.borrow_mut();
    st.req_cnt += 1;
    st.req_bytes = st.req_bytes.saturating_add(u64::from(key.block_len));
  }

  /// Increments the `LowBypass` counter for callers managing their own loader.
  pub fn record_bypass(&self) {
    self.inner.sink.stats.borrow_mut().bypass_cnt += 1;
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
    self.record_req_stats(key);
    if self.has_active_flight(key) {
      self.inner.sink.stats.borrow_mut().misses += 1;
      return Ok(None);
    }
    match self.get_cached_bytes(key, CacheHint::Normal).await {
      Ok(Some(bytes)) => {
        self.inner.sink.admission.record_access(key);
        self.inner.sink.stats.borrow_mut().hits += 1;
        Ok(Some(bytes))
      }
      Ok(None) | Err(DiskCacheErr::Io(_)) => {
        self.inner.sink.stats.borrow_mut().misses += 1;
        Ok(None)
      }
      Err(err) => Err(err),
    }
  }

  /// Single-entry write path unifying `BlockCache::put` and `get_or_load_with` semantics.
  ///
  /// Under `WriteOnEviction`, non-bypass writes record one access and enter memory `S3Fifo`
  /// immediately without triggering eviction on replacement; `AdmissionPicker` and `Throttle`
  /// execute once at the eviction/spill boundary (`WriteSink::enqueue`).
  /// Under `WriteThrough`, admission and bandwidth throttling run synchronously once at entry
  /// before queueing an admitted disk write.
  pub fn put_bytes(&self, key: BlockKey, val: CacheBytes, hint: CacheHint) -> PutOutcome {
    if hint == CacheHint::LowBypass {
      self.inner.sink.stats.borrow_mut().admit_reject_cnt += 1;
      return PutOutcome::Reject;
    }
    self.inner.sink.admission.record_access(key);
    let admitted = if self.inner.write_policy == WritePolicy::WriteThrough {
      if !self.inner.sink.admission.admit(key, val.len(), hint) {
        self.inner.sink.stats.borrow_mut().admit_reject_cnt += 1;
        return PutOutcome::Reject;
      }
      let now_ns = self.inner.sink.now_ns();
      if let Some(retry_ms) = self
        .inner
        .sink
        .throttle
        .try_consume_or_retry_ms(val.len(), now_ns)
      {
        self.inner.sink.stats.borrow_mut().write_throttled += 1;
        return PutOutcome::Throttled { retry_ms };
      }
      true
    } else {
      false
    };
    self.inner.flight_state.borrow_mut().bump_gen(key);
    let raw_key = key.encode();
    self.inner.sink.remove(&raw_key);
    self.insert_with_policy(key, val, hint, admitted);
    PutOutcome::Admit
  }

  fn get_mem_or_queued_bytes(&self, key: BlockKey, hint: CacheHint) -> Option<CacheBytes> {
    // Tier 1: S3Fifo memory hit (zero-copy Rc clone).
    if let Some(entry) = self.inner.mem.borrow_mut().get(&key) {
      let val = entry.val.clone();
      let mut st = self.inner.sink.stats.borrow_mut();
      st.mem_hit += 1;
      st.hit_bytes = st.hit_bytes.saturating_add(val.len() as u64);
      return Some(val);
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
      return Some(queued);
    }
    None
  }

  async fn lookup_disk_or_quarantine(
    &self,
    raw_key: &[u8],
    quarantine_corrupt: bool,
  ) -> DiskCacheResult<Option<Rc<[u8]>>> {
    let (res, rid_opt) = self.inner.sink.disk.get_rc_checked_with_rid(raw_key).await;
    let quarantine = match &res {
      Err(DiskCacheErr::Io(_)) => true,
      Err(DiskCacheErr::Corrupt) => quarantine_corrupt,
      _ => false,
    };
    if quarantine && let Some(rid) = rid_opt {
      self.inner.sink.disk.quarantine_region(rid);
    }
    res
  }

  /// Looks up `key` across memory, pending write queue, and NVMe disk without invoking a miss loader.
  pub async fn get_cached_bytes(
    &self,
    key: BlockKey,
    hint: CacheHint,
  ) -> DiskCacheResult<Option<CacheBytes>> {
    self.get_cached_bytes_fault_policy(key, hint, false).await
  }

  async fn get_cached_bytes_fault_policy(
    &self,
    key: BlockKey,
    hint: CacheHint,
    quarantine_corrupt: bool,
  ) -> DiskCacheResult<Option<CacheBytes>> {
    if let Some(bytes) = self.get_mem_or_queued_bytes(key, hint) {
      return Ok(Some(bytes));
    }

    // Tier 2: NVMe RegionCache hit (single positional read; never blocks on write).
    let raw_key = key.encode();
    if let Some(val) = self
      .lookup_disk_or_quarantine(&raw_key, quarantine_corrupt)
      .await?
    {
      let bytes = CacheBytes::Slice(val);
      {
        let mut st = self.inner.sink.stats.borrow_mut();
        st.disk_hit += 1;
        st.hit_bytes = st.hit_bytes.saturating_add(bytes.len() as u64);
      }
      if hint != CacheHint::LowBypass {
        self.insert_mem_if_absent(key, bytes.clone(), hint, true);
      }
      return Ok(Some(bytes));
    }

    Ok(None)
  }

  fn insert_with_policy(&self, key: BlockKey, val: CacheBytes, hint: CacheHint, admitted: bool) {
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
  pub async fn get_or_load_with<F, Fut>(
    &self,
    key: BlockKey,
    hint: CacheHint,
    mut load: F,
  ) -> Result<CacheBytes, HybridLoadErr>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<CacheBytes, HybridLoadErr>>,
  {
    if hint == CacheHint::LowBypass {
      // One-shot bypass scans must not pollute frequency-based admission pickers.
      self.record_req_stats(key);
    } else {
      self.record_access(key);
    }
    loop {
      if !self.has_active_flight(key)
        && let Some(bytes) = self.get_mem_or_queued_bytes(key, hint)
      {
        self.inner.sink.stats.borrow_mut().hits += 1;
        return Ok(bytes);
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
                cache_hint: (hint != CacheHint::LowBypass).then_some(hint),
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

          let cached_res = self.get_cached_bytes_fault_policy(key, hint, true).await;
          if !is_still_valid() {
            drop(guard);
            drop(lead);
            continue;
          }
          let skip_disk_writeback = match cached_res {
            Ok(Some(bytes)) => {
              if hint == CacheHint::LowBypass
                && let Some(upgraded_hint) = self
                  .inner
                  .flight_state
                  .borrow()
                  .active_flights
                  .get(&flight_key)
                  .and_then(|e| e.cache_hint)
              {
                self.insert_mem_if_absent(key, bytes.clone(), upgraded_hint, true);
              }
              self.inner.sink.stats.borrow_mut().hits += 1;
              *slot.borrow_mut() = Some(Ok(bytes.clone()));
              drop(guard);
              drop(lead);
              return Ok(bytes);
            }
            Ok(None) => false,
            Err(DiskCacheErr::Corrupt) | Err(DiskCacheErr::Io(_)) => true,
            Err(err) => {
              let load_err = HybridLoadErr::Disk(err);
              *slot.borrow_mut() = Some(Err(load_err.clone()));
              drop(guard);
              drop(lead);
              return Err(load_err);
            }
          };

          {
            let mut st = self.inner.sink.stats.borrow_mut();
            st.misses += 1;
            st.obj_fetch += 1;
          }
          let loaded = match load().await {
            Ok(bytes) => bytes,
            Err(err) => {
              // The slot belongs only to this generation. An error cannot repopulate the cache.
              *slot.borrow_mut() = Some(Err(err.clone()));
              drop(guard);
              drop(lead);
              return Err(err);
            }
          };

          let (still_valid, resolved_hint) = {
            let fs = self.inner.flight_state.borrow();
            fs.active_flights
              .get(&flight_key)
              .filter(|entry| !entry.invalidated)
              .map_or((false, None), |entry| (true, entry.cache_hint))
          };
          if still_valid {
            if let Some(cache_hint) = resolved_hint {
              if skip_disk_writeback {
                let mem_max = self.inner.mem.borrow().max_byte();
                if mem_max > 0 && loaded.len() <= mem_max {
                  self.insert_mem(key, loaded.clone(), cache_hint, true);
                } else {
                  self.record_bypass();
                }
              } else {
                self.insert_bytes(key, loaded.clone(), cache_hint);
              }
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
          let slot = {
            let mut fs = self.inner.flight_state.borrow_mut();
            fs.active_flights.get_mut(&flight_key).map(|entry| {
              if hint != CacheHint::LowBypass {
                entry.cache_hint = match (entry.cache_hint, hint) {
                  (_, CacheHint::MetaHigh) | (Some(CacheHint::MetaHigh), _) => {
                    Some(CacheHint::MetaHigh)
                  }
                  _ => Some(CacheHint::Normal),
                };
              }
              Rc::clone(&entry.slot)
            })
          };
          self.inner.sink.stats.borrow_mut().coalesced_join += 1;
          self.inner.flight.wait(&flight_key).await;
          if let Some(slot_rc) = slot
            && let Some(outcome) = slot_rc.borrow().clone()
          {
            if let Ok(ref val) = outcome {
              let mut st = self.inner.sink.stats.borrow_mut();
              st.coalesced_hit += 1;
              st.hits += 1;
              st.hit_bytes = st.hit_bytes.saturating_add(val.len() as u64);
            }
            return outcome;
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

  fn insert_mem_if_absent(&self, key: BlockKey, val: CacheBytes, hint: CacheHint, from_disk: bool) {
    if self.inner.mem.borrow_mut().get(&key).is_some() {
      return;
    }
    self.insert_mem(key, val, hint, from_disk);
  }

  fn insert_mem(&self, key: BlockKey, val: CacheBytes, hint: CacheHint, from_disk: bool) {
    debug_assert!(size_of::<MemVal<D, A>>() <= 64);
    self.remove_mem_no_evict(key);
    let weight = val.len();
    let spill_on_evict = !from_disk && self.inner.write_policy == WritePolicy::WriteOnEviction;
    let sink = Some(Rc::downgrade(&self.inner.sink));
    let mut mem = self.inner.mem.borrow_mut();
    let inserted = mem.insert(
      key,
      MemVal {
        key,
        val,
        hint,
        spill_on_evict,
        sink,
      },
      weight,
    );
    if inserted && hint == CacheHint::MetaHigh {
      // Bump S3-FIFO frequency immediately so metadata blocks survive Small eviction.
      mem.get(&key);
    }
  }
}

impl<D: FsExtDriver> HybridCache<D, AlwaysAdmit> {
  /// Constructs a hybrid cache with default Foyer-aligned policies and static zero-vtable admission.
  pub fn new(mem_max_byte: usize, disk: RegionCache<D>) -> Self {
    Self::with_cfg(HybridCfg::new(mem_max_byte), disk, AlwaysAdmit)
  }
}

impl<D: FsExtDriver, A: AdmissionPicker + 'static> HybridCache<D, A> {
  fn build_with_cfg(
    cfg: HybridCfg,
    disk: RegionCache<D>,
    admission: A,
  ) -> (Self, Option<DiskCacheErr>) {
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
        draining: false,
        last_err: None,
        staged_entries: 0,
        spawn_err: None,
        closed: false,
      }),
      notify: Notify::new(),
      drain_done: Notify::new(),
      max_items: cfg.write_queue_max_items,
      max_bytes: cfg.write_queue_max_bytes,
      clock: SinkClock::select(),
    });
    let bg_sink = Rc::downgrade(&sink);
    let spawn_err = match try_spawn_local(async move {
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
        // Let `RegionCache` coalesce writes up to `write_buf_byte` before flushing;
        // explicit `try_drain_writes()` and `close()` still flush tail frames.
        if let Err(err) = sink.drain_one_pass(false).await
          && !sink.disk.is_all_quarantined()
        {
          // `drain_one_pass` normally records per-batch failures in `queue.last_err`
          // and `stats.write_failed`; keep a fallback write here so background errors
          // are never dropped before `try_drain_writes()` or `close()` inspects them.
          let mut q = sink.queue.borrow_mut();
          if q.last_err.is_none() {
            q.last_err = Some((q.next_seq, err));
          }
        }
      }
    }) {
      Ok(handle) => {
        drop(handle);
        None
      }
      Err(err) => Some(DiskCacheErr::Io(Box::new(StdIoError::other(
        err.to_string(),
      )))),
    };
    let cache = Self {
      inner: Rc::new(Inner {
        mem: RefCell::new(S3Fifo::new(cfg.mem_max_byte)),
        sink,
        write_policy: cfg.write_policy,
        flight: SingleFlight::new(),
        flight_state: RefCell::new(FlightState::new()),
      }),
    };
    (cache, spawn_err)
  }

  /// Constructs a hybrid cache with explicit configuration, returning an error when called
  /// outside an active `hio_exec` executor context.
  pub fn try_with_cfg(cfg: HybridCfg, disk: RegionCache<D>, admission: A) -> DiskCacheResult<Self> {
    let (cache, spawn_err) = Self::build_with_cfg(cfg, disk, admission);
    if let Some(err) = spawn_err {
      return Err(err);
    }
    Ok(cache)
  }

  /// Constructs a hybrid cache with explicit configuration and static [`AdmissionPicker`].
  pub fn with_cfg(cfg: HybridCfg, disk: RegionCache<D>, admission: A) -> Self {
    let (cache, spawn_err) = Self::build_with_cfg(cfg, disk, admission);
    if let Some(err) = spawn_err {
      cache.inner.sink.queue.borrow_mut().spawn_err = Some(err.to_string().into());
    }
    cache
  }
}

//! Bounded async NVMe write queue and watermarked drain logic for [`super::HybridCache`].

use core::{
  cell::{Cell, RefCell},
  mem::{replace, take},
};
use std::{collections::VecDeque, io::Error as StdIoError, rc::Rc, time::Instant};

use hio_exec::try_now_ns;
use hio_sync::Notify;
use hio_trait::{Clock, FsExtDriver};
use ihash::HashMap;

use super::types::{CacheBytes, CacheStats};
use crate::{
  key::{BLOCK_KEY_LEN, BlockKey},
  policy::{AdmissionPicker, AlwaysAdmit, CacheHint, Throttle},
  region::{DiskCacheErr, DiskCacheResult, RegionCache},
};

const FLUSH_BATCH_LIMIT: usize = 32;
const SCRATCH_HIGH_WATER_CAP: usize = FLUSH_BATCH_LIMIT * 2;

type RequeueEntry = (u64, [u8; BLOCK_KEY_LEN], CacheBytes);

pub(super) struct WriteItem {
  pub(super) seq: u64,
  pub(super) raw_key: [u8; BLOCK_KEY_LEN],
}

pub(super) struct PendingItem {
  pub(super) seq: u64,
  pub(super) val: CacheBytes,
}

pub(super) struct InflightEntry {
  pub(super) seq: u64,
  pub(super) val: CacheBytes,
  pub(super) invalidated: bool,
}

pub(super) struct WriteQueueState {
  pub(super) fifo: VecDeque<WriteItem>,
  pub(super) pending: HashMap<[u8; BLOCK_KEY_LEN], PendingItem>,
  pub(super) inflight: HashMap<[u8; BLOCK_KEY_LEN], InflightEntry>,
  pub(super) queued_bytes: usize,
  pub(super) inflight_bytes: usize,
  pub(super) next_seq: u64,
  pub(super) draining: bool,
  pub(super) last_err: Option<(u64, DiskCacheErr)>,
  pub(super) staged_entries: u64,
  pub(super) spawn_err: Option<Box<str>>,
  pub(super) closed: bool,
}

fn record_err(slot: &mut Option<(u64, DiskCacheErr)>, seq: u64, err: DiskCacheErr) {
  match slot {
    Some((prev_seq, _)) if *prev_seq <= seq => {}
    _ => *slot = Some((seq, err)),
  }
}

/// Monotonic nanosecond source shared by the write throttle and queue.
///
/// Production uses the executor clock with a monotonic fallback outside the
/// executor; tests inject a deterministic [`Clock`].
#[derive(Clone)]
pub struct SinkClock {
  clock: Rc<dyn Clock>,
}

/// Monotonic clock tracking the active executor timeline when entered and
/// anchoring a monotonic `Instant` fallback at `last_ns` upon executor exit.
struct SinkClockSource {
  exec_base_ns: Cell<Option<(u64, u64)>>,
  off_exec_anchor: Cell<Option<(Instant, u64)>>,
  last_ns: Cell<u64>,
}

impl SinkClockSource {
  #[inline]
  fn new() -> Self {
    let (exec_base_ns, off_exec_anchor) = match try_now_ns() {
      Ok(exec_ns) => (Some((exec_ns, 0)), None),
      Err(_) => (None, Some((Instant::now(), 0))),
    };
    Self {
      exec_base_ns: Cell::new(exec_base_ns),
      off_exec_anchor: Cell::new(off_exec_anchor),
      last_ns: Cell::new(0),
    }
  }
}

impl Clock for SinkClockSource {
  #[inline]
  fn now_ns(&self) -> u64 {
    let ns = if let Ok(exec_ns) = try_now_ns() {
      self.off_exec_anchor.set(None);
      let (base_exec, base_sink) = self.exec_base_ns.get().unwrap_or_else(|| {
        let pair = (exec_ns, self.last_ns.get());
        self.exec_base_ns.set(Some(pair));
        pair
      });
      base_sink.saturating_add(exec_ns.saturating_sub(base_exec))
    } else {
      self.exec_base_ns.set(None);
      let host_now = Instant::now();
      let (anchor_inst, anchor_sink) = self.off_exec_anchor.get().unwrap_or_else(|| {
        let pair = (host_now, self.last_ns.get());
        self.off_exec_anchor.set(Some(pair));
        pair
      });
      let elapsed = u64::try_from(host_now.saturating_duration_since(anchor_inst).as_nanos())
        .unwrap_or(u64::MAX);
      anchor_sink.saturating_add(elapsed)
    }
    .max(self.last_ns.get());
    self.last_ns.set(ns);
    ns
  }
}

impl SinkClock {
  #[inline]
  pub(super) fn select() -> Self {
    Self::new(SinkClockSource::new())
  }

  /// Wraps any monotonic [`Clock`] in a shared sink clock.
  #[inline]
  pub fn new<C: Clock + 'static>(clock: C) -> Self {
    Self {
      clock: Rc::new(clock),
    }
  }

  /// Current reading in nanoseconds from the injected clock.
  #[inline]
  #[must_use]
  pub fn now_ns(&self) -> u64 {
    self.clock.now_ns()
  }
}

pub(super) struct WriteSink<D: FsExtDriver, A: AdmissionPicker = AlwaysAdmit> {
  pub(super) disk: RegionCache<D>,
  pub(super) admission: A,
  pub(super) throttle: Throttle,
  pub(super) stats: RefCell<CacheStats>,
  pub(super) queue: RefCell<WriteQueueState>,
  pub(super) scratch: RefCell<Option<SinkBatchScratch>>,
  pub(super) notify: Notify,
  pub(super) drain_done: Notify,
  pub(super) max_items: usize,
  pub(super) max_bytes: usize,
  pub(super) clock: SinkClock,
}

fn settle_inflight(
  q: &mut WriteQueueState,
  raw_key: [u8; BLOCK_KEY_LEN],
  seq: u64,
  len: usize,
  stale_key_li: &mut Vec<[u8; BLOCK_KEY_LEN]>,
) -> bool {
  let still_current = q
    .inflight
    .remove(&raw_key)
    .is_some_and(|entry| !entry.invalidated && entry.seq == seq);
  if !still_current {
    stale_key_li.push(raw_key);
  }
  q.inflight_bytes = q.inflight_bytes.saturating_sub(len);
  still_current
}

struct DrainEntry {
  seq: u64,
  raw_key: [u8; BLOCK_KEY_LEN],
  len: usize,
}

#[derive(Default)]
pub(super) struct SinkBatchScratch {
  batch: Vec<DrainEntry>,
  keys: Vec<[u8; BLOCK_KEY_LEN]>,
  results: Vec<DiskCacheResult<bool>>,
  stale_key_li: Vec<[u8; BLOCK_KEY_LEN]>,
  requeue_li: Vec<RequeueEntry>,
}

impl SinkBatchScratch {
  fn reset_and_trim(&mut self) {
    self.batch.clear();
    self.keys.clear();
    self.results.clear();
    self.stale_key_li.clear();
    self.requeue_li.clear();
    if self.batch.capacity() > SCRATCH_HIGH_WATER_CAP {
      self.batch.shrink_to(SCRATCH_HIGH_WATER_CAP);
    }
    if self.keys.capacity() > SCRATCH_HIGH_WATER_CAP {
      self.keys.shrink_to(SCRATCH_HIGH_WATER_CAP);
    }
    if self.results.capacity() > SCRATCH_HIGH_WATER_CAP {
      self.results.shrink_to(SCRATCH_HIGH_WATER_CAP);
    }
    if self.stale_key_li.capacity() > SCRATCH_HIGH_WATER_CAP {
      self.stale_key_li.shrink_to(SCRATCH_HIGH_WATER_CAP);
    }
    if self.requeue_li.capacity() > SCRATCH_HIGH_WATER_CAP {
      self.requeue_li.shrink_to(SCRATCH_HIGH_WATER_CAP);
    }
  }
}

struct DrainGuard<'a, D: FsExtDriver, A: AdmissionPicker> {
  sink: &'a WriteSink<D, A>,
  scratch: SinkBatchScratch,
  active: bool,
}

impl<D: FsExtDriver, A: AdmissionPicker> Drop for DrainGuard<'_, D, A> {
  fn drop(&mut self) {
    if self.active {
      self.scratch.stale_key_li.clear();
      self.scratch.requeue_li.clear();
      let mut failed_cnt = 0_u64;
      let has_pending = {
        let mut q = self.sink.queue.borrow_mut();
        for (idx, item) in self.scratch.batch.drain(..).enumerate() {
          let entry = q.inflight.remove(&item.raw_key);
          q.inflight_bytes = q.inflight_bytes.saturating_sub(item.len);
          let still_current = entry
            .as_ref()
            .is_some_and(|e| !e.invalidated && e.seq == item.seq);
          if !still_current {
            self.scratch.stale_key_li.push(item.raw_key);
          } else if let Some(res) = self.scratch.results.get(idx) {
            if res.is_err() {
              // Do not requeue items that already failed in put_batch_if_live.
              failed_cnt += 1;
            } else if matches!(res, Ok(true))
              && !q.closed
              && let Some(entry) = entry
              && !self.sink.disk.is_all_quarantined()
              && !self.sink.disk.contains(&item.raw_key)
            {
              self
                .scratch
                .requeue_li
                .push((item.seq, item.raw_key, entry.val));
            }
          } else if !q.closed
            && let Some(entry) = entry
            && !self.sink.disk.is_all_quarantined()
            && !self.sink.disk.contains(&item.raw_key)
          {
            self
              .scratch
              .requeue_li
              .push((item.seq, item.raw_key, entry.val));
          }
        }
        if q.closed {
          self.scratch.requeue_li.clear();
        } else {
          for (seq, raw_key, val) in self.scratch.requeue_li.drain(..).rev() {
            if !q.pending.contains_key(&raw_key) {
              let len = val.len();
              q.pending.insert(raw_key, PendingItem { seq, val });
              q.fifo.push_front(WriteItem { seq, raw_key });
              q.queued_bytes = q.queued_bytes.saturating_add(len);
            }
          }
        }
        q.draining = false;
        !q.closed && !q.fifo.is_empty()
      };
      if failed_cnt > 0 {
        self.sink.stats.borrow_mut().write_failed += failed_cnt;
      }
      for raw_key in self.scratch.stale_key_li.drain(..) {
        self.sink.disk.remove(&raw_key);
      }
      if has_pending {
        self.sink.notify.notify_waiter_li();
      }
      self.sink.drain_done.notify_waiter_li();
    }
    self.sink.return_scratch(take(&mut self.scratch));
  }
}

impl<D: FsExtDriver, A: AdmissionPicker> WriteSink<D, A> {
  #[inline]
  pub(super) fn now_ns(&self) -> u64 {
    self.clock.now_ns()
  }

  fn take_scratch(&self) -> SinkBatchScratch {
    let mut scratch = self.scratch.borrow_mut().take().unwrap_or_default();
    scratch.reset_and_trim();
    scratch
  }

  fn return_scratch(&self, mut scratch: SinkBatchScratch) {
    scratch.reset_and_trim();
    if let Ok(mut slot) = self.scratch.try_borrow_mut()
      && slot.is_none()
    {
      *slot = Some(scratch);
    }
  }

  fn clear_queued_on_quarantine(&self) {
    let mut q = self.queue.borrow_mut();
    q.fifo.clear();
    q.pending.clear();
    q.queued_bytes = 0;
    q.last_err = None;
  }

  pub(super) fn enqueue(&self, key: BlockKey, val: CacheBytes, hint: CacheHint) {
    if hint == CacheHint::LowBypass || self.queue.borrow().closed || self.disk.is_all_quarantined()
    {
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
    let _ = self.enqueue_admitted(raw_key, val);
  }

  pub(super) fn enqueue_admitted(&self, raw_key: [u8; BLOCK_KEY_LEN], val: CacheBytes) -> bool {
    if self.disk.is_all_quarantined() {
      return false;
    }
    let mut q = self.queue.borrow_mut();
    if q.closed {
      return false;
    }
    if q.pending.contains_key(&raw_key) || q.inflight.get(&raw_key).is_some_and(|e| !e.invalidated)
    {
      return true;
    }
    let len = val.len();
    let total_items = q.pending.len().saturating_add(q.inflight.len());
    let total_bytes = q
      .queued_bytes
      .saturating_add(q.inflight_bytes)
      .saturating_add(len);
    if total_items >= self.max_items || total_bytes > self.max_bytes {
      self.stats.borrow_mut().write_dropped += 1;
      return false;
    }
    q.next_seq = q.next_seq.saturating_add(1);
    let seq = q.next_seq;
    q.pending.insert(raw_key, PendingItem { seq, val });
    q.fifo.push_back(WriteItem { seq, raw_key });
    q.queued_bytes = q.queued_bytes.saturating_add(len);
    drop(q);
    self.stats.borrow_mut().write_queued += 1;
    self.notify.notify_waiter_li();
    true
  }

  pub(super) fn remove(&self, raw_key: &[u8; BLOCK_KEY_LEN]) -> bool {
    let mut q = self.queue.borrow_mut();
    let removed = q.pending.remove(raw_key);
    let was_pending = removed.is_some();
    if let Some(item) = removed {
      q.queued_bytes = q.queued_bytes.saturating_sub(item.val.len());
      // Compact FIFO in-place only when dead tombstones exceed half of an oversized queue
      // so individual invalidations stay O(1) while tombstone floods stay bounded.
      let compact_floor = self.max_items.max(256);
      if q.fifo.len() > compact_floor && q.pending.len().saturating_mul(2) < q.fifo.len() {
        let q_ref = &mut *q;
        let pending = &q_ref.pending;
        q_ref.fifo.retain(|entry| {
          pending
            .get(&entry.raw_key)
            .is_some_and(|p| p.seq == entry.seq)
        });
      }
    }
    let was_inflight = q
      .inflight
      .get_mut(raw_key)
      .is_some_and(|entry| !replace(&mut entry.invalidated, true));
    drop(q);
    let was_disk = self.disk.remove(raw_key);
    was_pending || was_inflight || was_disk
  }

  pub(super) async fn drain_one_pass(&self, flush_disk: bool) -> DiskCacheResult<usize> {
    if self.disk.is_all_quarantined() {
      self.clear_queued_on_quarantine();
      return Ok(0);
    }
    let mut scratch = self.take_scratch();
    let mut flush_only = false;
    {
      let mut q = self.queue.borrow_mut();
      if q.draining {
        drop(q);
        self.return_scratch(scratch);
        return Ok(0);
      }
      while scratch.batch.len() < FLUSH_BATCH_LIMIT
        && let Some(item) = q.fifo.pop_front()
      {
        let live = q
          .pending
          .get(&item.raw_key)
          .is_some_and(|p| p.seq == item.seq);
        if !live {
          continue;
        }
        let Some(pending) = q.pending.remove(&item.raw_key) else {
          continue;
        };
        let len = pending.val.len();
        q.queued_bytes = q.queued_bytes.saturating_sub(len);
        q.inflight.insert(
          item.raw_key,
          InflightEntry {
            seq: item.seq,
            val: pending.val,
            invalidated: false,
          },
        );
        q.inflight_bytes = q.inflight_bytes.saturating_add(len);
        scratch.batch.push(DrainEntry {
          seq: item.seq,
          raw_key: item.raw_key,
          len,
        });
        scratch.keys.push(item.raw_key);
      }
      if scratch.batch.is_empty() {
        flush_only = flush_disk && !self.disk.is_all_quarantined() && self.disk.has_unflushed();
      } else {
        q.draining = true;
      }
    }
    if scratch.batch.is_empty() {
      self.return_scratch(scratch);
      if flush_only {
        if let Err(err) = self.disk.flush().await {
          self.stats.borrow_mut().write_failed += 1;
          return Err(err);
        }
        self.commit_flushed_entries();
      }
      return Ok(0);
    }

    let mut guard = DrainGuard {
      sink: self,
      scratch,
      active: true,
    };

    let outcome = {
      let scratch = &mut guard.scratch;
      let batch = &scratch.batch;
      let keys = &scratch.keys;
      let results = &mut scratch.results;
      self
        .disk
        .put_batch_if_live(keys, results, |idx, raw_key| {
          let seq = batch[idx].seq;
          self
            .queue
            .borrow()
            .inflight
            .get(raw_key)
            .filter(|e| !e.invalidated && e.seq == seq)
            .map(|e| e.val.clone())
        })
        .await
    };
    let mut flush_err: Option<DiskCacheErr> = None;
    if outcome.is_ok()
      && flush_disk
      && !self.disk.is_all_quarantined()
      && self.disk.has_unflushed()
      && let Err(err) = self.disk.flush().await
    {
      flush_err = Some(err);
    }
    let (wrote, max_seq, mut first_err) = self.settle_drain_batch(&mut guard.scratch, outcome);

    if let Some(err) = flush_err {
      let mut q = self.queue.borrow_mut();
      q.staged_entries = 0;
      record_err(&mut q.last_err, max_seq, err.clone_err());
      drop(q);
      self.stats.borrow_mut().write_failed += 1;
      if first_err.is_none() {
        first_err = Some(err);
      }
    } else if !self.disk.has_unflushed() {
      self.commit_flushed_entries();
    }

    guard.active = false;
    self.queue.borrow_mut().draining = false;
    self.drain_done.notify_waiter_li();

    match first_err {
      Some(err) => Err(err),
      None => Ok(wrote),
    }
  }

  fn commit_flushed_entries(&self) {
    let flushed = take(&mut self.queue.borrow_mut().staged_entries);
    if flushed > 0 {
      self.stats.borrow_mut().write_flushed += flushed;
    }
  }

  fn settle_drain_batch(
    &self,
    scratch: &mut SinkBatchScratch,
    outcome: DiskCacheResult<()>,
  ) -> (usize, u64, Option<DiskCacheErr>) {
    let mut wrote = 0_usize;
    let mut max_seq = 0_u64;
    let mut first_err: Option<DiskCacheErr> = None;
    scratch.stale_key_li.clear();
    {
      let mut q = self.queue.borrow_mut();
      let mut st = self.stats.borrow_mut();
      match outcome {
        Ok(()) => {
          for (entry, res) in scratch.batch.drain(..).zip(scratch.results.drain(..)) {
            max_seq = max_seq.max(entry.seq);
            if !settle_inflight(
              &mut q,
              entry.raw_key,
              entry.seq,
              entry.len,
              &mut scratch.stale_key_li,
            ) {
              continue;
            }
            match res {
              Ok(true) => {
                wrote += 1;
                q.staged_entries = q.staged_entries.saturating_add(1);
                st.disk_write_bytes = st.disk_write_bytes.saturating_add(entry.len as u64);
              }
              Ok(false) => {}
              Err(err) => {
                record_err(&mut q.last_err, entry.seq, err.clone_err());
                st.write_failed += 1;
                if first_err.is_none() {
                  first_err = Some(err);
                }
              }
            }
          }
        }
        Err(err) => {
          // Batch aborted before writing any entry (e.g. pending tombstone drain failed);
          // settle all inflight items without requeueing so failed writes never livelock.
          scratch.results.clear();
          let mut failed_cnt = 0_u64;
          for entry in scratch.batch.drain(..) {
            max_seq = max_seq.max(entry.seq);
            if settle_inflight(
              &mut q,
              entry.raw_key,
              entry.seq,
              entry.len,
              &mut scratch.stale_key_li,
            ) {
              failed_cnt += 1;
            }
          }
          record_err(&mut q.last_err, max_seq, err.clone_err());
          st.write_failed += failed_cnt.max(1);
          first_err = Some(err);
        }
      }
    }
    for raw_key in scratch.stale_key_li.drain(..) {
      self.disk.remove(&raw_key);
    }
    (wrote, max_seq, first_err)
  }

  pub(super) async fn drain_to_watermark(&self) -> DiskCacheResult<usize> {
    if let Some(msg) = self.queue.borrow().spawn_err.as_ref() {
      return Err(DiskCacheErr::Io(Box::new(StdIoError::other(msg.as_ref()))));
    }
    let target_seq = self.queue.borrow().next_seq;
    let mut total_wrote = 0_usize;
    let mut first_err: Option<DiskCacheErr> = None;

    loop {
      if self.disk.is_all_quarantined() {
        while self.queue.borrow().draining {
          self.drain_done.notified().await;
        }
        self.clear_queued_on_quarantine();
        return Ok(total_wrote);
      }
      let (done, should_drain) = {
        let q = self.queue.borrow();
        let done = !q.draining && q.fifo.front().is_none_or(|item| item.seq > target_seq);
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

    let queued_err = {
      let mut q = self.queue.borrow_mut();
      if q
        .last_err
        .as_ref()
        .is_some_and(|(seq, _)| *seq <= target_seq)
      {
        q.last_err.take().map(|(_, err)| err)
      } else {
        None
      }
    };
    if let Some(err) = first_err {
      return Err(err);
    }
    if let Some(err) = queued_err {
      return Err(err);
    }
    if !self.disk.is_all_quarantined() && self.disk.has_unflushed() {
      if let Err(err) = self.disk.flush().await {
        self.stats.borrow_mut().write_failed += 1;
        return Err(err);
      }
      self.commit_flushed_entries();
    }
    Ok(total_wrote)
  }

  pub(super) async fn close(&self) -> DiskCacheResult<()> {
    self.queue.borrow_mut().closed = true;
    self.notify.notify_waiter_li();
    self.drain_to_watermark().await?;
    if self.disk.is_all_quarantined() {
      return Ok(());
    }
    self.disk.flush().await?;
    self.commit_flushed_entries();
    Ok(())
  }
}

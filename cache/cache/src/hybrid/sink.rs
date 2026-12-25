//! Bounded async NVMe write queue and watermarked drain logic for [`super::HybridCache`].

use core::{cell::RefCell, mem::replace};
use std::{collections::VecDeque, io::Error as StdIoError, time::Instant};

use hio_exec::try_now_ns;
use hio_sync::Notify;
use hio_trait::FsExtDriver;
use ihash::HashMap;

use super::types::{CacheBytes, CacheStats};
use crate::{
  key::{BLOCK_KEY_LEN, BlockKey},
  policy::{AdmissionPicker, AlwaysAdmit, CacheHint, Throttle},
  region::{DiskCacheErr, DiskCacheResult, RegionCache},
};

const FLUSH_BATCH_LIMIT: usize = 32;

pub(super) struct WriteItem {
  pub(super) seq: u64,
  pub(super) raw_key: [u8; BLOCK_KEY_LEN],
  pub(super) val: CacheBytes,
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
  pub(super) completed_seq: u64,
  pub(super) draining: bool,
  pub(super) last_err: Option<(u64, Box<str>)>,
  pub(super) closed: bool,
}

pub(super) struct WriteSink<D: FsExtDriver, A: AdmissionPicker = AlwaysAdmit> {
  pub(super) disk: RegionCache<D>,
  pub(super) admission: A,
  pub(super) throttle: Throttle,
  pub(super) stats: RefCell<CacheStats>,
  pub(super) queue: RefCell<WriteQueueState>,
  pub(super) notify: Notify,
  pub(super) drain_done: Notify,
  pub(super) max_items: usize,
  pub(super) max_bytes: usize,
  pub(super) epoch_base: Instant,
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
  q.completed_seq = q.completed_seq.max(seq);
  still_current
}

struct DrainGuard<'a, D: FsExtDriver, A: AdmissionPicker> {
  sink: &'a WriteSink<D, A>,
  batch: VecDeque<WriteItem>,
  active: bool,
}

impl<D: FsExtDriver, A: AdmissionPicker> Drop for DrainGuard<'_, D, A> {
  fn drop(&mut self) {
    if !self.active {
      return;
    }
    let mut stale_key_li: Vec<[u8; BLOCK_KEY_LEN]> = Vec::new();
    {
      let mut q = self.sink.queue.borrow_mut();
      while let Some(item) = self.batch.pop_front() {
        settle_inflight(
          &mut q,
          item.raw_key,
          item.seq,
          item.val.len(),
          &mut stale_key_li,
        );
      }
      q.draining = false;
    }
    for raw_key in stale_key_li {
      self.sink.disk.remove(&raw_key);
    }
    self.sink.drain_done.notify_waiter_li();
  }
}

impl<D: FsExtDriver, A: AdmissionPicker> WriteSink<D, A> {
  #[inline]
  pub(super) fn now_ns(&self) -> u64 {
    try_now_ns()
      .unwrap_or_else(|_| u64::try_from(self.epoch_base.elapsed().as_nanos()).unwrap_or(u64::MAX))
  }

  pub(super) fn enqueue(&self, key: BlockKey, val: CacheBytes, hint: CacheHint) {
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
    self.enqueue_admitted(raw_key, val);
  }

  pub(super) fn enqueue_admitted(&self, raw_key: [u8; BLOCK_KEY_LEN], val: CacheBytes) {
    let mut q = self.queue.borrow_mut();
    if q.closed
      || q.pending.contains_key(&raw_key)
      || q.inflight.get(&raw_key).is_some_and(|e| !e.invalidated)
    {
      return;
    }
    let len = val.len();
    let total_items = q.pending.len().saturating_add(q.inflight.len());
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
    q.pending.insert(
      raw_key,
      PendingItem {
        seq,
        val: val.clone(),
      },
    );
    q.fifo.push_back(WriteItem { seq, raw_key, val });
    q.queued_bytes = q.queued_bytes.saturating_add(len);
    drop(q);
    self.stats.borrow_mut().write_queued += 1;
    self.notify.notify_waiter_li();
  }

  pub(super) fn remove(&self, raw_key: &[u8; BLOCK_KEY_LEN]) -> bool {
    let mut q = self.queue.borrow_mut();
    let removed = q.pending.remove(raw_key);
    let was_pending = removed.is_some();
    if let Some(item) = removed {
      q.queued_bytes = q.queued_bytes.saturating_sub(item.val.len());
      // Compact FIFO only when dead tombstones exceed half of an oversized queue
      // so individual invalidations stay O(1) while tombstone floods stay bounded.
      let compact_floor = self.max_items.max(256);
      if q.fifo.len() > compact_floor && q.pending.len().saturating_mul(2) < q.fifo.len() {
        let mut live_fifo = VecDeque::with_capacity(q.pending.len());
        while let Some(entry) = q.fifo.pop_front() {
          if q
            .pending
            .get(&entry.raw_key)
            .is_some_and(|p| p.seq == entry.seq)
          {
            live_fifo.push_back(entry);
          } else {
            q.completed_seq = q.completed_seq.max(entry.seq);
          }
        }
        q.fifo = live_fifo;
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
    let batch = {
      let mut q = self.queue.borrow_mut();
      if q.draining {
        return Ok(0);
      }
      let mut batch = VecDeque::with_capacity(FLUSH_BATCH_LIMIT);
      while batch.len() < FLUSH_BATCH_LIMIT
        && let Some(item) = q.fifo.pop_front()
      {
        let live = q
          .pending
          .get(&item.raw_key)
          .is_some_and(|p| p.seq == item.seq);
        if !live {
          q.completed_seq = q.completed_seq.max(item.seq);
          continue;
        }
        q.pending.remove(&item.raw_key);
        let len = item.val.len();
        q.queued_bytes = q.queued_bytes.saturating_sub(len);
        q.inflight.insert(
          item.raw_key,
          InflightEntry {
            seq: item.seq,
            val: item.val.clone(),
            invalidated: false,
          },
        );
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

    let res_li = {
      let batch_slice = guard.batch.make_contiguous();
      let items: Vec<_> = batch_slice
        .iter()
        .map(|item| (item.raw_key.as_slice(), item.val.as_slice()))
        .collect();
      self
        .disk
        .put_batch_if_live(&items, |idx, raw_key| {
          let seq = batch_slice[idx].seq;
          self
            .queue
            .borrow()
            .inflight
            .get(raw_key)
            .is_some_and(|e| !e.invalidated && e.seq == seq)
        })
        .await
    };
    let mut stale_key_li: Vec<[u8; BLOCK_KEY_LEN]> = Vec::new();
    {
      let mut q = self.queue.borrow_mut();
      let mut st = self.stats.borrow_mut();
      for (item, res) in guard.batch.drain(..).zip(res_li) {
        let len = item.val.len();
        let seq = item.seq;
        max_seq = max_seq.max(seq);
        if !settle_inflight(&mut q, item.raw_key, seq, len, &mut stale_key_li) {
          continue;
        }
        match res {
          Ok(true) => {
            wrote += 1;
            st.write_flushed += 1;
            st.disk_write_bytes = st.disk_write_bytes.saturating_add(len as u64);
          }
          Ok(false) => {}
          Err(err) => {
            q.last_err = Some((seq, err.to_string().into()));
            st.write_failed += 1;
            if first_err.is_none() {
              first_err = Some(err);
            }
          }
        }
      }
    }
    for raw_key in stale_key_li {
      self.disk.remove(&raw_key);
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

  pub(super) async fn drain_to_watermark(&self) -> DiskCacheResult<usize> {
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

    let err_msg = {
      let mut q = self.queue.borrow_mut();
      if q
        .last_err
        .as_ref()
        .is_some_and(|(seq, _)| *seq <= target_seq)
      {
        q.last_err.take().map(|(_, msg)| msg)
      } else {
        None
      }
    };
    if let Some(err) = first_err {
      return Err(err);
    }
    if let Some(msg) = err_msg {
      return Err(DiskCacheErr::Io(Box::new(StdIoError::other(
        msg.to_string(),
      ))));
    }
    Ok(total_wrote)
  }
}

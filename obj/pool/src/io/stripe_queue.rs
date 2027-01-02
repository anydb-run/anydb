//! Bounded backpressure shard queues and incremental EC stripe batch encoder.

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  mem,
  pin::{Pin, pin},
  task::Poll,
  time::Duration,
};
use std::rc::Rc;

use anydb_spi_obj::{DEFAULT_CHUNK_BYTE, ObjErr, ObjResult};
use hio_exec::{Sleep, sleep, try_now_ns};
use hio_sync::{Notify, TrySendError, mpsc};

use super::pipeline::LocalShardPool;
use crate::{
  error::PoolResult,
  types::{PoolCodec, WriteDurabilityPlan, verify_confirmed_fault_domain_budget},
};

pub(super) const SHARD_QUEUE_CAP: usize = 2;

pub(super) struct ShardQueue {
  tx: Option<mpsc::Sender<Vec<u8>>>,
  rx: mpsc::Receiver<Vec<u8>>,
  shard_pool: LocalShardPool,
  eof: bool,
  aborted: bool,
  closed: bool,
  space: Rc<Notify>,
}

impl ShardQueue {
  pub(super) fn new(space: Rc<Notify>, shard_pool: LocalShardPool) -> Self {
    let (tx, rx) = mpsc::channel(SHARD_QUEUE_CAP);
    Self {
      tx: Some(tx),
      rx,
      shard_pool,
      eof: false,
      aborted: false,
      closed: false,
      space,
    }
  }

  fn can_accept(&self) -> bool {
    if self.closed || self.aborted || self.eof {
      return true;
    }
    self
      .tx
      .as_ref()
      .is_none_or(|tx| tx.len() < tx.max_capacity())
  }

  fn drop_sender(&mut self) -> Option<mpsc::Sender<Vec<u8>>> {
    self.tx.take()
  }

  fn clear_buffered(&mut self) {
    while let Ok(buf) = self.rx.try_recv() {
      self.shard_pool.release(buf);
    }
  }
}

pub(super) struct ShardRxGuard(pub(super) Rc<RefCell<ShardQueue>>);

impl Drop for ShardRxGuard {
  fn drop(&mut self) {
    let (space, tx) = {
      let mut q = self.0.borrow_mut();
      q.closed = true;
      let tx = q.drop_sender();
      q.clear_buffered();
      (Rc::clone(&q.space), tx)
    };
    drop(tx);
    space.notify_one();
  }
}

pub(super) fn recv_shard_chunk(
  queue: Rc<RefCell<ShardQueue>>,
) -> impl Future<Output = ObjResult<Option<Vec<u8>>>> {
  poll_fn(move |cx| {
    let mut q = queue.borrow_mut();
    if q.aborted {
      return Poll::Ready(Err(ObjErr::Cancelled));
    }
    let space = Rc::clone(&q.space);
    let poll = {
      let mut recv_fut = q.rx.recv();
      let poll = Pin::new(&mut recv_fut).poll(cx);
      drop(recv_fut);
      poll
    };
    let eof = q.eof;
    drop(q);
    match poll {
      Poll::Ready(Some(chunk)) => {
        space.notify_one();
        Poll::Ready(Ok(Some(chunk)))
      }
      Poll::Ready(None) => {
        if eof {
          Poll::Ready(Ok(None))
        } else {
          Poll::Ready(Err(ObjErr::Cancelled))
        }
      }
      Poll::Pending => Poll::Pending,
    }
  })
}

pub(super) fn abort_all_queues(queues: &[Option<Rc<RefCell<ShardQueue>>>]) {
  for queue_opt in queues {
    let Some(queue) = queue_opt.as_ref() else {
      continue;
    };
    let (space, tx) = {
      let mut q = queue.borrow_mut();
      q.aborted = true;
      let tx = q.drop_sender();
      q.clear_buffered();
      (Rc::clone(&q.space), tx)
    };
    drop(tx);
    space.notify_one();
  }
}

pub(super) fn finish_all_queues(queues: &[Option<Rc<RefCell<ShardQueue>>>]) {
  for queue_opt in queues {
    let Some(queue) = queue_opt.as_ref() else {
      continue;
    };
    let (space, tx) = {
      let mut q = queue.borrow_mut();
      q.eof = true;
      (Rc::clone(&q.space), q.drop_sender())
    };
    drop(tx);
    space.notify_one();
  }
}

pub(super) struct QueueDispatcher {
  pub(super) codec: PoolCodec,
  pub(super) durability: WriteDurabilityPlan,
  pub(super) queues: Vec<Option<Rc<RefCell<ShardQueue>>>>,
  space: Rc<Notify>,
  tail_window: Duration,
  pub(super) any_lag_shed: bool,
}

impl QueueDispatcher {
  pub(super) fn new(
    codec: PoolCodec,
    durability: WriteDurabilityPlan,
    queues: Vec<Option<Rc<RefCell<ShardQueue>>>>,
    space: Rc<Notify>,
    tail_window: Duration,
  ) -> Self {
    Self {
      codec,
      durability,
      queues,
      space,
      tail_window,
      any_lag_shed: false,
    }
  }

  fn can_shed_slots(&self, shed_slots: &[usize], remaining: &mut Vec<usize>) -> bool {
    remaining.clear();
    for (idx, q_opt) in self.queues.iter().enumerate() {
      if shed_slots.contains(&idx) {
        continue;
      }
      let Some(cell) = q_opt.as_ref() else {
        continue;
      };
      let q = cell.borrow();
      if q.closed || q.aborted {
        continue;
      }
      remaining.push(idx);
    }
    if remaining.len() < self.durability.needed {
      return false;
    }
    let domains: Vec<&str> = self.durability.domain_li.iter().map(Box::as_ref).collect();
    verify_confirmed_fault_domain_budget(
      self.codec.profile(),
      &domains,
      remaining,
      self.durability.fault_budget,
      self.durability.meta_fault_tolerance,
    )
    .is_ok()
  }

  fn try_push_round(
    &mut self,
    pending: &mut Vec<(usize, Vec<u8>)>,
    next_pending: &mut Vec<(usize, Vec<u8>)>,
  ) {
    next_pending.clear();
    for (slot_idx, chunk) in pending.drain(..) {
      let Some(queue) = self.queues.get(slot_idx).and_then(Option::as_ref) else {
        continue;
      };
      let q = queue.borrow();
      if q.closed || q.aborted {
        drop(q);
        self.queues[slot_idx] = None;
        continue;
      }
      let Some(tx) = q.tx.as_ref() else {
        drop(q);
        self.queues[slot_idx] = None;
        continue;
      };
      match tx.try_send(chunk) {
        Ok(()) => continue,
        Err(TrySendError::Full(chunk)) => {
          drop(q);
          next_pending.push((slot_idx, chunk));
        }
        Err(TrySendError::Closed(_)) => {
          drop(q);
          self.queues[slot_idx] = None;
        }
      }
    }
    mem::swap(pending, next_pending);
  }

  pub(super) async fn push_round(&mut self, mut pending: Vec<(usize, Vec<u8>)>) {
    let mut next_pending = Vec::new();
    self.try_push_round(&mut pending, &mut next_pending);
    if pending.is_empty() {
      return;
    }

    let timer_ready = try_now_ns().is_ok();
    let wake = Rc::clone(&self.space);
    // Keep the lag deadline across unrelated `self.space` notifications from fast shards.
    let mut lag_sleep = pin!(None::<Sleep>);
    let mut blocked_slots = Vec::with_capacity(pending.len());
    let mut remaining_slots = Vec::with_capacity(self.queues.len());

    loop {
      blocked_slots.clear();
      blocked_slots.extend(pending.iter().map(|(idx, _)| *idx));
      let mut can_shed = timer_ready && self.can_shed_slots(&blocked_slots, &mut remaining_slots);
      if !can_shed {
        lag_sleep.as_mut().set(None);
      }

      let mut wake_fut = pin!(wake.notified());
      let mut any_ready = false;
      let mut shed = false;

      poll_fn(|cx| {
        for &(slot_idx, _) in &pending {
          let Some(queue) = self.queues.get(slot_idx).and_then(Option::as_ref) else {
            any_ready = true;
            return Poll::Ready(());
          };
          if queue.borrow().can_accept() {
            any_ready = true;
            return Poll::Ready(());
          }
        }

        if can_shed {
          let timed_out = if self.tail_window.is_zero() {
            true
          } else {
            if lag_sleep.as_mut().as_pin_mut().is_none() {
              lag_sleep.as_mut().set(Some(sleep(self.tail_window)));
            }
            lag_sleep
              .as_mut()
              .as_pin_mut()
              .is_some_and(|s| s.poll(cx).is_ready())
          };
          if timed_out {
            if self.can_shed_slots(&blocked_slots, &mut remaining_slots) {
              shed = true;
              return Poll::Ready(());
            }
            can_shed = false;
            lag_sleep.as_mut().set(None);
          }
        }

        if wake_fut.as_mut().poll(cx).is_ready() {
          any_ready = true;
          return Poll::Ready(());
        }
        Poll::Pending
      })
      .await;

      if !any_ready && shed {
        lag_sleep.as_mut().set(None);
        for &slot_idx in &blocked_slots {
          if let Some(queue) = self.queues[slot_idx].take() {
            let tx = {
              let mut q = queue.borrow_mut();
              q.aborted = true;
              q.closed = true;
              let tx = q.drop_sender();
              q.clear_buffered();
              tx
            };
            drop(tx);
            self.any_lag_shed = true;
          }
        }
        pending.clear();
        return;
      }

      self.try_push_round(&mut pending, &mut next_pending);
      if pending.is_empty() {
        lag_sleep.as_mut().set(None);
        return;
      }
    }
  }
}

pub(super) struct StripeStreamEncoder {
  batch_cap: usize,
  chunk_cap: usize,
  batch_buf: Vec<u8>,
  shard_bufs: Vec<Vec<u8>>,
  shard_pool: LocalShardPool,
}

impl StripeStreamEncoder {
  pub(super) fn new(codec: &PoolCodec, total_slots: usize, shard_pool: LocalShardPool) -> Self {
    let stripe_len = codec.profile().stripe_byte.max(1) as usize;
    let batch_cap = (DEFAULT_CHUNK_BYTE / stripe_len).max(1) * stripe_len;
    let chunk_cap = DEFAULT_CHUNK_BYTE;
    let shard_bufs = (0..total_slots)
      .map(|_| shard_pool.acquire(chunk_cap))
      .collect();
    Self {
      batch_cap,
      chunk_cap,
      batch_buf: Vec::with_capacity(batch_cap),
      shard_bufs,
      shard_pool,
    }
  }

  async fn emit_encoded(&mut self, mut encoded: Vec<Vec<u8>>, disp: &mut QueueDispatcher) {
    let max_len = encoded.iter().map(Vec::len).max().unwrap_or(0);
    let mut off = 0_usize;
    while off < max_len {
      let step = (max_len - off).min(self.chunk_cap);
      let mut pending = Vec::new();
      for (slot_idx, shard) in encoded.iter_mut().enumerate() {
        if disp.queues[slot_idx].is_none() || off >= shard.len() {
          continue;
        }
        if off == 0 && self.shard_bufs[slot_idx].is_empty() && shard.len() == self.chunk_cap {
          pending.push((slot_idx, mem::take(shard)));
          continue;
        }
        let end = (off + step).min(shard.len());
        let mut rest = &shard[off..end];
        while !rest.is_empty() {
          let room = self.chunk_cap - self.shard_bufs[slot_idx].len();
          let take = rest.len().min(room);
          self.shard_bufs[slot_idx].extend_from_slice(&rest[..take]);
          rest = &rest[take..];
          if self.shard_bufs[slot_idx].len() == self.chunk_cap {
            let next_buf = self.shard_pool.acquire(self.chunk_cap);
            let full = mem::replace(&mut self.shard_bufs[slot_idx], next_buf);
            pending.push((slot_idx, full));
          }
        }
      }
      if !pending.is_empty() {
        disp.push_round(pending).await;
      }
      off += step;
    }
    for buf in encoded {
      self.shard_pool.release(buf);
    }
  }

  pub(super) async fn push_bytes(
    &mut self,
    mut bytes: &[u8],
    disp: &mut QueueDispatcher,
  ) -> PoolResult<()> {
    while !bytes.is_empty() {
      let room = self.batch_cap - self.batch_buf.len();
      let take = bytes.len().min(room);
      self.batch_buf.extend_from_slice(&bytes[..take]);
      bytes = &bytes[take..];
      if self.batch_buf.len() == self.batch_cap {
        let encoded = disp.codec.encode(&self.batch_buf)?;
        self.batch_buf.clear();
        self.emit_encoded(encoded, disp).await;
      }
    }
    Ok(())
  }

  pub(super) async fn finish(mut self, disp: &mut QueueDispatcher) -> PoolResult<()> {
    if !self.batch_buf.is_empty() {
      let encoded = disp.codec.encode(&self.batch_buf)?;
      self.batch_buf.clear();
      self.emit_encoded(encoded, disp).await;
    }
    let mut pending = Vec::new();
    for (slot_idx, buf) in self.shard_bufs.into_iter().enumerate() {
      if disp.queues[slot_idx].is_none() || buf.is_empty() {
        continue;
      }
      pending.push((slot_idx, buf));
    }
    if !pending.is_empty() {
      disp.push_round(pending).await;
    }
    finish_all_queues(&disp.queues);
    Ok(())
  }
}

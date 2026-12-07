//! Blocking list commands built on the per-core FIFO waiter registry.
//!
//! A consumer first tries every key in argument order. When they are empty it
//! registers one waiter per key, re-checks once to close the lost-wake window,
//! then awaits the one-shot wake raced against its absolute client deadline.

use std::time::{Duration, Instant};

use anydb_kv::KvClient;
use hio::chan::{RecvTimeoutErr, oneshot::OneshotRx};

use crate::{
  block::{BlockOutcome, DeadlineWait, deadline_of},
  engine::ValkeyQueue,
  error::{Error, Result},
  list::{ListPop, ListSide},
};

impl<B: KvClient + 'static> ValkeyQueue<B> {
  /// `BLPOP`: blocks until an element is available or the deadline elapses.
  pub async fn blpop(
    &self,
    key_li: &[Vec<u8>],
    timeout: Option<Duration>,
  ) -> Result<Option<ListPop>> {
    self.list_block_pop(key_li, ListSide::Left, timeout).await
  }

  /// `BRPOP`: blocks until an element is available or the deadline elapses.
  pub async fn brpop(
    &self,
    key_li: &[Vec<u8>],
    timeout: Option<Duration>,
  ) -> Result<Option<ListPop>> {
    self.list_block_pop(key_li, ListSide::Right, timeout).await
  }

  /// `BLMPOP`: blocks on several keys and pops from the first available one.
  pub async fn blmpop(
    &self,
    key_li: &[Vec<u8>],
    from_left: bool,
    count: u64,
    timeout: Option<Duration>,
  ) -> Result<Option<ListPop>> {
    if count == 0 {
      return Err(Error::BadOption);
    }
    let side = if from_left {
      ListSide::Left
    } else {
      ListSide::Right
    };
    let deadline = deadline_of(timeout);
    loop {
      if let Some(pop) = self.list_pop_any(key_li, side, count).await? {
        return Ok(Some(pop));
      }
      if deadline.is_some_and(|at| Instant::now() >= at) {
        return Ok(None);
      }
      let mut guard = self.register_guard(key_li);
      if let Some(pop) = self.list_pop_any(key_li, side, count).await? {
        guard.mark_handled();
        return Ok(Some(pop));
      }
      let Some(mut rx) = guard.take_rx() else {
        // The entry was dispatched between the recheck and this take; retry
        // the pop instead of reporting a spurious timeout.
        guard.mark_handled();
        continue;
      };
      match await_wake(&mut rx, deadline).await {
        BlockOutcome::Woken => guard.mark_handled(),
        BlockOutcome::TimedOut | BlockOutcome::Closed => return Ok(None),
      }
    }
  }

  /// `BLMOVE`: blocks on the source list, then moves one element.
  pub async fn blmove(
    &self,
    src: &[u8],
    dst: &[u8],
    from_left: bool,
    to_left: bool,
    timeout: Option<Duration>,
  ) -> Result<Option<Vec<u8>>> {
    let deadline = deadline_of(timeout);
    let key_li = [src.to_vec()];
    loop {
      if let Some(item) = self.lmove(src, dst, from_left, to_left).await? {
        return Ok(Some(item));
      }
      if deadline.is_some_and(|at| Instant::now() >= at) {
        return Ok(None);
      }
      let mut guard = self.register_guard(&key_li);
      if let Some(item) = self.lmove(src, dst, from_left, to_left).await? {
        guard.mark_handled();
        return Ok(Some(item));
      }
      let Some(mut rx) = guard.take_rx() else {
        // The entry was dispatched between the recheck and this take; retry
        // the pop instead of reporting a spurious timeout.
        guard.mark_handled();
        continue;
      };
      match await_wake(&mut rx, deadline).await {
        BlockOutcome::Woken => guard.mark_handled(),
        BlockOutcome::TimedOut | BlockOutcome::Closed => return Ok(None),
      }
    }
  }

  async fn list_block_pop(
    &self,
    key_li: &[Vec<u8>],
    side: ListSide,
    timeout: Option<Duration>,
  ) -> Result<Option<ListPop>> {
    let deadline = deadline_of(timeout);
    loop {
      if let Some(pop) = self.list_pop_any(key_li, side, 1).await? {
        return Ok(Some(pop));
      }
      if deadline.is_some_and(|at| Instant::now() >= at) {
        return Ok(None);
      }
      let mut guard = self.register_guard(key_li);
      if let Some(pop) = self.list_pop_any(key_li, side, 1).await? {
        guard.mark_handled();
        return Ok(Some(pop));
      }
      let Some(mut rx) = guard.take_rx() else {
        // The entry was dispatched between the recheck and this take; retry
        // the pop instead of reporting a spurious timeout.
        guard.mark_handled();
        continue;
      };
      match await_wake(&mut rx, deadline).await {
        BlockOutcome::Woken => guard.mark_handled(),
        BlockOutcome::TimedOut | BlockOutcome::Closed => return Ok(None),
      }
    }
  }
}

/// Awaits one wake or the absolute client deadline.
async fn await_wake(rx: &mut OneshotRx<()>, deadline: Option<Instant>) -> BlockOutcome {
  match deadline {
    Some(at) => match rx.recv_with_timer(DeadlineWait::new(at)).await {
      Ok(()) => BlockOutcome::Woken,
      Err(RecvTimeoutErr::Timeout) => BlockOutcome::TimedOut,
      Err(RecvTimeoutErr::Closed) => BlockOutcome::Closed,
    },
    None => match rx.await {
      Ok(()) => BlockOutcome::Woken,
      Err(_) => BlockOutcome::Closed,
    },
  }
}

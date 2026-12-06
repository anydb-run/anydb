//! Single-core TSO micro-batcher.

use std::{
  cell::{Cell, RefCell},
  mem::take,
  rc::Rc,
};

use anydb_base::Tso;
use hio::{sync::oneshot, try_spawn_local, yield_now};

use crate::error::{KvError, KvResult};

/// One TSO allocation returned by PD.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TsoAlloc {
  /// Physical millisecond component.
  pub physical: u64,
  /// Logical counter after the last allocated timestamp.
  pub logical_end: u64,
  /// Suffix bits PD reserved for the batch.
  pub suffix_bits: u32,
}

/// Source of monotonically increasing TSO batches.
pub trait TsoSource {
  /// Allocates `count` consecutive timestamps in one PD round trip.
  fn tso_batch(&self, count: u32) -> impl Future<Output = KvResult<TsoAlloc>>;
}

impl<T: TsoSource + ?Sized> TsoSource for Rc<T> {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    (**self).tso_batch(count).await
  }
}

/// State shared by every clone of one [`TsoBatcher`].
struct BatchState<S> {
  source: S,
  pending: RefCell<Vec<oneshot::Sender<KvResult<u64>>>>,
  in_flight: Cell<bool>,
  last: Cell<u64>,
}

/// Clears `in_flight` when the drain is cancelled before it can hand the gate
/// to another drain or to the next caller.
struct InFlightGuard<'a, S> {
  state: &'a BatchState<S>,
  armed: Cell<bool>,
}

impl<'a, S> InFlightGuard<'a, S> {
  /// Arms the guard for a drain that owns the gate.
  #[inline]
  fn new(state: &'a BatchState<S>) -> Self {
    Self {
      state,
      armed: Cell::new(true),
    }
  }

  /// Stops clearing the gate because it was handed off.
  #[inline]
  fn disarm(&mut self) {
    self.armed.set(false);
  }

  /// Clears the gate again after a drain re-acquired it.
  #[inline]
  fn arm(&mut self) {
    self.armed.set(true);
  }
}

impl<S> Drop for InFlightGuard<'_, S> {
  fn drop(&mut self) {
    if self.armed.replace(false) {
      self.state.in_flight.set(false);
    }
  }
}

impl<S: TsoSource> BatchState<S> {
  /// Drains every pending waiter, one strictly ordered batch at a time.
  async fn drain(&self) {
    let mut guard = InFlightGuard::new(self);
    // Yield once so siblings already scheduled on this core enqueue before the
    // first batch is taken; this replaces the old fixed 1 ms latency floor
    // without giving up coalescing.
    yield_now().await;
    loop {
      let mut waiter_li = take(&mut *self.pending.borrow_mut());
      if waiter_li.is_empty() {
        if self.release_or_yield(&mut guard) {
          return;
        }
        continue;
      }
      // Collect callers that become runnable during the same micro-turn. The
      // first yield that finds none ends the coalescing window, so a lone
      // caller never spins through a fixed number of empty turns.
      loop {
        yield_now().await;
        let more = take(&mut *self.pending.borrow_mut());
        if more.is_empty() {
          break;
        }
        waiter_li.extend(more);
      }
      // Release the gate before the network round trip so a later caller can
      // pipeline its own batch instead of waiting behind this one.
      self.in_flight.set(false);
      guard.disarm();
      self.flush(waiter_li).await;
      if self.in_flight.replace(true) {
        return;
      }
      guard.arm();
    }
  }

  /// Releases the gate, then re-acquires it when new work arrived meanwhile.
  ///
  /// Returns `true` when the drain must stop, either because the queue is
  /// empty or because another drain already took the gate.
  fn release_or_yield(&self, guard: &mut InFlightGuard<'_, S>) -> bool {
    self.in_flight.set(false);
    if self.pending.borrow().is_empty() {
      guard.disarm();
      return true;
    }
    if self.in_flight.replace(true) {
      guard.disarm();
      return true;
    }
    false
  }

  /// Drains the pending waiters into one PD request.
  async fn flush(&self, waiter_li: Vec<oneshot::Sender<KvResult<u64>>>) {
    let count = u32::try_from(waiter_li.len()).unwrap_or(u32::MAX);
    match self.source.tso_batch(count).await {
      Ok(alloc) => {
        let Some(step) = 1u64.checked_shl(alloc.suffix_bits) else {
          for tx in waiter_li {
            let _ = tx.send(Err(KvError::RegionError("pd tso suffix overflow")));
          }
          return;
        };
        let total = u64::from(count);
        for (idx, tx) in waiter_li.into_iter().enumerate() {
          let back = total - 1 - (idx as u64);
          let logical_opt = back
            .checked_mul(step)
            .and_then(|delta| alloc.logical_end.checked_sub(delta));
          let Some(logical) = logical_opt else {
            let _ = tx.send(Err(KvError::RegionError("pd tso logical underflow")));
            continue;
          };
          let ts = match Tso::compose(alloc.physical, logical) {
            Ok(tso) if tso.get() > self.last.get() => {
              let raw = tso.get();
              self.last.set(raw);
              raw
            }
            Ok(_) => {
              let _ = tx.send(Err(KvError::RegionError("pd tso non-monotonic timestamp")));
              continue;
            }
            Err(_) => {
              let _ = tx.send(Err(KvError::RegionError("pd tso overflow")));
              continue;
            }
          };
          let _ = tx.send(Ok(ts));
        }
      }
      Err(_) => {
        for tx in waiter_li {
          let _ = tx.send(Err(KvError::RegionError("pd tso batch failed")));
        }
      }
    }
  }
}

/// Micro-batcher turning every pending `tso()` call in one tick into one RPC.
pub struct TsoBatcher<S> {
  state: Rc<BatchState<S>>,
}

impl<S: TsoSource + 'static> TsoBatcher<S> {
  /// Creates a batcher over `source`.
  pub fn new(source: S) -> Self {
    Self {
      state: Rc::new(BatchState {
        source,
        pending: RefCell::new(Vec::new()),
        in_flight: Cell::new(false),
        last: Cell::new(0),
      }),
    }
  }

  /// Requests one timestamp, coalescing with every concurrent caller.
  pub async fn tso(&self) -> KvResult<u64> {
    let (tx, rx) = oneshot::channel();
    self.state.pending.borrow_mut().push(tx);
    if !self.state.in_flight.replace(true) {
      // The drain inherits the caller's scheduling group, so it is polled in
      // the same ring as the tasks it serves and a burst of callers coalesces
      // into one batch instead of splitting by group order.
      let state = Rc::clone(&self.state);
      if try_spawn_local(async move {
        state.drain().await;
      })
      .is_err()
      {
        // No local executor: drain on the calling task so a timestamp is never
        // left waiting for a task that cannot run.
        self.state.drain().await;
      }
    }
    match rx.await {
      Ok(result) => result,
      Err(_) => Err(KvError::RegionError("tso batcher closed")),
    }
  }

  /// Last timestamp handed to a caller.
  #[inline]
  pub fn last_ts(&self) -> u64 {
    self.state.last.get()
  }
}

impl<S> Clone for TsoBatcher<S> {
  fn clone(&self) -> Self {
    Self {
      state: Rc::clone(&self.state),
    }
  }
}

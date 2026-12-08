//! Single-core TSO micro-batcher.

use std::{
  cell::{Cell, RefCell},
  mem::take,
  rc::Rc,
};

use anydb_base::Tso;
use hio::{
  sync::{Notify, oneshot},
  try_spawn_local, yield_now,
};

use crate::error::{KvError, KvResult};

/// One TSO allocation returned by PD.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TsoAlloc {
  /// Physical millisecond component.
  pub physical: u64,
  /// Logical counter after the last allocated timestamp.
  pub logical_end: u64,
  /// Suffix bits PD reserved for the batch.
  pub suffix_bit: u32,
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
  notify: Notify,
  /// Whether the resident per-core drainer task was spawned.
  started: Cell<bool>,
  last: Cell<u64>,
}

impl<S: TsoSource> BatchState<S> {
  /// Resident per-core drainer: sleeps until a caller enqueues a waiter.
  ///
  /// One task stays parked on the notifier for the core lifetime, so a burst
  /// never pays for a `try_spawn_local` per request and no double yield is
  /// needed to coalesce siblings.
  async fn drain_forever(&self) {
    loop {
      self.notify.notified().await;
      self.drain_once().await;
    }
  }

  /// Drains every waiter currently queued, one ordered batch at a time.
  ///
  /// A single resident drainer consumes one ordered stream instead of opening
  /// an independent stream per concurrent caller. Independent streams allocate
  /// from unrelated PD allocators and can answer with lower timestamps, which
  /// used to surface as `pd tso non-monotonic timestamp`.
  async fn drain_once(&self) {
    // Yield once so every caller that became runnable in the same executor
    // tick enqueues before the first batch is taken. This single yield replaces
    // the old drain loop's repeated `yield_now` coalescing window.
    yield_now().await;
    loop {
      let waiter_li = take(&mut *self.pending.borrow_mut());
      if waiter_li.is_empty() {
        return;
      }
      self.flush(waiter_li).await;
    }
  }

  /// Drains the pending waiters into one PD request.
  async fn flush(&self, waiter_li: Vec<oneshot::Sender<KvResult<u64>>>) {
    let count = u32::try_from(waiter_li.len()).unwrap_or(u32::MAX);
    match self.source.tso_batch(count).await {
      Ok(alloc) => {
        let Some(step) = 1u64.checked_shl(alloc.suffix_bit) else {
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
      Err(error) => {
        // Every waiter must see the real failure kind: a deadline stays a
        // deadline, a gRPC category stays that category, and a base error keeps
        // its SQLSTATE instead of collapsing into a region error.
        for tx in waiter_li {
          let _ = tx.send(Err(error.duplicate()));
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
        notify: Notify::new(),
        started: Cell::new(false),
        last: Cell::new(0),
      }),
    }
  }

  /// Requests one timestamp, coalescing with every concurrent caller.
  pub async fn tso(&self) -> KvResult<u64> {
    let (tx, rx) = oneshot::channel();
    self.state.pending.borrow_mut().push(tx);
    if !self.state.started.get() {
      // The drainer inherits the caller's scheduling group, so it is polled in
      // the same ring as the tasks it serves.
      let state = Rc::clone(&self.state);
      if try_spawn_local(async move {
        state.drain_forever().await;
      })
      .is_ok()
      {
        self.state.started.set(true);
      }
    }
    self.state.notify.notify_one();
    if !self.state.started.get() {
      // No local executor: drain on the calling task so a timestamp is never
      // left waiting for a task that cannot run.
      self.state.drain_once().await;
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

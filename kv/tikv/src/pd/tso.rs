//! Single-core TSO micro-batcher.

use core::mem::take;
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_base::Tso;
use hio::{
  JoinHandle,
  sync::{Notify, mpsc},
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
  pending: RefCell<Vec<mpsc::Sender<KvResult<u64>>>>,
  /// Wakes the resident drainer; the task owns its own handle so it never
  /// keeps the batch state alive across the wait.
  notify: Rc<Notify>,
  last: Cell<u64>,
}

impl<S: TsoSource> BatchState<S> {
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
  async fn flush(&self, waiter_li: Vec<mpsc::Sender<KvResult<u64>>>) {
    let count = u32::try_from(waiter_li.len()).unwrap_or(u32::MAX);
    match self.source.tso_batch(count).await {
      Ok(alloc) => {
        let Some(step) = 1u64.checked_shl(alloc.suffix_bit) else {
          for tx in waiter_li {
            let _ = tx.try_send(Err(KvError::RegionError("pd tso suffix overflow")));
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
            let _ = tx.try_send(Err(KvError::RegionError("pd tso logical underflow")));
            continue;
          };
          let ts = match Tso::compose(alloc.physical, logical) {
            Ok(tso) if tso.get() > self.last.get() => {
              let raw = tso.get();
              self.last.set(raw);
              raw
            }
            Ok(_) => {
              let _ = tx.try_send(Err(KvError::RegionError("pd tso non-monotonic timestamp")));
              continue;
            }
            Err(_) => {
              let _ = tx.try_send(Err(KvError::RegionError("pd tso overflow")));
              continue;
            }
          };
          let _ = tx.try_send(Ok(ts));
        }
      }
      Err(error) => {
        // Every waiter must see the real failure kind: a deadline stays a
        // deadline, a gRPC category stays that category, and a base error keeps
        // its SQLSTATE instead of collapsing into a region error.
        for tx in waiter_li {
          let _ = tx.try_send(Err(error.duplicate()));
        }
      }
    }
  }
}

/// Owns the resident drainer task so the last [`TsoBatcher`] clone stops it.
///
/// The task itself only holds a `Weak` reference to [`BatchState`], so a
/// dropped batch state is collected immediately while the task is parked. The
/// guard cancels the task on drop instead of leaving it resident forever.
struct TsoGuard {
  task: RefCell<Option<JoinHandle<()>>>,
}

impl TsoGuard {
  fn new() -> Self {
    Self {
      task: RefCell::new(None),
    }
  }

  /// Installs the drainer handle unless one is already resident.
  fn install(&self, handle: JoinHandle<()>) {
    *self.task.borrow_mut() = Some(handle);
  }

  /// Whether the resident drainer already runs.
  #[inline]
  fn started(&self) -> bool {
    self.task.borrow().is_some()
  }
}

impl Drop for TsoGuard {
  fn drop(&mut self) {
    if let Some(task) = self.task.get_mut().take() {
      task.cancel();
    }
  }
}

/// Micro-batcher turning every pending `tso()` call in one tick into one RPC.
pub struct TsoBatcher<S> {
  state: Rc<BatchState<S>>,
  guard: Rc<TsoGuard>,
}

impl<S: TsoSource + 'static> TsoBatcher<S> {
  /// Creates a batcher over `source`.
  pub fn new(source: S) -> Self {
    Self {
      state: Rc::new(BatchState {
        source,
        pending: RefCell::new(Vec::new()),
        notify: Rc::new(Notify::new()),
        last: Cell::new(0),
      }),
      guard: Rc::new(TsoGuard::new()),
    }
  }

  /// Requests one timestamp, coalescing with every concurrent caller.
  pub async fn tso(&self) -> KvResult<u64> {
    let (tx, mut rx) = mpsc::channel(1);
    self.state.pending.borrow_mut().push(tx);
    let mut resident = self.guard.started();
    if !resident {
      // The drainer inherits the caller's scheduling group, so it is polled in
      // the same ring as the tasks it serves. It upgrades the weak state only
      // while draining, so dropping the last `TsoBatcher` never leaves the
      // resident task holding the source alive.
      let notify = Rc::clone(&self.state.notify);
      let weak = Rc::downgrade(&self.state);
      if let Ok(handle) = try_spawn_local(async move {
        loop {
          notify.notified().await;
          let Some(state) = weak.upgrade() else {
            return;
          };
          state.drain_once().await;
        }
      }) {
        self.guard.install(handle);
        resident = true;
      }
    }
    self.state.notify.notify_one();
    if !resident {
      // No local executor: drain on the calling task so a timestamp is never
      // left waiting for a task that cannot run.
      self.state.drain_once().await;
    }
    match rx.recv().await {
      Some(result) => result,
      None => Err(KvError::RegionError("tso batcher closed")),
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
      guard: Rc::clone(&self.guard),
    }
  }
}

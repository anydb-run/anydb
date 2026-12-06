//! Single-core TSO micro-batcher.

use std::{
  cell::{Cell, RefCell},
  io,
  mem::take,
  rc::Rc,
};

use anydb_base::{Error as BaseError, Tso};
use anydb_flow::FlowError;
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
  in_flight: Cell<bool>,
  last: Cell<u64>,
}

/// Clears the in-flight gate when the drain stops, including cancellation.
struct InFlightGuard<'a, S> {
  state: &'a BatchState<S>,
}

impl<S> Drop for InFlightGuard<'_, S> {
  fn drop(&mut self) {
    self.state.in_flight.set(false);
  }
}

impl<S: TsoSource> BatchState<S> {
  /// Drains every pending waiter, one strictly ordered batch at a time.
  ///
  /// The gate stays held across the PD round trip, so the batcher consumes one
  /// single ordered stream instead of opening an independent stream per
  /// concurrent drain. Independent streams allocate from unrelated PD
  /// allocators and can answer with lower timestamps, which used to surface as
  /// `pd tso non-monotonic timestamp`.
  async fn drain(&self) {
    let _guard = InFlightGuard { state: self };
    // Yield once so siblings already scheduled on this core enqueue before the
    // first batch is taken; this replaces the old fixed 1 ms latency floor
    // without giving up coalescing.
    yield_now().await;
    loop {
      let mut waiter_li = take(&mut *self.pending.borrow_mut());
      if waiter_li.is_empty() {
        // Release the gate and check the queue in one synchronous step, so a
        // caller cannot enqueue between the check and the release and leave its
        // oneshot waiting for a drain that never comes.
        self.in_flight.set(false);
        if self.pending.borrow().is_empty() {
          return;
        }
        if self.in_flight.replace(true) {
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
          let _ = tx.send(Err(duplicate_error(&error)));
        }
      }
    }
  }
}

/// Rebuilds one equivalent error for every waiter of a failed batch.
///
/// `KvError` is not `Clone` because it can carry an IO error, so the copy
/// covers every replayable variant and forwards the rest through their
/// category.
fn duplicate_error(error: &KvError) -> KvError {
  match error {
    KvError::Timeout(kind) => KvError::Timeout(*kind),
    KvError::Conflict => KvError::Conflict,
    KvError::AlreadyExist => KvError::AlreadyExist,
    KvError::KeyLocked(lock) => KvError::KeyLocked(lock.clone()),
    KvError::Deadlock => KvError::Deadlock,
    KvError::CommitTsExpired => KvError::CommitTsExpired,
    KvError::TxnNotFound => KvError::TxnNotFound,
    KvError::TxnLockNotFound => KvError::TxnLockNotFound,
    KvError::PrimaryMismatch => KvError::PrimaryMismatch,
    KvError::RegionError(msg) => KvError::RegionError(msg),
    KvError::DataNotReady => KvError::DataNotReady,
    KvError::InvalidKeyspace(msg) => KvError::InvalidKeyspace(msg),
    KvError::UnsafeDestroyRejected(msg) => KvError::UnsafeDestroyRejected(msg),
    KvError::Coprocessor(msg) => KvError::Coprocessor(msg),
    KvError::Cdc(msg) => KvError::Cdc(msg),
    KvError::Grpc(inner) => KvError::Grpc(inner.clone()),
    KvError::Flow(inner) => KvError::Flow(match inner {
      FlowError::Timeout(kind) => FlowError::Timeout(*kind),
      FlowError::Canceled => FlowError::Canceled,
      FlowError::Closed => FlowError::Closed,
      FlowError::RetryExhausted => FlowError::RetryExhausted,
    }),
    KvError::Base(inner) => KvError::Base(duplicate_base_error(inner)),
    KvError::Tuple(_) => KvError::Base(BaseError::Codec("pd tso tuple failure")),
  }
}

/// Rebuilds one equivalent base error for every waiter of a failed batch.
fn duplicate_base_error(error: &BaseError) -> BaseError {
  match error {
    BaseError::NumericOutOfRange(msg) => BaseError::NumericOutOfRange(msg),
    BaseError::DivisionByZero => BaseError::DivisionByZero,
    BaseError::NumericInvalid(msg) => BaseError::NumericInvalid(msg),
    BaseError::InvalidText(msg) => BaseError::InvalidText(msg),
    BaseError::InvalidParameter(msg) => BaseError::InvalidParameter(msg),
    BaseError::NumericNotFinite => BaseError::NumericNotFinite,
    BaseError::Permission => BaseError::Permission,
    BaseError::Conflict => BaseError::Conflict,
    BaseError::LimitExceeded(msg) => BaseError::LimitExceeded(msg),
    BaseError::UndefinedTable(msg) => BaseError::UndefinedTable(msg),
    BaseError::DuplicateTable(msg) => BaseError::DuplicateTable(msg),
    BaseError::KeyRange(msg) => BaseError::KeyRange(msg),
    BaseError::Scope(msg) => BaseError::Scope(msg),
    BaseError::Tso(msg) => BaseError::Tso(msg),
    BaseError::DatumType => BaseError::DatumType,
    BaseError::Batch(msg) => BaseError::Batch(msg),
    BaseError::Protocol(msg) => BaseError::Protocol(msg),
    BaseError::Codec(msg) => BaseError::Codec(msg),
    BaseError::Catalog(msg) => BaseError::Catalog(msg),
    BaseError::Sql(msg) => BaseError::Sql(msg),
    BaseError::Auth => BaseError::Auth,
    BaseError::Timeout(kind) => BaseError::Timeout(*kind),
    BaseError::Canceled => BaseError::Canceled,
    BaseError::Internal(msg) => BaseError::Internal(msg),
    BaseError::FailedTxn => BaseError::FailedTxn,
    BaseError::Deadlock => BaseError::Deadlock,
    BaseError::Unsupported(msg) => BaseError::Unsupported(msg),
    BaseError::ActiveTxn => BaseError::ActiveTxn,
    BaseError::Io(inner) => BaseError::Io(io::Error::new(inner.kind(), "pd tso batch io failure")),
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

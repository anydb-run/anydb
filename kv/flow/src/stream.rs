//! Typed, deadline-aware wrappers over the `hio` single-core channels and a
//! bounded-concurrency fan-out runner.
//!
//! No ring buffer and no waker list lives here: buffering, backpressure and
//! wakeups come from [`hio::sync::mpsc`], one-shot replies from
//! [`hio::sync::oneshot`], cancellation from [`hio::sync::AbortToken`] and
//! orderly drain from [`hio::sync::Gate`].

use core::future::Future;
use std::{mem, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use hio::{
  Either, JoinHandle,
  sync::{
    AbortToken, Gate,
    mpsc::{self, Receiver, Sender},
    oneshot,
  },
  time::timeout_at,
};

use crate::{
  error::FlowError,
  retry::{budget_timeout_kind, precheck},
  window::AdaptiveWindow,
};

/// Waits for `fut` under `budget` and races it against cooperative abort.
pub(crate) async fn drive<F: Future>(
  fut: F,
  budget: TimeoutBudget,
  now: Instant,
  abort: Option<&AbortToken>,
) -> Result<F::Output, FlowError> {
  precheck(budget, now, abort)?;
  match budget.effective_deadline() {
    Some(deadline) => {
      let timed = timeout_at(deadline, fut);
      match abort {
        Some(token) => match hio::select(timed, token.aborted()).await {
          Either::Left(Ok(out)) => Ok(out),
          Either::Left(Err(_)) => Err(FlowError::Timeout(budget_timeout_kind(budget))),
          Either::Right(()) => Err(FlowError::Canceled),
        },
        None => timed
          .await
          .map_err(|_| FlowError::Timeout(budget_timeout_kind(budget))),
      }
    }
    None => match abort {
      Some(token) => match hio::select(fut, token.aborted()).await {
        Either::Left(out) => Ok(out),
        Either::Right(()) => Err(FlowError::Canceled),
      },
      None => Ok(fut.await),
    },
  }
}

/// Producer half of a bounded flow channel.
pub struct FlowTx<T> {
  tx: Sender<T>,
}

impl<T> FlowTx<T> {
  /// Sends `val`, waiting for a free slot while the receiver keeps up.
  ///
  /// The wait respects `budget` and `abort`; a closed receiver reports
  /// [`FlowError::Closed`].
  pub async fn send_budget(
    &self,
    val: T,
    budget: TimeoutBudget,
    now: Instant,
    abort: Option<&AbortToken>,
  ) -> Result<(), FlowError> {
    match drive(self.tx.send(val), budget, now, abort).await? {
      Ok(()) => Ok(()),
      Err(_closed) => Err(FlowError::Closed),
    }
  }

  /// Whether the receiver has closed.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.tx.is_closed()
  }
}

impl<T> Clone for FlowTx<T> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      tx: self.tx.clone(),
    }
  }
}

/// Consumer half of a bounded flow channel.
pub struct FlowRx<T> {
  rx: Receiver<T>,
}

impl<T> FlowRx<T> {
  /// Receives the next value under `budget` and `abort`.
  ///
  /// A drained and closed channel reports [`FlowError::Closed`].
  pub async fn recv_budget(
    &mut self,
    budget: TimeoutBudget,
    now: Instant,
    abort: Option<&AbortToken>,
  ) -> Result<T, FlowError> {
    match drive(self.rx.recv(), budget, now, abort).await? {
      Some(val) => Ok(val),
      None => Err(FlowError::Closed),
    }
  }

  /// Closes the channel, waking every blocked sender.
  #[inline]
  pub fn close(&mut self) {
    self.rx.close();
  }
}

/// Creates a bounded flow channel with room for `cap` values.
///
/// # Panics
///
/// Panics when `cap` is zero, because a channel needs at least one slot.
#[inline]
pub fn flow_channel<T>(cap: usize) -> (FlowTx<T>, FlowRx<T>) {
  let (tx, rx) = mpsc::channel(cap);
  (FlowTx { tx }, FlowRx { rx })
}

/// Single-value reply slot with deadline and abort support.
pub struct Oneshot<T> {
  rx: oneshot::Receiver<T>,
}

/// Creates a one-shot reply pair.
#[inline]
pub fn oneshot_pair<T>() -> (oneshot::Sender<T>, Oneshot<T>) {
  let (tx, rx) = oneshot::channel();
  (tx, Oneshot { rx })
}

impl<T> Oneshot<T> {
  /// Waits for the single reply under `budget` and `abort`.
  pub async fn recv_budget(
    &mut self,
    budget: TimeoutBudget,
    now: Instant,
    abort: Option<&AbortToken>,
  ) -> Result<T, FlowError> {
    match drive(&mut self.rx, budget, now, abort).await? {
      Ok(val) => Ok(val),
      Err(_closed) => Err(FlowError::Closed),
    }
  }
}

/// Cancels every still-running worker if the runner is dropped early.
///
/// Dropping a [`hio::JoinHandle`] only detaches its task, so an abandoned
/// fan-out would leave workers running and holding window permits. The guard
/// hands the handles back through [`Self::take`] once the normal path is about
/// to drain them, and cancels them from `Drop` otherwise.
struct HandleGuard<T> {
  handle_li: Vec<JoinHandle<Result<T, FlowError>>>,
}

impl<T> HandleGuard<T> {
  #[inline]
  fn new(handle_li: Vec<JoinHandle<Result<T, FlowError>>>) -> Self {
    Self { handle_li }
  }

  /// Removes every handle so the caller can await them without a second cancel.
  #[inline]
  fn take(&mut self) -> Vec<JoinHandle<Result<T, FlowError>>> {
    mem::take(&mut self.handle_li)
  }
}

impl<T> Drop for HandleGuard<T> {
  fn drop(&mut self) {
    for handle in &self.handle_li {
      handle.cancel();
    }
  }
}

/// Runs `worker` over every job with concurrency bounded by `window`.
///
/// Each job takes one [`AdaptiveWindow`] permit, so at most `window.limit()`
/// workers run at once. The returned results keep job order; a failed permit
/// acquisition, a worker error or a cancelled task becomes an `Err` entry.
/// A [`Gate`] opened before the first spawn and closed afterwards makes the
/// runner wait until every worker has drained.
///
/// Dropping the returned future before completion cancels every worker through
/// [`HandleGuard`], so abandoned permits return to the window instead of being
/// held by detached tasks.
pub async fn bounded_fanout<I, F, Fut, T>(
  window: Rc<AdaptiveWindow>,
  job_li: Vec<I>,
  budget: TimeoutBudget,
  abort: &AbortToken,
  worker: F,
) -> Vec<Result<T, FlowError>>
where
  I: 'static,
  F: Fn(I) -> Fut + 'static,
  Fut: Future<Output = Result<T, FlowError>> + 'static,
  T: 'static,
{
  let gate = Rc::new(Gate::new());
  let worker = Rc::new(worker);
  let token = abort.clone();
  let mut handle_li = Vec::with_capacity(job_li.len());
  for job in job_li {
    let guard = gate.enter_owned().ok();
    let win = Rc::clone(&window);
    let worker = Rc::clone(&worker);
    let token = token.clone();
    let handle = hio::spawn_local(async move {
      let _guard = guard;
      let permit = win
        .acquire_permit(budget, Instant::now(), Some(&token))
        .await;
      match permit {
        Ok(permit) => {
          let out = (*worker)(job).await;
          drop(permit);
          out
        }
        Err(err) => Err(err),
      }
    });
    handle_li.push(handle);
  }
  let mut hand = HandleGuard::new(handle_li);
  gate.close().await;
  let handle_li = hand.take();
  let mut out_li = Vec::with_capacity(handle_li.len());
  for handle in handle_li {
    match handle.await {
      Ok(out) => out_li.push(out),
      Err(_closed) => out_li.push(Err(FlowError::Closed)),
    }
  }
  out_li
}

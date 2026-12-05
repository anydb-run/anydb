//! Deadline-aware combinators and a bounded-concurrency fan-out runner.
//!
//! No ring buffer and no waker list lives here: deadlines come from
//! [`hio::time::timeout_at`], cancellation from [`hio::sync::AbortToken`] and
//! orderly drain from [`hio::sync::Gate`].

use core::future::Future;
use std::{cell::RefCell, collections::VecDeque, mem, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use hio::{
  Either, JoinHandle,
  rt::tuning::SchedGroup,
  sync::{AbortToken, Gate},
  time::timeout_at,
  try_spawn_local_in,
};

use crate::{
  error::FlowError,
  retry::{budget_timeout_kind, precheck},
  window::AdaptiveWindow,
};

/// Waits for `fut` under `budget` and races it against cooperative abort.
pub async fn with_budget<F: Future>(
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

/// Cancels every still-running worker if the runner is dropped early.
///
/// Dropping a [`hio::JoinHandle`] only detaches its task, so an abandoned
/// fan-out would leave workers running and holding window permits. The guard
/// hands the handles back through [`Self::take`] once the normal path is about
/// to drain them, and cancels them from `Drop` otherwise.
struct HandleGuard<T> {
  handle_li: Vec<JoinHandle<T>>,
}

impl<T> HandleGuard<T> {
  #[inline]
  fn new(handle_li: Vec<JoinHandle<T>>) -> Self {
    Self { handle_li }
  }

  /// Removes every handle so the caller can await them without a second cancel.
  #[inline]
  fn take(&mut self) -> Vec<JoinHandle<T>> {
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

/// Failure reported for a job whose worker never stored a result.
fn fallback_error(budget: TimeoutBudget, abort: &AbortToken) -> FlowError {
  if abort.is_aborted() {
    return FlowError::Canceled;
  }
  match budget.expired_kind(Instant::now()) {
    Some(kind) => FlowError::Timeout(kind),
    None => FlowError::Closed,
  }
}

/// Fills the result vector of a run rejected before any worker started.
fn reject_all<T>(
  cnt: usize,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Vec<Result<T, FlowError>> {
  let mut out_li = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    out_li.push(Err(fallback_error(budget, abort)));
  }
  out_li
}

/// Runs `worker` over every job with concurrency bounded by `window`.
///
/// A fixed pool of at most `window.limit()` workers consumes one shared job
/// cursor, so the task count stays `O(cwnd)` instead of `O(N)` even when a
/// partition fan-out carries thousands of jobs. Every worker execution is
/// raced against the budget and the abort token, and the [`HandleGuard`]
/// cancels the pool when the returned future is dropped.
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
  let cnt = job_li.len();
  if cnt == 0 {
    return Vec::new();
  }
  if let Err(err) = precheck(budget, Instant::now(), Some(abort)) {
    let _ = err;
    return reject_all(cnt, budget, abort);
  }
  let gate = Rc::new(Gate::new());
  let worker = Rc::new(worker);
  let token = abort.clone();
  let cursor = Rc::new(RefCell::new(
    job_li
      .into_iter()
      .enumerate()
      .collect::<VecDeque<(usize, I)>>(),
  ));
  let out_li = Rc::new(RefCell::new(
    (0..cnt)
      .map(|_| None)
      .collect::<Vec<Option<Result<T, FlowError>>>>(),
  ));
  let pool_cnt = window.limit().max(1).min(cnt);
  let mut handle_li = Vec::with_capacity(pool_cnt);
  for _ in 0..pool_cnt {
    let guard = gate.enter_owned().ok();
    let win = Rc::clone(&window);
    let worker = Rc::clone(&worker);
    let token = token.clone();
    let cursor = Rc::clone(&cursor);
    let out_li = Rc::clone(&out_li);
    let Ok(handle) = try_spawn_local_in(SchedGroup::DEFAULT, async move {
      let _guard = guard;
      loop {
        let Some((idx, job)) = cursor.borrow_mut().pop_front() else {
          break;
        };
        let out = match win
          .acquire_permit(budget, Instant::now(), Some(&token))
          .await
        {
          Ok(permit) => {
            let out = with_budget((*worker)(job), budget, Instant::now(), Some(&token)).await;
            drop(permit);
            match out {
              Ok(res) => res,
              Err(err) => Err(err),
            }
          }
          Err(err) => Err(err),
        };
        out_li.borrow_mut()[idx] = Some(out);
      }
    }) else {
      break;
    };
    handle_li.push(handle);
  }
  let mut hand = HandleGuard::new(handle_li);
  gate.close().await;
  let handle_li = hand.take();
  for handle in handle_li {
    let _ = handle.await;
  }
  let mut out = out_li.borrow_mut();
  out
    .drain(..)
    .map(|opt| opt.unwrap_or_else(|| Err(fallback_error(budget, abort))))
    .collect()
}

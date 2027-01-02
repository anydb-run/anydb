//! Future of one job submitted to [`OffloadPool`].

use core::{
  marker::PhantomData,
  mem::replace,
  pin::Pin,
  task::{Context, Poll},
};
use std::{future::Future, io, rc::Rc};

use hio_trait::{IoError, IoResult, RemoteWake};

use super::{JobRun, OffloadPool, OffloadQuota, TXT_RESULT_MISMATCH, TXT_WORKER_STOPPED};

/// Progress of one [`OffloadFuture`].
enum OffloadFutureState<O> {
  /// The job waits for an admission permit and has not reached the worker.
  Wait { owner: O, run: JobRun },
  /// Job posted into slot `id`; the future holds the payload until completion.
  Posted { owner: O, id: usize },
  /// Posting the job failed up front; the first poll hands the error and payload back.
  PostErr { owner: O, err: IoError },
  /// Resolved; the future must not be polled again.
  Done,
}

/// Future of one offload job.
///
/// The payload travels with the future and, when the future is dropped before
/// the completion, with the orphan entry that the loop releases afterwards, so
/// a handle or buffer the job needs stays alive across a cancellation.
#[must_use = "dropping the future leaves the job running to completion"]
pub(super) struct OffloadFuture<W: RemoteWake + Clone + Send + 'static, T: 'static, O: 'static> {
  /// Worker pool the permit and the slot belong to.
  offload: Rc<OffloadPool<W>>,
  /// Budget the job is admitted under.
  quota: OffloadQuota,
  /// Queue entry of the pending admission, when the future waits for a permit.
  waiter: Option<u64>,
  /// State-machine progress and caller payload.
  state: OffloadFutureState<O>,
  /// Result type rebuilt from the type-erased outcome.
  _result: PhantomData<fn() -> T>,
}

impl<W: RemoteWake + Clone + Send + 'static, T: 'static, O: 'static> OffloadFuture<W, T, O> {
  /// Wraps one submission that still waits for its admission permit.
  #[inline]
  pub(super) fn new(
    offload: &Rc<OffloadPool<W>>,
    quota: OffloadQuota,
    owner: O,
    run: JobRun,
  ) -> Self {
    Self {
      offload: Rc::clone(offload),
      quota,
      waiter: None,
      state: OffloadFutureState::Wait { owner, run },
      _result: PhantomData,
    }
  }

  /// Wraps one job that already holds its permit and was posted as `posted`.
  #[cfg(feature = "test-support")]
  pub(super) fn posted(
    offload: &Rc<OffloadPool<W>>,
    quota: OffloadQuota,
    owner: O,
    posted: Result<usize, IoError>,
  ) -> Self {
    let state = match posted {
      Ok(id) => OffloadFutureState::Posted { owner, id },
      Err(err) => OffloadFutureState::PostErr { owner, err },
    };
    Self {
      offload: Rc::clone(offload),
      quota,
      waiter: None,
      state,
      _result: PhantomData,
    }
  }
}

// The future never pins its payload, so the whole value may move even after it
// was pinned.
impl<W: RemoteWake + Clone + Send + 'static, T: 'static, O: 'static> Unpin
  for OffloadFuture<W, T, O>
{
}

impl<W: RemoteWake + Clone + Send + 'static, T: 'static, O: 'static> Future
  for OffloadFuture<W, T, O>
{
  type Output = (IoResult<T>, O);

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    loop {
      match replace(&mut this.state, OffloadFutureState::Done) {
        OffloadFutureState::Wait { owner, run } => {
          let (admitted, displaced) =
            this
              .offload
              .state
              .borrow_mut()
              .admit(this.quota, &mut this.waiter, cx.waker());
          // The replaced waker is user code, so it leaves the state borrow first.
          drop(displaced);
          if !admitted {
            this.state = OffloadFutureState::Wait { owner, run };
            return Poll::Pending;
          }
          this.state = match this.offload.post(this.quota, run) {
            Ok(id) => OffloadFutureState::Posted { owner, id },
            Err(err) => OffloadFutureState::PostErr { owner, err },
          };
        }
        OffloadFutureState::PostErr { owner, err } => return Poll::Ready((Err(err), owner)),
        OffloadFutureState::Posted { owner, id } => {
          let (outcome, displaced, notify) = {
            let mut state = this.offload.state.borrow_mut();
            match state.take_outcome(id) {
              (Some(outcome), notify) => (Some(outcome), None, notify),
              (None, _) if state.is_live(id) => (None, state.park_waker(id, cx.waker()), None),
              (None, _) => (
                Some(Err(IoError::from(io::Error::other(TXT_WORKER_STOPPED)))),
                None,
                None,
              ),
            }
          };
          // The replaced waker and the woken submitter are user code, so both
          // leave the state borrow first.
          drop(displaced);
          if let Some(waker) = notify {
            waker.wake();
          }
          let Some(outcome) = outcome else {
            this.state = OffloadFutureState::Posted { owner, id };
            return Poll::Pending;
          };
          let result = outcome.and_then(|value| {
            value
              .downcast::<T>()
              .map(|boxed| *boxed)
              .map_err(|_| IoError::from(io::Error::other(TXT_RESULT_MISMATCH)))
          });
          return Poll::Ready((result, owner));
        }
        // The result and owner payload were already returned on completion.
        OffloadFutureState::Done => return Poll::Pending,
      }
    }
  }
}

impl<W: RemoteWake + Clone + Send + 'static, T: 'static, O: 'static> Drop
  for OffloadFuture<W, T, O>
{
  fn drop(&mut self) {
    match replace(&mut self.state, OffloadFutureState::Done) {
      OffloadFutureState::Posted { owner, id } => {
        // One borrow settles the slot: a ready outcome releases it here, while a
        // job still on the worker parks the payload until its completion drain.
        let (arrived, displaced, notify) = self.offload.state.borrow_mut().abandon(id, owner);
        // All three leave the borrow before they are touched: a replaced waker,
        // a woken submitter and a ready outcome are user code and may re-enter
        // the driver.
        drop(displaced);
        if let Some(waker) = notify {
          waker.wake();
        }
        drop(arrived);
      }
      OffloadFutureState::Wait { owner, run } => {
        // The job never reached the worker, so its payload drops here and the
        // queue entry leaves with the reservation it may hold.
        let (removed, notify) = match self.waiter.take() {
          Some(id) => self.offload.state.borrow_mut().drop_waiter(self.quota, id),
          None => (None, None),
        };
        drop(removed);
        if let Some(waker) = notify {
          waker.wake();
        }
        drop(run);
        drop(owner);
      }
      OffloadFutureState::PostErr { .. } | OffloadFutureState::Done => {}
    }
  }
}

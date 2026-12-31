//! Join handle of one spawned task and helpers over its [`ExecResult`] output.
//!
//! The handle owns exactly one local reference, so dropping it never runs an
//! atomic operation. Polling it registers the caller waker on the task header;
//! the task wakes that waker once when it completes, panics or is cancelled.
//!
//! On the host the result keeps the familiar `std::io` error type, so a caller
//! can use `?` and still ask [`JoinResultExt`] what happened to a task that
//! produced no value; a bare build uses the allocation-free portable error.

use core::{
  future::Future,
  marker::PhantomData,
  pin::Pin,
  task::{Context, Poll},
};
#[cfg(feature = "std")]
use std::io;

#[cfg(not(feature = "std"))]
use hio_trait::IoError;

use crate::{
  error::{ExecError, exec_error_of},
  task::RawTask,
};

/// Result produced by a join handle.
///
/// The host keeps the familiar `std::io::Result`, so a caller can use `?` and
/// inspect the standard error type; a bare build uses the allocation-free
/// [`hio_trait::IoError`] that the rest of the crate already speaks.
#[cfg(feature = "std")]
pub type ExecResult<T> = io::Result<T>;

/// Bare counterpart of [`ExecResult`].
#[cfg(not(feature = "std"))]
pub type ExecResult<T> = hio_trait::IoResult<T>;

/// Owner-confined handle of one running or finished task.
///
/// The handle is `!Send + !Sync` because its reference count lives in a plain
/// `Cell` on the core that allocated the task. Awaiting it yields the output, a
/// cancellation error or a panic error.
pub struct JoinHandle<T> {
  /// Task handle, released as soon as the output is taken or the handle drops.
  raw: Option<RawTask>,
  /// Output type produced by the task.
  _out: PhantomData<T>,
}

impl<T> Unpin for JoinHandle<T> {}

impl<T> JoinHandle<T> {
  /// Wraps the join reference of a freshly allocated task.
  #[inline]
  pub(crate) fn new(raw: RawTask) -> Self {
    Self {
      raw: Some(raw),
      _out: PhantomData,
    }
  }

  /// Whether the task already completed, panicked or was cancelled.
  #[inline]
  pub fn is_finished(&self) -> bool {
    self.raw.as_ref().is_some_and(RawTask::is_done)
  }

  /// Requests cancellation of the task.
  ///
  /// A task that is currently running is only marked, so the cancel takes
  /// effect when it next returns to the scheduler.
  pub fn cancel(&self) {
    if let Some(raw) = &self.raw {
      raw.cancel();
    }
  }

  /// Releases the handle without waiting for the task.
  ///
  /// The task keeps running when nothing else needs its output, and its stage is
  /// dropped as soon as it finishes.
  pub fn detach(mut self) {
    drop(self.raw.take());
  }

  /// Cancels the task and releases the handle.
  pub fn abort(self) {
    self.cancel();
    self.detach();
  }
}

impl<T: 'static> Future for JoinHandle<T> {
  type Output = ExecResult<T>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let polled = match this.raw.as_ref() {
      Some(raw) => raw.poll_output::<T>(cx),
      None => return Poll::Ready(Err(ExecError::Closed.into())),
    };
    match polled {
      Poll::Ready(out) => {
        // The output is taken, so the join reference is released right here
        // instead of waiting for the handle to drop.
        this.raw = None;
        #[cfg(feature = "std")]
        let out = out.map_err(io::Error::from);
        #[cfg(not(feature = "std"))]
        let out = out.map_err(IoError::from);
        Poll::Ready(out)
      }
      Poll::Pending => Poll::Pending,
    }
  }
}

impl<T> Drop for JoinHandle<T> {
  fn drop(&mut self) {
    drop(self.raw.take());
  }
}

/// Questions a join result can answer without unwrapping it.
///
/// The methods work on the `std::io` error produced by [`JoinHandle`], which
/// carries the original [`ExecError`] as its inner source.
pub trait JoinResultExt<T> {
  /// Returns the executor error carried by the result, if any.
  fn exec_error(&self) -> Option<ExecError>;

  /// Whether the task was cancelled before producing an output.
  fn is_cancelled(&self) -> bool;

  /// Whether the task panicked while it was polled.
  fn is_panicked(&self) -> bool;

  /// Returns the output, `None` for a cancelled task and panics on any other
  /// error.
  ///
  /// This is the idiomatic replacement for the `resume_unwind` habit: a
  /// cancelled task is an expected shutdown path, while a panic is not.
  fn unwrap_or_cancel(self) -> Option<T>;
}

impl<T> JoinResultExt<T> for ExecResult<T> {
  fn exec_error(&self) -> Option<ExecError> {
    self.as_ref().err().and_then(exec_error_of)
  }

  fn is_cancelled(&self) -> bool {
    self.exec_error() == Some(ExecError::Cancelled)
  }

  fn is_panicked(&self) -> bool {
    self.exec_error() == Some(ExecError::Panicked)
  }

  #[track_caller]
  fn unwrap_or_cancel(self) -> Option<T> {
    match self {
      Ok(val) => Some(val),
      Err(err) if exec_error_of(&err) == Some(ExecError::Cancelled) => None,
      Err(err) => panic!("{err}"),
    }
  }
}

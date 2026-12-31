//! Unified benchmark contract shared by every hio component and competitor.
//!
//! Every measurable entry ends up as one [`SyncCase`]: the trait carries the
//! implementation name that becomes part of the result row identity, a `prep`
//! hook that resets long-lived state before a timed batch, and a `run` method
//! that executes a whole batch and reports the secondary work amount beside
//! the iteration count.
//!
//! [`Drive`] abstracts one async runtime for scenarios written once and
//! instantiated on every adapter. The helpers are associated functions on
//! purpose: a scenario body then only captures its integer parameters, stays
//! `'static`, and can be moved into a real task of the driving runtime, which
//! is what keeps `yield` and waker semantics honest on every implementation.

use std::{
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::{Context, Poll},
};

use crate::ProfileMeta;

/// Unit of the secondary work amount one case reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Work {
  /// Plain operations per second.
  Op,
  /// Bytes moved, reported as a throughput figure.
  Byte,
  /// Messages exchanged, reported as a throughput figure.
  Msg,
}

impl Work {
  /// Lower-case tag written into the result row.
  #[inline]
  pub const fn tag(self) -> &'static str {
    match self {
      Self::Op => "op",
      Self::Byte => "byte",
      Self::Msg => "msg",
    }
  }
}

/// Synchronous case measured by wall time alone.
///
/// `NAME` names the implementation, not the scenario: the result row identity
/// is `<scene>/<NAME>`, so one scenario file registers one case per library.
pub trait SyncCase {
  /// Implementation name stamped into the result row.
  const NAME: &'static str;

  /// Resets long-lived state before a timed batch.
  fn prep(&mut self) {}

  /// Runs `iter` rounds and returns the secondary work amount.
  fn run(&mut self, iter: u64) -> u64;

  /// Effective hardware profile of the runtime this case built, if it has one.
  ///
  /// The registry stamps the summary into the row meta, so a row measured on
  /// an explicit preset or NAPI runtime never groups with the defaults.
  fn profile_meta(&self) -> Option<ProfileMeta> {
    None
  }
}

/// One async runtime adapter for scenarios written once and run everywhere.
///
/// The helpers are associated functions valid only while `drive` polls the
/// scenario body, because they reach the runtime through thread-local context
/// exactly like the native entry points of that runtime do.
pub trait Drive: 'static {
  /// Implementation name stamped into the result row.
  const NAME: &'static str;

  /// Whether sleep based scenes finish on a virtual clock instead of wall
  /// time; adapters without that capability skip those scenes.
  const VIRTUAL_SLEEP: bool = false;

  /// Whether a sleep future tolerates one no-op waker poll before being
  /// dropped; monoio aborts on that path, so its arm-and-cancel scene is
  /// not registered.
  const TIMER_ARM_SAFE: bool = true;

  /// Whether a self-wake actually crosses the scheduler.
  ///
  /// monoio's `block_on` latches the wake in an internal flag and re-polls
  /// the root future without a scheduler round trip, so the yield scene
  /// degenerates into a no-op loop there and is not registered.
  const YIELD_ROUNDTRIP: bool = true;

  /// Drives one `'static` scenario body to completion on this runtime.
  fn drive<F: Future + 'static>(&mut self, fut: F) -> F::Output;

  /// Sleeps for `ns` nanoseconds on the clock of this runtime.
  fn sleep(ns: u64) -> impl Future<Output = ()>;

  /// Spawns one detached task and returns a future for its completion.
  fn spawn(fut: impl Future<Output = ()> + 'static) -> impl Future<Output = ()> + 'static;

  /// Spawns one `Send` task on the runtime worker pool.
  ///
  /// Adapters that own a work-stealing pool override this so the spawned body
  /// really runs on another worker; the default keeps the task on the local
  /// executor, which is the only option of a thread-per-core adapter.
  fn spawn_worker(
    fut: impl Future<Output = ()> + Send + 'static,
  ) -> impl Future<Output = ()> + 'static {
    Self::spawn(fut)
  }

  /// Yields the current task back to the scheduler exactly once.
  fn yield_once() -> impl Future<Output = ()>;

  /// Arms a timer for `ns` and drops it once `fut` is ready.
  ///
  /// The default body polls `fut` first, so an already ready body never
  /// touches the timer wheel; an adapter that overrides it exercises its
  /// native timeout combinator instead.
  fn timeout<F: Future>(ns: u64, fut: F) -> impl Future<Output = Option<F::Output>> {
    async move {
      let mut fut = pin!(fut);
      let mut timer = pin!(Self::sleep(ns));
      poll_fn(|cx| {
        if let Poll::Ready(out) = fut.as_mut().poll(cx) {
          return Poll::Ready(Some(out));
        }
        timer.as_mut().poll(cx).map(|()| None)
      })
      .await
    }
  }
}

/// Adapter that finishes when the wrapped join future does, discarding its
/// result: every [`Drive::spawn`] returns one, so the scenario only observes
/// the completion.
pub struct JoinDrop<F> {
  /// Join future of the spawned task.
  pub join: F,
}

impl<F: Future> Future for JoinDrop<F> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    // SAFETY: the field projection stays inside the pinned outer value, and
    // the inner future is never moved out of it.
    let join = unsafe { self.map_unchecked_mut(|this| &mut this.join) };
    join.poll(cx).map(|_| ())
  }
}

/// Generic [`Drive::yield_once`]: ready on the second poll.
///
/// The first poll reschedules the task and the second one finishes, which is
/// one scheduler round trip on every runtime. Adapters without a native
/// yield return this type directly.
pub struct YieldOnce {
  /// Whether the rescheduling poll already happened.
  pub passed: bool,
}

impl Future for YieldOnce {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.passed {
      return Poll::Ready(());
    }
    self.passed = true;
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}

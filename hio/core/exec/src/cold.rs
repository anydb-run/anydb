//! Cold-path future placement helpers.
//!
//! Deeply nested executor futures grow the poll stack even though most of them
//! are rarely polled. Boxing such a future moves it to the heap and keeps the
//! hot poll path shallow. In release builds that indirection costs more than the
//! stack it saves, so [`cold_stack`] only boxes while `debug_assertions` is on:
//! debug builds keep the stack-overflow protection that makes tests reliable,
//! release builds poll the future in place.

use alloc::boxed::Box;
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

/// Future wrapper that boxes its inner future only in debug builds.
#[derive(Debug)]
#[must_use = "a cold-stack wrapper does nothing unless polled"]
pub struct ColdStack<F> {
  #[cfg(debug_assertions)]
  inner: Pin<Box<F>>,
  #[cfg(not(debug_assertions))]
  inner: F,
}

/// Moves a cold future off the poll stack in debug builds.
///
/// The returned wrapper implements [`Future`] with the same output, so a caller
/// replaces `Box::pin(async { ... })` with `cold_stack(async { ... })` and keeps
/// the value in place in release builds.
#[cfg_attr(debug_assertions, inline(never))]
#[cfg_attr(not(debug_assertions), inline)]
pub fn cold_stack<F: Future>(fut: F) -> ColdStack<F> {
  ColdStack {
    #[cfg(debug_assertions)]
    inner: Box::pin(fut),
    #[cfg(not(debug_assertions))]
    inner: fut,
  }
}

/// Builds and boxes one lazily created future outside the caller's async frame.
///
/// A debug-profile `async` body reserves stack for every future temporary it
/// creates directly. Routing the construction through this non-inlined helper
/// moves that reservation into a transient frame, keeping poll frames within
/// the default 2 MiB thread stack.
#[inline(never)]
pub fn cold_pin<'a, F, Fut>(make: F) -> Pin<Box<Fut>>
where
  F: FnOnce() -> Fut + 'a,
  Fut: Future + 'a,
{
  Box::pin(make())
}

/// Builds and boxes one lazily created future only in debug builds.
///
/// Debug builds route construction and storage through a non-inlined heap box so
/// large async branches cannot blow the default 2 MiB thread stack, while
/// release and perf builds inline and poll [`ColdStack`] in place with zero
/// heap allocation or indirect dispatch.
#[cfg_attr(debug_assertions, inline(never))]
#[cfg_attr(not(debug_assertions), inline)]
pub fn debug_cold_pin<F, Fut>(make: F) -> ColdStack<Fut>
where
  F: FnOnce() -> Fut,
  Fut: Future,
{
  ColdStack {
    #[cfg(debug_assertions)]
    inner: Box::pin(make()),
    #[cfg(not(debug_assertions))]
    inner: make(),
  }
}

impl<F: Future> Future for ColdStack<F> {
  type Output = F::Output;

  #[cfg_attr(not(debug_assertions), inline)]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    #[cfg(debug_assertions)]
    {
      self.get_mut().inner.as_mut().poll(cx)
    }
    #[cfg(not(debug_assertions))]
    {
      // SAFETY: `ColdStack` only exposes this one field through `Pin`, and
      // `map_unchecked_mut` never moves it out, so the inner future stays
      // pinned for as long as the wrapper is.
      unsafe { self.map_unchecked_mut(|this| &mut this.inner) }.poll(cx)
    }
  }
}

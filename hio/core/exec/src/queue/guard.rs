#[cfg(feature = "std")]
use std::time::Instant;

use super::{
  ctx::{advance_inner_time, pop_enter, push_enter},
  sched::fresh_now_ns,
  *,
};

impl<'a> CoreGuard<'a> {
  /// Registers one entry of `inner`.
  pub(super) fn new(inner: NonNull<CoreInner>) -> Self {
    Self {
      guard_id: push_enter(inner),
      _marker: PhantomData,
    }
  }
}

impl Drop for CoreGuard<'_> {
  fn drop(&mut self) {
    pop_enter(self.guard_id);
  }
}

/// Unlinks `hdr` from the active task list of its owner context.
///
/// The call does nothing for a task that was never linked, which is every task
/// driven by a scheduler that does not belong to a [`CoreContext`]. The fast
/// path reaches the list through the entered context; the fallback reaches it
/// through the thread-local context map, so a task or waker that outlives its
/// guard can still unlink itself.
#[inline]
pub(crate) fn unlink_active_task(hdr: NonNull<TaskHdr>) {
  if state_get(hdr) & STATE_ACTIVE_LINKED == 0 {
    return;
  }
  state_and(hdr, !STATE_ACTIVE_LINKED);
  let ctx_id = ctx_id_of(hdr);
  if ctx_id == 0 {
    // Zero is the degraded identifier produced while the thread-local state is
    // being torn down (`CoreContext::with_now_and_tick_ns` falls back to it), so
    // no registry on this thread can resolve the owner any more. Leaving the
    // node linked is safe only because cells are released after the active
    // table is fully popped: a context drop drains the whole list while holding
    // one temporary reference per node (`drain_active_and_timer`) and releases
    // the popped cells afterwards, so the release path never frees a linked
    // node.
    return;
  }
  // The task normally belongs to the context entered right now, so the common
  // path compares one identifier and removes the node. Only a wake from an
  // outer or other context pays for the registry walk.
  if let Some(ptr) = current_ctx() {
    // SAFETY: every cached pointer addresses a live context block.
    let inner = unsafe { ptr.as_ref() };
    if inner.ctx_id == ctx_id {
      // SAFETY: the node is embedded in the pinned task and linked in this
      // list, so removing it only rewires live raw pointers.
      unsafe { inner.active_li.borrow_mut().remove(hdr) };
      return;
    }
  }
  unlink_active_task_slow(hdr, ctx_id);
}

/// Unlinks `hdr` through the thread-local context registry.
///
/// Kept out of line: a task that outlives its entry guard is the rare case.
#[cold]
#[inline(never)]
fn unlink_active_task_slow(hdr: NonNull<TaskHdr>, ctx_id: u32) {
  let Some(ptr) = lookup_ctx(ctx_id) else {
    return;
  };
  // SAFETY: the identifier lookup found a live context on this thread.
  let inner = unsafe { ptr.as_ref() };
  // SAFETY: the node is embedded in the pinned task and linked in this list, so
  // removing it only rewires live raw pointers.
  unsafe { inner.active_li.borrow_mut().remove(hdr) };
}

/// Resolves a context identifier registered on this thread.
pub(crate) fn lookup_ctx(ctx_id: u32) -> Option<NonNull<CoreInner>> {
  tls::with_state(|state| {
    state
      .core_map()
      .borrow()
      .iter()
      .find(|(id, _)| *id == ctx_id)
      .map(|&(_, ptr)| ptr)
  })
  .flatten()
}

/// Innermost context entered on this thread, if any.
#[inline]
pub(crate) fn current_ctx() -> Option<NonNull<CoreInner>> {
  tls::with_state(|state| state.core_ctx().get()).flatten()
}

#[inline]
pub(crate) fn try_current_ctx_cached_now_ns() -> Option<u64> {
  let ptr = current_ctx()?;
  // SAFETY: an entered context block stays live for the duration of this call.
  Some(unsafe { ptr.as_ref() }.cached_now_ns.get())
}

#[inline]
pub(crate) fn try_current_ctx_now_ns() -> Option<u64> {
  let ptr = current_ctx()?;
  // SAFETY: an entered context block stays live for the duration of this call.
  Some(fresh_now_ns(unsafe { ptr.as_ref() }))
}

/// Advances the entered context's timer wheel and cached monotonic reading to `now_ns`.
#[inline]
pub(crate) fn advance_current_time(now_ns: u64) {
  if let Some(ptr) = current_ctx() {
    // SAFETY: an entered context block stays live for the duration of this call.
    let _ = advance_inner_time(unsafe { ptr.as_ref() }, now_ns);
  }
}

/// Host instant anchor installed on the entered context, if any.
#[cfg(feature = "std")]
#[inline]
pub(crate) fn try_current_ctx_clock_anchor() -> Option<(Instant, u64)> {
  let ptr = current_ctx()?;
  // SAFETY: an entered context block stays live for the duration of this call.
  unsafe { ptr.as_ref() }.clock_anchor.get()
}

/// Clock reading of the entered context.
///
/// # Panics
///
/// Panics when no context is entered, which is a programming error for a timer
/// primitive that needs a wheel.
pub(crate) fn current_ctx_now_ns() -> u64 {
  let Some(now_ns) = try_current_ctx_now_ns() else {
    panic!("{}", ExecError::NoExecutor);
  };
  now_ns
}

/// Cached Unix epoch wall clock in microseconds for the entered context, if any.
#[cfg(feature = "std")]
#[inline]
pub(crate) fn try_current_ctx_wall_clock_us() -> Option<u64> {
  let ptr = current_ctx()?;
  // SAFETY: an entered context block stays live for the duration of this call.
  Some(ctx::wall_clock_us_inner(unsafe { ptr.as_ref() }))
}

/// Cached Unix epoch wall clock in microseconds for the entered context.
#[cfg(feature = "std")]
#[track_caller]
pub(crate) fn current_ctx_wall_clock_us() -> u64 {
  let Some(us) = try_current_ctx_wall_clock_us() else {
    panic!("{}", ExecError::NoExecutor);
  };
  us
}

/// Anchors the cached wall clock of the entered context to `epoch_us`.
#[cfg(feature = "std")]
#[inline]
pub(crate) fn set_current_ctx_wall_clock_us(epoch_us: u64) -> Option<()> {
  let ptr = current_ctx()?;
  // SAFETY: an entered context block stays live for the duration of this call.
  ctx::set_wall_clock_us_inner(unsafe { ptr.as_ref() }, epoch_us);
  Some(())
}

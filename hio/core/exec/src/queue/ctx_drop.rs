use super::{ctx::sync_top, *};

impl CoreContext {
  /// Cancels every live task and drains every queued entry.
  ///
  /// New queue entries are rejected for the duration of the drain, so a wake-up
  /// raised by a destructor cannot revive a task that is being shut down. Every
  /// borrow is released before a task is dropped or completed, so a re-entrant
  /// destructor never panics on a borrowed `RefCell`.
  pub fn shutdown_active(&self) {
    let inner = self.inner();
    let prev = inner.shutting_down.replace(true);
    let _restore = RestoreShutdown {
      cell: &inner.shutting_down,
      prev,
    };
    let mut pending = Vec::new();
    loop {
      take_active(inner, &mut pending);

      while let Some(hdr) = inner.pop_any() {
        release_queue_ref(hdr);
      }

      self.drain_remote_entered();

      if pending.is_empty()
        && inner.ready.borrow().is_empty()
        && inner.non_default_mask.get() == 0
        && inner.active_li.borrow().is_empty()
        && !inner.wake_sink.has_pending()
      {
        return;
      }

      // Cancel the tasks unlinked above. Their destructors may wake or spawn
      // further work, which the next round drains and cancels.
      cancel_pending(&mut pending);
    }
  }
}

/// Unlinks every active task of `inner` into `pending`.
///
/// Each node leaves the list before any queue reference is released: a released
/// reference may free its task, and a freed node must never stay reachable from
/// the list. The temporary reference keeps each task alive even when a later
/// drain releases its queue reference, and it does not depend on the thread-local
/// context map, which a thread-exit destructor may already have torn down.
fn take_active(inner: &CoreInner, pending: &mut Vec<NonNull<TaskHdr>>) {
  while let Some(hdr) = { inner.active_li.borrow_mut().pop_front() } {
    state_and(hdr, !STATE_ACTIVE_LINKED);
    local_inc(hdr);
    pending.push(hdr);
  }
}

/// Cancels every task [`take_active`] unlinked and releases its temporary reference.
fn cancel_pending(pending: &mut Vec<NonNull<TaskHdr>>) {
  for hdr in pending.drain(..) {
    let vtable = vtable_of(hdr);
    // SAFETY: the caller holds one temporary reference to `hdr`, so the cell is
    // live even when a waker drop already released its last queue reference.
    unsafe { (vtable.cancel_immediate)(hdr) };
    local_dec(hdr);
  }
}

/// Restores the `shutting_down` flag when an explicit shutdown drain finishes.
struct RestoreShutdown<'a> {
  /// Flag cell of the drained context.
  cell: &'a Cell<bool>,
  /// Value the flag held before the drain.
  prev: bool,
}

impl Drop for RestoreShutdown<'_> {
  fn drop(&mut self) {
    self.cell.set(self.prev);
  }
}

impl Drop for CoreContext {
  fn drop(&mut self) {
    let inner = self.inner();
    let ptr = self.inner_ptr();
    // Block every new queue entry before draining what is left.
    inner.shutting_down.set(true);
    // Leave the entry stack before any destructor runs, so even a forgotten
    // guard cannot hand a dying context to `current_ctx` during the teardown.
    let _ = tls::with_state(|state| {
      state.entry_stack().borrow_mut().retain(|&(_, p)| p != ptr);
      sync_top(state);
    });
    // Release every reclaim hook, unlink the tasks, then unlink the timers a
    // surviving `Sleep` may still own. The leftover wakers drop after the wheel
    // borrow ended, so their destructors may re-enter this context.
    inner.reclaim.clear();
    inner.park_wake_li.clear();
    drain_active_and_timer(inner);
    self.shutdown_active();
    // Joining the workers here guarantees that every completion they raise has
    // reached the inbox before the final sweep, so no remote thread outlives the
    // sink that would have to receive its ticket.
    #[cfg(feature = "std")]
    if let Some(pool) = inner.blocking.get() {
      pool.shutdown_in_drop();
    }
    // A waker or hook destructor above may have spawned work or armed a timer,
    // so sweep once more.
    inner.reclaim.clear();
    inner.park_wake_li.clear();
    drain_active_and_timer(inner);
    self.shutdown_active();
    let hook = inner.wake_hook.borrow_mut().take();
    // The hook drops outside the borrow, so its destructor may re-enter.
    drop(hook);
    let _ = tls::with_state(|state| state.core_map().borrow_mut().retain(|&(_, p)| p != ptr));
    // SAFETY: the block came from `Box::into_raw` in `new`; no entry of the
    // thread-local context map, no inbox registration, no entry guard and no
    // timer node addresses it any more, and `shutdown_active` emptied it.
    unsafe { drop(Box::from_raw(ptr.as_ptr())) };
  }
}

/// Unlinks every active task and timer of `inner`, then cancels the tasks.
///
/// Active nodes detach before any timer waker drops, so a task released by a
/// waker is already unlinked; its release path short-circuits before consulting
/// the thread-local context map, which a thread-exit destructor may already
/// have torn down.
fn drain_active_and_timer(inner: &CoreInner) {
  let mut pending = Vec::new();
  take_active(inner, &mut pending);
  clear_timer(inner);
  cancel_pending(&mut pending);
}

/// Unlinks every timer of `inner` and drops the released wakers afterwards.
fn clear_timer(inner: &CoreInner) {
  let mut leftover = Vec::new();
  {
    let mut timer = inner.timer.borrow_mut();
    timer.clear(&mut leftover);
  }
  drop(leftover);
}

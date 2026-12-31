//! Reusable in-place timer slot for state machines and protocol loops.
//!
//! Unlike one-shot [`Sleep`](super::Sleep), a [`TimerSlot`] embeds one permanent
//! [`TimerNode`] and can be armed, re-armed to a new deadline, or disarmed
//! repeatedly with zero heap allocation and no move hazards.

use core::{
  cell::UnsafeCell,
  marker::{PhantomData, PhantomPinned},
  pin::Pin,
  ptr::{self, NonNull},
  task::{Context, Poll},
  time::Duration,
};

use super::{
  wait::{Deadline, SleepSpec, SleepWheel, dur_to_ns},
  wheel::{TimerNode, node_fired_set, node_refresh_waker, node_take_waker},
};
#[cfg(feature = "std")]
use crate::queue::resolve_current_deadline_ns;
use crate::queue::{arm_current_node, current_ctx_now_ns};

/// Internal attachment state of one [`TimerSlot`].
enum SlotPhase {
  /// Not scheduled on any timing wheel.
  Disarmed,
  /// Armed with a pending deadline, awaiting the next poll to link into the current wheel.
  Pending(Deadline),
  /// Linked into `wheel` with resolved nanosecond deadline `deadline_ns`.
  Linked { wheel: SleepWheel, deadline_ns: u64 },
}

/// Reusable, allocation-free timer slot for polling state machines.
///
/// Re-arming to an equal deadline is a zero-cost no-op that preserves the
/// existing wheel entry and stored waker. Polling an unarmed slot returns
/// [`Poll::Pending`] so callers can include it directly in a `select` / custom
/// `Future::poll` without gating every call.
#[must_use = "a TimerSlot does nothing unless polled or checked"]
pub struct TimerSlot {
  /// Intrusive timer node owned in place; always initialized.
  node: UnsafeCell<TimerNode>,
  /// Lifecycle phase of this slot on the owning core thread.
  phase: UnsafeCell<SlotPhase>,
  /// Keeps the embedded node pinned and confined to its owning core.
  _marker: PhantomData<(*mut (), PhantomPinned)>,
}

impl TimerSlot {
  /// Builds an unarmed [`TimerSlot`].
  #[inline]
  pub const fn new() -> Self {
    Self {
      node: UnsafeCell::new(TimerNode::new(0)),
      phase: UnsafeCell::new(SlotPhase::Disarmed),
      _marker: PhantomData,
    }
  }

  /// Whether this slot currently tracks a pending or wheel-linked deadline.
  #[inline]
  pub fn is_armed(&self) -> bool {
    // SAFETY: only this core mutates `phase` outside any shared borrow.
    !matches!(unsafe { &*self.phase.get() }, SlotPhase::Disarmed)
  }

  /// Resolved nanosecond deadline when known, or `None` if disarmed or pending an unresolved `Instant`.
  #[inline]
  pub fn deadline_ns(&self) -> Option<u64> {
    // SAFETY: only this core mutates `phase`.
    match unsafe { &*self.phase.get() } {
      SlotPhase::Disarmed => None,
      SlotPhase::Pending(Deadline::Ns(ns))
      | SlotPhase::Linked {
        deadline_ns: ns, ..
      } => Some(*ns),
      #[cfg(feature = "std")]
      SlotPhase::Pending(Deadline::Instant(_)) => None,
    }
  }

  /// Arms the slot for `deadline`, replacing any prior deadline.
  #[inline]
  pub fn arm(self: Pin<&mut Self>, deadline: impl Into<Deadline>) {
    let _ = self.rearm(deadline);
  }

  /// Arms the slot to expire after `dur` relative to the entered context clock.
  ///
  /// # Panics
  ///
  /// Panics when no [`crate::CoreContext`] is entered.
  #[inline]
  #[track_caller]
  pub fn arm_after(self: Pin<&mut Self>, dur: Duration) {
    let _ = self.rearm_after(dur);
  }

  /// Updates the deadline relative to the entered context clock.
  ///
  /// # Panics
  ///
  /// Panics when no [`crate::CoreContext`] is entered.
  #[inline]
  #[track_caller]
  pub fn rearm_after(self: Pin<&mut Self>, dur: Duration) -> bool {
    let deadline_ns = current_ctx_now_ns().saturating_add(dur_to_ns(dur));
    self.rearm(Deadline::Ns(deadline_ns))
  }

  /// Updates the slot deadline, returning `false` when already armed at the exact same deadline.
  ///
  /// When the resolved deadline matches an active non-fired timer, the wheel
  /// entry and stored waker remain untouched (zero-cost no-op).
  pub fn rearm(self: Pin<&mut Self>, deadline: impl Into<Deadline>) -> bool {
    // Shared borrow keeps Tree Borrows valid while `self.node` may sit in a wheel.
    let this = self.as_ref().get_ref();
    let deadline = deadline.into();
    let node_ptr = NonNull::from(this.node_ref());

    // SAFETY: only this thread accesses `this.phase` sequentially.
    match unsafe { &*this.phase.get() } {
      SlotPhase::Disarmed => {
        // SAFETY: `node_ptr` is initialized and unlinked when `Disarmed`.
        unsafe { node_fired_set(node_ptr, false) };
        this.set_phase(SlotPhase::Pending(deadline));
        true
      }
      SlotPhase::Pending(prev) => {
        if *prev == deadline {
          return false;
        }
        this.set_phase(SlotPhase::Pending(deadline));
        true
      }
      SlotPhase::Linked { deadline_ns, .. } => {
        if !this.node_ref().is_fired() && matches_deadline(*deadline_ns, deadline) {
          return false;
        }
        this.unlink_current();
        // SAFETY: `node_ptr` is unlinked after `unlink_current`.
        unsafe { node_fired_set(node_ptr, false) };
        this.set_phase(SlotPhase::Pending(deadline));
        true
      }
    }
  }

  /// Cancels any active or pending deadline, returning `true` if one was armed.
  pub fn disarm(self: Pin<&mut Self>) -> bool {
    let this = self.as_ref().get_ref();
    let was_armed = this.is_armed();
    if was_armed {
      this.unlink_current();
      // SAFETY: `node` is initialized and unlinked after `unlink_current`.
      unsafe { node_fired_set(NonNull::from(this.node_ref()), false) };
      this.set_phase(SlotPhase::Disarmed);
    }
    was_armed
  }

  /// Polls whether the armed deadline has elapsed.
  ///
  /// Returns [`Poll::Pending`] while disarmed or waiting in the wheel, and
  /// transitions back to disarmed once returning [`Poll::Ready`].
  pub fn poll_elapsed(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let this = self.as_ref().get_ref();
    // SAFETY: only this thread updates `this.phase` outside any nested callback.
    match unsafe { &*this.phase.get() } {
      SlotPhase::Disarmed => Poll::Pending,
      SlotPhase::Linked { deadline_ns, .. } => {
        let node = this.node_ref();
        let node_ptr = NonNull::from(node);
        if node.is_fired() {
          // SAFETY: `node_ptr` is unlinked when fired by the wheel.
          unsafe { node_fired_set(node_ptr, false) };
          // SAFETY: `node_ptr` is live; drop old waker after clearing phase.
          let waker = unsafe { node_take_waker(node_ptr) };
          this.set_phase(SlotPhase::Disarmed);
          drop(waker);
          return Poll::Ready(());
        }
        if node.is_armed() {
          // SAFETY: `node_ptr` is pinned inside `self` and linked in its wheel.
          let old = unsafe { node_refresh_waker(node_ptr, cx.waker()) };
          drop(old);
          return Poll::Pending;
        }
        this.link_pending(Deadline::Ns(*deadline_ns), cx)
      }
      &SlotPhase::Pending(deadline) => this.link_pending(deadline, cx),
    }
  }

  #[inline]
  fn node_ref(&self) -> &TimerNode {
    // SAFETY: `self.node` is initialized in `new` and never overwritten uninitialized.
    unsafe { &*self.node.get() }
  }

  /// Replaces `self.phase` and drops the previous phase value outside any borrow.
  #[inline]
  fn set_phase(&self, next: SlotPhase) {
    // SAFETY: caller owns exclusive single-thread write access to `self.phase`.
    let prev = unsafe { ptr::replace(self.phase.get(), next) };
    drop(prev);
  }

  /// Resolves `deadline` and links `self.node` into the entered wheel.
  fn link_pending(&self, deadline: Deadline, cx: &Context<'_>) -> Poll<()> {
    let node_ptr = NonNull::from(self.node_ref());
    let spec = match deadline {
      #[cfg(feature = "std")]
      Deadline::Instant(inst) => SleepSpec::AbsInstant(inst),
      Deadline::Ns(ns) => SleepSpec::AbsNs(ns),
    };
    // SAFETY: `node_ptr` stays pinned inside `self` and is initialized and unlinked here.
    if let Some((wheel, deadline_ns)) = unsafe { arm_current_node(node_ptr, spec, cx.waker()) } {
      self.set_phase(SlotPhase::Linked { wheel, deadline_ns });
      Poll::Pending
    } else {
      // Fired immediately: reset node flag and transition to Disarmed before returning Ready.
      // SAFETY: `arm_current_node` left `node_ptr` unlinked on immediate completion.
      unsafe { node_fired_set(node_ptr, false) };
      self.set_phase(SlotPhase::Disarmed);
      Poll::Ready(())
    }
  }

  /// Unlinks `self.node` if currently linked in a wheel and drops any stored waker.
  fn unlink_current(&self) {
    let node = self.node_ref();
    let node_ptr = NonNull::from(node);
    // SAFETY: single-thread read of `self.phase`.
    let old_wheel = match unsafe { &*self.phase.get() } {
      SlotPhase::Linked { wheel, .. } if node.is_armed() => wheel.wheel.upgrade(),
      _ => None,
    };
    if let Some(wheel) = old_wheel {
      let old_waker = {
        let mut guard = wheel.borrow_mut();
        // SAFETY: `node_ptr` stays pinned inside `self` and links into `wheel`.
        unsafe { guard.disarm(node_ptr) }
      };
      // Drop the strong wheel handle before releasing the user waker.
      drop(wheel);
      drop(old_waker);
    } else {
      // SAFETY: `node_ptr` belongs to `self` and is unlinked or cleared.
      drop(unsafe { node_take_waker(node_ptr) });
    }
  }
}

impl Default for TimerSlot {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Drop for TimerSlot {
  fn drop(&mut self) {
    let this: &Self = &*self;
    this.unlink_current();
    this.set_phase(SlotPhase::Disarmed);
  }
}

/// Compares a stored nanosecond wheel deadline against a newly supplied [`Deadline`].
#[inline]
fn matches_deadline(linked_ns: u64, deadline: Deadline) -> bool {
  match deadline {
    Deadline::Ns(ns) => ns == linked_ns,
    #[cfg(feature = "std")]
    Deadline::Instant(inst) => {
      resolve_current_deadline_ns(SleepSpec::AbsInstant(inst)) == Some(linked_ns)
    }
  }
}

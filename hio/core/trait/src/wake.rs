//! Cross-core wake-up and destructor-ticket return contract.
//!
//! A thread-per-core runtime never shares its task state: every `!Send`
//! allocation and every reference-counted frame belongs to exactly one core
//! thread. When another core or a plain external thread produces the last
//! reference or needs to interrupt the loop, it cannot free or touch that
//! memory itself. Instead it hands back a [`DropTicket`] that the owning loop
//! executes in its own thread context, and raises a [`RemoteWake`] so the loop
//! actually gets a chance to drain the ticket queue.

use core::ptr::NonNull;

use crate::{CoreId, IoResult};

/// Pointer and owning-core release function of a [`DropTicket`].
pub type WakeRaw = (NonNull<()>, unsafe fn(NonNull<()>));

/// Ownership of one deferred destructor, routed back to its creating core.
///
/// The ticket is the only thing that crosses the core boundary: it carries a
/// pointer whose provenance belongs to the creating core and the function that
/// must release it there. It is deliberately neither `Copy` nor `Drop`, so it
/// cannot be executed twice and a dropped ticket is a visible, explicit leak
/// instead of a silent free on the wrong thread.
#[repr(C)]
#[derive(Debug)]
pub struct DropTicket {
  ptr: NonNull<()>,
  on_owner: unsafe fn(NonNull<()>),
}

impl DropTicket {
  /// Wraps the pointer to release and the function releasing it.
  ///
  /// # Safety
  ///
  /// `ptr` must be valid for one call of `on_owner`, and the caller must keep
  /// the allocation alive until the ticket is executed or deliberately leaked.
  /// The ticket must not be stored in a `const` or `static`, because every use
  /// of such an item would evaluate this call again and mint a second ticket
  /// for the same allocation.
  #[inline]
  pub const unsafe fn new(ptr: NonNull<()>, on_owner: unsafe fn(NonNull<()>)) -> Self {
    Self { ptr, on_owner }
  }

  /// Pointer the owning core will release.
  #[inline]
  pub const fn ptr(&self) -> NonNull<()> {
    self.ptr
  }

  /// Decomposes the ticket into its pointer and release function.
  ///
  /// Used by a sink that must store the two halves in a fixed-size slot array
  /// instead of a ticket. The caller takes over the obligation to release the
  /// pointer exactly once on the owning core.
  #[inline]
  pub const fn into_raw(self) -> WakeRaw {
    (self.ptr, self.on_owner)
  }

  /// Releases the allocation by running the stored destructor.
  ///
  /// # Safety
  ///
  /// Must run on the owning core thread, as the allocation was created there,
  /// and at most once, since the ticket carries no ownership flag.
  #[inline]
  pub unsafe fn exec_on_owner(self) {
    // SAFETY: the caller guarantees the owning thread and a single execution,
    // which is exactly the contract `on_owner` was created under.
    unsafe { (self.on_owner)(self.ptr) };
  }
}

// SAFETY: the ticket stores no thread-local state; it is a plain pointer plus a
// function pointer whose only legal use is handing ownership of the pointee
// back to the core thread that created it. Moving the ticket to another thread
// transfers that obligation and never lets the pointee be touched there.
unsafe impl Send for DropTicket {}

/// Handle a producer keeps to return a ticket to one owning core.
///
/// `Clone` because every task, worker or external pool thread holds its own
/// handle, and `Send + Sync` because those handles outlive the core boundary.
pub trait DropReturn: Send + Sync + Clone + 'static {
  /// Queues `ticket` on the owning core.
  ///
  /// On failure the ticket comes back, so the caller can retry later or hold it
  /// until the owning core is reachable again instead of leaking.
  fn send_ticket(&self, ticket: DropTicket) -> Result<(), DropTicket>;
}

/// The owning core side of the ticket queue, driven from the loop thread.
pub trait WakeSink: 'static {
  /// Producer handle queued on this sink.
  type Return: DropReturn;

  /// Creates a fresh handle for a producer to return a ticket with.
  fn drop_return(&self) -> Self::Return;

  /// Executes every queued ticket through `f` and reports how many ran.
  ///
  /// `f` takes over each ticket, so it must either execute it or keep it alive;
  /// dropping one silently leaks the allocation it guards.
  fn drain_ticket_li(&self, f: impl FnMut(DropTicket)) -> usize;

  /// Reports whether a ticket is queued and the loop should drain it.
  fn has_pending(&self) -> bool;
}

/// Wakes the event loop that owns one core.
///
/// A clone of the handle may live on any thread; `Send + Sync` keeps it usable
/// from an external pool or from another core of the same process.
///
/// A backend that suppresses a duplicate wake through a recorded notification
/// must withdraw that record when the interrupting call fails: a caller that
/// reports `Err` retries the wake, and the retry has to reach the kernel instead
/// of returning early on its own previous record.
///
/// A failed interrupt is reported through `Err`, never by unwinding: the caller
/// publishes a sleep-edge claim around the call, and every peer that meets that
/// claim waits for it to resolve.
pub trait RemoteWake: Send + Sync + Clone + 'static {
  /// Interrupts the owner loop through the portable, always available path.
  ///
  /// # Errors
  ///
  /// Reports a failed interrupt. `Ok(())` means the owner loop is reached (or
  /// already awake); a caller must treat `Err` as "no notification was
  /// delivered" and retry.
  fn wake(&self) -> IoResult<()>;

  /// Interrupts the owner loop from `_src_core`.
  ///
  /// The default forwards to [`Self::wake`], which is what an external thread
  /// does anyway. A backend that can address the target ring directly, such as
  /// the in-process message ring of `io_uring`, overrides this to skip the
  /// eventfd round trip for wake-ups coming from another core.
  #[inline]
  fn wake_from_core(&self, _src_core: CoreId) -> IoResult<()> {
    self.wake()
  }
}

/// Platform UI event-loop wakeup callback bridged by non-blocking executor steps.
pub trait UiWakeAdapter: Send + Sync + 'static {
  /// Signals the host UI loop (`CFRunLoopSourceSignal`, `eventfd`, `PostMessageW`, etc.).
  fn wake_ui(&self);
}

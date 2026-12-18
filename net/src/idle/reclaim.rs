//! Executor reclaim flag shared by the idle pool and its driver loop.

use core::cell::Cell;

use hio::{sync::mpsc, r#trait::ReclaimHook};

/// Shared flag set by the 1 Hz executor reclaim tick.
///
/// The hook cannot borrow the idle set (it may run between polls of the owning
/// task), so it only records that a reclaim pass is due and wakes the driver
/// loop. The pool consumes the flag from its own loop and then releases slab
/// pages, including after the last parked connection disappeared.
pub(super) struct ReclaimTick {
  /// Whether a reclaim pass is due.
  due: Cell<bool>,
  /// Whether slab pages or arena blocks may still need a reclaim pass.
  dirty: Cell<bool>,
  /// Driver wake-up so an empty pool still runs the reclaim pass.
  wake: mpsc::Sender<()>,
}

impl ReclaimTick {
  /// Creates a flag that is not yet due and wakes the driver when it fires.
  pub(super) fn new(wake: mpsc::Sender<()>) -> Self {
    Self {
      due: Cell::new(false),
      dirty: Cell::new(false),
      wake,
    }
  }

  /// Whether a reclaim pass is pending.
  #[inline]
  pub(super) fn pending(&self) -> bool {
    self.dirty.get()
  }

  /// Clears the dirty flag once a pass found nothing more to release.
  #[inline]
  pub(super) fn settle(&self) {
    self.dirty.set(false);
  }

  /// Marks pending reclaim work and consumes a due tick.
  #[inline]
  pub(super) fn take_due(&self) -> bool {
    self.due.replace(false)
  }

  /// Arms the hook for one pending reclaim pass.
  #[inline]
  pub(super) fn mark(&self) {
    self.dirty.set(true);
  }
}

impl ReclaimHook for ReclaimTick {
  #[inline]
  fn on_reclaim(&self, _now_ns: u64) {
    self.due.set(true);
    // A full one-slot ring already carries a pending wake, so dropping this
    // token cannot leave the driver asleep with reclamation still due.
    let _ = self.wake.try_send(());
  }

  /// A clean core has nothing to release, so the executor can park unbounded
  /// instead of spinning a 1 Hz tick. The pool clears `dirty` after a pass that
  /// freed nothing and left no sparse arena block, and re-arms the hook on the
  /// next park, resume, or close.
  #[inline]
  fn has_reclaim(&self) -> bool {
    self.dirty.get()
  }
}

//! Raw lock-free queue and two-phase select traits shared across queue flavors.

use core::mem::ManuallyDrop;

/// Marker for a queue that admits concurrent producers.
pub trait MultiProducer: RawQueue {}

/// Marker for a queue that admits concurrent consumers.
pub trait MultiConsumer: RawQueue {}

/// Core lock-free queue primitive implemented by bounded, capacity-one and unbounded queues.
pub trait RawQueue {
  /// Element type carried by this queue.
  type Item;

  /// True for finite-capacity queues, false for unbounded segmented queues.
  const IS_BOUNDED: bool;

  /// True when `try_push_ptr` ends with a synchronizing RMW (`SeqCst` on x86/Miri,
  /// `Release` paired with an RCsc `LDAR` load on AArch64) so `on_send` can probe via
  /// `*_probe_after_rmw_u8` instead of emitting a redundant hardware `SeqCst` fence.
  const PUSH_CLOSES_SC: bool = false;

  /// Attempts to enqueue one item moved from `*src`.
  ///
  /// # Safety
  ///
  /// `src` must point to a valid, initialized `Self::Item` whose ownership transfers to
  /// the queue when this returns `true`. When `false` is returned, the caller still owns
  /// `*src`. The caller must also be one of the producers the queue admits: exactly one
  /// thread at a time for an SPSC queue, any thread for an MPMC queue.
  unsafe fn try_push_ptr(&self, src: *const Self::Item) -> bool;

  /// Attempts to enqueue `item`, returning `Err(item)` if full.
  ///
  /// # Safety
  ///
  /// The caller must be one of the producers the queue admits.
  #[inline]
  unsafe fn try_push(&self, item: Self::Item) -> Result<(), Self::Item> {
    let slot = ManuallyDrop::new(item);
    // SAFETY: `slot` holds a valid `Item`; `ManuallyDrop` suppresses drop when moved in.
    if unsafe { self.try_push_ptr(&raw const *slot) } {
      Ok(())
    } else {
      Err(ManuallyDrop::into_inner(slot))
    }
  }

  /// Fast zero-grace-spin push variant for contention-sensitive paths.
  ///
  /// Unlike [`Self::try_push`], an implementation must not run its
  /// blocking-side full-ring grace spins: a genuinely full queue returns `Err`
  /// immediately without extra spins, while CAS contention and stale cursor
  /// snapshots are retried so non-full rings do not spuriously report `Err`.
  ///
  /// # Safety
  ///
  /// The caller must be one of the producers the queue admits.
  #[inline]
  unsafe fn try_push_one(&self, item: Self::Item) -> Result<(), Self::Item> {
    // SAFETY: the caller upholds the producer cardinality for both calls.
    unsafe { self.try_push(item) }
  }

  /// Attempts to pop one item from the queue.
  ///
  /// # Safety
  ///
  /// The caller must be one of the consumers the queue admits: exactly one
  /// thread at a time for an MPSC/SPSC queue, any thread for an MPMC queue.
  unsafe fn try_pop(&self) -> Option<Self::Item>;

  /// Final dequeue probe run after setting sleep/empty synchronization state.
  ///
  /// # Safety
  ///
  /// The caller must be one of the consumers the queue admits.
  #[inline]
  unsafe fn try_pop_final(&self) -> Option<Self::Item> {
    // SAFETY: the caller upholds the consumer cardinality for both calls.
    unsafe { self.try_pop() }
  }

  /// Approximate number of elements currently queued.
  fn len(&self) -> usize;

  /// Logical capacity limit, or `None` for unbounded queues.
  fn cap(&self) -> Option<usize>;

  /// True when the queue observes zero pending items.
  #[inline]
  fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// True when a bounded queue has reached its capacity limit.
  #[inline]
  fn is_full(&self) -> bool {
    self.cap().is_some_and(|c| self.len() >= c)
  }

  /// Hints that wakes on this queue land on one thread, collapsing the bounded
  /// full-ring grace spins to a single probe.
  ///
  /// The grace spins hide the cross-thread window between a peer's cursor claim
  /// and its publish. On one thread the peer cannot be mid-publish while this
  /// task runs — it only progresses when this task yields at an await point —
  /// so every extra pause just delays that peer. `record_wake_locality` flips
  /// this when wake and waiter turn out to share a thread id. The default keeps
  /// the cross-thread grace budget.
  #[inline]
  fn set_same_core(&self, same: bool) {
    let _ = same;
  }
}

/// Two-phase selection extension for multiplexed waiting.
pub trait RawSelectQueue: RawQueue {
  /// Opaque slot claim token produced by [`Self::try_select`].
  type Token: Copy + Default;

  /// `true` when [`Self::try_select`] claims a shared slot eagerly (MPMC queues),
  /// requiring [`Self::drop_token`] if a returned token is discarded unread.
  const CLAIM_ON_SELECT: bool = false;

  /// Attempts to reserve the next readable element without blocking.
  ///
  /// # Safety
  ///
  /// The caller must be one of the consumers the queue admits.
  unsafe fn try_select(&self) -> Option<Self::Token>;

  /// Moves out the element previously claimed by `token`.
  ///
  /// # Safety
  ///
  /// `token` must be a valid claim returned once by [`Self::try_select`] on `self`
  /// and consumed at most once.
  unsafe fn read_token(&self, token: Self::Token) -> Self::Item;

  /// Drops an unclaimed/unread slot reserved by [`Self::try_select`] when `CLAIM_ON_SELECT` is true.
  ///
  /// # Safety
  ///
  /// `token` must have been produced once by [`Self::try_select`] on `self` and never passed to [`Self::read_token`].
  #[inline]
  unsafe fn drop_token(&self, token: Self::Token) {
    if Self::CLAIM_ON_SELECT {
      // SAFETY: forwards valid unread claim contract to `read_token` and drops payload.
      drop(unsafe { self.read_token(token) });
    }
  }
}

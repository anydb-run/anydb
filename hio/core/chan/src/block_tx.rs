//! Blocking channel senders (`Tx`, `MTx`, and `WeakTx`) using asymmetric barriers and Futex.

use core::{cell::Cell, marker::PhantomData, mem::ManuallyDrop, ptr, time::Duration};
use std::{
  sync::{Arc, Weak},
  thread,
  time::Instant,
};

use hio_queue::{Backoff, BackoffCfg, RawQueue};

#[cfg(feature = "rt")]
use crate::rt::{TrimSpare, register_shared_reclaim};
use crate::{
  async_tx::{AsyncTx, MAsyncTx},
  error::{SendErr, SendTimeoutErr, TrySendErr},
  flavor::{Flavor, FlavorMp},
  shared::{ChanShared, deadline_after, yield_window},
  wait::WaitReg,
};

/// Outcome of one cap-1 yield-window probe on the send side.
enum YieldHit<T> {
  /// The item was pushed during the window.
  Sent,
  /// All receivers closed during the window, returning the unsent payload.
  Closed(T),
}

/// Attempts one enqueue for the non-blocking send APIs.
///
/// Zero-grace-spin: a genuinely full ring returns `Full` immediately instead of
/// running the queue's blocking-side grace ladder, while CAS contention and
/// stale cursor snapshots are retried internally.
#[inline]
pub(crate) fn try_send_shared<F: Flavor>(
  shared: &ChanShared<F>,
  item: F::Item,
) -> Result<(), TrySendErr<F::Item>> {
  if shared.is_tx_closed() {
    return Err(TrySendErr::Closed(item));
  }
  // SAFETY: the channel handle owns the producer endpoint for this flavor.
  match unsafe { shared.inner.queue().try_push_one(item) } {
    Ok(()) => {
      shared.on_send_published();
      Ok(())
    }
    Err(v) => {
      if shared.is_tx_closed() {
        Err(TrySendErr::Closed(v))
      } else {
        Err(TrySendErr::Full(v))
      }
    }
  }
}

#[inline]
pub(crate) fn send_shared<F: Flavor>(
  shared: &ChanShared<F>,
  mut item: F::Item,
  deadline: Option<Instant>,
) -> Result<(), SendTimeoutErr<F::Item>> {
  if shared.is_tx_closed() {
    return Err(SendTimeoutErr::Closed(item));
  }
  // SAFETY: the channel handle owns the producer endpoint for this flavor.
  match unsafe { shared.inner.queue().try_push(item) } {
    Ok(()) => {
      shared.on_send_published();
      return Ok(());
    }
    Err(v) => item = v,
  }
  send_slow(shared, item, deadline)
}

#[cold]
#[inline(never)]
fn send_slow<F: Flavor>(
  shared: &ChanShared<F>,
  mut item: F::Item,
  deadline: Option<Instant>,
) -> Result<(), SendTimeoutErr<F::Item>> {
  if shared.is_tx_closed() {
    return Err(SendTimeoutErr::Closed(item));
  }
  if let Some(dl) = deadline
    && Instant::now() >= dl
  {
    return Err(SendTimeoutErr::Timeout(item));
  }

  /// Minimum bounded ring capacity that switches slow blocking senders to pure
  /// yields instead of pausing locally, keeping multiplex producers out of
  /// kernel futex sleep between consumer bursts.
  const WIDE_ROTATE_MIN_CAP: usize = 20;
  /// Extra yield steps added when slow senders bypass local pause spins.
  const WIDE_ROTATE_YIELD_EXTRA: u32 = 50;

  let mut node_slot: Option<<F::TxReg as WaitReg>::BlockSlot> = None;
  // Capture the channel's construction-time config once: the wake rounds below
  // must not re-read the process-wide configuration word each time.
  let base_cfg = shared.backoff_cfg();
  let cfg = if F::Queue::IS_BOUNDED
    && F::TxReg::HAS_MULTI_WAITER
    && base_cfg.spin_limit() > 0
    && shared.cap().is_some_and(|c| c > WIDE_ROTATE_MIN_CAP)
  {
    let yield_cnt = base_cfg
      .yield_limit()
      .saturating_sub(base_cfg.spin_limit())
      .saturating_add(WIDE_ROTATE_YIELD_EXTRA);
    BackoffCfg::new(0, yield_cnt)
  } else {
    base_cfg
  };
  let start_step = shared.spsc_start_step(cfg);
  let mut backoff = Backoff::with_cfg(cfg);
  loop {
    // Every round spins first, also after a wake that lost the freed slot to
    // a spinning peer, so a lost race costs a few pauses instead of a re-park.
    backoff.set_step(start_step);
    while !backoff.is_done() {
      backoff.snooze();
      if shared.is_tx_closed() {
        return Err(SendTimeoutErr::Closed(item));
      }
      if let Some(dl) = deadline
        && Instant::now() >= dl
      {
        return Err(SendTimeoutErr::Timeout(item));
      }
      // SAFETY: the channel handle owns the producer endpoint for this flavor.
      match unsafe { shared.inner.queue().try_push(item) } {
        Ok(()) => {
          // The spin budget succeeded; no time-based hook remains.
          shared.on_send_published();
          return Ok(());
        }
        Err(v) => item = v,
      }
    }
    item = match yield_window(shared.cap(), item, |it| {
      if shared.is_tx_closed() {
        return Ok(YieldHit::Closed(it));
      }
      // SAFETY: the channel handle owns the producer endpoint for this flavor.
      match unsafe { shared.inner.queue().try_push(it) } {
        Ok(()) => {
          shared.on_send_published();
          Ok(YieldHit::Sent)
        }
        Err(v) => Err(v),
      }
    }) {
      Ok(YieldHit::Sent) => return Ok(()),
      Ok(YieldHit::Closed(it)) => return Err(SendTimeoutErr::Closed(it)),
      Err(it) => it,
    };
    if let Some(dl) = deadline
      && Instant::now() >= dl
    {
      return Err(SendTimeoutErr::Timeout(item));
    }
    let node_ref = node_slot.get_or_insert_with(F::TxReg::new_block_slot);
    // SAFETY: `node_slot` stays pinned on this frame until `finish_blocking` returns.
    if !unsafe { shared.tx_wait.reg_blocking(node_ref) } {
      return Err(SendTimeoutErr::Closed(item));
    }
    // Close the Dekker edge: publish the registration, then flush every
    // thread's store buffer before the queue recheck below. This is the cold
    // heavy half of the asymmetric pair, never a per-message cost; a local end
    // skips it because one thread already orders the two steps.
    shared.tx_wait.park_edge();

    if shared.is_tx_closed() {
      // SAFETY: `node_ref` is still pinned on this frame.
      let _ = unsafe { shared.tx_wait.finish_blocking(node_ref) };
      return Err(SendTimeoutErr::Closed(item));
    }

    // SAFETY: the channel handle owns the producer endpoint for this flavor.
    match unsafe { shared.inner.queue().try_push(item) } {
      Ok(()) => {
        // SAFETY: `node_ref` is still pinned on this frame.
        let was_woken = unsafe { shared.tx_wait.finish_blocking(node_ref) };
        shared.relay_send_baton(was_woken);
        shared.on_send_published();
        return Ok(());
      }
      Err(v) => item = v,
    }

    let rem = match deadline {
      None => None,
      Some(dl) => {
        let now = Instant::now();
        if now >= dl {
          // Unlinks the slot and baton-passes if a wake raced right before the deadline.
          // SAFETY: `node_ref` is still pinned on this frame.
          let was_woken = unsafe { shared.tx_wait.finish_blocking(node_ref) };
          shared.relay_send_baton(was_woken);
          return Err(SendTimeoutErr::Timeout(item));
        }
        Some(dl - now)
      }
    };

    // SAFETY: `node_ref` stays pinned across the park and the finish below.
    unsafe { shared.tx_wait.park_blocking(node_ref, rem) };
    // SAFETY: `node_ref` is still pinned on this frame.
    let was_woken = unsafe { shared.tx_wait.finish_blocking(node_ref) };
    if shared.is_tx_closed() {
      shared.relay_send_baton(was_woken);
      return Err(SendTimeoutErr::Closed(item));
    }
    // SAFETY: the channel handle owns the producer endpoint for this flavor.
    match unsafe { shared.inner.queue().try_push(item) } {
      Ok(()) => {
        shared.relay_send_baton(was_woken);
        shared.on_send_published();
        return Ok(());
      }
      Err(v) => {
        item = v;
        if F::Queue::IS_BOUNDED && shared.tx_cnt() > 1 {
          // Still full after a wake under many producers: the freed slot went to
          // a spinning peer, so hand the core over once before spinning again.
          thread::yield_now();
        }
      }
    }
    if let Some(dl) = deadline
      && Instant::now() >= dl
    {
      shared.relay_send_baton(was_woken);
      return Err(SendTimeoutErr::Timeout(item));
    }
  }
}

/// Panic-safe ownership guard for the initialized prefix of a [`Vec`].
///
/// [`send_batch_shared`] logically empties the vector first, then moves items
/// out one by one. This guard keeps the vector's length valid on every exit
/// path, including a panic inside `try_push_one`: on drop it shifts the unsent
/// suffix down with one `memmove` and publishes the surviving length.
struct BatchGuard<'a, T> {
  vec: &'a mut Vec<T>,
  /// Number of elements the vector owned when the guard was created.
  len: usize,
  /// Number of leading elements already moved out of the vector.
  sent: usize,
}

impl<T> Drop for BatchGuard<'_, T> {
  #[inline]
  fn drop(&mut self) {
    let rem = self.len - self.sent;
    if self.sent > 0 && rem > 0 {
      // SAFETY: `vec` owns `len` initialized elements at `as_mut_ptr()`. The
      // first `sent` slots were moved out (or dropped) and are free to
      // overwrite; the `rem` source slots are initialized and `ptr::copy`
      // tolerates overlap, so moving them down leaves `rem` valid elements.
      unsafe {
        let ptr = self.vec.as_mut_ptr();
        ptr::copy(ptr.add(self.sent), ptr, rem);
      }
    }
    // SAFETY: the first `rem` slots are initialized after the copy, the tail is
    // forgotten, and `rem` never exceeds the original length.
    unsafe { self.vec.set_len(rem) };
  }
}

/// Pushes the leading run of `item_li` that fits, leaving unsent items in place.
///
/// The pushed prefix is removed from `item_li`, so a caller that stops on a full
/// or closed channel keeps every item that did not fit instead of losing it.
/// Items are moved out front-to-back, and [`BatchGuard`] shifts the unsent
/// suffix down in one `memmove` on every exit path, so no allocation or
/// reversal is involved and an unwind still leaves the vector consistent.
#[inline]
pub(crate) fn send_batch_shared<F: Flavor>(
  shared: &ChanShared<F>,
  item_li: &mut Vec<F::Item>,
) -> usize {
  if item_li.is_empty() || shared.is_tx_closed() {
    return 0;
  }
  let len = item_li.len();
  // SAFETY: `item_li` owns `len` initialized elements; dropping the logical
  // length to zero only hands that ownership to `guard`, whose `Drop` always
  // restores a valid length before the borrow of `item_li` ends.
  unsafe { item_li.set_len(0) };
  let mut guard = BatchGuard {
    vec: item_li,
    len,
    sent: 0,
  };
  let ptr = guard.vec.as_mut_ptr();
  while guard.sent < guard.len {
    if shared.is_tx_closed() {
      break;
    }
    let idx = guard.sent;
    // SAFETY: `idx < len` and the guard still owns the initialized element at
    // `idx`, which has not been moved out yet.
    let item = unsafe { ptr.add(idx).read() };
    // Mark the slot consumed before the push: if `try_push_one` panics, the
    // guard must not copy the moved-out (possibly dropped) element again.
    guard.sent = idx + 1;
    // SAFETY: the channel handle owns the producer endpoint for this flavor.
    match unsafe { shared.inner.queue().try_push_one(item) } {
      Ok(()) => {}
      Err(item) => {
        // SAFETY: the push gave the element back, so the slot is initialized
        // again; rewinding `sent` keeps it inside the suffix `Drop` copies.
        unsafe { ptr.add(idx).write(item) };
        guard.sent = idx;
        break;
      }
    }
  }
  let sent = guard.sent;
  drop(guard);
  if sent > 0 {
    // Every queued item can satisfy one waiting receiver.
    shared.on_send_n_published(sent);
  }
  sent
}

/// Pushes the leading run of a consuming iterator that fits and drops the rest.
///
/// Because an arbitrary `IntoIterator` owns its remaining items, this variant
/// cannot hand them back; use [`send_batch_shared`] when the payload must be
/// preserved.
#[inline]
pub(crate) fn send_batch_iter<F: Flavor, I: IntoIterator<Item = F::Item>>(
  shared: &ChanShared<F>,
  item_li: I,
) -> usize {
  let mut sent = 0usize;
  for item in item_li {
    // SAFETY: the channel handle owns the producer endpoint for this flavor.
    if shared.is_tx_closed() || unsafe { shared.inner.queue().try_push_one(item) }.is_err() {
      break;
    }
    sent += 1;
  }
  if sent > 0 {
    shared.on_send_n_published(sent);
  }
  sent
}

/// Exclusive blocking sender handle (`Send + !Sync + !Clone`).
///
/// Sharing `Tx` across threads via `Arc` is rejected at compile time:
///
/// ```compile_fail
/// use std::sync::Arc;
/// let (tx, _rx) = hio_chan::spsc::bounded_block::<u32>(4);
/// let arc = Arc::new(tx);
/// std::thread::spawn(move || { let _ = arc.send(1); });
/// ```
pub struct Tx<F: Flavor> {
  pub(crate) shared: Arc<ChanShared<F>>,
  pub(crate) _no_sync: PhantomData<Cell<()>>,
}

// SAFETY: moving exclusive sender ownership across threads preserves single-owner invariant.
unsafe impl<F: Flavor> Send for Tx<F> {}

/// Inherent methods shared by both blocking sender handles.
///
/// `Tx` and `MTx` differ only in their `Flavor` bound and in the async handle
/// they convert into, so every accessor below is written once.
macro_rules! impl_block_tx {
  ($ty:ident, $bound:path) => {
    impl<F: $bound> $ty<F> {
      /// Attempts to send `item` without blocking.
      ///
      /// Returns `Err(TrySendErr::Full(item))` immediately when the queue is
      /// genuinely full without blocking-side grace spins; CAS contention and
      /// stale cursor snapshots are retried internally.
      #[inline]
      pub fn try_send(&self, item: F::Item) -> Result<(), TrySendErr<F::Item>> {
        try_send_shared(&self.shared, item)
      }

      /// Sends `item`, blocking only while bounded capacity is full.
      #[inline]
      pub fn send(&self, item: F::Item) -> Result<(), SendErr<F::Item>> {
        match send_shared(&self.shared, item, None) {
          Ok(()) => Ok(()),
          Err(SendTimeoutErr::Closed(v) | SendTimeoutErr::Timeout(v)) => Err(SendErr(v)),
        }
      }

      /// Attempts to send `item`, blocking at most `dur` before returning `item`.
      #[inline]
      pub fn send_timeout(
        &self,
        item: F::Item,
        dur: Duration,
      ) -> Result<(), SendTimeoutErr<F::Item>> {
        send_shared(
          &self.shared,
          item,
          Some(deadline_after(Instant::now(), dur)),
        )
      }

      /// Sends as many items as fit without blocking; returns count sent.
      ///
      /// The iterator is consumed, so items that do not fit are dropped. Use
      /// [`Self::send_batch_vec`] to keep them.
      #[inline]
      pub fn send_batch<I: IntoIterator<Item = F::Item>>(&self, item_li: I) -> usize {
        send_batch_iter(&self.shared, item_li)
      }

      /// Sends the leading run that fits, draining it from `item_li` and keeping the rest.
      #[inline]
      pub fn send_batch_vec(&self, item_li: &mut Vec<F::Item>) -> usize {
        send_batch_shared(&self.shared, item_li)
      }
    }

    impl_endpoint_accessor!(
      $ty,
      $bound,
      is_tx_closed,
      "Returns `true` once all receivers have been dropped."
    );
  };
}

impl<F: Flavor> Tx<F> {
  #[inline]
  pub(crate) fn from_shared(shared: Arc<ChanShared<F>>) -> Self {
    Self {
      shared,
      _no_sync: PhantomData,
    }
  }

  /// Zero-copy conversion to an async exclusive sender handle.
  #[inline]
  pub fn into_async(self) -> AsyncTx<F> {
    let md = ManuallyDrop::new(self);
    // SAFETY: `md` suppresses `Drop`, transferring `shared` without changing `tx_cnt`.
    let shared = unsafe { ptr::read(&raw const md.shared) };
    AsyncTx::from_shared(shared)
  }
}

impl_block_tx!(Tx, Flavor);

impl_endpoint_drop!(Tx, Flavor, dec_tx);

/// Shared cloneable blocking sender handle (`Send + Sync + Clone`).
pub struct MTx<F: FlavorMp> {
  pub(crate) shared: Arc<ChanShared<F>>,
}

// SAFETY: `F: FlavorMp` uses multi-producer thread-safe queue and `MultiWait`.
unsafe impl<F: FlavorMp> Send for MTx<F> {}
// SAFETY: `MTx` shares `ChanShared<F>` cleanly across threads.
unsafe impl<F: FlavorMp> Sync for MTx<F> {}

impl<F: FlavorMp> MTx<F> {
  #[inline]
  pub(crate) fn from_shared(shared: Arc<ChanShared<F>>) -> Self {
    Self { shared }
  }

  /// Zero-copy conversion to a cloneable async sender handle.
  #[inline]
  pub fn into_async(self) -> MAsyncTx<F> {
    let md = ManuallyDrop::new(self);
    // SAFETY: `md` suppresses `Drop`, transferring `shared` without changing `tx_cnt`.
    let shared = unsafe { ptr::read(&raw const md.shared) };
    MAsyncTx::from_shared(shared)
  }

  /// Downgrades to a weak handle that does not prevent channel TX closure.
  #[inline]
  pub fn downgrade(&self) -> WeakTx<F> {
    WeakTx {
      shared: Arc::downgrade(&self.shared),
    }
  }
}

impl_block_tx!(MTx, FlavorMp);

impl_endpoint_clone!(MTx, FlavorMp, inc_tx);
impl_endpoint_drop!(MTx, FlavorMp, dec_tx);

impl<F: FlavorMp> From<Tx<F>> for MTx<F> {
  #[inline]
  fn from(tx: Tx<F>) -> Self {
    let md = ManuallyDrop::new(tx);
    // SAFETY: transfers ownership without decrementing `tx_cnt`.
    let shared = unsafe { ptr::read(&raw const md.shared) };
    Self { shared }
  }
}

/// Non-owning sender handle upgradeable while at least one strong sender remains alive.
pub struct WeakTx<F: FlavorMp> {
  shared: Weak<ChanShared<F>>,
}

impl_weak_handle!(
  WeakTx,
  MTx,
  FlavorMp,
  try_inc_tx,
  "Attempts to upgrade into a strong `MTx` if `tx_cnt > 0`."
);

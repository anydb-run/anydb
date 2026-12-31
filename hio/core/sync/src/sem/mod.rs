//! Zero-allocation single-core counting semaphore.
//!
//! The available permit count lives in one `Cell<usize>`, so
//! [`Semaphore::try_acquire`] and the uncontended poll of [`AcquireFut`] only
//! read and write that cell. A blocked acquirer links a stack-pinned node at
//! the tail of an intrusive chain, so waiting and cancellation never allocate.
//!
//! Permits are handed out in FIFO order: a permit release first fills the front
//! waiter, partially if the release is too small, and only spare permits reach
//! later waiters. A new acquirer therefore never barges ahead of a queued one,
//! and cancelling a partially filled waiter refunds its partial grant to the
//! next waiter instead of losing it.

use alloc::rc::Rc;
#[cfg(feature = "hio_exec")]
use core::time::Duration;
use core::{
  cell::{Cell, RefCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  mem::offset_of,
  ptr,
};

use hio_slab::{IntrusiveList, LinkTarget};
use hio_trait::yield_once;

#[cfg(feature = "hio_exec")]
use crate::error::AcquireTimeoutError;
use crate::{
  error::{ClosedError, TryAcquireError},
  waiter::{WaiterNode, WaiterState},
};

/// Largest permit count a [`Semaphore`] can ever hold.
///
/// The half-address-space cap keeps permit arithmetic away from overflow.
/// [`Semaphore::add_permit`] asserts it for an explicit release, while an
/// internal refund caps at this value so a destructor can never panic.
pub const MAX_PERMIT: usize = usize::MAX >> 1;

const _: () = assert!(MAX_PERMIT <= usize::MAX / 2);

/// Panic message of an acquire request larger than [`MAX_PERMIT`].
const REQ_EXCEED_MSG: &str = "a semaphore request may not exceed MAX_PERMIT permits";

/// Stack-pinned wait node of [`AcquireFut`].
///
/// It embeds the shared [`WaiterNode`] at offset zero and adds the permit
/// accounting the partial-grant loop needs to settle a waiter.
#[repr(C)]
struct SemWaiter {
  /// Shared intrusive link, state byte and waker slot.
  node: WaiterNode,
  /// Permits still required before the grant completes.
  needed: Cell<usize>,
  /// Permits already handed to this waiter by partial grants.
  assigned: Cell<usize>,
}

// SAFETY: `node` is the first field, and it keeps its own `LinkNode` at offset
// zero, so `NODE_OFFSET` names the embedded link exactly.
unsafe impl LinkTarget for SemWaiter {
  const NODE_OFFSET: usize = offset_of!(SemWaiter, node) + offset_of!(WaiterNode, link);
}

impl SemWaiter {
  /// Creates an unlinked waiter that still needs `needed` permits.
  #[inline]
  const fn new(needed: usize) -> Self {
    Self {
      node: WaiterNode::new(),
      needed: Cell::new(needed),
      assigned: Cell::new(0),
    }
  }
}

/// Single-core counting semaphore.
///
/// The semaphore is neither `Sync` nor cross-core: `Cell` and `RefCell` forbid
/// sharing it between threads, which matches the thread-per-core runtime.
pub struct Semaphore {
  /// Maximum capacity tracked by [`Self::update_limit`].
  limit: Cell<usize>,
  /// Unapplied downward limit delta while permits remain leased out.
  deficit: Cell<usize>,
  /// Permits currently available to a new acquirer.
  permit: Cell<usize>,
  /// `true` once [`Semaphore::close`] ran; no new acquisition can start.
  closed: Cell<bool>,
  /// Number of waiters linked in `waiter_li`.
  waiter_cnt: Cell<usize>,
  /// Waiters in FIFO order.
  waiter_li: RefCell<IntrusiveList<SemWaiter>>,
}

impl Semaphore {
  /// Creates a semaphore holding `permit` available permits.
  ///
  /// # Panics
  ///
  /// Panics when `permit` exceeds [`MAX_PERMIT`].
  #[inline]
  pub const fn new(permit: usize) -> Self {
    assert!(
      permit <= MAX_PERMIT,
      "a semaphore may not hold more than MAX_PERMIT permits"
    );
    Self {
      limit: Cell::new(permit),
      deficit: Cell::new(0),
      permit: Cell::new(permit),
      closed: Cell::new(false),
      waiter_cnt: Cell::new(0),
      waiter_li: RefCell::new(IntrusiveList::new()),
    }
  }

  /// Returns the capacity tracked by [`Self::update_limit`].
  #[inline]
  pub fn limit(&self) -> usize {
    self.limit.get()
  }

  /// Adjusts the tracked semaphore capacity dynamically on the owning core.
  ///
  /// Capacity increases first cancel any unapplied downward deficit before adding
  /// available permits and waking queued waiters; decreases take free permits
  /// first and absorb remaining reductions as active leases return.
  ///
  /// # Panics
  ///
  /// Panics when `new_max` exceeds [`MAX_PERMIT`].
  pub fn update_limit(&self, new_max: usize) {
    assert!(
      new_max <= MAX_PERMIT,
      "semaphore limit may not exceed MAX_PERMIT"
    );
    let old_max = self.limit.replace(new_max);
    if new_max > old_max {
      let inc = new_max - old_max;
      let def = self.deficit.get();
      if def >= inc {
        self.deficit.set(def - inc);
      } else {
        self.deficit.set(0);
        self.add_permit(inc - def);
      }
    } else if new_max < old_max {
      let dec = old_max - new_max;
      let taken = self.forget_permit(dec);
      let rem = dec - taken;
      if rem > 0 {
        self.deficit.set(self.deficit.get().saturating_add(rem));
      }
    }
  }

  /// Returns the number of permits available right now.
  #[inline]
  pub fn available_permit(&self) -> usize {
    self.permit.get()
  }

  /// Returns whether the semaphore has been closed.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.closed.get()
  }

  /// Closes the semaphore and wakes every queued waiter with an error.
  ///
  /// The available permit count survives so permits already lent out can be
  /// returned, and a waiter that was granted before the close still resolves to
  /// [`Ok`] on its next poll.
  ///
  /// The drain is resumable: a waker that panics or that drops another queued
  /// future leaves the remaining chain consistent, and a later `close` call
  /// finishes the drain. Repeating `close` on an empty chain is a no-op.
  pub fn close(&self) {
    self.closed.set(true);
    // Wake one waiter per iteration so no batch buffer, and therefore no heap
    // allocation, is needed to release the chain borrow before a waker runs.
    loop {
      let waiter = self.waiter_li.borrow_mut().pop_front();
      let Some(waiter) = waiter else {
        break;
      };
      // Count the pop before any user code runs, so a waker callback that drops
      // another still-queued future balances its own decrement.
      self.waiter_cnt.set(self.waiter_cnt.get() - 1);
      // SAFETY: a linked waiter lives in a pinned future until it unlinks or
      // its owning future is dropped, and both remove it from this chain first.
      let waiter = unsafe { waiter.as_ref() };
      // Mark the waiter closed before the refund so a re-entrant callback cannot
      // observe it as queued, then return the partial grant so it is not lost.
      waiter.needed.set(0);
      waiter.node.state.set(WaiterState::Closed);
      let refund = waiter.assigned.replace(0);
      // `refund_permit` pays down any outstanding deficit and never asserts.
      self.refund_permit(refund);
      let waker = waiter.node.waker.take();
      // The chain borrow ended above, so a waker destructor may re-enter `self`.
      if let Some(waker) = waker {
        waker.wake();
      }
    }
    debug_assert_eq!(self.waiter_cnt.get(), 0, "a close left waiters counted");
  }

  /// Adds `n` permits and hands them to the queued waiters.
  ///
  /// On a closed semaphore the permits are still counted but no waiter is
  /// woken, because every queued waiter already resolved with an error.
  ///
  /// A release pays down an outstanding deficit first, exactly like a lease
  /// refund does: after [`Self::update_limit`] shrank the capacity below the
  /// outstanding leases, the surplus has to be absorbed instead of raised into
  /// available permits past the new limit.
  ///
  /// # Panics
  ///
  /// Panics when the remaining permit count would exceed [`MAX_PERMIT`].
  pub fn add_permit(&self, n: usize) {
    if n == 0 {
      return;
    }
    let rest = self.absorb_deficit(n);
    if rest == 0 {
      return;
    }
    // Checked after the absorption, so a release that only paid down the deficit
    // cannot panic on a count it never reaches.
    assert!(
      rest <= MAX_PERMIT - self.permit.get(),
      "semaphore permit count exceeds MAX_PERMIT"
    );
    // Store before waking: a waker callback may acquire or release permits, and
    // an unassigned permit must never be lost in that re-entry.
    self.permit.set(self.permit.get() + rest);
    self.assign_permit();
  }

  /// Permanently removes up to `n` available permits.
  ///
  /// Returns how many permits were actually removed.
  #[inline]
  pub fn forget_permit(&self, n: usize) -> usize {
    let taken = self.permit.get().min(n);
    self.permit.set(self.permit.get() - taken);
    taken
  }

  /// Tries to take `n` permits without blocking.
  ///
  /// # Panics
  ///
  /// Panics when `n` exceeds [`MAX_PERMIT`].
  #[inline]
  pub fn try_acquire(&self, n: usize) -> Result<SemaphorePermit<'_>, TryAcquireError> {
    assert!(n <= MAX_PERMIT, "{}", REQ_EXCEED_MSG);
    if self.closed.get() {
      return Err(TryAcquireError::Closed);
    }
    if n == 0 {
      return Ok(SemaphorePermit { sem: self, cnt: 0 });
    }
    // A queued waiter always owns the available permits, so serving a barging
    // request here could starve a large front waiter forever.
    if self.waiter_cnt.get() > 0 || self.permit.get() < n {
      return Err(TryAcquireError::NoPermit);
    }
    self.permit.set(self.permit.get() - n);
    Ok(SemaphorePermit { sem: self, cnt: n })
  }

  /// Acquires `n` permits, waiting in FIFO order while they are unavailable.
  ///
  /// # Panics
  ///
  /// Panics when `n` exceeds [`MAX_PERMIT`].
  #[inline]
  pub fn acquire(&self, n: usize) -> AcquireFut<'_> {
    assert!(n <= MAX_PERMIT, "{}", REQ_EXCEED_MSG);
    AcquireFut {
      sem: self,
      waiter: SemWaiter::new(n),
    }
  }

  /// Tries to acquire `na` permits from `self` and `nb` permits from `other`
  /// atomically without blocking.
  pub fn try_acquire_pair<'a>(
    &'a self,
    other: &'a Self,
    na: usize,
    nb: usize,
  ) -> Result<(SemaphorePermit<'a>, SemaphorePermit<'a>), TryAcquireError> {
    try_acquire_pair(self, na, other, nb)
  }

  /// Acquires `na` permits from `self` and `nb` permits from `other` without
  /// holding one semaphore while waiting on the other.
  pub async fn acquire_pair<'a>(
    &'a self,
    other: &'a Self,
    na: usize,
    nb: usize,
  ) -> Result<(SemaphorePermit<'a>, SemaphorePermit<'a>), ClosedError> {
    acquire_pair(self, na, other, nb).await
  }

  /// Owned variant of [`Self::acquire_pair`] for semaphores held in `Rc`.
  ///
  /// The returned permits keep the semaphores alive, so a caller can hold them
  /// across an `.await` or move them into a task without borrowing the owner.
  pub async fn acquire_pair_owned(
    self: &Rc<Self>,
    other: &Rc<Self>,
    na: usize,
    nb: usize,
  ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), ClosedError> {
    let (a, b) = acquire_pair(self, na, other, nb).await?;
    Ok((
      a.into_owned(Rc::clone(self)),
      b.into_owned(Rc::clone(other)),
    ))
  }

  /// Acquires `n` permits, failing with timeout error if `dur` elapses first.
  #[cfg(feature = "hio_exec")]
  pub async fn acquire_timeout(
    &self,
    n: usize,
    dur: Duration,
  ) -> Result<SemaphorePermit<'_>, AcquireTimeoutError> {
    within_deadline(dur, self.acquire(n)).await
  }

  /// Acquires `na` permits from `self` and `nb` from `other`, failing with a
  /// timeout error if `dur` elapses first.
  ///
  /// A timeout or a cancel refunds every permit the paired attempt had already
  /// taken from either semaphore.
  #[cfg(feature = "hio_exec")]
  pub async fn acquire_pair_timeout<'a>(
    &'a self,
    other: &'a Self,
    na: usize,
    nb: usize,
    dur: Duration,
  ) -> Result<(SemaphorePermit<'a>, SemaphorePermit<'a>), AcquireTimeoutError> {
    acquire_pair_timeout(self, na, other, nb, dur).await
  }

  /// Owned variant of [`Self::try_acquire`] for semaphores held in `Rc`.
  ///
  /// The returned permit keeps `self` alive, so a caller can hold it across an
  /// `.await` or move it into a task without borrowing the owner.
  ///
  /// # Panics
  ///
  /// Panics when `n` exceeds [`MAX_PERMIT`].
  #[inline]
  pub fn try_acquire_owned(
    self: &Rc<Self>,
    n: usize,
  ) -> Result<OwnedSemaphorePermit, TryAcquireError> {
    Ok(self.try_acquire(n)?.into_owned(Rc::clone(self)))
  }

  /// Owned variant of [`Self::acquire`] for semaphores held in `Rc`.
  ///
  /// The returned permit keeps `self` alive, so a caller can hold it across an
  /// `.await` or move it into a task without borrowing the owner.
  ///
  /// # Panics
  ///
  /// Panics when `n` exceeds [`MAX_PERMIT`].
  #[inline]
  pub async fn acquire_owned(
    self: &Rc<Self>,
    n: usize,
  ) -> Result<OwnedSemaphorePermit, ClosedError> {
    let permit = self.acquire(n).await?;
    Ok(permit.into_owned(Rc::clone(self)))
  }

  /// Owned variant of [`Self::acquire_timeout`] for semaphores held in `Rc`.
  ///
  /// # Panics
  ///
  /// Panics when `n` exceeds [`MAX_PERMIT`].
  #[cfg(feature = "hio_exec")]
  #[inline]
  pub async fn acquire_timeout_owned(
    self: &Rc<Self>,
    n: usize,
    dur: Duration,
  ) -> Result<OwnedSemaphorePermit, AcquireTimeoutError> {
    let permit = self.acquire_timeout(n, dur).await?;
    Ok(permit.into_owned(Rc::clone(self)))
  }

  /// Owned variant of [`Self::try_acquire_pair`] for semaphores held in `Rc`.
  ///
  /// The returned permits keep the semaphores alive, so a caller can hold them
  /// across an `.await` or move them into a task without borrowing the owner.
  pub fn try_acquire_pair_owned(
    self: &Rc<Self>,
    other: &Rc<Self>,
    na: usize,
    nb: usize,
  ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), TryAcquireError> {
    let (a, b) = try_acquire_pair(self, na, other, nb)?;
    Ok((
      a.into_owned(Rc::clone(self)),
      b.into_owned(Rc::clone(other)),
    ))
  }

  /// Owned variant of [`Self::acquire_pair_timeout`] for semaphores held in
  /// `Rc`.
  ///
  /// A timeout or cancellation refunds every permit already taken, exactly like
  /// the borrowing variant.
  #[cfg(feature = "hio_exec")]
  pub async fn acquire_pair_timeout_owned(
    self: &Rc<Self>,
    other: &Rc<Self>,
    na: usize,
    nb: usize,
    dur: Duration,
  ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), AcquireTimeoutError> {
    let (a, b) = acquire_pair_timeout(self, na, other, nb, dur).await?;
    Ok((
      a.into_owned(Rc::clone(self)),
      b.into_owned(Rc::clone(other)),
    ))
  }

  /// Hands available permits to queued waiters until the permits run out.
  ///
  /// The front waiter takes a partial grant when the release is too small for
  /// it, and stays queued, so a later release completes that same waiter before
  /// any later waiter is served.
  fn assign_permit(&self) {
    loop {
      if self.closed.get() {
        return;
      }
      let avail = self.permit.get();
      if avail == 0 {
        return;
      }
      let waker = {
        let mut waiter_li = self.waiter_li.borrow_mut();
        let Some(waiter) = waiter_li.peek_front() else {
          return;
        };
        // SAFETY: a linked waiter lives in a pinned future until it unlinks or
        // its owning future is dropped, and both remove it from this chain
        // before the future memory is released.
        let waiter = unsafe { waiter.as_ref() };
        let need = waiter.needed.get();
        debug_assert!(need > 0, "a queued waiter must still need permits");
        if avail < need {
          // Partial grant: keep the waiter at the front with a smaller request.
          self.permit.set(0);
          waiter.needed.set(need - avail);
          waiter.assigned.set(waiter.assigned.get() + avail);
          return;
        }
        let _ = waiter_li.pop_front();
        self.waiter_cnt.set(self.waiter_cnt.get() - 1);
        self.permit.set(avail - need);
        waiter.assigned.set(waiter.assigned.get() + need);
        waiter.needed.set(0);
        waiter.node.state.set(WaiterState::Granted);
        waiter.node.waker.take()
      };
      // The chain borrow ended above, so a waker destructor may re-enter `self`.
      if let Some(waker) = waker {
        waker.wake();
      }
    }
  }

  /// Applies `n` released permits against any outstanding limit reduction deficit
  /// and returns the remaining permits available for reuse.
  #[inline]
  fn absorb_deficit(&self, n: usize) -> usize {
    let def = self.deficit.get();
    if def == 0 || n == 0 {
      return n;
    }
    let absorbed = def.min(n);
    self.deficit.set(def - absorbed);
    n - absorbed
  }

  /// Returns `n` permits from a cancelled or released lease.
  ///
  /// A refund may run from a destructor or from a wake callback, so it must
  /// never assert: a caller that already over-released permits caps the count
  /// at [`MAX_PERMIT`] instead of aborting the process. [`Self::assign_permit`]
  /// returns immediately on a closed semaphore, so no closed waiter is woken.
  fn refund_permit(&self, n: usize) {
    let rest = self.absorb_deficit(n);
    if rest == 0 {
      return;
    }
    let total = self.permit.get().saturating_add(rest);
    self.permit.set(total.min(MAX_PERMIT));
    self.assign_permit();
  }
}

/// Tries to acquire `(na, nb)` permits from two single-core semaphores cleanly,
/// refunding immediately if either fails.
///
/// The request never panics: a part larger than [`MAX_PERMIT`] returns
/// `Err(TryAcquireError::NoPermit)`, and when both arguments name the same
/// semaphore a combined `na + nb > MAX_PERMIT` returns `NoPermit` as well (or
/// `Closed` once that semaphore is closed).
pub fn try_acquire_pair<'a>(
  a: &'a Semaphore,
  na: usize,
  b: &'a Semaphore,
  nb: usize,
) -> Result<(SemaphorePermit<'a>, SemaphorePermit<'a>), TryAcquireError> {
  if ptr::eq(a, b) {
    if a.is_closed() {
      return Err(TryAcquireError::Closed);
    }
    let Some(total) = na.checked_add(nb).filter(|&sum| sum <= MAX_PERMIT) else {
      return Err(TryAcquireError::NoPermit);
    };
    let mut both = a.try_acquire(total)?;
    // `both.cnt == total == na + nb >= nb`, so splitting `nb` off always succeeds.
    let second = SemaphorePermit { sem: b, cnt: nb };
    both.cnt -= nb;
    return Ok((both, second));
  }
  if na > MAX_PERMIT || nb > MAX_PERMIT {
    return Err(TryAcquireError::NoPermit);
  }
  let pa = a.try_acquire(na)?;
  match b.try_acquire(nb) {
    Ok(pb) => Ok((pa, pb)),
    Err(err) => {
      drop(pa);
      Err(err)
    }
  }
}

/// Acquires `(na, nb)` permits from two single-core semaphores without holding one
/// lease while blocked on the other.
///
/// Distinct semaphores are ordered by pointer address so concurrent
/// opposite-order callers serialize on the lower address instead of
/// ping-ponging, and any retry yields cooperatively. When both arguments name
/// the same semaphore, the combined request `na + nb` is checked against
/// [`MAX_PERMIT`] and returns `Err(ClosedError)` without panicking if it
/// exceeds the ceiling. A part larger than [`MAX_PERMIT`] is rejected the same
/// way instead of panicking.
pub async fn acquire_pair<'a>(
  a: &'a Semaphore,
  na: usize,
  b: &'a Semaphore,
  nb: usize,
) -> Result<(SemaphorePermit<'a>, SemaphorePermit<'a>), ClosedError> {
  if ptr::eq(a, b) {
    if a.is_closed() {
      return Err(ClosedError);
    }
    let Some(total) = na.checked_add(nb).filter(|&sum| sum <= MAX_PERMIT) else {
      return Err(ClosedError);
    };
    let mut both = a.acquire(total).await?;
    // `both.cnt == total == na + nb >= nb`, so splitting `nb` off always succeeds.
    let second = SemaphorePermit { sem: b, cnt: nb };
    both.cnt -= nb;
    return Ok((both, second));
  }
  if na > MAX_PERMIT || nb > MAX_PERMIT {
    return Err(ClosedError);
  }
  if na == 0 {
    let pa = a.acquire(0).await?;
    let pb = b.acquire(nb).await?;
    return Ok((pa, pb));
  }
  if nb == 0 {
    let pa = a.acquire(na).await?;
    let pb = b.acquire(0).await?;
    return Ok((pa, pb));
  }
  // Canonical pointer order keeps concurrent `acquire_pair(a, b)` and
  // `acquire_pair(b, a)` tasks from alternating in opposite lock orders.
  let swapped = ptr::from_ref(a).addr() > ptr::from_ref(b).addr();
  let (first, n1, second, n2) = if swapped {
    (b, nb, a, na)
  } else {
    (a, na, b, nb)
  };
  let mut contested = false;
  loop {
    if contested {
      yield_once().await;
    }
    contested = true;
    let p1 = first.acquire(n1).await?;
    match second.try_acquire(n2) {
      Ok(p2) => return Ok(if swapped { (p2, p1) } else { (p1, p2) }),
      Err(TryAcquireError::Closed) => return Err(ClosedError),
      Err(TryAcquireError::NoPermit) => {}
    }
    drop(p1);
    let p2 = second.acquire(n2).await?;
    match first.try_acquire(n1) {
      Ok(p1) => return Ok(if swapped { (p2, p1) } else { (p1, p2) }),
      Err(TryAcquireError::Closed) => return Err(ClosedError),
      Err(TryAcquireError::NoPermit) => {}
    }
    drop(p2);
  }
}

/// Races `fut` against `dur`, mapping a closed semaphore or an elapsed deadline.
///
/// The shared mapping keeps [`Semaphore::acquire_timeout`] and
/// [`acquire_pair_timeout`] on one error path.
#[cfg(feature = "hio_exec")]
async fn within_deadline<T, F>(dur: Duration, fut: F) -> Result<T, AcquireTimeoutError>
where
  F: Future<Output = Result<T, ClosedError>>,
{
  match hio_exec::timeout(dur, fut).await {
    Ok(Ok(value)) => Ok(value),
    Ok(Err(ClosedError)) => Err(AcquireTimeoutError::Closed),
    Err(_elapsed) => Err(AcquireTimeoutError::TimedOut),
  }
}

/// Acquires `(na, nb)` permits from two single-core semaphores, giving up after
/// `dur` elapses.
///
/// A closed semaphore resolves to [`AcquireTimeoutError::Closed`], while an
/// expired deadline drops the paired attempt, so every permit already taken is
/// refunded and no waiter stays queued.
#[cfg(feature = "hio_exec")]
pub async fn acquire_pair_timeout<'a>(
  a: &'a Semaphore,
  na: usize,
  b: &'a Semaphore,
  nb: usize,
  dur: Duration,
) -> Result<(SemaphorePermit<'a>, SemaphorePermit<'a>), AcquireTimeoutError> {
  within_deadline(dur, acquire_pair(a, na, b, nb)).await
}

impl Debug for Semaphore {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    // Every field is a plain cell, so the snapshot reads no wait chain.
    f.debug_struct("Semaphore")
      .field("permit", &self.permit.get())
      .field("closed", &self.closed.get())
      .field("waiter_cnt", &self.waiter_cnt.get())
      .finish()
  }
}

mod acquire;
mod permit;
pub use acquire::AcquireFut;
pub use permit::{OwnedSemaphorePermit, SemaphorePermit};

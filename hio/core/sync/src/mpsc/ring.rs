//! Auto-shrinking buffer of the bounded single-core MPSC channel.

use alloc::{collections::VecDeque, vec::Vec};
use core::mem;

/// Capacity of the first lazy buffer allocation.
const INITIAL_CAP: usize = 8;
/// Capacity below which the buffer never shrinks.
const SHRINK_MIN_CAP: usize = 32;
/// Consecutive low-occupancy pops required before a shrink.
const SHRINK_STREAK: usize = 64;
/// Occupancy divisor that marks a pop as low, i.e. `len * 4 <= capacity`.
const SHRINK_RATIO: usize = 4;

/// Growable and shrinkable buffer of the channel.
///
/// The ring starts unallocated, grows towards `max_cap` as values arrive, and
/// halves its capacity after a long run of low-occupancy pops. Every growth
/// allocates exactly the target capacity, so a tiny channel never receives the
/// minimum allocation of `VecDeque::push_back`.
pub(super) struct ShrinkRing<T> {
  /// Buffered values in send order.
  ring: VecDeque<T>,
  /// Consecutive pops seen at or below a quarter occupancy.
  low_streak: usize,
  /// Requested channel capacity, the hard upper bound of `ring.capacity()`.
  max_cap: usize,
}

impl<T> ShrinkRing<T> {
  /// Creates an unallocated buffer bounded by `max_cap`.
  #[inline]
  pub(super) fn new(max_cap: usize) -> Self {
    Self {
      ring: VecDeque::new(),
      low_streak: 0,
      max_cap,
    }
  }

  /// Returns the number of buffered values.
  #[inline]
  pub(super) fn len(&self) -> usize {
    self.ring.len()
  }

  /// Returns the allocated slot count.
  #[inline]
  pub(super) fn capacity(&self) -> usize {
    self.ring.capacity()
  }

  /// Appends `val`, growing the buffer first when it is full.
  ///
  /// The growth branch is outlined so the steady-state push holds no allocator
  /// call and `VecDeque::push_back` cannot inline its own grow into this body.
  #[inline]
  pub(super) fn push(&mut self, val: T) {
    if self.ring.len() == self.ring.capacity() {
      self.grow_and_push(val);
      return;
    }
    self.ring.push_back(val);
  }

  /// Grows the buffer and appends `val` on the cold first-push path.
  #[cold]
  #[inline(never)]
  fn grow_and_push(&mut self, val: T) {
    self.grow();
    self.ring.push_back(val);
  }

  /// Removes and returns the oldest value, noting the lower occupancy.
  #[inline]
  pub(super) fn pop(&mut self) -> Option<T> {
    let val = self.ring.pop_front()?;
    self.note_low();
    Some(val)
  }

  /// Moves up to `limit` oldest values into `out`, noting the lower occupancy.
  pub(super) fn drain_into(&mut self, out: &mut Vec<T>, limit: usize) -> usize {
    let n = limit.min(self.ring.len());
    if n == 0 {
      return 0;
    }
    out.extend(self.ring.drain(..n));
    self.note_low();
    n
  }

  /// Moves the whole buffer out, leaving it unallocated.
  ///
  /// The caller drops the returned deque after every borrow ended, so a value
  /// destructor may re-enter the channel.
  #[inline]
  pub(super) fn take_all(&mut self) -> VecDeque<T> {
    self.low_streak = 0;
    mem::take(&mut self.ring)
  }

  /// Doubles the buffer capacity, capped by `max_cap`.
  ///
  /// A push only reaches this path while `len < max_cap`, so the target always
  /// has room for one more value.
  fn grow(&mut self) {
    let cap = self.ring.capacity();
    let target = if cap == 0 {
      self.max_cap.min(INITIAL_CAP)
    } else {
      cap.saturating_mul(2).min(self.max_cap)
    };
    debug_assert!(target > cap, "a full ring below max capacity must grow");
    let old = mem::replace(&mut self.ring, VecDeque::with_capacity(target));
    self.ring.extend(old);
    // Earlier low-occupancy pops measured a smaller capacity; restart the
    // shrink count so they cannot trigger a shrink right after doubling.
    self.low_streak = 0;
  }

  /// Shrinks the buffer after [`SHRINK_STREAK`] consecutive low-occupancy pops.
  fn note_low(&mut self) {
    let cap = self.ring.capacity();
    let len = self.ring.len();
    if cap > SHRINK_MIN_CAP && len.saturating_mul(SHRINK_RATIO) <= cap {
      self.low_streak += 1;
      if self.low_streak >= SHRINK_STREAK {
        let target = (cap / 2).max(SHRINK_MIN_CAP).max(len.next_power_of_two());
        self.ring.shrink_to(target);
        self.low_streak = 0;
      }
    } else if len.saturating_mul(SHRINK_RATIO) > cap {
      self.low_streak = 0;
    }
  }
}

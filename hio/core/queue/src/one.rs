//! Zero-heap inline two-slot queues with logical capacity 1 (`OneSpsc`, `OneMpsc`, `OneMpmc`).

use core::{
  cell::UnsafeCell,
  mem::{ManuallyDrop, MaybeUninit},
  ptr,
  sync::atomic::{AtomicU8, AtomicU64, Ordering},
};

use crate::{
  backoff::{Backoff, spin_lazy},
  pad::CachePad,
  raw::{MultiConsumer, MultiProducer, RawQueue, RawSelectQueue},
};

const ONE_EMPTY: u8 = 0;
const ONE_FULL: u8 = 1;

/// Zero-heap inline capacity-1 SPSC queue with CAS-free single-slot state handoff.
///
/// The state byte and the payload share one cache line for small `T`: a cap-1
/// ping-pong touches a single line per side instead of two, halving the ownership
/// transfers between producer and consumer. Large payloads spill past 64B, where
/// the extra line is the payload itself and the state still sits with its head.
#[repr(C)]
pub struct OneSpsc<T> {
  state: AtomicU8,
  slot: UnsafeCell<MaybeUninit<T>>,
}

// SAFETY: the single producer writes `slot` only while `state == ONE_EMPTY` and
// the single consumer reads it only while `state == ONE_FULL`; `T: Send` moves
// the value exactly once.
unsafe impl<T: Send> Send for OneSpsc<T> {}
// SAFETY: `Sync` holds under the single-producer / single-consumer contract:
// the `Release`/`Acquire` transitions of `state` hand exclusive payload access
// between the two roles, so they never touch `slot` concurrently.
unsafe impl<T: Send> Sync for OneSpsc<T> {}

impl<T> OneSpsc<T> {
  /// Constructs an empty inline capacity-1 SPSC queue with zero heap allocation.
  #[inline]
  pub const fn new() -> Self {
    Self {
      state: AtomicU8::new(ONE_EMPTY),
      slot: UnsafeCell::new(MaybeUninit::uninit()),
    }
  }
}

impl<T> Default for OneSpsc<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<T> RawQueue for OneSpsc<T> {
  type Item = T;
  const IS_BOUNDED: bool = true;

  #[inline]
  unsafe fn try_push_ptr(&self, src: *const T) -> bool {
    // `Acquire`: the fullness probe pairs with the consumer's `Release` free-space store.
    if self.state.load(Ordering::Acquire) != ONE_EMPTY {
      return false;
    }
    // SAFETY: `state == ONE_EMPTY` grants the single producer exclusive access to `slot`.
    unsafe { ptr::copy_nonoverlapping(src, (*self.slot.get()).as_mut_ptr(), 1) };
    // `Release`: the item-visibility publish pairs with the consumer's `Acquire` probe.
    self.state.store(ONE_FULL, Ordering::Release);
    true
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<T> {
    // `Acquire`: the emptiness probe pairs with the producer's `Release` publish store.
    if self.state.load(Ordering::Acquire) != ONE_FULL {
      return None;
    }
    // SAFETY: producer published `slot` before storing `ONE_FULL`.
    let val = unsafe { (*self.slot.get()).assume_init_read() };
    // `Release`: the free-space publish pairs with the producer's `Acquire` probe.
    self.state.store(ONE_EMPTY, Ordering::Release);
    Some(val)
  }

  #[inline]
  fn len(&self) -> usize {
    // `Acquire`: a selector's post-park emptiness fallback pairs with the publish.
    usize::from(self.state.load(Ordering::Acquire) != ONE_EMPTY)
  }

  #[inline]
  fn cap(&self) -> Option<usize> {
    Some(1)
  }
}

impl<T> RawSelectQueue for OneSpsc<T> {
  type Token = u8;

  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    // `Acquire`: the readiness probe pairs with the producer's `Release` publish store.
    (self.state.load(Ordering::Acquire) == ONE_FULL).then_some(0)
  }

  #[inline]
  unsafe fn read_token(&self, _token: Self::Token) -> T {
    // SAFETY: `try_select` observed `ONE_FULL` and the single consumer claims `slot` once.
    let val = unsafe { (*self.slot.get()).assume_init_read() };
    // `Release`: the free-space publish pairs with the producer's `Acquire` probe.
    self.state.store(ONE_EMPTY, Ordering::Release);
    val
  }
}

impl<T> Drop for OneSpsc<T> {
  fn drop(&mut self) {
    if *self.state.get_mut() != ONE_EMPTY {
      // SAFETY: exclusive `&mut self` drop of single pending item.
      unsafe { (*self.slot.get_mut()).assume_init_drop() };
    }
  }
}

struct OneSlot<T> {
  turn: AtomicU64,
  val: UnsafeCell<MaybeUninit<T>>,
}

impl<T> OneSlot<T> {
  const fn new(turn: u64) -> Self {
    Self {
      turn: AtomicU64::new(turn),
      val: UnsafeCell::new(MaybeUninit::uninit()),
    }
  }
}

/// Two-slot state, turn handoff and drain-on-drop shared by the inline capacity-1
/// MPSC and MPMC queues.
struct OneCore<T> {
  slot_li: [OneSlot<T>; 2],
  tail: CachePad<AtomicU64>,
  head: CachePad<AtomicU64>,
}

impl<T> OneCore<T> {
  #[inline]
  const fn new() -> Self {
    Self {
      slot_li: [OneSlot::new(0), OneSlot::new(1)],
      tail: CachePad::new(AtomicU64::new(0)),
      head: CachePad::new(AtomicU64::new(0)),
    }
  }

  /// Slot owning `ticket`; the two slots alternate by the low bit.
  #[inline]
  fn slot(&self, ticket: u64) -> &OneSlot<T> {
    &self.slot_li[(ticket & 1) as usize]
  }

  /// Reads committed ticket `pos` and recycles its turn for the next lap.
  ///
  /// # Safety
  ///
  /// The caller won exclusive read ownership of `pos` and observed its commit.
  #[inline]
  unsafe fn consume_slot(&self, pos: u64) -> T {
    let slot = self.slot(pos);
    // SAFETY: the caller owns the single read of the committed slot.
    let val = unsafe { (*slot.val.get()).assume_init_read() };
    // `Release`: the free-space publish pairs with the producers' `Acquire` probe.
    slot.turn.store(pos.wrapping_add(2), Ordering::Release);
    val
  }
}

impl<T> Drop for OneCore<T> {
  fn drop(&mut self) {
    let head = *self.head.get_mut();
    let tail = *self.tail.get_mut();
    if tail != head {
      let slot = &mut self.slot_li[(head & 1) as usize];
      if *slot.turn.get_mut() == head.wrapping_add(1) {
        // SAFETY: exclusive `&mut self` drop of a live committed element.
        unsafe { (*slot.val.get_mut()).assume_init_drop() };
      }
    }
  }
}

/// Zero-heap inline capacity-1 MPSC queue.
pub struct OneMpsc<T> {
  core: OneCore<T>,
}

// SAFETY: the per-slot turn stamps enforce single-writer ownership across
// threads; `T: Send` moves each value exactly once.
unsafe impl<T: Send> Send for OneMpsc<T> {}
// SAFETY: `Sync` is sound because producers claim `tail` with a CAS (one owner
// per ticket), the single consumer claims `head`, and every `OneSlot::turn`
// `Release`/`Acquire` handoff grants exclusive payload access until the next
// publish. `T: Send` transfers the value cleanly.
unsafe impl<T: Send> Sync for OneMpsc<T> {}

impl<T> OneMpsc<T> {
  /// Constructs an empty inline capacity-1 MPSC queue.
  #[inline]
  pub const fn new() -> Self {
    Self {
      core: OneCore::new(),
    }
  }
  /// Enqueues `*src`, retrying stale `tail` snapshots and transient CAS failures.
  ///
  /// When `fail_if_claimed` is `true`, a CAS failure whose observed cursor is
  /// already ahead of `head` returns `false` immediately instead of spinning.
  ///
  /// # Safety
  ///
  /// `src` must point to an initialized `T` that moves into the queue on `true`.
  #[inline]
  unsafe fn push_inner(&self, src: *const T, fail_if_claimed: bool) -> bool {
    let mut backoff: Option<Backoff> = None;
    let mut tail = self.core.tail.load(Ordering::Acquire);
    loop {
      // `Acquire`: the fullness probe pairs with the consumer's `Release` head store.
      let head = self.core.head.load(Ordering::Acquire);
      let span = (tail as i64).wrapping_sub(head as i64);
      if span > 0 {
        return false;
      }
      if span < 0 {
        // `tail` lags a completed push+pop lap: reload instead of reporting full.
        spin_lazy(&mut backoff);
        tail = self.core.tail.load(Ordering::Acquire);
        continue;
      }
      let slot = self.core.slot(tail);
      if slot.turn.load(Ordering::Acquire) != tail {
        spin_lazy(&mut backoff);
        tail = self.core.tail.load(Ordering::Acquire);
        continue;
      }
      // `AcqRel`: the ticket claim is the emptiness observable of a selector.
      match self.core.tail.compare_exchange_weak(
        tail,
        tail.wrapping_add(1),
        Ordering::AcqRel,
        Ordering::Acquire,
      ) {
        Ok(pos) => {
          let claimed = self.core.slot(pos);
          // SAFETY: `claimed` turn equals `pos`; writer owns it exclusively until `pos + 1`.
          unsafe { ptr::copy_nonoverlapping(src, (*claimed.val.get()).as_mut_ptr(), 1) };
          // `Release`: the item-visibility publish pairs with the consumer's `Acquire` probe.
          claimed.turn.store(pos.wrapping_add(1), Ordering::Release);
          return true;
        }
        Err(cur) => {
          if fail_if_claimed && (cur as i64).wrapping_sub(head as i64) > 0 {
            return false;
          }
          tail = cur;
          spin_lazy(&mut backoff);
        }
      }
    }
  }
}

impl<T> Default for OneMpsc<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<T> RawQueue for OneMpsc<T> {
  type Item = T;
  const IS_BOUNDED: bool = true;

  #[inline]
  unsafe fn try_push_ptr(&self, src: *const T) -> bool {
    // SAFETY: forwarded from caller's initialized `*src` and producer contract.
    unsafe { self.push_inner(src, false) }
  }

  #[inline]
  unsafe fn try_push_one(&self, item: T) -> Result<(), T> {
    let src = ManuallyDrop::new(item);
    // SAFETY: `*src` transfers only when `push_inner` returns `true`.
    if unsafe { self.push_inner(&raw const *src, true) } {
      Ok(())
    } else {
      Err(ManuallyDrop::into_inner(src))
    }
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<T> {
    let head = self.core.head.load(Ordering::Relaxed);
    let expected = head.wrapping_add(1);
    // `Acquire`: the emptiness probe pairs with the producer's `Release` publish store.
    if self.core.slot(head).turn.load(Ordering::Acquire) != expected {
      return None;
    }
    // SAFETY: producer committed the slot with `Release`.
    let val = unsafe { self.core.consume_slot(head) };
    // `Release`: the free-space publish pairs with the producer's `Acquire` probe.
    self.core.head.store(expected, Ordering::Release);
    Some(val)
  }

  #[inline]
  fn len(&self) -> usize {
    // `Acquire`: a selector's post-park emptiness fallback reads these counters,
    // and the producer's claim is an `AcqRel` RMW, so the pair cannot miss a wake.
    let head = self.core.head.load(Ordering::Acquire);
    let tail = self.core.tail.load(Ordering::Acquire);
    usize::from(tail != head)
  }

  #[inline]
  fn cap(&self) -> Option<usize> {
    Some(1)
  }
}

impl<T> RawSelectQueue for OneMpsc<T> {
  type Token = u64;

  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    let head = self.core.head.load(Ordering::Relaxed);
    // `Acquire`: the readiness probe pairs with the producer's `Release` publish store.
    (self.core.slot(head).turn.load(Ordering::Acquire) == head.wrapping_add(1)).then_some(head)
  }

  #[inline]
  unsafe fn read_token(&self, token: Self::Token) -> T {
    // SAFETY: `token` came from `try_select` while committed on `self` and runs once.
    let val = unsafe { self.core.consume_slot(token) };
    // `Release`: the free-space publish pairs with the producer's `Acquire` probe.
    self
      .core
      .head
      .store(token.wrapping_add(1), Ordering::Release);
    val
  }
}

/// Zero-heap inline capacity-1 MPMC queue.
pub struct OneMpmc<T> {
  core: OneCore<T>,
}

// SAFETY: dual Vyukov slots coordinate multiple producers and consumers safely when `T: Send`.
unsafe impl<T: Send> Send for OneMpmc<T> {}
// SAFETY: all mutations synchronize through `tail`, `head`, and `slot.turn`.
unsafe impl<T: Send> Sync for OneMpmc<T> {}

impl<T> OneMpmc<T> {
  /// Constructs an empty inline capacity-1 MPMC queue.
  #[inline]
  pub const fn new() -> Self {
    Self {
      core: OneCore::new(),
    }
  }

  #[inline]
  fn try_claim_head(&self) -> Option<u64> {
    let mut backoff: Option<Backoff> = None;
    let mut head = self.core.head.load(Ordering::Relaxed);
    loop {
      // `Acquire`: the emptiness probe pairs with the producer's `Release` publish store.
      let turn = self.core.slot(head).turn.load(Ordering::Acquire);
      let expected = head.wrapping_add(1);
      let diff = (turn as i64).wrapping_sub(expected as i64);
      if diff == 0 {
        // `AcqRel`: the free-space head claim pairs with a blocked producer's probe.
        match self.core.head.compare_exchange_weak(
          head,
          expected,
          Ordering::AcqRel,
          Ordering::Relaxed,
        ) {
          Ok(pos) => return Some(pos),
          Err(cur) => {
            head = cur;
            spin_lazy(&mut backoff);
          }
        }
      } else if diff < 0 {
        return None;
      } else {
        head = self.core.head.load(Ordering::Relaxed);
        spin_lazy(&mut backoff);
      }
    }
  }
  /// Enqueues `*src`, retrying stale `tail` snapshots and transient CAS failures.
  ///
  /// When `fail_if_claimed` is `true`, a CAS failure whose observed cursor is
  /// already ahead of `head` returns `false` immediately instead of spinning.
  ///
  /// # Safety
  ///
  /// `src` must point to an initialized `T` that moves into the queue on `true`.
  #[inline]
  unsafe fn push_inner(&self, src: *const T, fail_if_claimed: bool) -> bool {
    let mut backoff: Option<Backoff> = None;
    let mut tail = self.core.tail.load(Ordering::Relaxed);
    loop {
      // A slot still owned by the previous consumer is spun on, not a wake edge.
      let turn = self.core.slot(tail).turn.load(Ordering::Acquire);
      let diff = (turn as i64).wrapping_sub(tail as i64);
      if diff == 0 {
        // `Acquire`: the fullness probe pairs with the consumer's `Release` head publish.
        let head = self.core.head.load(Ordering::Acquire);
        let span = (tail as i64).wrapping_sub(head as i64);
        if span > 0 {
          return false;
        }
        if span < 0 {
          // Stale `tail`: a finished push+pop lap advanced `head` past the snapshot.
          tail = self.core.tail.load(Ordering::Relaxed);
          spin_lazy(&mut backoff);
          continue;
        }
        // `AcqRel`: the ticket claim is the emptiness observable of a selector.
        match self.core.tail.compare_exchange_weak(
          tail,
          tail.wrapping_add(1),
          Ordering::AcqRel,
          Ordering::Relaxed,
        ) {
          Ok(pos) => {
            let claimed = self.core.slot(pos);
            // SAFETY: exclusive ownership of `claimed` before publishing `pos + 1`.
            unsafe { ptr::copy_nonoverlapping(src, (*claimed.val.get()).as_mut_ptr(), 1) };
            // `Release`: the item-visibility publish pairs with the consumer's `Acquire` probe.
            claimed.turn.store(pos.wrapping_add(1), Ordering::Release);
            return true;
          }
          Err(cur) => {
            if fail_if_claimed && (cur as i64).wrapping_sub(head as i64) > 0 {
              return false;
            }
            tail = cur;
            spin_lazy(&mut backoff);
          }
        }
      } else if diff < 0 {
        let head = self.core.head.load(Ordering::Acquire);
        if (tail as i64).wrapping_sub(head as i64) > 0 {
          return false;
        }
        tail = self.core.tail.load(Ordering::Relaxed);
        spin_lazy(&mut backoff);
      } else {
        tail = self.core.tail.load(Ordering::Relaxed);
        spin_lazy(&mut backoff);
      }
    }
  }
}

impl<T> Default for OneMpmc<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<T> RawQueue for OneMpmc<T> {
  type Item = T;
  const IS_BOUNDED: bool = true;

  #[inline]
  unsafe fn try_push_ptr(&self, src: *const T) -> bool {
    // SAFETY: forwarded from caller's initialized `*src` and producer contract.
    unsafe { self.push_inner(src, false) }
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<T> {
    let pos = self.try_claim_head()?;
    // SAFETY: winning the `head` CAS grants the exclusive read of `pos`.
    Some(unsafe { self.core.consume_slot(pos) })
  }

  #[inline]
  fn len(&self) -> usize {
    // `Acquire`: a selector's post-park emptiness fallback reads these counters,
    // and the producer's claim is an `AcqRel` RMW, so the pair cannot miss a wake.
    let head = self.core.head.load(Ordering::Acquire);
    let tail = self.core.tail.load(Ordering::Acquire);
    usize::from(tail != head)
  }

  #[inline]
  unsafe fn try_push_one(&self, item: T) -> Result<(), T> {
    let src = ManuallyDrop::new(item);
    // SAFETY: `*src` transfers only when `push_inner` returns `true`.
    if unsafe { self.push_inner(&raw const *src, true) } {
      Ok(())
    } else {
      Err(ManuallyDrop::into_inner(src))
    }
  }

  #[inline]
  fn cap(&self) -> Option<usize> {
    Some(1)
  }
}

impl<T> RawSelectQueue for OneMpmc<T> {
  type Token = u64;
  const CLAIM_ON_SELECT: bool = true;

  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    self.try_claim_head()
  }

  #[inline]
  unsafe fn read_token(&self, token: Self::Token) -> T {
    // SAFETY: caller owns claimed `token` and consumes once.
    unsafe { self.core.consume_slot(token) }
  }
}

impl<T> MultiProducer for OneMpsc<T> {}
impl<T> MultiProducer for OneMpmc<T> {}
impl<T> MultiConsumer for OneMpmc<T> {}

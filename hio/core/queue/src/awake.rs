//! Four-state atomic awake flag (plus `CLOSED` bit) shared by loop wake handles.
//!
//! This is deliberately separate from [`crate::SleepGate`]. A driver wake is
//! level-triggered: the sender probes a loop that may already be running, so
//! the flag needs an `AWAKE` fast path that skips the syscall without ever
//! arming. [`crate::SleepGate`] is instead armed only by a consumer that has
//! already decided to park, so it has no running state. Only driver wake
//! handles use this flag; UI loops, runtime cores (`hio_exec::CoreState`) and
//! channel selectors use [`crate::SleepGate`].

#[cfg(miri)]
use core::sync::atomic::fence;
use core::{
  mem::{align_of, size_of},
  sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
};

use crate::{backoff::Backoff, barrier::park_fence, pad::CachePad};

/// Target loop is asleep or about to sleep.
const IDLE: u8 = 0;
/// A sender claimed the wake and its kernel call is still in flight.
const PENDING: u8 = 1;
/// A sender's kernel wake call succeeded and awaits the target loop's drain.
const NOTIFIED: u8 = 2;
/// Target loop is running and needs no notification.
const AWAKE: u8 = 4;
/// Owning loop dropped; later wakes become no-ops.
const CLOSED: u8 = 8;

/// Bits indicating a wake is in flight or already accepted by the kernel.
const WAKE_MASK: u8 = PENDING | NOTIFIED;

/// Backoff steps one sender spends on an in-flight `PENDING` claim.
///
/// The sequence is the crate's adaptive [`Backoff`]: a few spin steps first,
/// then thread yields (`spin_loop` under `no_std`). A claim that settles inside
/// the budget saves the second syscall; a claimer that is descheduled or fails
/// past it costs one redundant syscall instead of a lost wake.
const CLAIM_WAIT_STEP_CNT: u32 = 8;

/// How an in-flight `PENDING` claim of another sender settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Claim {
  /// The wake was accepted (`NOTIFIED`), the loop woke (`AWAKE`), or it closed (`CLOSED`).
  Delivered,
  /// The record returned to `IDLE`, so it is free to claim again.
  Withdrawn,
}

/// Shared awake state of one target loop.
///
/// State transitions pack `IDLE`, `PENDING`, `NOTIFIED`, `AWAKE`, and `CLOSED`
/// into a single cache-padded byte so `WakeGate` reads liveness and wake state
/// from one cache line:
/// - `IDLE -> PENDING`: first sender claims the wake syscall via [`Self::mark_notified`].
/// - `PENDING -> NOTIFIED`: claimer confirms syscall acceptance via [`Self::confirm_notified`].
/// - `PENDING -> IDLE`: claimer rolls back a failed syscall via [`Self::unmark_notified`].
/// - `AWAKE` / `NOTIFIED`: subsequent senders return `true` immediately in O(1) without waiting.
/// - `CLOSED`: sticky bit; once set, all wake attempts return `true` without syscalls.
///
/// Atomic ordering invariants:
/// - [`Self::mark_notified`] uses `AcqRel` compare-exchange on `IDLE -> PENDING`
///   and on `AWAKE`/`NOTIFIED` paths so a producer's prior push orders before a
///   racing [`Self::reset_to_idle`]'s drain.
/// - [`Self::confirm_notified`] uses a `Release` compare-exchange `PENDING -> NOTIFIED`.
/// - [`Self::unmark_notified`] uses an `AcqRel` compare-exchange `PENDING -> IDLE`.
/// - [`Self::reset_to_idle`] preserves `CLOSED` and clears `AWAKE | PENDING | NOTIFIED`
///   with `AcqRel`, returning whether `PENDING` or `NOTIFIED` raced with going idle.
/// - [`Self::set_awake`] preserves `CLOSED`, clears `WAKE_MASK`, and sets `AWAKE`
///   with `Release`.
///
/// The state word gets its own cache line: senders bounce it across cores on
/// every wake, so co-locating it with a loop's other fields would false-share
/// those lines.
pub struct AwakeFlag(CachePad<AtomicU8>);

impl Default for AwakeFlag {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl AwakeFlag {
  /// Creates a fresh loop flag that is already awake.
  ///
  /// A fresh loop has not slept yet, so a wake before its first turn is
  /// consumed by the loop as part of that turn.
  #[inline]
  pub const fn new() -> Self {
    Self(CachePad::new(AtomicU8::new(AWAKE)))
  }

  /// Marks the owning loop as closed while preserving its state bits.
  #[inline]
  pub fn close(&self) {
    self.0.fetch_or(CLOSED, Ordering::AcqRel);
  }

  /// Whether the owning loop was closed.
  ///
  /// The acquire load pairs with the release half of [`Self::close`].
  #[inline]
  pub fn is_closed(&self) -> bool {
    (self.0.load(Ordering::Acquire) & CLOSED) != 0
  }

  /// Marks the target as running and clears any pending or notified bit.
  #[inline]
  pub fn set_awake(&self) {
    let mut cur = self.0.load(Ordering::Relaxed);
    while let Err(next) = self.0.compare_exchange_weak(
      cur,
      (cur & CLOSED) | AWAKE,
      Ordering::Release,
      Ordering::Relaxed,
    ) {
      cur = next;
    }
  }

  /// Marks the target idle and reports a pending or notified wake that raced with it.
  #[inline]
  pub fn reset_to_idle(&self) -> bool {
    let mut cur = self.0.load(Ordering::Acquire);
    loop {
      match self
        .0
        .compare_exchange_weak(cur, cur & CLOSED, Ordering::AcqRel, Ordering::Acquire)
      {
        Ok(prev) => return (prev & WAKE_MASK) != 0,
        Err(next) => cur = next,
      }
    }
  }

  /// Records a wake and reports whether the target already needs no syscall.
  ///
  /// - `CLOSED`: returns `true` immediately without touching the word.
  /// - `AWAKE` / `NOTIFIED`: ensures `NOTIFIED` is published with an `AcqRel`
  ///   RMW and returns `true` immediately in O(1) with zero waiting.
  /// - `IDLE`: transitions `IDLE -> PENDING` and returns `false` so the caller
  ///   performs the wake syscall (then calls [`Self::confirm_notified`] on
  ///   success or [`Self::unmark_notified`] on failure).
  /// - `PENDING`: waits briefly for the in-flight claim to settle to `NOTIFIED`,
  ///   `AWAKE`, `CLOSED`, or `IDLE`.
  #[inline]
  pub fn mark_notified(&self) -> bool {
    let mut cur = self.0.load(Ordering::Acquire);
    loop {
      if (cur & CLOSED) != 0 {
        return true;
      }
      if (cur & (AWAKE | NOTIFIED)) != 0 {
        // Keep `NOTIFIED` published with an `AcqRel` RMW so a racing
        // `reset_to_idle` observes this wake rather than sleeping through it.
        match self
          .0
          .compare_exchange_weak(cur, cur | NOTIFIED, Ordering::AcqRel, Ordering::Acquire)
        {
          Ok(_) => return true,
          Err(next) => cur = next,
        }
        continue;
      }
      if cur == IDLE {
        // Claim ownership of the kernel wake call.
        match self
          .0
          .compare_exchange_weak(IDLE, PENDING, Ordering::AcqRel, Ordering::Acquire)
        {
          Ok(_) => return false,
          Err(next) => cur = next,
        }
        continue;
      }
      // `cur == PENDING`: another sender's syscall is still in flight.
      return self.await_claim_and_retry();
    }
  }

  /// Waits for an in-flight `PENDING` claim to settle and re-claims if needed.
  #[cold]
  fn await_claim_and_retry(&self) -> bool {
    match self.await_claim() {
      Some(Claim::Delivered) => true,
      Some(Claim::Withdrawn) | None => {
        // Re-claim a withdrawn record so the loop's next `reset_to_idle` still
        // reports a pending wake. A failed exchange means another sender claimed
        // the record, the loop woke/closed, or a kernel wake was confirmed.
        match self
          .0
          .compare_exchange(IDLE, PENDING, Ordering::AcqRel, Ordering::Acquire)
        {
          Ok(_) => false,
          Err(state) => (state & (CLOSED | AWAKE | NOTIFIED)) != 0,
        }
      }
    }
  }

  /// Waits for an in-flight `PENDING` claim to settle.
  ///
  /// Returns [`Claim::Delivered`] once the wake is confirmed (`NOTIFIED`), the
  /// loop stored `AWAKE`, or the gate closed (`CLOSED`); returns
  /// [`Claim::Withdrawn`] once the record returned to `IDLE`.
  #[cold]
  fn await_claim(&self) -> Option<Claim> {
    let mut backoff = Backoff::new();
    for _ in 0..CLAIM_WAIT_STEP_CNT {
      let state = self.0.load(Ordering::Acquire);
      if (state & (CLOSED | AWAKE | NOTIFIED)) != 0 {
        return Some(Claim::Delivered);
      }
      if state == IDLE {
        return Some(Claim::Withdrawn);
      }
      backoff.snooze();
    }
    None
  }

  /// Confirms that the kernel accepted the wake claimed by [`Self::mark_notified`].
  ///
  /// Transitions `PENDING -> NOTIFIED` so concurrent senders return `true`
  /// immediately in O(1) without waiting or issuing duplicate syscalls. If the
  /// loop already woke, closed, or reset to `IDLE`, the exchange is a no-op.
  #[inline]
  pub fn confirm_notified(&self) {
    let _ = self
      .0
      .compare_exchange(PENDING, NOTIFIED, Ordering::Release, Ordering::Relaxed);
  }

  /// Withdraws a pending wake whose syscall failed.
  ///
  /// Only a flag that still holds exactly `PENDING` is withdrawn; `NOTIFIED`,
  /// `AWAKE`, `IDLE`, and `CLOSED` states are left untouched.
  #[inline]
  pub fn unmark_notified(&self) {
    let _ = self
      .0
      .compare_exchange(PENDING, IDLE, Ordering::AcqRel, Ordering::Relaxed);
  }
}

/// Wake gate shared by every backend wake handle.
///
/// Packs the awake state machine and the closed bit into a single
/// [`CachePad<AtomicU8>`] via [`AwakeFlag`], eliminating the separate cache line
/// previously occupied by `closed: AtomicBool`.
pub struct WakeGate {
  awake: AwakeFlag,
}

const _: () = {
  assert!(align_of::<AwakeFlag>() == align_of::<CachePad<u8>>());
  assert!(size_of::<WakeGate>() == align_of::<AwakeFlag>());
};

impl Default for WakeGate {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl WakeGate {
  /// Creates a gate for a live loop that is already awake.
  #[inline]
  pub const fn new() -> Self {
    Self {
      awake: AwakeFlag::new(),
    }
  }

  /// Marks the owning loop as gone so later wakes become no-ops.
  #[inline]
  pub fn close(&self) {
    self.awake.close();
  }

  /// Whether the owning loop was closed.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.awake.is_closed()
  }

  /// Starts one wake and reports whether it already needs no kernel call.
  ///
  /// Closed, `AWAKE`, and `NOTIFIED` gates all report `true` in O(1) from the
  /// single padded atomic byte.
  #[inline]
  pub fn start_wake(&self) -> bool {
    self.awake.mark_notified()
  }

  /// Confirms that the kernel accepted the wake claimed by [`Self::start_wake`].
  #[inline]
  pub fn confirm_wake(&self) {
    self.awake.confirm_notified();
  }

  /// Withdraws the pending bit of a wake whose kernel call failed.
  #[inline]
  pub fn withdraw_wake(&self) {
    self.awake.unmark_notified();
  }

  /// Marks the owning loop as running.
  #[inline]
  pub fn set_awake(&self) {
    self.awake.set_awake();
  }

  /// Marks the owning loop idle and reports a racing notification.
  #[inline]
  pub fn reset_to_idle(&self) -> bool {
    self.awake.reset_to_idle()
  }
}

/// Coalesced producer-to-loop wake latch with RAII rollback on wake failure.
///
/// Multiple worker completions reuse one armed signal until the owning loop
/// drains via [`Self::disarm`] (recheck pattern) or [`Self::clear`] +
/// [`Self::take`] (two-step drain loop). If a `wake` callback returns `Err` or
/// unwinds, the RAII rollback clears the armed flag and increments
/// [`Self::err_cnt`] so the next completion retries waking the loop instead of
/// leaving work stranded behind a permanently armed bit.
pub struct CoalescedWake {
  armed: CachePad<AtomicBool>,
  err_cnt: AtomicUsize,
}

impl Default for CoalescedWake {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Drop guard that rolls [`CoalescedWake`] back when `wake()` fails or unwinds.
struct WakeRollback<'a> {
  gate: &'a CoalescedWake,
  armed: bool,
}

impl Drop for WakeRollback<'_> {
  #[inline]
  fn drop(&mut self) {
    if self.armed {
      self.gate.err_cnt.fetch_add(1, Ordering::Relaxed);
      self.gate.armed.store(false, Ordering::Release);
    }
  }
}

impl CoalescedWake {
  /// Creates an unarmed coalesced wake latch.
  #[inline]
  pub const fn new() -> Self {
    Self {
      armed: CachePad::new(AtomicBool::new(false)),
      err_cnt: AtomicUsize::new(0),
    }
  }

  /// Attempts to claim the wake latch and invoke `wake`.
  ///
  /// Returns `Ok(false)` when a wake is already armed, `Ok(true)` when `wake`
  /// ran and succeeded, or `Err(err)` after rolling the armed bit back and
  /// recording the failure in [`Self::err_cnt`].
  #[inline]
  pub fn try_wake<E>(&self, wake: impl FnOnce() -> Result<(), E>) -> Result<bool, E> {
    // Miri does not model the implicit StoreLoad barrier of x86/AArch64
    // read-modify-write instructions against the consumer's `park_fence`.
    #[cfg(miri)]
    fence(Ordering::SeqCst);
    if self.armed.swap(true, Ordering::SeqCst) {
      return Ok(false);
    }
    let mut rollback = WakeRollback {
      gate: self,
      armed: true,
    };
    wake()?;
    rollback.armed = false;
    Ok(true)
  }

  /// Convenience wrapper over [`Self::try_wake`] for worker loops whose only
  /// response to a failed wake is rollback and counting in [`Self::err_cnt`].
  ///
  /// Returns `true` iff this call claimed the latch and `wake` returned `Ok`.
  #[inline]
  pub fn notify<E>(&self, wake: impl FnOnce() -> Result<(), E>) -> bool {
    matches!(self.try_wake(wake), Ok(true))
  }

  /// Clears the armed flag and executes [`park_fence`] before
  /// the consumer rechecks whether its completion queue is empty.
  #[inline]
  pub fn disarm(&self) {
    self.armed.store(false, Ordering::Release);
    park_fence();
  }

  /// Clears the armed flag before a drain pass paired with [`Self::take`].
  #[inline]
  pub fn clear(&self) {
    self.armed.store(false, Ordering::SeqCst);
  }

  /// Consumes the armed flag after a drain pass and reports whether a worker
  /// raced to arm a new wake.
  #[inline]
  pub fn take(&self) -> bool {
    self.armed.swap(false, Ordering::SeqCst)
  }

  /// Number of failed or panicked `wake` invocations rolled back so far.
  #[inline]
  pub fn err_cnt(&self) -> usize {
    self.err_cnt.load(Ordering::Relaxed)
  }

  /// Whether the wake latch is currently armed.
  #[inline]
  pub fn is_armed(&self) -> bool {
    self.armed.load(Ordering::Acquire)
  }
}

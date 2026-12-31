//! 64-byte in-flight slot, packed generation key and orphan reclaim context.
//!
//! One slot tracks one operation from submission to completion inside a single
//! cache line. The context starts at offset zero, so a platform overlay such as
//! a Windows `OVERLAPPED` or a Linux `iovec` pair shares the slot address. The
//! slot is `!Send + !Sync`: an orphaned payload that is not cross-core safe,
//! such as an `Rc` frame handle, must drop on the core that owns it.

use alloc::boxed::Box;
use core::{
  fmt::{self, Debug, Formatter},
  marker::PhantomData,
  mem::{MaybeUninit, align_of, offset_of, size_of, transmute},
  ptr::NonNull,
  task::Waker,
};

use hio_trait::{assert_align, assert_size};

use crate::key;
pub use crate::key::{GenKey as SlotKey, IN_FLIGHT_GEN_MAX};

/// Bytes in the slot context, matching the widest platform overlay.
const CTX_SIZE: usize = 32;

/// Alignment of the slot context and of every inline payload.
const CTX_ALIGN: usize = 8;

/// Bytes of the context left for an inline payload beside the destructor.
const ORPHAN_INLINE_CAP: usize = CTX_SIZE - size_of::<*mut u8>();

/// Low bits of packed `InFlightSlot::meta` that hold the [`SlotState`].
const STATE_MASK: u8 = 0x7f;

/// High bit of the state byte set while `ctx` holds an orphan.
const HAS_ORPHAN_CTX: u8 = 0x80;

/// Align every inline orphan payload must satisfy.
const ORPHAN_INLINE_ALIGN: usize = CTX_ALIGN;

/// Bytes in one in-flight slot, exactly one cache line.
const SLOT_SIZE: usize = 64;

/// Alignment of one in-flight slot.
const SLOT_ALIGN: usize = 64;

/// State of one in-flight slot.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SlotState {
  /// Reusable; no operation owns the slot.
  Free = 0,
  /// Handed to the kernel, not yet polled by its future.
  Submitted = 1,
  /// The future polled and registered a waker.
  Waiting = 2,
  /// First completion arrived, but the kernel still references the buffer.
  PendingNotif = 3,
  /// Final completion arrived; the owner has not harvested it yet.
  Completed = 4,
  /// The future was dropped; the slot frees the payload on completion.
  Orphan = 5,
  /// Orphan waiting for the second completion of a zero-copy send.
  OrphanNotif = 6,
}

assert_size!(SlotState, 1);

/// Orphan payload plus the destructor that releases it on this core.
///
/// The raw pointer field keeps the context `!Send + !Sync` at zero size cost,
/// so a slot holding a non cross-core payload cannot leave its core.
#[repr(C, align(8))]
#[derive(Clone, Copy)]
struct OrphanCtx {
  inline_buf: [MaybeUninit<u8>; ORPHAN_INLINE_CAP],
  /// Destructor of the payload at the start of `inline_buf`.
  drop_fn: unsafe fn(*mut OrphanCtx),
  _not_send: PhantomData<*mut ()>,
}

const _: () = assert!(size_of::<OrphanCtx>() == CTX_SIZE);

/// 32 B reclaim context shared by the platform overlay and the orphan path.
///
/// Written as a union so either view can be active without a runtime tag. The
/// orphan destructor is installed only together with `HAS_ORPHAN_CTX`, and the
/// flag is always cleared before the destructor runs.
#[repr(C, align(8))]
pub union SlotCtx {
  /// Raw view handed to the kernel: `OVERLAPPED`, `iovec` pair, and so on.
  raw: [MaybeUninit<u8>; CTX_SIZE],
  /// Orphan payload handed over by a dropped future.
  orphan: OrphanCtx,
}
// The fields stay private: the platform overlay is reached through
// `InFlightSlot::raw_ctx_ptr`, and the orphan payload through `InFlightSlot`
// itself, so no caller can read a union variant that is not active.

assert_size!(SlotCtx, CTX_SIZE);
assert_align!(SlotCtx, CTX_ALIGN);

impl Debug for SlotCtx {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    f.write_str("SlotCtx { .. }")
  }
}

/// Releases an inline payload stored in the context buffer.
///
/// # Safety
///
/// `ctx` must address a live `R` written by [`SlotCtx::store_orphan`], and the
/// call must happen exactly once for that write.
unsafe fn drop_inline<R>(ctx: *mut OrphanCtx) {
  // SAFETY: the caller guarantees a live inline `R` at the context start.
  unsafe { ctx.cast::<R>().drop_in_place() };
}

/// Releases a boxed payload whose owned pointer sits in the context buffer.
///
/// # Safety
///
/// `ctx` must address the `*mut R` written by [`SlotCtx::store_orphan`], and
/// the call must happen exactly once for that write.
unsafe fn drop_boxed<R>(ctx: *mut OrphanCtx) {
  // SAFETY: `ctx` starts with the owned pointer written by `store_orphan`.
  let boxed = unsafe { ctx.cast::<*mut R>().read() };
  // SAFETY: `boxed` came from `Box::into_raw` and is released once here.
  drop(unsafe { Box::from_raw(boxed) });
}

impl SlotCtx {
  /// Creates an uninitialized context.
  #[inline]
  const fn empty() -> Self {
    Self {
      raw: [MaybeUninit::uninit(); CTX_SIZE],
    }
  }

  /// Whether a payload of type `R` fits the inline buffer.
  #[inline]
  pub const fn is_inline<R>() -> bool {
    size_of::<R>() <= ORPHAN_INLINE_CAP && align_of::<R>() <= ORPHAN_INLINE_ALIGN
  }

  /// Raw 32 B view for the platform overlay.
  #[inline]
  fn raw_ptr(&mut self) -> *mut [MaybeUninit<u8>; CTX_SIZE] {
    // A raw projection of a union field only forms an address, so it needs no
    // `unsafe` block; `&mut self` grants exclusive access to the context.
    &raw mut self.raw
  }

  /// Moves `raw` into the context and installs its destructor.
  ///
  /// Small payloads stay inline with no allocation; larger ones are boxed and
  /// released by the same destructor on the owning core.
  fn store_orphan<R: 'static>(&mut self, raw: R) {
    // `orphan` is 8-byte aligned and `inline_buf` starts at its offset zero, so
    // every payload `is_inline` accepted is written at a legal address.
    let base = &raw mut self.orphan;
    let drop_fn: unsafe fn(*mut OrphanCtx) = if Self::is_inline::<R>() {
      // SAFETY: `base` is aligned and large enough for `R`, and the matching
      // destructor is installed below.
      unsafe { base.cast::<R>().write(raw) };
      drop_inline::<R>
    } else {
      // Allocate before touching `ctx`, so a failed allocation cannot leave a
      // half-written context behind.
      let boxed = Box::into_raw(Box::new(raw));
      // SAFETY: `base` is 8-byte aligned and stores the owned pointer, which the
      // matching destructor reads back.
      unsafe { base.cast::<*mut R>().write(boxed) };
      drop_boxed::<R>
    };
    // SAFETY: `orphan` is the active union member and `drop_fn` now describes
    // the payload written above.
    unsafe { (&raw mut self.orphan.drop_fn).write(drop_fn) };
  }

  /// Releases the orphan payload.
  ///
  /// # Safety
  ///
  /// The context must hold a payload stored by [`SlotCtx::store_orphan`] that
  /// has not been released yet, and the caller must clear the owning slot's
  /// `HAS_ORPHAN_CTX` flag before calling this.
  unsafe fn drop_orphan(&mut self) {
    // SAFETY: `orphan` is the active union member and `drop_fn` was installed
    // together with the live payload.
    let drop_fn = unsafe { (&raw const self.orphan.drop_fn).read() };
    // SAFETY: the context start is the payload address `drop_fn` expects, and
    // the caller guarantees the payload is still live.
    unsafe { drop_fn(&raw mut self.orphan) };
  }
}

/// What the owner must do after a completion step.
#[derive(Debug)]
pub enum CompleteAction {
  /// Nothing to do.
  None,
  /// Wake the future that registered this waker.
  Wake(Waker),
  /// The slot may return to the free list.
  ReleaseSlot,
}

/// Packs `[state_raw: u8, kind: u8, aux: u16]` into one 4-byte metadata word.
#[inline]
const fn pack_meta(state_raw: u8, kind: u8, aux: u16) -> u32 {
  (state_raw as u32) | ((kind as u32) << 8) | ((aux as u32) << 16)
}

/// One operation's slot, pinned to a single cache line.
///
/// `ctx` sits at offset zero so a platform overlay pointer equals the slot
/// pointer, and the layout is asserted to 64 B with no padding.
#[derive(Debug)]
#[repr(C, align(64))]
pub struct InFlightSlot {
  ctx: SlotCtx,
  waker: Option<Waker>,
  r#gen: u32,
  /// Packed `[state_raw: u8, kind: u8, aux: u16]` in one 4-byte word so every
  /// read and write matches width and avoids store-to-load forwarding stalls.
  meta: u32,
  res: i32,
  cqe_flag: u32,
}

assert_size!(InFlightSlot, SLOT_SIZE);
assert_align!(InFlightSlot, SLOT_ALIGN);
const _: () = assert!(offset_of!(InFlightSlot, ctx) == 0);
// Keeps `gen` and `meta` adjacent in the final metadata words of `InFlightSlot`.
const _: () = assert!(
  offset_of!(InFlightSlot, r#gen) % 8 == 0
    && offset_of!(InFlightSlot, meta) == offset_of!(InFlightSlot, r#gen) + 4
);

impl InFlightSlot {
  /// Creates a free slot carrying generation `gen`.
  #[inline]
  pub const fn new(r#gen: u32) -> Self {
    Self {
      ctx: SlotCtx::empty(),
      waker: None,
      r#gen,
      meta: SlotState::Free as u32,
      res: 0,
      cqe_flag: 0,
    }
  }

  /// Low byte of `meta` holding the state and orphan-context flag.
  #[inline]
  const fn state_raw(&self) -> u8 {
    self.meta as u8
  }

  /// Generation that guards this slot index.
  #[inline]
  pub const fn r#gen(&self) -> u32 {
    self.r#gen
  }

  /// Reads the generation through a raw pointer, forming no reference.
  ///
  /// # Safety
  ///
  /// `ptr` must address a live slot.
  #[inline]
  pub unsafe fn gen_raw(ptr: NonNull<Self>) -> u32 {
    // SAFETY: `ptr` addresses a live slot, and a raw projection reads only the
    // generation word.
    unsafe { (&raw const (*ptr.as_ptr()).r#gen).read() }
  }

  /// Reads the raw state byte through a 4-byte `meta` load, matching the 4-byte
  /// store width of [`Self::arm`] and `Self::finish_free` to avoid STLF stalls.
  ///
  /// # Safety
  ///
  /// `ptr` must address a live slot.
  #[inline]
  pub(crate) unsafe fn state_raw_ptr(ptr: NonNull<Self>) -> u8 {
    // SAFETY: `ptr` addresses a live slot and reading `meta` matches its 4-byte store width.
    unsafe { (&raw const (*ptr.as_ptr()).meta).read() as u8 }
  }

  /// Whether a `state_raw` byte names a non-free (occupied) slot.
  #[inline]
  pub(crate) const fn raw_is_occupied(state_raw: u8) -> bool {
    state_raw & STATE_MASK != 0
  }

  /// Whether a `state_raw` byte names [`SlotState::Completed`].
  #[inline]
  pub(crate) const fn raw_is_completed(state_raw: u8) -> bool {
    (state_raw & STATE_MASK) == SlotState::Completed as u8
  }

  /// Current state, without the orphan-context flag.
  #[inline]
  pub const fn state(&self) -> SlotState {
    // SAFETY: the low `STATE_MASK` bits are written only by `arm` (via
    // `pack_meta`), `set_state`, and `finish_free`, each storing one of the
    // seven `SlotState` discriminants (`0..=6`). `abandon` only ORs in the
    // `HAS_ORPHAN_CTX` high bit, which the mask drops. Every caller must keep
    // the state byte within `0..=6`; an out-of-range byte is a broken
    // invariant, not a free slot.
    unsafe { transmute::<u8, SlotState>(self.state_raw() & STATE_MASK) }
  }

  /// Operation kind tag chosen by the driver.
  #[inline]
  pub const fn kind(&self) -> u8 {
    (self.meta >> 8) as u8
  }

  /// Operation auxiliary tag chosen by the driver.
  #[inline]
  pub const fn aux(&self) -> u16 {
    (self.meta >> 16) as u16
  }

  /// Whether `ctx` holds an orphan payload awaiting release.
  #[inline]
  pub const fn has_orphan_ctx(&self) -> bool {
    self.state_raw() & HAS_ORPHAN_CTX != 0
  }

  /// Raw context view of this slot.
  #[inline]
  pub fn ctx_raw_ptr(&mut self) -> *mut [MaybeUninit<u8>; CTX_SIZE] {
    self.ctx.raw_ptr()
  }

  /// Raw context view of `slot`, without forming a reference to it.
  #[inline]
  pub fn raw_ctx_ptr(slot: NonNull<Self>) -> *mut [MaybeUninit<u8>; CTX_SIZE] {
    // `ctx` is pinned at offset zero, so the slot pointer already addresses it.
    slot.as_ptr().cast()
  }

  /// Writes the state while preserving the orphan-context flag, `kind`, and `aux`.
  #[inline]
  fn set_state(&mut self, state: SlotState) {
    self.meta = (self.meta & !u32::from(STATE_MASK)) | (state as u32);
  }

  /// Clears the orphan-context flag before the payload is released.
  #[inline]
  fn clear_orphan_ctx(&mut self) {
    self.meta &= !u32::from(HAS_ORPHAN_CTX);
  }

  /// Releases the orphan payload when the slot owns one.
  ///
  /// `abandon_keep_ctx` leaves the platform overlay in `ctx` without a
  /// payload, so the flag decides whether a destructor may run at all.
  #[inline]
  fn drop_orphan(&mut self) {
    if !self.has_orphan_ctx() {
      return;
    }
    // The flag is cleared first so a second pass cannot release the same
    // payload twice.
    self.clear_orphan_ctx();
    // SAFETY: the flag is only set together with a live payload.
    unsafe { self.ctx.drop_orphan() };
  }

  /// Marks the slot submitted with an operation tag.
  ///
  /// The slot must be free and hold no orphan payload; a debug build rejects
  /// misuse instead of corrupting the state machine. A free slot always holds
  /// bare `Free` metadata, because `Self::finish_free` and page
  /// initialization overwrite `meta` completely, so no orphan flag can
  /// survive onto a reusable slot and this store needs no state read back.
  ///
  /// `res` and `cqe_flag` are only read after completion overwrites them, so
  /// leaving them untouched saves two stores on the hot submit path.
  #[inline]
  pub fn arm(&mut self, kind: u8, aux: u16) {
    debug_assert!(
      self.state_raw() == SlotState::Free as u8,
      "slot is not free when armed",
    );
    self.meta = pack_meta(SlotState::Submitted as u8, kind, aux);
  }

  /// Sets the future's waker on a freshly submitted slot without re-matching state.
  #[inline]
  pub fn arm_waker(&mut self, waker: &Waker) {
    debug_assert!(
      self.state_raw() == SlotState::Submitted as u8 && self.waker.is_none(),
      "arm_waker requires a Submitted slot with no waker",
    );
    self.waker = Some(waker.clone());
    self.set_state(SlotState::Waiting);
  }

  /// Registers the future's waker, keeping the current clone when possible.
  ///
  /// Returns the displaced waker so the caller drops it after releasing its
  /// driver borrow: a waker destructor is user code and may re-enter the driver,
  /// which would panic on the live borrow.
  pub fn register_waker(&mut self, waker: &Waker) -> Option<Waker> {
    match self.state() {
      SlotState::Submitted => {
        self.waker = Some(waker.clone());
        self.set_state(SlotState::Waiting);
        None
      }
      SlotState::Waiting | SlotState::PendingNotif => {
        // Keep `PendingNotif` untouched: a second poll must not look like the
        // first one again.
        match &self.waker {
          Some(current) if current.will_wake(waker) => None,
          _ => self.waker.replace(waker.clone()),
        }
      }
      _ => None,
    }
  }

  /// Moves the parked waker out, leaving the slot without one.
  ///
  /// A backend that has to abandon its slot pages at teardown still calls this:
  /// the page must stay allocated for a request the kernel refused to cancel,
  /// while the waker is owner-side state that has to be released.
  pub fn take_waker(&mut self) -> Option<Waker> {
    self.waker.take()
  }

  /// Applies one completion.
  ///
  /// `more` marks a first completion of a two-stage operation such as a
  /// zero-copy send: the buffer stays in the kernel and the slot waits for
  /// [`InFlightSlot::complete_notif`]. A completion for a stage the slot has
  /// already left is ignored, so a duplicated event can neither overwrite the
  /// stored result nor move the state backwards.
  pub fn complete(&mut self, res: i32, cqe_flag: u32, more: bool) -> CompleteAction {
    match self.state() {
      SlotState::Submitted | SlotState::Waiting => {
        self.res = res;
        self.cqe_flag = cqe_flag;
        if more {
          self.set_state(SlotState::PendingNotif);
          return CompleteAction::None;
        }
        self.set_state(SlotState::Completed);
        match self.waker.take() {
          Some(waker) => CompleteAction::Wake(waker),
          None => CompleteAction::None,
        }
      }
      SlotState::Orphan => {
        self.res = res;
        self.cqe_flag = cqe_flag;
        if more {
          self.set_state(SlotState::OrphanNotif);
          return CompleteAction::None;
        }
        self.drop_orphan();
        self.set_state(SlotState::Completed);
        CompleteAction::ReleaseSlot
      }
      _ => CompleteAction::None,
    }
  }

  /// Applies the second completion of a two-stage operation.
  pub fn complete_notif(&mut self) -> CompleteAction {
    match self.state() {
      SlotState::PendingNotif => {
        self.set_state(SlotState::Completed);
        match self.waker.take() {
          Some(waker) => CompleteAction::Wake(waker),
          None => CompleteAction::None,
        }
      }
      SlotState::OrphanNotif => {
        self.drop_orphan();
        self.set_state(SlotState::Completed);
        CompleteAction::ReleaseSlot
      }
      _ => CompleteAction::None,
    }
  }

  /// Hands `raw` to the slot after the owning future was dropped.
  ///
  /// The context is overwritten, so the caller must only reach this while no
  /// kernel structure still points at it. Use
  /// [`InFlightSlot::abandon_keep_ctx`] when the context holds a platform
  /// overlay the kernel still polls.
  ///
  /// Returns whether the slot can be released at once (the operation already
  /// completed) together with the parked waker. The caller owns its driver
  /// borrow and must drop the waker after releasing it: a waker destructor is
  /// user code and may re-enter the driver.
  pub fn abandon<R: 'static>(&mut self, raw: R) -> (bool, Option<Waker>) {
    let displaced = self.waker.take();
    let released = match self.state() {
      SlotState::Submitted | SlotState::Waiting => {
        self.ctx.store_orphan(raw);
        self.meta |= u32::from(HAS_ORPHAN_CTX);
        self.set_state(SlotState::Orphan);
        false
      }
      SlotState::PendingNotif => {
        self.ctx.store_orphan(raw);
        self.meta |= u32::from(HAS_ORPHAN_CTX);
        self.set_state(SlotState::OrphanNotif);
        false
      }
      SlotState::Completed | SlotState::Free => {
        drop(raw);
        true
      }
      SlotState::Orphan | SlotState::OrphanNotif => {
        // Already orphaned: the new payload is dropped and the slot still waits
        // for the kernel.
        drop(raw);
        false
      }
    };
    (released, displaced)
  }

  /// Abandons the future while leaving the platform overlay in `ctx`.
  ///
  /// The kernel still owns the overlay (an `OVERLAPPED`, for example), so no
  /// destructor is installed and the context stays untouched until the
  /// completion arrives.
  /// Returns whether the slot can be released at once together with the parked
  /// waker, which the caller drops after releasing its driver borrow.
  pub fn abandon_keep_ctx(&mut self) -> (bool, Option<Waker>) {
    let displaced = self.waker.take();
    let released = match self.state() {
      SlotState::Submitted | SlotState::Waiting => {
        self.set_state(SlotState::Orphan);
        false
      }
      SlotState::PendingNotif => {
        self.set_state(SlotState::OrphanNotif);
        false
      }
      SlotState::Orphan | SlotState::OrphanNotif => false,
      SlotState::Completed | SlotState::Free => true,
    };
    (released, displaced)
  }

  /// Completion result, available once the slot completed.
  #[inline]
  pub const fn take_result(&self) -> Option<(i32, u32)> {
    if matches!(self.state(), SlotState::Completed) {
      Some((self.res, self.cqe_flag))
    } else {
      None
    }
  }

  /// Clears metadata to [`SlotState::Free`] and advances `slot_gen`.
  ///
  /// The generation wraps to one at [`IN_FLIGHT_GEN_MAX`], so the packed key
  /// never enters the driver's reserved completion-tag ranges and the slot
  /// stays reusable.
  #[inline]
  fn finish_free(&mut self, slot_gen: u32) {
    self.meta = SlotState::Free as u32;
    self.r#gen = key::next_gen(slot_gen, IN_FLIGHT_GEN_MAX);
  }

  /// Fast-path reset after loading `slot_gen` and `state_raw` from `self`.
  ///
  /// Returns the parked waker, which the caller drops after releasing its
  /// driver borrow.
  #[inline]
  pub fn reset_free(&mut self) -> Option<Waker> {
    self.reset_free_known(self.r#gen, self.state_raw())
  }

  /// Fast-path reset when the caller already loaded `slot_gen` and `state_raw`.
  ///
  /// Returns the parked waker, which the caller drops after releasing its
  /// driver borrow.
  #[inline]
  pub(crate) fn reset_free_known(&mut self, slot_gen: u32, state_raw: u8) -> Option<Waker> {
    debug_assert_eq!(slot_gen, self.r#gen, "caller passed stale slot_gen");
    debug_assert_eq!(state_raw, self.state_raw(), "caller passed stale state_raw");
    if state_raw == SlotState::Completed as u8 || state_raw == SlotState::Submitted as u8 {
      debug_assert!(
        self.waker.is_none() && !self.has_orphan_ctx(),
        "Completed or Submitted slot should hold neither waker nor orphan context",
      );
      self.finish_free(slot_gen);
      return None;
    }
    self.clear_slow()
  }

  /// Fast-path reset after the caller already proved the slot is [`SlotState::Completed`].
  #[inline]
  pub(crate) fn reset_free_completed(&mut self, slot_gen: u32) {
    debug_assert_eq!(slot_gen, self.r#gen, "caller passed stale slot_gen");
    debug_assert!(
      self.state_raw() == SlotState::Completed as u8
        && self.waker.is_none()
        && !self.has_orphan_ctx(),
      "Completed slot should hold neither waker nor orphan context",
    );
    self.finish_free(slot_gen);
  }

  /// Slow path for releasing a slot that still holds a waker or orphan context.
  ///
  /// Returns the parked waker, which the caller drops after releasing its
  /// driver borrow.
  #[cold]
  #[inline(never)]
  fn clear_slow(&mut self) -> Option<Waker> {
    let displaced = self.waker.take();
    self.drop_orphan();
    self.finish_free(self.r#gen);
    displaced
  }
}

impl Drop for InFlightSlot {
  fn drop(&mut self) {
    self.drop_orphan();
  }
}

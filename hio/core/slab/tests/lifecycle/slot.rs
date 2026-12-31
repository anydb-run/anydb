//! Behavior of the 64-byte in-flight slot under strict provenance.
//!
//! Every payload here is `!Send` on purpose: the slot must release it on the
//! thread that owns it, and Miri checks that the boxed form is not leaked.

use core::{
  cell::Cell,
  ptr::{self, NonNull, copy_nonoverlapping},
  task::{RawWaker, RawWakerVTable, Waker},
};
use std::{
  mem::size_of,
  rc::Rc,
  thread::{self, ThreadId},
};

use hio_slab::{CompleteAction, InFlightSlot, SlotCtx, SlotKey, SlotState};

/// An `OVERLAPPED`-shaped overlay a driver would hand to the kernel.
const OVERLAY: [u8; 32] = *b"0123456789abcdefghijklmnopqrstuv";

/// Wake payload that counts clone and wake transitions.
///
/// Alignment 1 lets the raw-waker callback turn its `*const ()` data back into
/// a typed pointer without an alignment-changing cast.
#[repr(C, align(1))]
struct CountWake {
  clone_cnt: Cell<u8>,
  wake_cnt: Cell<u8>,
}

impl CountWake {
  fn new() -> Rc<Self> {
    Rc::new(Self {
      clone_cnt: Cell::new(0),
      wake_cnt: Cell::new(0),
    })
  }
}

static COUNT_VTABLE: RawWakerVTable =
  RawWakerVTable::new(clone_raw, wake_raw, wake_by_ref_raw, drop_raw);

/// Clones the waker and counts the clone.
///
/// # Safety
///
/// `data` must own one strong count of a live `CountWake`.
unsafe fn clone_raw(data: *const ()) -> RawWaker {
  // SAFETY: `data` is held live by the source waker, and this call only
  // borrows it while adding one strong count for the clone.
  let wake = unsafe { &*data.cast::<CountWake>() };
  wake.clone_cnt.set(wake.clone_cnt.get() + 1);
  // SAFETY: `data` addresses a live `CountWake` allocation.
  unsafe { Rc::increment_strong_count(data.cast::<CountWake>()) };
  RawWaker::new(data, &COUNT_VTABLE)
}

/// Consumes the waker, counts the wake and releases its strong count.
///
/// # Safety
///
/// `data` must own one strong count of a live `CountWake`.
unsafe fn wake_raw(data: *const ()) {
  // SAFETY: the caller transfers the data pointer's strong count.
  let wake = unsafe { Rc::from_raw(data.cast::<CountWake>()) };
  wake.wake_cnt.set(wake.wake_cnt.get() + 1);
}

/// Counts a shared wake.
///
/// # Safety
///
/// `data` must point at a live `CountWake` held by the calling waker.
unsafe fn wake_by_ref_raw(data: *const ()) {
  // SAFETY: the waker stays alive for the call, and only a counter is touched.
  let wake = unsafe { &*data.cast::<CountWake>() };
  wake.wake_cnt.set(wake.wake_cnt.get() + 1);
}

/// Releases the waker's strong count.
///
/// # Safety
///
/// `data` must own one strong count of a live `CountWake`.
unsafe fn drop_raw(data: *const ()) {
  // SAFETY: the waker releases exactly the strong count it owns.
  drop(unsafe { Rc::from_raw(data.cast::<CountWake>()) });
}

/// Builds a `Waker` over `wake` whose clone is observable.
fn waker_of(wake: &Rc<CountWake>) -> Waker {
  let data = Rc::into_raw(Rc::clone(wake)).cast::<()>();
  // SAFETY: `data` carries one strong count that `COUNT_VTABLE` releases.
  unsafe { Waker::from_raw(RawWaker::new(data, &COUNT_VTABLE)) }
}

/// Drop observation shared by the test payloads.
#[derive(Default)]
struct DropLog {
  cnt: Cell<usize>,
  thread: Cell<Option<ThreadId>>,
}

impl DropLog {
  fn note_drop(&self) {
    self.cnt.set(self.cnt.get() + 1);
    self.thread.set(Some(thread::current().id()));
  }
}

/// Exactly the inline cap: 24 B, not cross-core safe.
#[repr(C)]
struct Inline {
  data: [u8; 16],
  log: Rc<DropLog>,
}

const _: () = assert!(size_of::<Inline>() == 24);

impl Inline {
  fn new(log: &Rc<DropLog>) -> Self {
    Self {
      data: [7; 16],
      log: Rc::clone(log),
    }
  }
}

impl Drop for Inline {
  fn drop(&mut self) {
    self.log.note_drop();
  }
}

/// A 40 B frame handle, the size of a pooled `OwnedFrame`.
#[repr(C)]
struct Frame {
  data: [u8; 32],
  log: Rc<DropLog>,
}

const _: () = assert!(size_of::<Frame>() == 40);

impl Frame {
  fn new(log: &Rc<DropLog>) -> Self {
    Self {
      data: [9; 32],
      log: Rc::clone(log),
    }
  }
}

impl Drop for Frame {
  fn drop(&mut self) {
    self.log.note_drop();
  }
}

#[test]
fn key_encode_decode_round_trip() {
  // Hand-computed words pin the field order: generation high, index low.
  let case_li = [
    (0u32, 0u32, 0u64),
    (1, 2, 0x0000_0002_0000_0001),
    (u32::MAX, 7, 0x0000_0007_ffff_ffff),
    (7, u32::MAX, 0xffff_ffff_0000_0007),
  ];
  for (idx, gen_val, raw) in case_li {
    let key = SlotKey::new(idx, gen_val);
    assert_eq!(key.encode(), raw);
    assert_eq!(SlotKey::decode(raw), key);
  }
}

#[test]
fn submit_then_complete() {
  let mut slot = InFlightSlot::new(3);
  assert_eq!(slot.r#gen(), 3);
  assert_eq!(slot.state(), SlotState::Free);
  assert_eq!(slot.take_result(), None);

  slot.arm(7, 9);
  assert_eq!(slot.state(), SlotState::Submitted);
  assert_eq!(slot.kind(), 7);
  assert_eq!(slot.aux(), 9);

  assert!(matches!(
    slot.complete(5, 0x11, false),
    CompleteAction::None
  ));
  assert_eq!(slot.state(), SlotState::Completed);
  assert_eq!(slot.take_result(), Some((5, 0x11)));
}

#[test]
fn waker_registration_dedup() {
  let wake = CountWake::new();
  let waker = waker_of(&wake);
  let mut slot = InFlightSlot::new(0);
  slot.arm(1, 0);

  let _ = slot.register_waker(&waker);
  assert_eq!(slot.state(), SlotState::Waiting);
  assert_eq!(wake.clone_cnt.get(), 1);

  // The stored clone wakes the same task, so no second clone is made.
  let _ = slot.register_waker(&waker);
  assert_eq!(wake.clone_cnt.get(), 1);

  // A different task replaces the stored waker.
  let other_wake = CountWake::new();
  let other = waker_of(&other_wake);
  let _ = slot.register_waker(&other);
  assert_eq!(wake.clone_cnt.get(), 1);
  assert_eq!(other_wake.clone_cnt.get(), 1);

  match slot.complete(4, 0, false) {
    CompleteAction::Wake(got) => got.wake_by_ref(),
    other => panic!("expected a wake, got {other:?}"),
  }
  assert_eq!(other_wake.wake_cnt.get(), 1);
  assert_eq!(slot.state(), SlotState::Completed);
  assert_eq!(slot.take_result(), Some((4, 0)));
}

#[test]
fn two_stage_send_zc() {
  let wake = CountWake::new();
  let waker = waker_of(&wake);
  let mut slot = InFlightSlot::new(1);
  slot.arm(2, 5);
  let _ = slot.register_waker(&waker);

  // First completion: the buffer is still owned by the kernel.
  assert!(matches!(
    slot.complete(11, 0x22, true),
    CompleteAction::None
  ));
  assert_eq!(slot.state(), SlotState::PendingNotif);
  assert_eq!(slot.take_result(), None);

  // A second poll must not regress the state to `Waiting`.
  let _ = slot.register_waker(&waker);
  assert_eq!(slot.state(), SlotState::PendingNotif);

  match slot.complete_notif() {
    CompleteAction::Wake(got) => got.wake_by_ref(),
    other => panic!("expected a wake, got {other:?}"),
  }
  assert_eq!(wake.wake_cnt.get(), 1);
  assert_eq!(slot.state(), SlotState::Completed);
  // The first completion's result survives the second stage.
  assert_eq!(slot.take_result(), Some((11, 0x22)));
}

#[test]
fn orphan_inline_release() {
  let log = Rc::new(DropLog::default());
  assert!(SlotCtx::is_inline::<Inline>());
  assert!(!SlotCtx::is_inline::<Frame>());

  let mut slot = InFlightSlot::new(0);
  slot.arm(1, 0);
  let wake = CountWake::new();
  let waker = waker_of(&wake);
  let _ = slot.register_waker(&waker);
  drop(waker);

  let (released, displaced) = slot.abandon(Inline::new(&log));
  assert!(!released);
  assert_eq!(slot.state(), SlotState::Orphan);
  assert!(slot.has_orphan_ctx());
  assert_eq!(log.cnt.get(), 0);
  // `abandon` hands the waker back instead of dropping it under the caller's
  // driver borrow, and it is still alive here.
  assert_eq!(Rc::strong_count(&wake), 2);
  drop(displaced);
  assert_eq!(Rc::strong_count(&wake), 1);

  assert!(matches!(
    slot.complete(0, 1, false),
    CompleteAction::ReleaseSlot
  ));
  assert_eq!(slot.state(), SlotState::Completed);
  assert!(!slot.has_orphan_ctx());
  assert_eq!(log.cnt.get(), 1);
  assert_eq!(log.thread.get(), Some(thread::current().id()));
  assert_eq!(Rc::strong_count(&log), 1);
}

#[test]
fn orphan_notif_inline_release() {
  let log = Rc::new(DropLog::default());
  let mut slot = InFlightSlot::new(0);
  slot.arm(3, 0);
  assert!(matches!(slot.complete(1, 2, true), CompleteAction::None));
  assert_eq!(slot.state(), SlotState::PendingNotif);

  assert!(!slot.abandon(Inline::new(&log)).0);
  assert_eq!(slot.state(), SlotState::OrphanNotif);
  assert!(slot.has_orphan_ctx());
  assert_eq!(log.cnt.get(), 0);

  assert!(matches!(slot.complete_notif(), CompleteAction::ReleaseSlot));
  assert_eq!(slot.state(), SlotState::Completed);
  assert!(!slot.has_orphan_ctx());
  assert_eq!(log.cnt.get(), 1);
  assert_eq!(log.thread.get(), Some(thread::current().id()));
  assert_eq!(slot.take_result(), Some((1, 2)));
}

#[test]
fn orphan_boxed_frame_release() {
  let log = Rc::new(DropLog::default());
  let mut slot = InFlightSlot::new(0);
  slot.arm(4, 0);

  assert!(!slot.abandon(Frame::new(&log)).0);
  assert_eq!(slot.state(), SlotState::Orphan);
  assert!(slot.has_orphan_ctx());
  assert_eq!(log.cnt.get(), 0);
  // The payload keeps the log alive until the slot releases it.
  assert_eq!(Rc::strong_count(&log), 2);

  assert!(matches!(
    slot.complete(-4, 0, false),
    CompleteAction::ReleaseSlot
  ));
  assert_eq!(log.cnt.get(), 1);
  assert_eq!(log.thread.get(), Some(thread::current().id()));
  assert_eq!(Rc::strong_count(&log), 1);
  assert_eq!(slot.take_result(), Some((-4, 0)));
}

#[test]
fn orphan_notif_boxed_release() {
  let log = Rc::new(DropLog::default());
  let mut slot = InFlightSlot::new(0);
  slot.arm(5, 0);
  assert!(matches!(slot.complete(8, 0x99, true), CompleteAction::None));

  assert!(!slot.abandon(Frame::new(&log)).0);
  assert_eq!(slot.state(), SlotState::OrphanNotif);
  assert_eq!(log.cnt.get(), 0);
  assert_eq!(Rc::strong_count(&log), 2);

  assert!(matches!(slot.complete_notif(), CompleteAction::ReleaseSlot));
  assert_eq!(log.cnt.get(), 1);
  assert_eq!(log.thread.get(), Some(thread::current().id()));
  assert_eq!(Rc::strong_count(&log), 1);
  // The notification stage does not overwrite the first result.
  assert_eq!(slot.take_result(), Some((8, 0x99)));
}

#[test]
fn abandon_after_complete_drops_now() {
  let log = Rc::new(DropLog::default());
  let mut slot = InFlightSlot::new(0);
  slot.arm(6, 0);
  assert!(matches!(slot.complete(2, 3, false), CompleteAction::None));

  assert!(slot.abandon(Frame::new(&log)).0);
  // The payload is dropped by the call, not deferred to the slot.
  assert_eq!(log.cnt.get(), 1);
  assert_eq!(Rc::strong_count(&log), 1);
  assert_eq!(slot.state(), SlotState::Completed);
  assert!(!slot.has_orphan_ctx());
  assert_eq!(slot.take_result(), Some((2, 3)));
}

#[test]
fn abandon_keep_ctx_preserves_overlay() {
  let mut slot = InFlightSlot::new(0);
  slot.arm(7, 0);
  // SAFETY: the slot is exclusively borrowed and its context is 32 B.
  unsafe {
    copy_nonoverlapping(
      OVERLAY.as_ptr(),
      slot.ctx_raw_ptr().cast::<u8>(),
      OVERLAY.len(),
    );
  }

  assert!(!slot.abandon_keep_ctx().0);
  assert_eq!(slot.state(), SlotState::Orphan);
  assert!(!slot.has_orphan_ctx());

  let mut got = [0u8; 32];
  // SAFETY: the same live 32 B context is read back for comparison.
  unsafe {
    copy_nonoverlapping(slot.ctx_raw_ptr().cast::<u8>(), got.as_mut_ptr(), got.len());
  }
  assert_eq!(got, OVERLAY);

  // Completing releases the slot without touching the overlay.
  assert!(matches!(
    slot.complete(9, 1, false),
    CompleteAction::ReleaseSlot
  ));
  assert_eq!(slot.state(), SlotState::Completed);
  assert_eq!(slot.take_result(), Some((9, 1)));

  // The same holds for the notification stage.
  let mut slot = InFlightSlot::new(0);
  slot.arm(8, 0);
  // SAFETY: the slot is exclusively borrowed and its context is 32 B.
  unsafe {
    copy_nonoverlapping(
      OVERLAY.as_ptr(),
      slot.ctx_raw_ptr().cast::<u8>(),
      OVERLAY.len(),
    );
  }
  assert!(matches!(slot.complete(0, 5, true), CompleteAction::None));
  assert!(!slot.abandon_keep_ctx().0);
  assert_eq!(slot.state(), SlotState::OrphanNotif);
  assert!(matches!(slot.complete_notif(), CompleteAction::ReleaseSlot));
  assert_eq!(slot.state(), SlotState::Completed);
  assert_eq!(slot.take_result(), Some((0, 5)));
}

#[test]
fn slot_drop_releases_orphan() {
  let log = Rc::new(DropLog::default());
  {
    let mut slot = InFlightSlot::new(0);
    slot.arm(9, 0);
    assert!(!slot.abandon(Frame::new(&log)).0);
    assert_eq!(log.cnt.get(), 0);
  }
  // Dropping a live orphan slot frees the boxed payload exactly once.
  assert_eq!(log.cnt.get(), 1);
  assert_eq!(log.thread.get(), Some(thread::current().id()));
  assert_eq!(Rc::strong_count(&log), 1);
}

#[test]
fn raw_ctx_ptr_at_offset_zero() {
  let mut slot = InFlightSlot::new(0);
  let addr = NonNull::from(&mut slot);
  let raw = InFlightSlot::raw_ctx_ptr(addr);
  let ctx = slot.ctx_raw_ptr();
  // The raw view starts at the slot address, which pins `ctx` to offset zero.
  assert_eq!(raw.cast::<u8>(), addr.as_ptr().cast::<u8>());
  assert_eq!(raw, ctx);
  assert_eq!(raw.cast::<u8>() as usize % 8, 0);
}

#[test]
fn orphan_before_first_completion() {
  let log = Rc::new(DropLog::default());
  let mut slot = InFlightSlot::new(0);
  slot.arm(1, 0);
  assert!(!slot.abandon(Frame::new(&log)).0);
  assert_eq!(slot.state(), SlotState::Orphan);

  // The first completion still carries a buffer the kernel is done with, so
  // the slot moves to the notification wait and holds the payload.
  assert!(matches!(slot.complete(6, 0x7, true), CompleteAction::None));
  assert_eq!(slot.state(), SlotState::OrphanNotif);
  assert!(slot.has_orphan_ctx());
  assert_eq!(log.cnt.get(), 0);

  assert!(matches!(slot.complete_notif(), CompleteAction::ReleaseSlot));
  assert_eq!(log.cnt.get(), 1);
  assert_eq!(slot.take_result(), Some((6, 0x7)));
}

#[test]
fn duplicate_completion_keeps_first_result() {
  let mut slot = InFlightSlot::new(0);
  slot.arm(1, 0);
  assert!(matches!(
    slot.complete(11, 0x22, true),
    CompleteAction::None
  ));
  assert_eq!(slot.state(), SlotState::PendingNotif);

  // A late duplicate must not overwrite the result of the first stage.
  assert!(matches!(slot.complete(0, 0, false), CompleteAction::None));
  assert_eq!(slot.state(), SlotState::PendingNotif);
  assert!(matches!(slot.complete_notif(), CompleteAction::None));
  assert_eq!(slot.take_result(), Some((11, 0x22)));
}

#[test]
fn abandon_twice_drops_only_the_new_payload() {
  let first = Rc::new(DropLog::default());
  let second = Rc::new(DropLog::default());
  let mut slot = InFlightSlot::new(0);
  slot.arm(1, 0);

  assert!(!slot.abandon(Inline::new(&first)).0);
  assert_eq!(first.cnt.get(), 0);
  // The slot already holds a payload, so the second one is dropped at once.
  assert!(!slot.abandon(Inline::new(&second)).0);
  assert_eq!(second.cnt.get(), 1);
  assert_eq!(first.cnt.get(), 0);
  assert_eq!(slot.state(), SlotState::Orphan);

  assert!(matches!(
    slot.complete(0, 0, false),
    CompleteAction::ReleaseSlot
  ));
  assert_eq!(first.cnt.get(), 1);
}

#[test]
fn drop_keep_ctx_orphan_runs_no_destructor() {
  let mut slot = InFlightSlot::new(0);
  slot.arm(1, 0);
  // SAFETY: the slot is exclusively borrowed and its context is 32 B.
  unsafe {
    copy_nonoverlapping(
      OVERLAY.as_ptr(),
      slot.ctx_raw_ptr().cast::<u8>(),
      OVERLAY.len(),
    );
  }
  assert!(!slot.abandon_keep_ctx().0);
  assert_eq!(slot.state(), SlotState::Orphan);
  assert!(!slot.has_orphan_ctx());

  // Dropping a kept-context orphan must not decode the overlay as a
  // destructor.
  drop(slot);
}

#[test]
fn gen_raw_reads_without_reference() {
  let mut slot = InFlightSlot::new(42);
  let addr = NonNull::from(&mut slot);
  // SAFETY: `addr` addresses a live slot for the whole call.
  assert_eq!(unsafe { InFlightSlot::gen_raw(addr) }, 42);
  slot.arm(1, 0);
  // SAFETY: the slot is still live at the same address.
  assert_eq!(unsafe { InFlightSlot::gen_raw(addr) }, 42);
}

/// Waker that records how often one of its handles was dropped.
///
/// The vtable's `drop` is the only place the counter moves, so a test can tell a
/// waker that the slot released on its own from one it handed back.
#[repr(C, align(1))]
struct DropWake {
  drop_cnt: Cell<u8>,
}

impl DropWake {
  fn new() -> Self {
    Self {
      drop_cnt: Cell::new(0),
    }
  }
}

fn waker_of_dropping(owner: &DropWake) -> Waker {
  fn clone_fn(data: *const ()) -> RawWaker {
    RawWaker::new(data, &VTABLE)
  }
  fn wake_fn(_data: *const ()) {}
  fn wake_by_ref_fn(_data: *const ()) {}
  fn drop_fn(data: *const ()) {
    // SAFETY: every handle this vtable produced carries the `DropWake` the test
    // keeps alive for the whole test, so the pointer is valid and no other
    // handle mutates the cell concurrently.
    let owner = unsafe { &*data.cast::<DropWake>() };
    owner.drop_cnt.set(owner.drop_cnt.get() + 1);
  }
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_fn, wake_fn, wake_by_ref_fn, drop_fn);
  // SAFETY: the four callbacks accept exactly the pointer this vtable is built
  // with, and `owner` outlives every handle the waker produces.
  unsafe { Waker::from_raw(RawWaker::new(ptr::from_ref(owner).cast(), &VTABLE)) }
}

#[test]
fn register_waker_hands_the_displaced_waker_back() {
  let old = DropWake::new();
  let old_waker = waker_of_dropping(&old);
  let mut slot = InFlightSlot::new(0);
  slot.arm(1, 0);

  // The first registration clones into the slot; nothing is displaced.
  assert!(slot.register_waker(&old_waker).is_none());
  assert_eq!(old.drop_cnt.get(), 0);

  // A different task displaces the stored clone, which the caller now owns.
  let fresh = DropWake::new();
  let fresh_waker = waker_of_dropping(&fresh);
  let displaced = slot.register_waker(&fresh_waker);
  assert_eq!(
    old.drop_cnt.get(),
    0,
    "the slot must not drop the waker while the caller holds the driver borrow"
  );
  drop(displaced);
  assert_eq!(
    old.drop_cnt.get(),
    1,
    "the displaced waker drops once the caller releases it"
  );
  drop(old_waker);
  assert_eq!(old.drop_cnt.get(), 2);

  // The slot still holds the waker of `fresh`, so it must drop before `fresh`
  // does: its stored handle dereferences the owner on drop.
  drop(slot);
  assert_eq!(
    fresh.drop_cnt.get(),
    1,
    "the stored clone drops with the slot"
  );
  drop(fresh_waker);
  assert_eq!(fresh.drop_cnt.get(), 2);
}

//! Readiness edge cases: rejected interest changes, recycled segment keys and
//! concurrent waiters on one readiness side.
#![cfg(all(unix, feature = "net"))]
#![expect(
  clippy::disallowed_types,
  reason = "a counting test waker must be shared through an Arc, which is the only way to build a stable Waker identity"
)]

use std::{
  rc::Rc,
  sync::Arc,
  task::{Context, Poll, Waker},
};

use hio_reactor::{
  RD_ASSUMED, RD_EOF, RD_ERR, RD_READY, READ_KERNEL_MASK, READ_MASK, ReadyEvent, SockReady,
  SockReadyTable, WR_READY,
};
use hio_slab::READY_PER_SEG;
use hio_test_support::CountWake;
use hio_trait::{Domain, SockType};

#[test]
fn rejected_interest_reaches_reader_and_writer() {
  let ready = SockReady::detached(Domain::V4, SockType::Stream);
  let mut cx = Context::from_waker(Waker::noop());
  ready.clear(!0);
  // Park both sides so the guard proves the failure wakes each waiter.
  assert!(ready.poll_read(&mut cx, READ_MASK).is_pending());
  assert!(ready.poll_write(&mut cx, WR_READY).is_pending());
  let mut waker_li = Vec::new();
  ready.note_interest_error(libc::EPERM, &mut waker_li);
  assert_eq!(
    waker_li.len(),
    2,
    "a rejected change must release both parked wakers"
  );
  drop(waker_li);
  match ready.poll_read(&mut cx, READ_MASK) {
    Poll::Ready(Err(err)) => assert_eq!(
      err.raw_os_error(),
      Some(libc::EPERM),
      "the reader must observe the rejected change"
    ),
    _ => panic!("the reader must fail instead of parking"),
  }
  match ready.poll_write(&mut cx, WR_READY) {
    Poll::Ready(Err(err)) => assert_eq!(
      err.raw_os_error(),
      Some(libc::EPERM),
      "the writer must observe the rejected change"
    ),
    _ => panic!("the writer must fail instead of parking"),
  }
  assert!(
    ready.poll_read(&mut cx, READ_MASK).is_pending(),
    "the failure is reported once per side"
  );
  assert!(ready.poll_write(&mut cx, WR_READY).is_pending());
}

/// Two tasks parked on the readable side must both wake from one event.
///
/// A single waker slot would silently overwrite the first waiter, whose wake is
/// lost forever: this is the concurrent-accept shape on one listener.
#[test]
fn concurrent_readers_both_wake_on_one_event() {
  let ready = SockReady::detached(Domain::V4, SockType::Stream);
  ready.clear(!0);
  let first = Arc::new(CountWake::new());
  let second = Arc::new(CountWake::new());
  let (w1, w2) = (
    Waker::from(Arc::clone(&first)),
    Waker::from(Arc::clone(&second)),
  );
  let (mut cx1, mut cx2) = (Context::from_waker(&w1), Context::from_waker(&w2));
  assert!(ready.poll_read(&mut cx1, READ_MASK).is_pending());
  assert!(ready.poll_read(&mut cx2, READ_MASK).is_pending());
  let mut waker_li = Vec::new();
  ready.on_event(
    ReadyEvent {
      readable: true,
      writable: false,
      eof: false,
      err: false,
      hint: Some(8),
    },
    0,
    &mut waker_li,
  );
  assert_eq!(waker_li.len(), 2, "both parked readers must be released");
  for waker in waker_li {
    waker.wake();
  }
  assert_eq!(first.cnt(), 1);
  assert_eq!(second.cnt(), 1);
  // The re-polled reader observes the cached bit instead of parking again.
  assert!(ready.poll_read(&mut cx1, READ_MASK).is_ready());
}

/// A handle whose loop is gone reports the closed-handle error instead of
/// parking forever.
#[test]
fn closed_handle_fails_the_wait() {
  let ready = SockReady::detached(Domain::V4, SockType::Stream);
  ready.clear(!0);
  let mut cx = Context::from_waker(Waker::noop());
  assert!(ready.poll_read(&mut cx, READ_MASK).is_pending());
  let mut waker_li = Vec::new();
  ready.mark_closed(&mut waker_li);
  assert_eq!(waker_li.len(), 1, "closing releases the parked reader");
  match ready.poll_read(&mut cx, READ_MASK) {
    Poll::Ready(Err(_)) => {}
    _ => panic!("a closed handle must fail instead of parking"),
  }
}

#[test]
fn recycled_segment_starts_above_the_old_generation() {
  let mut table = SockReadyTable::new();
  let ready = Rc::new(SockReady::detached(Domain::V4, SockType::Stream));
  let first = table.register(Rc::downgrade(&ready));
  assert_eq!(first.r#gen, 1, "a fresh table starts at generation one");
  assert!(table.unregister(first));
  assert_eq!(table.reclaim_idle(), 1, "the idle segment is closed");
  let second = table.register(Rc::downgrade(&ready));
  assert_eq!(
    second.idx, first.idx,
    "the segment restarts at the same index"
  );
  assert!(
    second.r#gen > first.r#gen,
    "a recycled segment must hand out keys above every generation it carried"
  );
  assert!(
    table.lookup(first).is_none(),
    "a stale kernel event must not resolve to the recycled slot"
  );
}

fn sock_ready() -> Rc<SockReady> {
  Rc::new(SockReady::detached(Domain::V4, SockType::Stream))
}

#[test]
fn key_differs_across_segment() {
  let sock_cnt = READY_PER_SEG * 2 + 2;
  let mut table = SockReadyTable::new();
  let mut ready_li = Vec::with_capacity(sock_cnt);
  let mut key_li = Vec::with_capacity(sock_cnt);
  for _ in 0..sock_cnt {
    let ready = sock_ready();
    key_li.push(table.register(Rc::downgrade(&ready)));
    ready_li.push(ready);
  }
  assert_eq!(table.live_cnt(), sock_cnt, "every registration stays live");
  assert_eq!(
    table.live_seg_cnt(),
    3,
    "three segments must cover the registrations"
  );
  let mut udata_li: Vec<u64> = key_li.iter().map(|key| key.encode()).collect();
  udata_li.sort_unstable();
  udata_li.dedup();
  assert_eq!(
    udata_li.len(),
    sock_cnt,
    "consecutive registrations must never share a slot"
  );
  for (idx, (key, ready)) in key_li.iter().zip(&ready_li).enumerate() {
    assert_eq!(key.idx as usize, idx, "slots are handed out in order");
    let bound = table.lookup(*key).expect("a live key must resolve");
    assert!(
      Rc::ptr_eq(&bound, ready),
      "a key must resolve to the socket it was handed to"
    );
  }
  for key in &key_li {
    assert!(table.unregister(*key), "a live key must be released");
  }
  assert_eq!(table.live_cnt(), 0, "every slot must be released");
  assert!(
    key_li.iter().all(|key| table.lookup(*key).is_none()),
    "a released key must never resolve again"
  );
  assert_eq!(
    table.reclaim_idle(),
    3,
    "the idle pass closes every segment"
  );
  assert_eq!(table.live_seg_cnt(), 0, "no segment stays open");
}

#[test]
fn slot_reuse_advances_the_generation() {
  let mut table = SockReadyTable::new();
  let ready = sock_ready();
  let first = table.register(Rc::downgrade(&ready));
  assert_eq!(first.idx, 0, "the first handout is the segment base");
  assert_eq!(first.r#gen, 1, "the first key carries generation one");
  table.unregister(first);
  let second = sock_ready();
  let next = table.register(Rc::downgrade(&second));
  assert_eq!(next.idx, first.idx, "the freed slot is reused first");
  assert_ne!(next.r#gen, first.r#gen, "reuse must advance the generation");
  assert!(
    table.lookup(first).is_none(),
    "a stale key must not resolve to the new socket"
  );
  assert!(
    Rc::ptr_eq(
      &table.lookup(next).expect("the fresh key must resolve"),
      &second
    ),
    "the fresh key must resolve to its own socket"
  );
  assert!(
    !table.unregister(first),
    "a stale key must not free a live slot"
  );
  assert_eq!(table.live_cnt(), 1, "the stale release changes nothing");
}

#[test]
fn an_interior_free_segment_is_reclaimed_only_with_the_tail() {
  let mut table = SockReadyTable::new();
  let sock_cnt = READY_PER_SEG + 1;
  let mut ready_li = Vec::with_capacity(sock_cnt);
  let mut key_li = Vec::with_capacity(sock_cnt);
  for _ in 0..sock_cnt {
    let ready = sock_ready();
    key_li.push(table.register(Rc::downgrade(&ready)));
    ready_li.push(ready);
  }
  for key in &key_li[..READY_PER_SEG] {
    assert!(table.unregister(*key));
  }
  assert_eq!(
    table.reclaim_idle(),
    0,
    "the trailing segment still holds a live slot"
  );
  assert_eq!(
    table.live_seg_cnt(),
    2,
    "the interior segment stays allocated"
  );
  assert!(table.unregister(key_li[READY_PER_SEG]));
  assert_eq!(
    table.reclaim_idle(),
    2,
    "both segments leave once the tail is free"
  );
  assert_eq!(table.live_seg_cnt(), 0, "no segment stays allocated");
}

#[test]
#[cfg(feature = "tcp")]
fn event_bit_follows_the_report() {
  let ready = sock_ready();
  ready.clear(!0);
  let mut waker_li = Vec::new();
  ready.on_event(
    ReadyEvent {
      readable: true,
      writable: false,
      eof: true,
      err: false,
      hint: Some(12),
    },
    0,
    &mut waker_li,
  );
  assert!(waker_li.is_empty(), "no waiter was parked");
  assert!(ready.has(READ_KERNEL_MASK), "the read side must be cached");
  assert!(ready.has(RD_EOF), "the half-close must be cached");
  assert_eq!(ready.take_rd_hint(), 12, "the hint must be stored");
  assert_eq!(ready.take_rd_hint(), 0, "the hint must be taken once");
}

#[test]
fn rejected_change_wakes_reader_and_writer() {
  let ready = sock_ready();
  ready.clear(!0);
  let first = Arc::new(CountWake::new());
  let second = Arc::new(CountWake::new());
  let (w1, w2) = (
    Waker::from(Arc::clone(&first)),
    Waker::from(Arc::clone(&second)),
  );
  let (mut cx1, mut cx2) = (Context::from_waker(&w1), Context::from_waker(&w2));
  assert!(ready.poll_read(&mut cx1, READ_MASK).is_pending());
  assert!(ready.poll_write(&mut cx2, WR_READY).is_pending());
  let mut waker_li = Vec::new();
  ready.on_error(&mut waker_li);
  assert_eq!(waker_li.len(), 2);
  assert!(ready.has(RD_ERR), "the error must be cached");
}

#[test]
fn rejected_interest_clears_ready_bits_and_reports_the_error() {
  let ready = sock_ready();
  let mut waker_li = Vec::new();
  ready.on_event(
    ReadyEvent {
      readable: true,
      writable: true,
      eof: true,
      err: false,
      hint: None,
    },
    0,
    &mut waker_li,
  );
  assert!(
    ready.has(RD_READY | WR_READY | RD_EOF),
    "the report must be cached"
  );
  ready.mark_write_armed();
  let mut cx = Context::from_waker(Waker::noop());
  ready.clear(READ_MASK);
  assert!(ready.poll_read(&mut cx, READ_MASK).is_pending());
  ready.note_interest_error(libc::EPERM, &mut waker_li);
  assert_eq!(waker_li.len(), 1, "only the parked reader was released");
  assert!(
    !ready.has(RD_READY | WR_READY | RD_ASSUMED | RD_EOF),
    "a rejected change must drop every cached ready bit"
  );
  assert!(
    !ready.write_armed(),
    "an unknown kernel interest must be disarmed so the next arm re-issues it"
  );
  match ready.poll_read(&mut cx, READ_MASK) {
    Poll::Ready(Err(err)) => assert_eq!(
      err.raw_os_error(),
      Some(libc::EPERM),
      "the next poll must report the rejected change"
    ),
    _ => panic!("a rejected interest must fail the next poll"),
  }
  assert!(
    ready.poll_read(&mut cx, READ_MASK).is_pending(),
    "the failure is reported exactly once"
  );
}

#[test]
fn park_merges_only_handles_that_name_one_task() {
  use core::task::{RawWaker, RawWakerVTable};

  let task = Box::new(0u8);
  let other = Box::new(0u8);
  let task_ptr: *const u8 = &raw const *task;
  let other_ptr: *const u8 = &raw const *other;
  assert_ne!(
    task_ptr, other_ptr,
    "the two task identities must not share an address"
  );
  static VT_LOCAL: RawWakerVTable = RawWakerVTable::new(clone_local, wake, wake_by_ref, drop_none);
  static VT_REMOTE: RawWakerVTable =
    RawWakerVTable::new(clone_remote, wake, wake_by_ref, drop_none);

  unsafe fn clone_local(data: *const ()) -> RawWaker {
    RawWaker::new(data, &VT_LOCAL)
  }
  unsafe fn clone_remote(data: *const ()) -> RawWaker {
    RawWaker::new(data, &VT_REMOTE)
  }
  unsafe fn wake(_data: *const ()) {}
  unsafe fn wake_by_ref(_data: *const ()) {}
  unsafe fn drop_none(_data: *const ()) {}

  // SAFETY: the vtables never dereference `data` and free nothing, so every
  // handle built from one of the two stand-in tokens is inert.
  let local = unsafe { Waker::from_raw(RawWaker::new(task_ptr.cast(), &VT_LOCAL)) };
  // SAFETY: same identity, cloned fresh so its handle differs.
  let local_again = unsafe { Waker::from_raw(RawWaker::new(task_ptr.cast(), &VT_LOCAL)) };
  // SAFETY: same as above, with the second stand-in task.
  let foreign = unsafe { Waker::from_raw(RawWaker::new(other_ptr.cast(), &VT_LOCAL)) };
  // SAFETY: the payload of one task under the executor's other vtable shape.
  let remote = unsafe { Waker::from_raw(RawWaker::new(task_ptr.cast(), &VT_REMOTE)) };

  let ready = sock_ready();
  ready.clear(!0);
  let mut cx_local = Context::from_waker(&local);
  let mut cx_again = Context::from_waker(&local_again);
  for _ in 0..8 {
    assert!(ready.poll_read(&mut cx_local, READ_MASK).is_pending());
    assert!(ready.poll_read(&mut cx_again, READ_MASK).is_pending());
  }
  let mut out = Vec::new();
  ready.on_event(
    ReadyEvent {
      readable: true,
      writable: false,
      eof: false,
      err: false,
      hint: None,
    },
    0,
    &mut out,
  );
  assert_eq!(out.len(), 1, "the same task must be woken once");

  let ready2 = sock_ready();
  ready2.clear(!0);
  let mut cx_foreign = Context::from_waker(&foreign);
  assert!(ready2.poll_read(&mut cx_local, READ_MASK).is_pending());
  assert!(ready2.poll_read(&mut cx_foreign, READ_MASK).is_pending());
  out.clear();
  ready2.on_event(
    ReadyEvent {
      readable: true,
      writable: false,
      eof: false,
      err: false,
      hint: None,
    },
    0,
    &mut out,
  );
  assert_eq!(out.len(), 2, "a second task must be kept");

  let ready3 = sock_ready();
  ready3.clear(!0);
  let mut cx_remote = Context::from_waker(&remote);
  assert!(ready3.poll_read(&mut cx_local, READ_MASK).is_pending());
  assert!(ready3.poll_read(&mut cx_remote, READ_MASK).is_pending());
  out.clear();
  ready3.on_event(
    ReadyEvent {
      readable: true,
      writable: false,
      eof: false,
      err: false,
      hint: None,
    },
    0,
    &mut out,
  );
  assert_eq!(
    out.len(),
    2,
    "same payload under different vtables must not merge"
  );
}

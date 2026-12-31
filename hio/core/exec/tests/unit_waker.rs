//! Recycle safety of the cold ticket inbox.

#![cfg(feature = "std")]
#![expect(
  clippy::disallowed_types,
  reason = "cross-thread waker test tracks invocations across threads"
)]

use core::ptr::NonNull;
use std::{
  sync::{
    Arc, Barrier,
    atomic::{AtomicU16, AtomicUsize, Ordering},
  },
  thread,
};

use hio_exec::{
  __test_waker::{
    __CLOSED_BIT as CLOSED_BIT, TestInboxPool as InboxPool, TestWakeHook,
    TestWakeHookSlot as WakeHookSlot, TestWakeInbox, acquire, add_sender, gen_of, mark_closed,
    pop_ticket, recycle, send_ticket, sender_count, sub_sender,
  },
  current_core_id, set_current_core_id,
};
use hio_trait::{CoreId, DropTicket, IoResult, RemoteWake};

#[cfg(miri)]
const ROUND_CNT: usize = 16;
#[cfg(not(miri))]
const ROUND_CNT: usize = 100_000;

unsafe fn forget_ticket(_ptr: NonNull<()>) {}

static RACE_POOL: InboxPool = InboxPool::new();
static REUSE_POOL: InboxPool = InboxPool::new();

#[derive(Clone)]
struct StuckWake {
  entered: Arc<Barrier>,
  release: Arc<Barrier>,
}

impl RemoteWake for StuckWake {
  fn wake(&self) -> IoResult<()> {
    self.entered.wait();
    self.release.wait();
    Ok(())
  }
}

#[cfg_attr(
  miri,
  ignore = "close deliberately leaks the retired hook boxes a stuck caller may still hold"
)]
#[test]
fn close_is_bounded_when_a_hook_is_stuck() {
  let entered = Arc::new(Barrier::new(2));
  let release = Arc::new(Barrier::new(2));
  let slot = WakeHookSlot::new(TestWakeHook::new(StuckWake {
    entered: Arc::clone(&entered),
    release: Arc::clone(&release),
  }));
  thread::scope(|scope| {
    let remote = scope.spawn(|| slot.wake());
    entered.wait();
    let leaked = slot.close();
    release.wait();
    remote
      .join()
      .expect("the blocked hook thread must not panic");
    assert!(leaked, "a stuck hook must keep its retired boxes leaked");
  });
}

#[test]
fn recycle_preserves_a_straggling_sender_count() {
  let pool = &RACE_POOL;
  let (inbox, epoch) = acquire(pool);

  mark_closed(inbox);
  assert_eq!(sender_count(inbox), 0);

  let entered = Barrier::new(2);
  let release = Barrier::new(2);
  thread::scope(|s| {
    s.spawn(|| {
      let prev = add_sender(inbox);
      assert_ne!(
        prev & CLOSED_BIT,
        0,
        "the inbox was closed before the probe"
      );
      entered.wait();
      release.wait();
      sub_sender(inbox);
    });
    entered.wait();
    recycle(pool, inbox);
    release.wait();
  });

  assert_eq!(
    sender_count(inbox),
    0,
    "the straggler decrement must cancel its increment instead of wrapping"
  );
  assert_eq!(gen_of(inbox), epoch.wrapping_add(1));

  let (next, next_epoch) = acquire(pool);
  assert!(
    TestWakeInbox::ptr_eq(next, inbox),
    "the pool must hand back the retired inbox"
  );
  assert_eq!(next_epoch, epoch.wrapping_add(1));
  recycle(pool, next);
  assert_eq!(sender_count(next), 0);
}

#[test]
fn recycled_inbox_stays_reusable() {
  let pool = &REUSE_POOL;
  let (first, _) = acquire(pool);
  recycle(pool, first);
  for _ in 0..ROUND_CNT {
    let (inbox, epoch) = acquire(pool);
    assert!(
      TestWakeInbox::ptr_eq(inbox, first),
      "recycle must return the inbox to its pool"
    );
    // SAFETY: the loop drains the placeholder ticket itself, and its release
    // hook ignores the dangling pointer.
    let ticket = unsafe { DropTicket::new(NonNull::dangling(), forget_ticket) };
    send_ticket(inbox, epoch, ticket).expect("a fresh generation accepts a ticket");
    // SAFETY: the test is the single consumer of this inbox.
    while let Some(ticket) = unsafe { pop_ticket(inbox) } {
      // SAFETY: the ticket carries a dangling pointer and a no-op release hook.
      unsafe { ticket.exec_on_owner() };
    }
    recycle(pool, inbox);
    assert_eq!(
      sender_count(inbox),
      0,
      "a recycled inbox must keep no flag or sender count"
    );
  }
  assert_eq!(
    pool.free_len(),
    1,
    "one inbox must serve every recycle round"
  );
}

#[derive(Clone)]
struct CoreTrackWake {
  plain_cnt: Arc<AtomicUsize>,
  core_cnt: Arc<AtomicUsize>,
  last_core: Arc<AtomicU16>,
}

impl RemoteWake for CoreTrackWake {
  fn wake(&self) -> IoResult<()> {
    self.plain_cnt.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }

  fn wake_from_core(&self, src_core: CoreId) -> IoResult<()> {
    self.core_cnt.fetch_add(1, Ordering::Relaxed);
    self.last_core.store(src_core.0, Ordering::Relaxed);
    Ok(())
  }
}

#[test]
fn hook_wake_routes_to_wake_from_core_when_core_id_set() {
  let tracker = CoreTrackWake {
    plain_cnt: Arc::new(AtomicUsize::new(0)),
    core_cnt: Arc::new(AtomicUsize::new(0)),
    last_core: Arc::new(AtomicU16::new(u16::MAX)),
  };
  let hook = TestWakeHook::new(tracker.clone());

  set_current_core_id(None);
  assert_eq!(current_core_id(), None);
  hook.wake();
  assert_eq!(tracker.plain_cnt.load(Ordering::Relaxed), 1);
  assert_eq!(tracker.core_cnt.load(Ordering::Relaxed), 0);

  set_current_core_id(Some(CoreId(3)));
  assert_eq!(current_core_id(), Some(CoreId(3)));
  hook.wake();
  set_current_core_id(None);

  assert_eq!(tracker.plain_cnt.load(Ordering::Relaxed), 1);
  assert_eq!(tracker.core_cnt.load(Ordering::Relaxed), 1);
  assert_eq!(tracker.last_core.load(Ordering::Relaxed), 3);
}

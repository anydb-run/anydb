//! Unit tests for `BroadcastWatchTable` (`CG1_10`).

use std::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  task::{Wake, Waker},
};

use hio_slab::{BroadcastWatchTable, GenPoll, wait::WaitId};

struct CountWake(AtomicUsize);

impl Wake for CountWake {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

#[test]
fn dirty_gen_overflow_and_cancel_roundtrip() {
  let mut table = BroadcastWatchTable::new();
  assert!(table.is_empty());

  let k1 = table.alloc(false, 0);
  let k2 = table.alloc(true, 0);
  assert!(!table.is_empty());

  let hit1 = Arc::new(CountWake(AtomicUsize::new(0)));
  let hit2 = Arc::new(CountWake(AtomicUsize::new(0)));
  let w1 = Waker::from(Arc::clone(&hit1));
  let w2 = Waker::from(Arc::clone(&hit2));

  // k1 is clean -> parks; k2 is dirty -> immediate ready without parking.
  let parked = table
    .take_dirty_or_park(k1, WaitId::None, &w1)
    .expect("live slot");
  let id1 = match parked {
    Some((id, None)) => id,
    _ => panic!("expected clean slot to park"),
  };
  assert!(matches!(
    table.take_dirty_or_park(k2, WaitId::None, &w2),
    Some(None)
  ));

  // Cancel k1 waiter cleanly.
  assert!(table.cancel(k1, id1).is_some());

  // Re-park both and broadcast dirty + overflow.
  let id1b = match table
    .take_dirty_or_park(k1, WaitId::None, &w1)
    .expect("live")
  {
    Some((id, None)) => id,
    _ => panic!("expected park"),
  };
  let mut waker_li = Vec::new();
  table.broadcast_dirty(true, &mut waker_li);
  assert_eq!(waker_li.len(), 1);
  waker_li.pop().expect("waker").wake();
  assert_eq!(hit1.0.load(Ordering::Relaxed), 1);
  assert!(table.cancel(k1, id1b).is_none());

  // Stamp/error mode used by kqueue.
  assert!(matches!(
    table.poll_gen_or_park(k2, 0, WaitId::None, &w2),
    Some(GenPoll::Parked(_, None))
  ));
  table.broadcast_stamp_or_err(None, &mut waker_li);
  assert_eq!(waker_li.len(), 1);
  waker_li.clear();
  assert_eq!(table.stamp(k2), Some(1));
  assert!(matches!(
    table.poll_gen_or_park(k2, 0, WaitId::None, &w2),
    Some(GenPoll::Changed)
  ));

  table.broadcast_stamp_or_err(Some(5), &mut waker_li);
  assert!(matches!(
    table.poll_gen_or_park(k2, 1, WaitId::None, &w2),
    Some(GenPoll::Err(5))
  ));

  // Commit monotonic stamp and clean removal.
  table.commit_stamp(k2, 4);
  assert_eq!(table.stamp(k2), Some(4));
  table.commit_stamp(k2, 2);
  assert_eq!(table.stamp(k2), Some(4));

  assert!(table.remove(k1, &mut waker_li));
  assert!(table.remove(k2, &mut waker_li));
  assert!(!table.remove(k2, &mut waker_li));
  assert!(table.is_empty());
}

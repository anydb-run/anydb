//! Behavior of the weak reclaim hook adapter.

use core::cell::Cell;
use std::rc::Rc;

use hio_exec::{CoreContext, RECLAIM_INTERVAL_NS, WeakReclaim};
use hio_trait::ReclaimHook;

/// Owner that counts every reclaim tick it receives.
struct CountHook {
  /// Number of ticks observed.
  cnt: Rc<Cell<usize>>,
}

impl ReclaimHook for CountHook {
  fn on_reclaim(&self, _now_ns: u64) {
    self.cnt.set(self.cnt.get() + 1);
  }
}

#[test]
fn weak_reclaim_stops_once_the_owner_dropped() {
  let ctx = CoreContext::with_now_ns(0);
  let cnt = Rc::new(Cell::new(0));
  let owner = Rc::new(CountHook {
    cnt: Rc::clone(&cnt),
  });
  let probe = WeakReclaim::new(&owner);
  assert!(probe.is_alive());
  assert!(probe.has_reclaim());

  let id = ctx.register_reclaim(Rc::new(WeakReclaim::new(&owner)));
  assert!(ctx.has_dirty_reclaim());
  assert!(ctx.next_reclaim_ns().is_some());
  assert_eq!(ctx.advance_time(RECLAIM_INTERVAL_NS).reclaimed, 1);
  assert_eq!(cnt.get(), 1);

  drop(owner);
  assert!(!probe.is_alive());
  assert!(!probe.has_reclaim());
  assert!(
    !ctx.has_dirty_reclaim(),
    "a dropped owner leaves no dirty reclaim, so an idle loop parks unbounded"
  );
  assert!(
    ctx.next_reclaim_ns().is_none(),
    "a dropped owner arms no reclaim tick, so an idle loop parks unbounded"
  );
  assert_eq!(
    ctx.advance_time(2 * RECLAIM_INTERVAL_NS).reclaimed,
    0,
    "a dropped weak adapter is pruned on run_due without invoking any tick"
  );
  assert!(
    !ctx.unregister_reclaim(id),
    "auto-pruned weak adapter slot must already be removed"
  );
  assert_eq!(cnt.get(), 1, "a dropped owner receives no callback");
}

#![cfg(feature = "worker_workerd")]

use core::time::Duration;

use anydb_srv::worker_runtime::next_wait;

#[test]
fn remote_timer_bounds_idle_wait_without_delaying_due_work() {
  let scan = Some(Duration::from_millis(500));
  assert_eq!(next_wait(None, None, 1_000, None), None);
  assert_eq!(next_wait(None, None, 1_000, scan), scan);
  assert_eq!(next_wait(Some(31_000), None, 1_000, scan), scan);
  assert_eq!(
    next_wait(Some(1_250), Some(1_100), 1_000, scan),
    Some(Duration::from_millis(100))
  );
  assert_eq!(
    next_wait(Some(999), Some(1_100), 1_000, scan),
    Some(Duration::ZERO)
  );
  assert_eq!(
    next_wait(None, Some(1_700), 1_000, None),
    Some(Duration::from_millis(700))
  );
}

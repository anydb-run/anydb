//! Tickless scheduler and dirty debouncer behaviour.

use core::time::Duration;
use std::time::Instant;

use anydb_base::{DirtyDebouncer, TicklessScheduler, TimeoutBudget};
use hio::{Either, MockRuntime, join, select};
use hio_exec::sleep;

#[test]
fn idle_scheduler_arms_no_timer() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let mut scheduler = TicklessScheduler::<u64>::new();
    let outcome = select(scheduler.next(), sleep(Duration::from_millis(2))).await;
    assert!(matches!(outcome, Either::Right(())));
    assert!(scheduler.is_idle());
    assert!(!scheduler.timer_armed());
  });
}

#[test]
fn scheduled_deadline_fires_and_disarms() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let mut scheduler = TicklessScheduler::<u64>::new();
    let handle = scheduler.handle();
    handle.schedule_after(7, Duration::from_millis(3));
    assert_eq!(scheduler.next().await, 7);
    assert!(scheduler.is_idle());
    assert!(!scheduler.timer_armed());
  });
}

#[test]
fn earlier_deadline_wakes_the_driver_and_rearms_in_place() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let mut scheduler = TicklessScheduler::<u64>::new();
    let handle = scheduler.handle();
    handle.schedule_after(1, Duration::from_millis(50));
    let producer = handle.clone();
    let (first, ()) = join(scheduler.next(), async move {
      sleep(Duration::from_millis(2)).await;
      producer.schedule_after(2, Duration::from_millis(1));
    })
    .await;
    assert_eq!(first, 2);
    assert_eq!(scheduler.next().await, 1);
    assert!(scheduler.is_idle());
    assert!(!scheduler.timer_armed());
  });
}

#[test]
fn scheduler_remains_clean_under_an_empty_budget() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let budget = TimeoutBudget::empty();
    assert!(budget.check(Instant::now()).is_ok());
    assert!(
      budget
        .check(Instant::now() + Duration::from_secs(1))
        .is_ok()
    );
  });
}

#[test]
fn first_write_wakes_and_debounce_returns_the_version() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let mut debouncer = DirtyDebouncer::new();
    let signal = debouncer.signal();
    let (version, ()) = join(debouncer.next(Duration::from_millis(2)), async move {
      sleep(Duration::from_millis(1)).await;
      signal.mark();
    })
    .await;
    assert!(debouncer.is_dirty());
    assert_eq!(version, 1);
    assert!(debouncer.mark_clean(version));
    assert!(!debouncer.is_dirty());
  });
}

#[test]
fn write_during_flush_keeps_the_state_dirty() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let mut debouncer = DirtyDebouncer::new();
    let signal = debouncer.signal();
    signal.mark();
    let version = debouncer.next(Duration::from_millis(1)).await;
    signal.mark();
    assert!(!debouncer.mark_clean(version));
    assert!(debouncer.is_dirty());
    let next = debouncer.next(Duration::from_millis(1)).await;
    assert_eq!(next, version + 1);
    assert!(debouncer.mark_clean(next));
  });
}

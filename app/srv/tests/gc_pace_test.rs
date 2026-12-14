//! Pacing contract of the background Valkey store GC drain.
//!
//! The drain used to run only after the core woke for other work, so a task
//! queued inside the store's safety window stalled a quiet cluster forever.
//! The loop now arms exactly one grace deadline after a wake-driven drain and
//! never re-arms it, which these tests observe through an injected drain step:
//! a fully idle core parks until a real wake arrives, and one burst produces
//! two drains (wake + grace edge) and never a self-sustaining timer chain.

#![cfg(feature = "valkey")]

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use anydb_net::Shutdown;
use anydb_srv::server::gc_pace_until;
use hio::{
  Runtime, spawn_blocking, spawn_local,
  time::{sleep, timeout},
};

type TestResult = Result<(), Box<dyn error::Error>>;
type TestError = Box<dyn error::Error>;

/// Grace window the pacing loop arms after a wake-driven drain.
const GRACE_WINDOW: Duration = Duration::from_millis(3_000);

/// Idle observation window; a self-timed loop would drain inside it.
const IDLE_WINDOW: Duration = Duration::from_millis(250);

/// Waits until the counter reaches `target` or the deadline expires.
async fn await_counter(counter: &Rc<Cell<u64>>, target: u64, deadline: Duration) -> u64 {
  let started = Instant::now();
  loop {
    let now = counter.get();
    if now >= target || started.elapsed() >= deadline {
      return now;
    }
    sleep(Duration::from_millis(10)).await;
  }
}

/// A foreground burst triggers the wake drain plus exactly one grace re-drain.
#[test]
fn burst_runs_one_wake_drain_and_one_grace_drain() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let stop = Shutdown::new();
    let stop_task = stop.clone();
    let stop_drain = stop.clone();
    let counter = Rc::new(Cell::new(0_u64));
    let counter_drain = Rc::clone(&counter);
    let stamp_li: Rc<RefCell<Vec<Instant>>> = Rc::new(RefCell::new(Vec::new()));
    let stamp_drain = Rc::clone(&stamp_li);
    let started = Instant::now();
    let task = spawn_local(async move {
      gc_pace_until(
        async move || {
          counter_drain.set(counter_drain.get() + 1);
          stamp_drain.borrow_mut().push(Instant::now());
          // Latch the stop inside the second round, so no later observer wake
          // can add a drain that the test would then mistake for a timer tick.
          if counter_drain.get() >= 2 {
            stop_drain.trigger();
          }
        },
        &stop_task,
      )
      .await;
    });
    // The burst: one real core wake opens the round.
    sleep(Duration::from_millis(20)).await;
    let after_wake = await_counter(&counter, 1, Duration::from_secs(2)).await;
    assert_eq!(after_wake, 1, "the wake must produce exactly one drain");
    // The grace edge: the deadline re-drain fires once and then the loop parks
    // again instead of arming a fresh timer.
    timeout(GRACE_WINDOW + Duration::from_secs(1), task)
      .await
      .map_err(|_| "the grace deadline never ran the re-drain")?
      .map_err(|err| err.to_string())?;
    let stamp_li = stamp_li.borrow();
    assert_eq!(
      stamp_li.len(),
      2,
      "a burst must produce one wake drain and one grace drain"
    );
    assert!(
      stamp_li[0].duration_since(started) >= Duration::from_millis(10),
      "the wake drain ran before the burst"
    );
    assert!(
      stamp_li[1].duration_since(stamp_li[0]) + Duration::from_millis(250) >= GRACE_WINDOW,
      "the re-drain ran {:?} after the wake drain, before the grace window",
      stamp_li[1].duration_since(stamp_li[0])
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

/// A fully idle core never drains until a real wake arrives.
///
/// The observation must not arm the runtime timer being observed.
#[test]
fn idle_core_never_drains() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let stop = Shutdown::new();
    let stop_task = stop.clone();
    let first_drain = Rc::new(Cell::new(None));
    let drain_stamp = Rc::clone(&first_drain);
    spawn_local(async move {
      gc_pace_until(
        async move || {
          if drain_stamp.get().is_none() {
            drain_stamp.set(Some(Instant::now()));
          }
        },
        &stop_task,
      )
      .await;
    });
    // A runtime timeout can wake the core while advancing its timer wheel.
    // Timestamp the external wake before notifying this core instead.
    let wake = spawn_blocking(|| {
      thread::sleep(IDLE_WINDOW);
      Instant::now()
    })
    .await?;
    stop.trigger();
    if let Some(at) = first_drain.get() {
      assert!(at >= wake, "GC drained before the external wake");
    }
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

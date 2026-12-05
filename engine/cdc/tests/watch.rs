//! Cross-core key/prefix notification hooks for metadata and blocked consumers.

use std::error;

use anydb_base::Tso;
use anydb_cdc::{ChangeWatcher, Error, WatchEvent, WatchKind, WatchScope, WatchSourceEvent};
use hio::{
  IoResult, RemoteWake,
  rt::tuning::{CORE_NOTIFIED, CORE_RUNNING, CORE_SLEEPING, CoreState},
};
use hio_mesh::MeshError;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Wake handle that records nothing; delivery is observed through the inbox.
#[derive(Clone, Copy, Default)]
struct NoopWake;

impl RemoteWake for NoopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

fn drain_one(watcher: &ChangeWatcher<NoopWake>, core: usize) -> Result<Option<WatchEvent>, Error> {
  let mut out_li = Vec::new();
  watcher.drain(core, &mut out_li, 8)?;
  Ok(out_li.pop())
}

#[test]
fn scope_route_to_owning_core() -> TestResult {
  let mut watcher = ChangeWatcher::new(0, vec![NoopWake; 3], 8)?;
  watcher.watch_sys_meta(1, b"sys/".to_vec())?;
  watcher.watch_blocking_list(1, b"v/1/l".to_vec())?;
  watcher.watch_stream(2, b"v/1/s".to_vec())?;

  let sys = watcher.publish(b"sys/tenant/42", Tso::new(10))?;
  assert_eq!(sys.matched_sub_cnt, 1);
  assert_eq!(sys.queued_core_cnt, 1);
  assert_eq!(sys.woken_core_cnt, 1);
  let event = drain_one(&watcher, 1)?.expect("event queued for core 1");
  assert_eq!(event.kind, WatchKind::SysMeta);
  assert_eq!(event.resolved_ts, Tso::new(10));
  assert!(!watcher.has_pending(1)?);

  let list = watcher.publish(b"v/1/l", Tso::new(20))?;
  assert_eq!(list.matched_sub_cnt, 1);
  assert_eq!(
    drain_one(&watcher, 1)?
      .expect("event queued for core 1")
      .kind,
    WatchKind::BlockingList
  );

  let stream = watcher.publish(b"v/1/s", Tso::new(30))?;
  assert_eq!(stream.matched_sub_cnt, 1);
  assert_eq!(
    drain_one(&watcher, 2)?
      .expect("event queued for core 2")
      .kind,
    WatchKind::StreamRead
  );
  assert!(!watcher.has_pending(2)?);

  let none = watcher.publish(b"v/9/l", Tso::new(40))?;
  assert_eq!(none.matched_sub_cnt, 0);
  Ok(())
}

#[test]
fn prefix_and_exact_scope_match() -> TestResult {
  let mut watcher = ChangeWatcher::new(0, vec![NoopWake; 2], 8)?;
  let prefix = watcher.subscribe(0, WatchScope::prefix(b"sys/".to_vec()), WatchKind::SysMeta)?;
  let exact = watcher.subscribe(1, WatchScope::key(b"sys/only".to_vec()), WatchKind::Generic)?;
  assert!(prefix.get() != exact.get());

  let both = watcher.publish(b"sys/only", Tso::new(7))?;
  assert_eq!(both.matched_sub_cnt, 2);
  assert_eq!(both.queued_core_cnt, 2);
  assert_eq!(both.woken_core_cnt, 2);

  let one = watcher.publish(b"sys/other", Tso::new(8))?;
  assert_eq!(one.matched_sub_cnt, 1);
  assert!(watcher.unsubscribe(exact));
  assert!(!watcher.unsubscribe(exact));
  assert_eq!(
    watcher.publish(b"sys/only", Tso::new(9))?.matched_sub_cnt,
    1
  );
  Ok(())
}

#[test]
fn external_producer_inbox_is_pumped() -> TestResult {
  let mut watcher = ChangeWatcher::new(0, vec![NoopWake; 2], 8)?;
  watcher.watch_blocking_list(1, b"v/2/l".to_vec())?;
  {
    let producer = watcher.producer();
    producer.push(WatchSourceEvent {
      key: b"v/2/l".to_vec(),
      resolved_ts: Tso::new(50),
    });
  }
  let report = watcher.pump(8)?;
  assert_eq!(report.matched_sub_cnt, 1);
  assert_eq!(
    drain_one(&watcher, 1)?
      .expect("event queued for core 1")
      .resolved_ts,
    Tso::new(50)
  );
  assert_eq!(watcher.pump(8)?.matched_sub_cnt, 0);
  Ok(())
}

#[test]
fn full_ring_reports_backpressure() -> TestResult {
  let mut watcher = ChangeWatcher::new(0, vec![NoopWake; 3], 1)?;
  watcher.watch_blocking_list(1, b"v/3/l".to_vec())?;
  watcher.publish(b"v/3/l", Tso::new(1))?;
  let full = watcher.publish(b"v/3/l", Tso::new(2));
  assert!(matches!(
    full,
    Err(Error::Mesh(MeshError::QueueFull { core: 1 }))
  ));
  let mut out_li = Vec::new();
  assert_eq!(watcher.drain(1, &mut out_li, 8)?, 1);
  assert_eq!(out_li[0].resolved_ts, Tso::new(1));
  Ok(())
}

#[test]
fn sleeping_core_is_marked_woken() -> TestResult {
  let mut watcher = ChangeWatcher::new(0, vec![NoopWake; 2], 8)?;
  watcher.watch_stream(1, b"v/4/s".to_vec())?;
  assert!(watcher.prepare_sleep(1, || false)?);
  assert_eq!(watcher.wake_state(1)?, CORE_SLEEPING);
  let report = watcher.publish(b"v/4/s", Tso::new(11))?;
  assert_eq!(report.woken_core_cnt, 1);
  assert_eq!(watcher.wake_state(1)?, CORE_NOTIFIED);
  watcher.finish_sleep(1)?;
  Ok(())
}

#[test]
fn partial_enqueue_wakes_the_queued_core_and_retries_only_the_failed_one() -> TestResult {
  let mut watcher = ChangeWatcher::new(0, vec![NoopWake; 3], 1)?;
  watcher.watch_blocking_list(1, b"v/5/l".to_vec())?;
  watcher.watch_blocking_list(2, b"v/5/l".to_vec())?;

  // Pre-fill core 1 so the next push to it is rejected.
  watcher.watch_stream(1, b"v/5/seed".to_vec())?;
  watcher.publish(b"v/5/seed", Tso::new(1))?;

  let partial = watcher.publish(b"v/5/l", Tso::new(2));
  assert!(matches!(
    partial,
    Err(Error::Mesh(MeshError::QueueFull { core: 1 }))
  ));
  // Core 2 accepted the event and was woken in the same call.
  assert_eq!(
    drain_one(&watcher, 2)?
      .expect("core 2 got the event")
      .resolved_ts,
    Tso::new(2)
  );
  // Free core 1, then retry the unfinished publication.
  assert_eq!(
    drain_one(&watcher, 1)?.expect("seed event").resolved_ts,
    Tso::new(1)
  );
  let report = watcher.pump(8)?;
  assert_eq!(report.queued_core_cnt, 1);
  assert_eq!(
    drain_one(&watcher, 1)?.expect("retried event").resolved_ts,
    Tso::new(2)
  );
  // Core 2 must not receive a duplicate on retry.
  assert!(drain_one(&watcher, 2)?.is_none());
  Ok(())
}

#[test]
fn gates_can_drive_the_real_executor_state() -> TestResult {
  let state = CoreState::new();
  let wake_state_li = vec![(NoopWake, state.clone()), (NoopWake, state.clone())];
  let watcher = ChangeWatcher::new_with_state(0, wake_state_li, 8)?;
  assert!(watcher.prepare_sleep(1, || false)?);
  assert_eq!(state.load(), CORE_SLEEPING);
  watcher.finish_sleep(1)?;
  assert_eq!(state.load(), CORE_RUNNING);
  Ok(())
}

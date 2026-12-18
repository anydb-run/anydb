//! Cross-core key/prefix notification hooks for metadata and blocked consumers.

use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{error, io, thread_local};

use anydb_base::{DatabaseId, EngineKind, OrgId, SchemaId, TableId, Tso};
use anydb_cdc::{
  ChangeWatcher, DEFAULT_PENDING_CAP, Error, InvalidationKey, WatchEvent, WatchKind, WatchScope,
  WatchSourceEvent, WatchWorker,
};
use hio::{
  IoResult,
  rt::tuning::{CORE_NOTIFIED, CORE_RUNNING, CORE_SLEEPING, CoreState},
  r#trait::RemoteWake,
};
use hio_mesh::MeshError;
use hio_trait::CoreId;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Wake handle that records nothing; delivery is observed through the inbox.
#[derive(Clone, Copy, Default)]
struct TestWake;

impl RemoteWake for TestWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

/// Wake handle asserting that the notification came from the origin core.
#[derive(Clone, Copy)]
struct OriginWake(CoreId);

impl RemoteWake for OriginWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }

  fn wake_from_core(&self, src_core: CoreId) -> IoResult<()> {
    assert_eq!(src_core, self.0);
    Ok(())
  }
}

thread_local! {
  /// Remaining injected wake failure on the current test thread.
  ///
  /// Every notification in these single-core tests is delivered synchronously
  /// on the test thread, so the zero-sized wake handles share this cell instead
  /// of carrying a cross-thread `Send + Sync` counter.
  static WAKE_FAILURE_CNT: Cell<usize> = const { Cell::new(0) };
}

/// Wake handle that fails a fixed number of notifications, then succeeds.
#[derive(Clone, Copy, Default)]
struct FlakyWake;

impl FlakyWake {
  fn new(failure_cnt: usize) -> Self {
    WAKE_FAILURE_CNT.with(|cnt| cnt.set(failure_cnt));
    Self
  }

  fn fail_next(&self) {
    WAKE_FAILURE_CNT.with(|cnt| cnt.set(1));
  }
}

impl RemoteWake for FlakyWake {
  fn wake(&self) -> IoResult<()> {
    let remaining = WAKE_FAILURE_CNT.with(Cell::get);
    if remaining == 0 {
      return Ok(());
    }
    WAKE_FAILURE_CNT.with(|cnt| cnt.set(remaining - 1));
    Err(io::Error::other("injected wake failure").into())
  }
}

fn org() -> InvalidationKey {
  InvalidationKey::Org {
    org_id: OrgId::new(7),
  }
}

fn database() -> InvalidationKey {
  InvalidationKey::Database {
    org_id: OrgId::new(7),
    db_id: DatabaseId::new(1),
  }
}

fn schema() -> InvalidationKey {
  InvalidationKey::Schema {
    org_id: OrgId::new(7),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(2),
  }
}

fn table() -> InvalidationKey {
  InvalidationKey::Table {
    org_id: OrgId::new(7),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(2),
    table_id: TableId::new(3),
    new_epoch: 9,
  }
}

/// Polls one future once with a waker that never schedules the task.
fn poll_once<F: Future>(mut fut: Pin<&mut F>) -> Poll<F::Output> {
  fut.as_mut().poll(&mut Context::from_waker(Waker::noop()))
}

fn drain_one(worker_li: &[WatchWorker], core: usize) -> Result<Option<WatchEvent>, Error> {
  let mut out_li = Vec::new();
  let worker = worker_li
    .iter()
    .find(|worker| worker.core() == core)
    .ok_or(Error::Mesh(MeshError::InvalidCore {
      core,
      core_cnt: worker_li.len() + 1,
    }))?;
  worker.drain(&mut out_li, 8);
  Ok(out_li.pop())
}

#[test]
fn scope_route_to_owning_core() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 3], 8)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;
  router.watch_blocking_list(1, b"v/1/l".to_vec())?;
  router.watch_stream(2, b"v/1/s".to_vec())?;

  let sys = router.publish_invalidation(org(), Tso::new(10))?;
  assert_eq!(sys.matched_sub_cnt, 1);
  assert_eq!(sys.queued_core_cnt, 1);
  assert_eq!(sys.woken_core_cnt, 1);
  let event = drain_one(&worker_li, 1)?.ok_or("event queued for core 1")?;
  assert_eq!(event.kind, WatchKind::SysMeta);
  assert_eq!(event.resolved_ts, Tso::new(10));
  assert_eq!(event.invalidation(), Some(org()));
  assert!(event.key().is_none());

  let list = router.publish(b"v/1/l", Tso::new(20))?;
  assert_eq!(list.matched_sub_cnt, 1);
  let event = drain_one(&worker_li, 1)?.ok_or("event queued for core 1")?;
  assert_eq!(event.kind, WatchKind::BlockingList);
  assert_eq!(event.key(), Some(b"v/1/l".as_slice()));
  assert!(event.invalidation().is_none());

  let stream = router.publish(b"v/1/s", Tso::new(30))?;
  assert_eq!(stream.matched_sub_cnt, 1);
  let event = drain_one(&worker_li, 2)?.ok_or("event queued for core 2")?;
  assert_eq!(event.kind, WatchKind::StreamRead);

  let none = router.publish(b"v/9/l", Tso::new(40))?;
  assert_eq!(none.matched_sub_cnt, 0);
  Ok(())
}

#[test]
fn prefix_and_exact_scope_match() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 8)?;
  let (mut router, worker_li) = watcher.split()?;
  let prefix = router.subscribe(0, WatchScope::prefix(b"sys/".to_vec()), WatchKind::SysMeta)?;
  let exact = router.subscribe(1, WatchScope::key(b"sys/only".to_vec()), WatchKind::Generic)?;
  assert!(prefix.get() != exact.get());

  let both = router.publish(b"sys/only", Tso::new(7))?;
  assert_eq!(both.matched_sub_cnt, 2);
  assert_eq!(both.queued_core_cnt, 2);
  assert_eq!(both.woken_core_cnt, 2);

  let mut origin_li = Vec::new();
  router.drain(&mut origin_li, 8);
  assert_eq!(origin_li.len(), 1);
  assert_eq!(origin_li[0].key(), Some(b"sys/only".as_slice()));
  assert_eq!(
    drain_one(&worker_li, 1)?
      .ok_or("event queued for core 1")?
      .kind,
    WatchKind::Generic
  );

  let one = router.publish(b"sys/other", Tso::new(8))?;
  assert_eq!(one.matched_sub_cnt, 1);
  assert!(router.unsubscribe(exact));
  assert!(!router.unsubscribe(exact));
  assert_eq!(router.publish(b"sys/only", Tso::new(9))?.matched_sub_cnt, 1);
  Ok(())
}

#[test]
fn unsubscribe_repairs_swap_removed_slot_index() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 3], 16)?;
  let (mut router, _worker_li) = watcher.split()?;

  // Three metadata subscriptions index both the sys-meta list and the prefix
  // list; three plain prefix subscriptions extend the same prefix list.
  let sys_a = router.watch_sys_meta(1, b"sys/a".to_vec())?;
  let sys_b = router.watch_sys_meta(1, b"sys/b".to_vec())?;
  let sys_c = router.watch_sys_meta(2, b"sys/c".to_vec())?;
  let pre_a = router.subscribe(0, WatchScope::prefix(b"v/a".to_vec()), WatchKind::Generic)?;
  let pre_b = router.subscribe(0, WatchScope::prefix(b"v/b".to_vec()), WatchKind::Generic)?;
  let pre_c = router.subscribe(0, WatchScope::prefix(b"v/c".to_vec()), WatchKind::Generic)?;

  assert_eq!(
    router
      .publish_invalidation(org(), Tso::new(1))?
      .matched_sub_cnt,
    3
  );
  for (key, ts) in [
    (b"v/a".as_slice(), 2_u64),
    (b"v/b".as_slice(), 3),
    (b"v/c".as_slice(), 4),
  ] {
    assert_eq!(router.publish(key, Tso::new(ts))?.matched_sub_cnt, 1);
  }

  // Drop the first two metadata slots, then the slot that was originally the
  // tail; a stale position written by `swap_remove` used to remove the wrong
  // slot and finally panic here.
  assert!(router.unsubscribe(sys_a));
  assert_eq!(
    router
      .publish_invalidation(org(), Tso::new(5))?
      .matched_sub_cnt,
    2
  );
  assert!(router.unsubscribe(sys_b));
  assert_eq!(
    router
      .publish_invalidation(org(), Tso::new(6))?
      .matched_sub_cnt,
    1
  );
  assert!(router.unsubscribe(sys_c));
  assert_eq!(
    router
      .publish_invalidation(org(), Tso::new(7))?
      .matched_sub_cnt,
    0
  );

  // The shared prefix index still routes to every surviving subscriber.
  assert_eq!(router.publish(b"v/a", Tso::new(8))?.matched_sub_cnt, 1);
  assert!(router.unsubscribe(pre_a));
  assert_eq!(router.publish(b"v/a", Tso::new(9))?.matched_sub_cnt, 0);
  assert_eq!(router.publish(b"v/b", Tso::new(10))?.matched_sub_cnt, 1);
  assert!(router.unsubscribe(pre_b));
  assert_eq!(router.publish(b"v/b", Tso::new(11))?.matched_sub_cnt, 0);
  assert_eq!(router.publish(b"v/c", Tso::new(12))?.matched_sub_cnt, 1);
  assert!(router.unsubscribe(pre_c));
  assert_eq!(router.publish(b"v/c", Tso::new(13))?.matched_sub_cnt, 0);

  assert!(!router.unsubscribe(sys_a));
  assert!(!router.unsubscribe(pre_c));
  Ok(())
}

#[test]
fn dynamic_subscription_after_split_is_routed() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 8)?;
  let (mut router, worker_li) = watcher.split()?;
  assert_eq!(router.publish(b"v/2/l", Tso::new(1))?.matched_sub_cnt, 0);
  router.watch_blocking_list(1, b"v/2/l".to_vec())?;
  assert_eq!(router.publish(b"v/2/l", Tso::new(2))?.matched_sub_cnt, 1);
  assert_eq!(
    drain_one(&worker_li, 1)?
      .ok_or("event queued for core 1")?
      .resolved_ts,
    Tso::new(2)
  );
  Ok(())
}

#[test]
fn external_producer_inbox_is_pumped() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 8)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_blocking_list(1, b"v/2/l".to_vec())?;
  {
    let producer = router.producer();
    producer
      .send(WatchSourceEvent {
        key: b"v/2/l".to_vec(),
        resolved_ts: Tso::new(50),
      })
      .map_err(|_| "intake receiver dropped")?;
  }
  let report = router.pump(8)?;
  assert_eq!(report.matched_sub_cnt, 1);
  assert_eq!(
    drain_one(&worker_li, 1)?
      .ok_or("event queued for core 1")?
      .resolved_ts,
    Tso::new(50)
  );
  assert_eq!(router.pump(8)?.matched_sub_cnt, 0);
  Ok(())
}

#[test]
fn full_ring_reports_backpressure_and_retries_later() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 3], 1)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_blocking_list(1, b"v/3/l".to_vec())?;
  router.publish(b"v/3/l", Tso::new(1))?;
  let full = router.publish(b"v/3/l", Tso::new(2));
  assert!(matches!(
    full,
    Err(Error::Mesh(MeshError::QueueFull { core: 1 }))
  ));
  let event = drain_one(&worker_li, 1)?.ok_or("first event")?;
  assert_eq!(event.resolved_ts, Tso::new(1));
  // The retried publication now fits and preserves the original order.
  let report = router.pump(8)?;
  assert_eq!(report.queued_core_cnt, 1);
  assert_eq!(
    drain_one(&worker_li, 1)?
      .ok_or("retried event")?
      .resolved_ts,
    Tso::new(2)
  );
  Ok(())
}

#[test]
fn sleeping_core_is_marked_woken() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 8)?;
  let (mut router, _worker_li) = watcher.split()?;
  router.watch_stream(1, b"v/4/s".to_vec())?;
  assert!(router.prepare_sleep(1, || false)?);
  assert_eq!(router.wake_state(1)?, CORE_SLEEPING);
  let report = router.publish(b"v/4/s", Tso::new(11))?;
  assert_eq!(report.woken_core_cnt, 1);
  assert_eq!(router.wake_state(1)?, CORE_NOTIFIED);
  router.finish_sleep(1)?;
  Ok(())
}

#[test]
fn partial_enqueue_wakes_the_queued_core_and_retries_only_the_failed_one() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 3], 1)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_blocking_list(1, b"v/5/l".to_vec())?;
  router.watch_blocking_list(2, b"v/5/l".to_vec())?;

  // Pre-fill core 1 so the next push to it is rejected.
  router.watch_stream(1, b"v/5/seed".to_vec())?;
  router.publish(b"v/5/seed", Tso::new(1))?;

  let partial = router.publish(b"v/5/l", Tso::new(2));
  assert!(matches!(
    partial,
    Err(Error::Mesh(MeshError::QueueFull { core: 1 }))
  ));
  // Core 2 accepted the event and was woken in the same call.
  assert_eq!(
    drain_one(&worker_li, 2)?
      .ok_or("core 2 got the event")?
      .resolved_ts,
    Tso::new(2)
  );
  // Free core 1, then retry the unfinished publication.
  assert_eq!(
    drain_one(&worker_li, 1)?.ok_or("seed event")?.resolved_ts,
    Tso::new(1)
  );
  let report = router.pump(8)?;
  assert_eq!(report.queued_core_cnt, 1);
  assert_eq!(
    drain_one(&worker_li, 1)?
      .ok_or("retried event")?
      .resolved_ts,
    Tso::new(2)
  );
  // Core 2 must not receive a duplicate on retry.
  assert!(drain_one(&worker_li, 2)?.is_none());
  Ok(())
}

#[test]
fn slow_sys_meta_core_keeps_each_deferred_key() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 1)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;

  let first = router.publish_invalidation(org(), Tso::new(10))?;
  assert_eq!(first.queued_core_cnt, 1);
  // The ring is full: the second invalidation is deferred by identity instead
  // of failing or blocking the healthy cores.
  let second = router.publish_invalidation(database(), Tso::new(20))?;
  assert_eq!(second.queued_core_cnt, 0);
  let event = drain_one(&worker_li, 1)?.ok_or("first invalidation")?;
  assert_eq!(event.invalidation(), Some(org()));

  // Once the ring drains, the router emits the deferred database key first.
  router.publish_invalidation(schema(), Tso::new(30))?;
  let event = drain_one(&worker_li, 1)?.ok_or("deferred invalidation")?;
  assert_eq!(event.invalidation(), Some(database()));
  assert_eq!(event.resolved_ts, Tso::new(20));

  // The invalidation deferred by the full ring keeps its own identity.
  router.pump(8)?;
  let event = drain_one(&worker_li, 1)?.ok_or("latest deferred invalidation")?;
  assert_eq!(event.invalidation(), Some(schema()));
  assert_eq!(event.resolved_ts, Tso::new(30));
  Ok(())
}

#[test]
fn publication_preserves_first_in_first_out_order() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 8)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_blocking_list(1, b"v/6/l".to_vec())?;
  router.publish(b"v/6/l", Tso::new(1))?;
  router.publish(b"v/6/l", Tso::new(2))?;
  router.publish(b"v/6/l", Tso::new(3))?;

  let mut out_li = Vec::new();
  let worker = worker_li
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("core 1 worker")?;
  worker.drain(&mut out_li, 8);
  let ts_li: Vec<Tso> = out_li.iter().map(|event| event.resolved_ts).collect();
  assert_eq!(ts_li, vec![Tso::new(1), Tso::new(2), Tso::new(3)]);
  Ok(())
}

#[test]
fn wake_notifies_from_the_origin_core() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![OriginWake(CoreId(0)); 2], 8)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_blocking_list(1, b"v/7/l".to_vec())?;
  let report = router.publish(b"v/7/l", Tso::new(1))?;
  // `OriginWake` asserts the source core inside `wake_from_core`.
  assert_eq!(report.woken_core_cnt, 1);
  assert!(drain_one(&worker_li, 1)?.is_some());
  Ok(())
}

#[test]
fn gate_can_drive_the_real_executor_state() -> TestResult {
  let state = CoreState::new();
  let wake_state_li = vec![(TestWake, state.clone()), (TestWake, state.clone())];
  let watcher = ChangeWatcher::new_with_state(0, wake_state_li, 8)?;
  let (router, _worker_li) = watcher.split()?;
  assert!(router.prepare_sleep(1, || false)?);
  assert_eq!(state.load(), CORE_SLEEPING);
  router.finish_sleep(1)?;
  assert_eq!(state.load(), CORE_RUNNING);
  Ok(())
}

#[test]
fn newer_key_never_overtakes_a_deferred_key() -> TestResult {
  let wake = FlakyWake::new(0);
  let watcher = ChangeWatcher::new(0, vec![FlakyWake::new(0), wake], 3)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;

  // Fill the ring until one invalidation is downgraded to a dirty mark.
  let mut dirty_ts = 0_u64;
  for ts in 10..=40_u64 {
    let report = router.publish_invalidation(org(), Tso::new(ts))?;
    if report.queued_core_cnt == 0 {
      dirty_ts = ts;
      break;
    }
  }
  assert_ne!(dirty_ts, 0, "the ring must fill within four publications");
  drain_one(&worker_li, 1)?;
  drain_one(&worker_li, 1)?;
  // Put the worker to sleep so the next notification reaches the wake backend,
  // and fail it: the deferred keys are queued and the newer key still follows
  // them in order.
  assert!(router.prepare_sleep(1, || false)?);
  wake.fail_next();
  let newer_ts = dirty_ts + 10;
  assert!(
    router
      .publish_invalidation(schema(), Tso::new(newer_ts))
      .is_err()
  );

  router.pump(8)?;
  let mut out_li = Vec::new();
  let worker = worker_li
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("core 1 worker")?;
  worker.drain(&mut out_li, 8);
  let key_li: Vec<(InvalidationKey, Tso)> = out_li
    .iter()
    .map(|event| {
      (
        event.invalidation().expect("invalidation"),
        event.resolved_ts,
      )
    })
    .collect();
  assert_eq!(
    key_li,
    vec![(org(), Tso::new(dirty_ts)), (schema(), Tso::new(newer_ts)),]
  );
  assert!(
    !out_li
      .iter()
      .any(|event| event.invalidation() == Some(InvalidationKey::All)),
    "a full ring must never collapse deferred keys into All"
  );
  Ok(())
}

#[test]
fn sys_meta_invalidation_targets_only_metadata_subscriber() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 3], 8)?;
  let (mut router, worker_li) = watcher.split()?;
  // Many Valkey blocking-read waiters share core 1; the metadata index must not
  // walk them when an invalidation is published.
  for idx in 0..256_u64 {
    router.watch_blocking_list(1, format!("v/{idx}/l").into_bytes())?;
  }
  router.watch_sys_meta(2, b"sys/".to_vec())?;

  let report = router.publish_invalidation(org(), Tso::new(5))?;
  assert_eq!(report.matched_sub_cnt, 1);
  assert_eq!(report.queued_core_cnt, 1);
  assert_eq!(report.woken_core_cnt, 1);
  assert!(drain_one(&worker_li, 2)?.is_some());
  assert!(drain_one(&worker_li, 1)?.is_none());

  let report = router.publish(b"v/7/l", Tso::new(6))?;
  assert_eq!(report.matched_sub_cnt, 1);
  assert!(drain_one(&worker_li, 1)?.is_some());
  assert!(drain_one(&worker_li, 2)?.is_none());
  Ok(())
}

#[test]
fn pending_query_does_not_consume_the_event() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 8)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_stream(1, b"v/8/s".to_vec())?;
  router.publish(b"v/8/s", Tso::new(7))?;
  let worker = worker_li
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("core 1 worker")?;
  // A non-destructive pending probe must leave the event in the ring.
  assert!(worker.has_pending());
  assert!(worker.has_pending());
  let mut out_li = Vec::new();
  worker.drain(&mut out_li, 8);
  assert_eq!(out_li.len(), 1);
  assert!(!worker.has_pending());
  Ok(())
}

#[test]
fn invalidation_payload_is_small_and_copyable() {
  // The compact key carries only base identifiers, so the broadcast never
  // clones a per-core key vector.
  let key = table();
  let copied = key;
  assert_eq!(copied, key);
  assert!(matches!(key, InvalidationKey::Table { .. }));
}

#[test]
fn a_closed_sys_meta_ring_retires_its_dirty_mark() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 1)?;
  let (mut router, mut worker_li) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;

  // Fill the ring, then merge the next invalidation into the dirty mark.
  router.publish_invalidation(org(), Tso::new(10))?;
  let merged = router.publish_invalidation(database(), Tso::new(20))?;
  assert_eq!(merged.queued_core_cnt, 0);
  assert!(router.has_pending());

  // Drop the worker endpoint so its sender observes `Closed` instead of
  // `Full`. A closed ring is terminal, so the dirty mark must be retired and
  // must not fail every later flush forever.
  worker_li.retain(|worker| worker.core() != 1);
  assert!(matches!(
    router.publish_invalidation(schema(), Tso::new(30)),
    Err(Error::Mesh(MeshError::ChannelClosed))
  ));
  assert!(!router.has_pending());
  // A recovered router publishes again without reporting the dead core.
  let report = router.publish_invalidation(table(), Tso::new(40))?;
  assert_eq!(report.queued_core_cnt, 0);
  assert!(!router.has_pending());
  Ok(())
}

#[test]
fn shared_worker_wait_does_not_report_a_false_close() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 8)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_blocking_list(1, b"v/9/l".to_vec())?;
  let worker = worker_li
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("core 1 worker")?;

  // Both coroutines wait on the same endpoint before any event exists. The
  // former single-consumer guard moved the receiver aside on the first poll, so
  // the second waiter observed `None` and resolved the closed watcher for a
  // live router; the shared receiver keeps it parked instead.
  let mut first = pin!(worker.recv());
  let mut second = pin!(worker.recv());
  assert!(poll_once(first.as_mut()).is_pending());
  assert!(poll_once(second.as_mut()).is_pending());

  router.publish(b"v/9/l", Tso::new(1))?;
  router.publish(b"v/9/l", Tso::new(2))?;
  let first = match poll_once(first.as_mut()) {
    Poll::Ready(Ok(event)) => event,
    _ => return Err("first waiter must resolve with an event".into()),
  };
  let second = match poll_once(second.as_mut()) {
    Poll::Ready(Ok(event)) => event,
    _ => return Err("second waiter must resolve with an event".into()),
  };
  assert_eq!(first.resolved_ts, Tso::new(1));
  assert_eq!(second.resolved_ts, Tso::new(2));
  assert!(!worker.has_pending());
  Ok(())
}

#[test]
fn intake_channel_keeps_every_multi_producer_event() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 256)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_blocking_list(1, b"v/10/l".to_vec())?;
  // Owned producer handles outlive the borrow of the router, so both can push
  // before the origin core pumps the intake.
  let producer_a = router.producer();
  let producer_b = router.producer();
  for ts in 1..=128_u64 {
    producer_a
      .send(WatchSourceEvent {
        key: b"v/10/l".to_vec(),
        resolved_ts: Tso::new(ts),
      })
      .map_err(|_| "intake receiver dropped")?;
  }
  for ts in 129..=256_u64 {
    producer_b
      .send(WatchSourceEvent {
        key: b"v/10/l".to_vec(),
        resolved_ts: Tso::new(ts),
      })
      .map_err(|_| "intake receiver dropped")?;
  }

  let report = router.pump(256)?;
  assert_eq!(report.matched_sub_cnt, 256);
  let worker = worker_li
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("core 1 worker")?;
  let mut out_li = Vec::new();
  worker.drain(&mut out_li, usize::MAX);
  assert_eq!(out_li.len(), 256, "no producer event may be lost");
  let mut ts_li: Vec<u64> = out_li.iter().map(|event| event.resolved_ts.get()).collect();
  ts_li.sort_unstable();
  assert_eq!(ts_li, (1..=256).collect::<Vec<_>>());
  assert!(!router.has_pending());
  Ok(())
}

#[test]
fn metadata_burst_folds_into_a_bounded_database_fence() -> TestResult {
  // One slow core owns a two-event ring, so almost every invalidation of the
  // burst has to be deferred.
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 2)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);

  for table_id in 1..=1_024_u64 {
    // A full ring reports a mesh error, but the invalidation is still folded
    // into the deferred mark instead of being dropped.
    let _ = router.publish_invalidation(
      InvalidationKey::Table {
        org_id,
        db_id,
        schema_id: SchemaId::new(2),
        table_id: TableId::new(table_id),
        new_epoch: 9,
      },
      Tso::new(table_id),
    );
  }

  let worker = worker_li
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("core 1 worker")?;
  let mut key_li = Vec::new();
  for _ in 0..512 {
    let mut out_li = Vec::new();
    worker.drain(&mut out_li, 2);
    key_li.extend(out_li.iter().filter_map(WatchEvent::invalidation));
    if !router.has_pending() {
      break;
    }
    let _ = router.pump(2);
  }

  assert!(!router.has_pending(), "the bounded mark must fully drain");
  assert!(
    key_li.len() <= 258,
    "a 1024-key burst must coalesce, delivered {} events",
    key_li.len()
  );
  assert!(
    key_li.contains(&InvalidationKey::Database { org_id, db_id }),
    "the burst must fold into a database-level fence"
  );
  assert!(
    !key_li.contains(&InvalidationKey::All),
    "one database bucket must not force a global cache drop"
  );
  Ok(())
}

#[test]
fn sys_meta_invalidation_succeeds_when_key_retry_queue_is_saturated() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 4], 1)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_blocking_list(1, b"v/sat/l".to_vec())?;
  router.watch_sys_meta(2, b"sys/".to_vec())?;
  router.watch_sys_meta(3, b"sys/".to_vec())?;

  // Fill core 1's ring and saturate `pending_li` up to `DEFAULT_PENDING_CAP`.
  router.publish(b"v/sat/l", Tso::new(1))?;
  for seq in 0..DEFAULT_PENDING_CAP {
    let ts = u64::try_from(seq + 2).unwrap_or(u64::MAX);
    let err = router
      .publish(b"v/sat/l", Tso::new(ts))
      .expect_err("key push to full ring must queue into pending_li");
    assert!(matches!(err, Error::Mesh(MeshError::QueueFull { core: 1 })));
  }
  // One extra key publish now overflows `pending_li`.
  assert!(matches!(
    router.publish(b"v/sat/l", Tso::new(99_999)),
    Err(Error::Mesh(MeshError::QueueFull { core: 1 }))
  ));

  // Even while `pending_li` is completely saturated, `publish_invalidation`
  // bypasses `pending_li` and delivers immediately to healthy core 2.
  let report = router.publish_invalidation(org(), Tso::new(500))?;
  assert_eq!(report.matched_sub_cnt, 2);
  assert_eq!(report.queued_core_cnt, 2);
  let ev2 = drain_one(&worker_li, 2)?.ok_or("core 2 must receive org invalidation")?;
  assert_eq!(ev2.invalidation(), Some(org()));

  // Pre-fill core 3's ring (leaving core 3 full) so the next invalidation spills
  // to `sys_meta_dirty` for core 3 while still succeeding for core 2.
  let second = router.publish_invalidation(database(), Tso::new(501))?;
  assert_eq!(second.queued_core_cnt, 1);
  let ev2 = drain_one(&worker_li, 2)?.ok_or("core 2 must receive database invalidation")?;
  assert_eq!(ev2.invalidation(), Some(database()));

  // Core 3 receives both invalidations in order once drained and pumped,
  // even while `pending_li` remains saturated on core 1.
  let first_c3 = drain_one(&worker_li, 3)?.ok_or("core 3 first invalidation")?;
  assert_eq!(first_c3.invalidation(), Some(org()));
  let _ = router.pump(8);
  let second_c3 = drain_one(&worker_li, 3)?.ok_or("core 3 deferred invalidation")?;
  assert_eq!(second_c3.invalidation(), Some(database()));
  assert_eq!(second_c3.resolved_ts, Tso::new(501));
  Ok(())
}

#[test]
fn distinct_engine_revocations_are_preserved_across_global_fence() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 2)?;
  let (mut router, workers) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;
  let worker = workers
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("worker")?;
  let org_id = OrgId::new(7);
  let pg_revoke = InvalidationKey::OrgRevoked {
    org_id,
    engine: EngineKind::Pg,
  };
  let valkey_revoke = InvalidationKey::OrgRevoked {
    org_id,
    engine: EngineKind::Valkey,
  };
  for (key, ts) in [
    (InvalidationKey::All, 1),
    (InvalidationKey::All, 2),
    (pg_revoke, 4),
    (valkey_revoke, 3),
    (InvalidationKey::All, 5),
  ] {
    let _ = router.publish_invalidation(key, Tso::new(ts));
  }
  let mut events = Vec::new();
  for _ in 0..8 {
    let mut batch = Vec::new();
    worker.drain(&mut batch, 2);
    events.extend(batch);
    if !router.has_pending() {
      break;
    }
    let _ = router.pump(2);
  }
  assert_eq!(events.len(), 5);
  assert_eq!(events[2].invalidation(), Some(pg_revoke));
  assert_eq!(events[2].resolved_ts, Tso::new(4));
  assert_eq!(events[3].invalidation(), Some(valkey_revoke));
  assert_eq!(events[3].resolved_ts, Tso::new(3));
  assert_eq!(events[4].invalidation(), Some(InvalidationKey::All));
  assert_eq!(events[4].resolved_ts, Tso::new(5));
  Ok(())
}

#[test]
fn global_fence_preserves_the_latest_revocation_per_organization() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 2)?;
  let (mut router, workers) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;
  let worker = workers
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("worker")?;
  let revoke = InvalidationKey::OrgRevoked {
    org_id: OrgId::new(7),
    engine: EngineKind::Valkey,
  };
  for (key, ts) in [
    (InvalidationKey::All, 1),
    (InvalidationKey::All, 2),
    (revoke, 4),
    (revoke, 3),
    (InvalidationKey::All, 5),
  ] {
    router.publish_invalidation(key, Tso::new(ts))?;
  }
  let mut events = Vec::new();
  worker.drain(&mut events, 2);
  events.clear();
  router.pump(2)?;
  worker.drain(&mut events, 2);
  assert_eq!(events.len(), 2);
  assert_eq!(events[0].invalidation(), Some(revoke));
  assert_eq!(events[0].resolved_ts, Tso::new(4));
  assert_eq!(events[1].invalidation(), Some(InvalidationKey::All));
  assert_eq!(events[1].resolved_ts, Tso::new(5));
  Ok(())
}

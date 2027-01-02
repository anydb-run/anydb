//! Auto-id watermark advances must coalesce in the deferred watcher mark.

use core::{cell::Cell, error};
use std::{io, rc::Rc};

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, Tso};
use anydb_cdc::{ChangeWatcher, InvalidationKey};
use hio::IoResult;
use hio_trait::RemoteWake;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone, Copy, Default)]
struct TestWake;

impl RemoteWake for TestWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

fn autoid(object_id: u64, watermark: i64) -> InvalidationKey {
  InvalidationKey::AutoId {
    org_id: OrgId::new(7),
    db_id: DatabaseId::new(1),
    kind: 1,
    object_id,
    sub_id: 0,
    watermark: Some(watermark),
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

#[test]
fn r9k13d_autoid_watermarks_coalesce_under_full_ring() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 1)?;
  let (mut router, workers) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;
  let worker = workers
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("worker")?;

  // Fill the single ring slot so every following invalidation enters the mark.
  let sentinel = table();
  router.publish_invalidation(sentinel, Tso::new(1))?;

  for watermark in 1..=1000_i64 {
    let report =
      router.publish_invalidation(autoid(1, watermark), Tso::new(watermark.cast_unsigned()))?;
    assert_eq!(report.queued_core_cnt, 0);
  }
  router.publish_invalidation(autoid(2, 2000), Tso::new(2001))?;
  router.publish_invalidation(table(), Tso::new(3000))?;

  let mut events = Vec::new();
  worker.drain(&mut events, 8);
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].invalidation(), Some(sentinel));

  let mut got = Vec::new();
  for _ in 0..8 {
    if !router.has_pending() {
      break;
    }
    router.pump(8)?;
    events.clear();
    worker.drain(&mut events, 8);
    got.extend(events.iter().map(|event| {
      (
        event.invalidation().expect("invalidation"),
        event.resolved_ts,
      )
    }));
  }
  assert_eq!(
    got,
    vec![
      (autoid(1, 1000), Tso::new(1000)),
      (autoid(2, 2000), Tso::new(2001)),
      (table(), Tso::new(3000)),
    ]
  );
  assert!(
    !got.iter().any(|(key, _)| *key == InvalidationKey::All),
    "a watermark burst must never collapse the mark into All"
  );
  Ok(())
}

#[test]
fn r9k13d_distinct_objects_and_tables_keep_latest_watermark() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 1)?;
  let (mut router, workers) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;
  let worker = workers
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("worker")?;

  let sentinel = table();
  router.publish_invalidation(sentinel, Tso::new(1))?;
  router.publish_invalidation(autoid(1, 10), Tso::new(10))?;
  router.publish_invalidation(autoid(1, 15), Tso::new(12))?;
  router.publish_invalidation(autoid(2, 20), Tso::new(20))?;
  router.publish_invalidation(table(), Tso::new(30))?;

  let mut events = Vec::new();
  worker.drain(&mut events, 8);
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].invalidation(), Some(sentinel));

  let mut got = Vec::new();
  for _ in 0..8 {
    if !router.has_pending() {
      break;
    }
    router.pump(8)?;
    events.clear();
    worker.drain(&mut events, 8);
    got.extend(events.iter().map(|event| {
      (
        event.invalidation().expect("invalidation"),
        event.resolved_ts,
      )
    }));
  }
  assert_eq!(
    got,
    vec![
      (autoid(1, 15), Tso::new(12)),
      (autoid(2, 20), Tso::new(20)),
      (table(), Tso::new(30)),
    ]
  );
  Ok(())
}

#[derive(Clone)]
struct FlakyWake {
  fail: Rc<Cell<bool>>,
  ok_cnt: Rc<Cell<usize>>,
}

impl RemoteWake for FlakyWake {
  fn wake(&self) -> IoResult<()> {
    if self.fail.get() {
      return Err(io::Error::other("injected wake failure").into());
    }
    self.ok_cnt.set(self.ok_cnt.get().saturating_add(1));
    Ok(())
  }
}

#[test]
fn gv6_71_flush_sys_dirty_retries_wake_when_last_entry_pushed_before_wake_fails() -> TestResult {
  let fail = Rc::new(Cell::new(false));
  let ok_cnt = Rc::new(Cell::new(0));
  let wake_ok = FlakyWake {
    fail: Rc::new(Cell::new(false)),
    ok_cnt: Rc::new(Cell::new(0)),
  };
  let flaky = FlakyWake {
    fail: Rc::clone(&fail),
    ok_cnt: Rc::clone(&ok_cnt),
  };
  let watcher = ChangeWatcher::new(0, vec![wake_ok, flaky], 1)?;
  let (mut router, workers) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;
  let worker = workers
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("worker")?;

  // Fill core 1's single-slot ring so the next invalidation stays in `sys_meta_dirty`.
  router.publish_invalidation(table(), Tso::new(1))?;
  let report = router.publish_invalidation(autoid(1, 10), Tso::new(2))?;
  assert_eq!(report.queued_core_cnt, 0);
  assert!(router.has_pending());

  let mut events = Vec::new();
  worker.drain(&mut events, 8);
  assert_eq!(events.len(), 1);

  // Drain the dirty entry into the ring while failing wake: `has_pending` must
  // stay true until a later pump delivers the wake.
  let wakes_before = ok_cnt.get();
  fail.set(true);
  let err = router.pump(8);
  assert!(err.is_err());
  assert!(router.has_pending());

  events.clear();
  worker.drain(&mut events, 8);
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].invalidation(), Some(autoid(1, 10)));

  fail.set(false);
  router.pump(8)?;
  assert_eq!(ok_cnt.get(), wakes_before + 1);
  assert!(!router.has_pending());
  Ok(())
}

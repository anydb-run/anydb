//! Bounded intake, unified entry/byte budget, and paused-core recovery tests (`E04`).

use std::error;

use anydb_base::Tso;
use anydb_cdc::{ChangeWatcher, Error, WatchKind, WatchScope};
use hio::IoResult;
use hio_mesh::MeshError;
use hio_trait::RemoteWake;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone, Copy, Default)]
struct TestWake;

impl RemoteWake for TestWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

#[test]
fn paused_single_core_caps_intake_pending_inflight_and_recovers_without_loss() -> TestResult {
  // Core 1 ring holds 2 in-flight events; pending holds up to 3 events / 64 bytes;
  // intake holds up to 3 events.
  let watcher = ChangeWatcher::new(0, vec![TestWake; 3], 2)?.with_budget(3, 3, 64);
  let (mut router, worker_li) = watcher.split()?;
  router.subscribe(1, WatchScope::prefix(b"k/".to_vec()), WatchKind::Generic)?;
  router.subscribe(2, WatchScope::prefix(b"k/".to_vec()), WatchKind::Generic)?;

  // Pause core 1 (stop draining core 1) while draining core 2 normally.
  // First 2 events fill core 1's in-flight ring (2); next 3 partial deliveries fill
  // pending (3); next 3 sit in bounded intake (3), wait: submit checks
  // intake_len + pending_len < pending_cap, so once pending_len == 3, submit stops
  // before copying, while external producer fills bounded intake up to 3!
  for seq in 1..=5_u64 {
    let key = format!("k/{seq:02}");
    let _ = router.publish(key.as_bytes(), Tso::new(seq));
  }
  assert_eq!(router.pending_len(), 3);
  assert!(router.pending_byte() <= 64);

  // `submit` rejects without allocating/queuing when pending + intake reaches budget.
  let err = router
    .submit(b"k/06", Tso::new(6))
    .err()
    .ok_or("submit must reject once pending budget is exhausted")?;
  assert!(matches!(err, Error::Mesh(MeshError::QueueFull { core: 0 })));

  // External bounded producer also caps at intake_cap (3) and then rejects with QueueFull.
  let producer = router.producer();
  for seq in 6..=8_u64 {
    producer.submit(format!("k/{seq:02}").as_bytes(), Tso::new(seq))?;
  }
  assert_eq!(router.intake_len(), 3);
  let full_err = producer
    .submit(b"k/09", Tso::new(9))
    .err()
    .ok_or("bounded producer must reject when intake ring is full")?;
  assert!(matches!(
    full_err,
    Error::Mesh(MeshError::QueueFull { core: 0 })
  ));

  // Pumping while core 1 is still paused must NOT drain intake into unbounded state.
  let _ = router.pump(8);
  assert_eq!(router.pending_len(), 3);
  assert_eq!(router.intake_len(), 3);

  // Resume core 1 and drain both cores while pumping until empty.
  let w1 = worker_li
    .iter()
    .find(|w| w.core() == 1)
    .ok_or("core 1 worker")?;
  let w2 = worker_li
    .iter()
    .find(|w| w.core() == 2)
    .ok_or("core 2 worker")?;
  let mut got_1 = Vec::new();
  let mut got_2 = Vec::new();
  for _ in 0..32 {
    let mut batch = Vec::new();
    w1.drain(&mut batch, 8);
    got_1.extend(batch.drain(..).map(|ev| ev.resolved_ts.get()));
    w2.drain(&mut batch, 8);
    got_2.extend(batch.drain(..).map(|ev| ev.resolved_ts.get()));
    if !router.has_pending() {
      break;
    }
    let _ = router.pump(8);
  }
  assert!(!router.has_pending());
  assert_eq!(router.pending_byte(), 0);
  assert_eq!(got_1, (1..=8).collect::<Vec<_>>());
  assert_eq!(got_2, (1..=8).collect::<Vec<_>>());
  Ok(())
}

#[test]
fn pending_byte_budget_bounds_large_key_backlog_and_releases_after_drain() -> TestResult {
  // Pending byte cap is 32 bytes; each key is 12 bytes -> at most 2 keys (24 bytes) fit in pending.
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 1)?.with_budget(4, 16, 32);
  let (mut router, worker_li) = watcher.split()?;
  router.subscribe(1, WatchScope::prefix(b"big/".to_vec()), WatchKind::Generic)?;

  // First event occupies the 1-slot worker ring.
  router.publish(b"big/00000001", Tso::new(1))?;
  // Next two events enter pending (24 bytes <= 32 bytes).
  for seq in 2..=3_u64 {
    let err = router
      .publish(format!("big/{seq:08}").as_bytes(), Tso::new(seq))
      .err()
      .ok_or("full ring must defer to pending")?;
    assert!(matches!(err, Error::Mesh(MeshError::QueueFull { core: 1 })));
  }
  assert_eq!(router.pending_len(), 2);
  assert_eq!(router.pending_byte(), 24);

  // Fourth event (12 bytes -> 36 > 32) hits the byte budget.
  let byte_full = router
    .submit(b"big/00000004", Tso::new(4))
    .err()
    .ok_or("byte budget must reject oversized backlog")?;
  assert!(matches!(
    byte_full,
    Error::Mesh(MeshError::QueueFull { core: 0 })
  ));

  // Drain core 1 and pump: byte reservation returns to 0 and all 3 events arrive.
  let w1 = worker_li
    .iter()
    .find(|w| w.core() == 1)
    .ok_or("core 1 worker")?;
  let mut got = Vec::new();
  for _ in 0..8 {
    let mut batch = Vec::new();
    w1.drain(&mut batch, 8);
    got.extend(batch.into_iter().map(|ev| ev.resolved_ts.get()));
    if !router.has_pending() {
      break;
    }
    let _ = router.pump(8);
  }
  assert!(!router.has_pending());
  assert_eq!(router.pending_byte(), 0);
  assert_eq!(got, vec![1, 2, 3]);
  Ok(())
}

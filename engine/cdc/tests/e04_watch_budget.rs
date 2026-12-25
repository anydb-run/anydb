//! Bounded intake, unified entry/byte budget, and paused-core recovery tests (`E04`).

use std::{error, thread};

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

  // `router.submit` and `producer.submit` share the same `intake_cap` (3) and byte
  // ledger: `k/06` enters intake via `router.submit`, `k/07..=k/08` fill intake
  // via `producer.submit`, and any 4th submit through either handle rejects.
  router.submit(b"k/06", Tso::new(6))?;
  let producer = router.producer();
  for seq in 7..=8_u64 {
    producer.submit(format!("k/{seq:02}").as_bytes(), Tso::new(seq))?;
  }
  assert_eq!(router.intake_len(), 3);
  let router_full = router
    .submit(b"k/09", Tso::new(9))
    .err()
    .ok_or("router.submit must reject when intake ring is full")?;
  assert!(matches!(
    router_full,
    Error::Mesh(MeshError::QueueFull { core: 0 })
  ));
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
  assert_eq!(router.reserved_byte(), 0);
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

#[test]
fn producer_submit_enforces_shared_byte_budget_across_intake_and_pending() -> TestResult {
  // Byte cap is 64 across intake + pending even though entry caps are 16.
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 1)?.with_budget(16, 16, 64);
  let (router, _worker_li) = watcher.split()?;
  let producer = router.producer();

  let payload_a = vec![b'a'; 32];
  let payload_b = vec![b'b'; 32];
  let payload_c = vec![b'c'; 32];
  let payload_d = vec![b'd'; 32];

  producer.submit(&payload_a, Tso::new(1))?;
  producer.submit(&payload_b, Tso::new(2))?;
  assert_eq!(router.intake_len(), 2);

  let err3 = producer
    .submit(&payload_c, Tso::new(3))
    .err()
    .ok_or("3rd 32B event exceeds 64B shared byte budget")?;
  assert!(matches!(
    err3,
    Error::Mesh(MeshError::QueueFull { core: 0 })
  ));

  let err4 = producer
    .submit(&payload_d, Tso::new(4))
    .err()
    .ok_or("4th 32B event exceeds 64B shared byte budget")?;
  assert!(matches!(
    err4,
    Error::Mesh(MeshError::QueueFull { core: 0 })
  ));
  assert_eq!(router.intake_len(), 2);
  Ok(())
}

#[test]
fn pump_never_drops_intake_event_when_pending_and_budget_tighten() -> TestResult {
  // Byte cap 40, ring_cap 1 across 3 cores (origin 0, workers 1 and 2).
  let watcher = ChangeWatcher::new(0, vec![TestWake; 3], 1)?.with_budget(4, 4, 40);
  let (mut router, worker_li) = watcher.split()?;
  router.subscribe(1, WatchScope::prefix(b"evt/".to_vec()), WatchKind::Generic)?;
  router.subscribe(2, WatchScope::prefix(b"evt/".to_vec()), WatchKind::Generic)?;

  // Core 1 receives k0 in its 1-slot ring (paused).
  let k0 = b"evt/fill-0000000"; // 16 bytes
  router.publish(k0, Tso::new(1))?;

  // Producer submits a 24B event into intake BEFORE pending_li fills.
  let k1 = b"evt/from-intake-24-bytes"; // 24 bytes
  assert_eq!(k1.len(), 24);
  router.producer().submit(k1, Tso::new(2))?;

  // Direct publish of 16B fills remaining budget (24 + 16 = 40) into pending_li.
  let k2 = b"evt/pending-0016"; // 16 bytes
  assert_eq!(k2.len(), 16);
  let _ = router.publish(k2, Tso::new(3));
  assert_eq!(router.pending_byte(), 16);
  assert_eq!(router.intake_len(), 1);

  // Over-budget publish must fail cleanly without disrupting intake or entering pending_li.
  let k3 = b"evt/over";
  let over = router
    .publish(k3, Tso::new(4))
    .err()
    .ok_or("publish exceeding shared 40B cap must reject")?;
  assert!(matches!(over, Error::Mesh(MeshError::QueueFull { .. })));
  assert_eq!(router.pending_len(), 1);
  assert_eq!(router.pending_byte(), 16);
  assert_eq!(router.intake_len(), 1);

  let w1 = worker_li
    .iter()
    .find(|w| w.core() == 1)
    .ok_or("core 1 worker")?;
  let w2 = worker_li
    .iter()
    .find(|w| w.core() == 2)
    .ok_or("core 2 worker")?;

  // Drain only 1 item (k0) from core 1, then drain k2 while core 1 stays blocked on k2 so pump
  // moves k1 (24B) from intake into pending_li without dropping it.
  let mut got_1 = Vec::new();
  let mut got_2 = Vec::new();
  let mut b = Vec::new();
  w1.drain(&mut b, 1);
  got_1.extend(b.drain(..).map(|e| e.resolved_ts.get()));
  w2.drain(&mut b, 8);
  got_2.extend(b.drain(..).map(|e| e.resolved_ts.get()));

  // First pump retires k2 into core 1's free 1-slot ring, freeing pending_li; second pump pops k1
  // while core 1 is full again and stores k1 safely into pending_li.
  let _ = router.pump(1);
  let _ = router.pump(1);
  assert_eq!(router.intake_len(), 0);
  assert_eq!(router.pending_len(), 1);
  assert_eq!(router.pending_byte(), 24);

  // Resume both workers and pump until empty.
  for _ in 0..16 {
    w1.drain(&mut b, 8);
    got_1.extend(b.drain(..).map(|e| e.resolved_ts.get()));
    w2.drain(&mut b, 8);
    got_2.extend(b.drain(..).map(|e| e.resolved_ts.get()));
    if !router.has_pending() {
      break;
    }
    let _ = router.pump(8);
  }
  assert!(!router.has_pending());
  assert_eq!(router.pending_byte(), 0);
  assert_eq!(router.reserved_byte(), 0);
  assert_eq!(got_1, vec![1, 3, 2]);
  assert_eq!(got_2, vec![1, 3, 2]);
  Ok(())
}

#[test]
fn concurrent_four_producers_and_router_pump_never_spin_or_leak_budget() -> TestResult {
  const PRODUCERS: usize = 4;
  const PER_PRODUCER: usize = 2_000;
  const TOTAL_EVENTS: usize = PRODUCERS * PER_PRODUCER;
  const BYTE_CAP: usize = 256;

  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 4)?.with_budget(16, 16, BYTE_CAP);
  let (mut router, worker_li) = watcher.split()?;
  router.subscribe(1, WatchScope::prefix(b"mt/".to_vec()), WatchKind::Generic)?;
  let producer = router.producer();
  let w1 = worker_li
    .into_iter()
    .find(|w| w.core() == 1)
    .ok_or("core 1 worker")?;

  let mut received = 0_usize;
  thread::scope(|scope| {
    for tid in 0..PRODUCERS {
      let tx = producer.clone();
      scope.spawn(move || {
        for seq in 0..PER_PRODUCER {
          let pad_len = 8 + ((tid + seq) % 33);
          let mut key = Vec::with_capacity(3 + pad_len);
          key.extend_from_slice(b"mt/");
          key.resize(3 + pad_len, b'a' + (tid as u8));
          let ts = Tso::new(((tid * PER_PRODUCER) + seq + 1) as u64);
          loop {
            match tx.submit(&key, ts) {
              Ok(()) => break,
              Err(Error::Mesh(MeshError::QueueFull { .. })) => thread::yield_now(),
              Err(err) => panic!("unexpected producer failure: {err}"),
            }
          }
        }
      });
    }

    let mut batch = Vec::with_capacity(16);
    while received < TOTAL_EVENTS || router.has_pending() {
      assert!(
        router.reserved_byte() <= BYTE_CAP,
        "reserved bytes {} exceeded cap {BYTE_CAP}",
        router.reserved_byte()
      );
      let _ = router.pump(16);
      batch.clear();
      let drained = w1.drain(&mut batch, 32);
      received += drained;
      if drained == 0 && !router.has_pending() && received < TOTAL_EVENTS {
        thread::yield_now();
      }
    }
  });

  assert_eq!(received, TOTAL_EVENTS);
  assert!(!router.has_pending());
  assert_eq!(router.intake_len(), 0);
  assert_eq!(router.pending_len(), 0);
  assert_eq!(router.pending_byte(), 0);
  assert_eq!(router.reserved_byte(), 0);
  Ok(())
}

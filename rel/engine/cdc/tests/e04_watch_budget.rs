//! Bounded intake, unified entry/byte budget, and paused-core recovery tests (`E04`).

use std::{collections::BTreeSet, error, thread};

use anydb_base::Tso;
use anydb_cdc::{ChangeWatcher, Error, WatchId, WatchKind, WatchRouter, WatchScope, WatchWorker};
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

fn worker_by_core(
  worker_li: &[WatchWorker],
  core: usize,
) -> Result<&WatchWorker, Box<dyn error::Error>> {
  worker_li
    .iter()
    .find(|worker| worker.core() == core)
    .ok_or_else(|| format!("missing worker for core {core}").into())
}

type EventSummary = (u8, Vec<u8>, u64);

fn drain_core_events(
  worker_li: &[WatchWorker],
  core: usize,
) -> Result<Vec<EventSummary>, Box<dyn error::Error>> {
  let worker = worker_by_core(worker_li, core)?;
  let mut batch = Vec::new();
  worker.drain(&mut batch, 64);
  Ok(
    batch
      .into_iter()
      .map(|ev| {
        let key = ev.key().unwrap_or(&[]).to_vec();
        (ev.kind as u8, key, ev.resolved_ts.get())
      })
      .collect(),
  )
}

fn pfx(s: &[u8]) -> WatchScope {
  WatchScope::prefix(s.to_vec())
}

#[test]
fn multi_prefix_same_prefix_and_empty_prefix_dedup_by_core_and_kind() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 4], 8)?;
  let (mut router, worker_li) = watcher.split()?;

  let id1 = router.subscribe(1, pfx(b"tenant/a/"), WatchKind::Generic)?;
  let id2 = router.subscribe(1, pfx(b"tenant/a/"), WatchKind::Generic)?;
  let id3 = router.subscribe(1, pfx(b"tenant/a/"), WatchKind::BlockingList)?;
  let id4 = router.subscribe(2, pfx(b"tenant/a/"), WatchKind::Generic)?;
  let id5 = router.subscribe(3, pfx(b""), WatchKind::StreamRead)?;

  let r1 = router.publish(b"tenant/a/k1", Tso::new(1))?;
  assert_eq!(r1.matched_sub_cnt, 5);
  assert_eq!(r1.queued_core_cnt, 3);
  assert_eq!(
    drain_core_events(&worker_li, 1)?,
    vec![
      (WatchKind::Generic as u8, b"tenant/a/k1".to_vec(), 1),
      (WatchKind::BlockingList as u8, b"tenant/a/k1".to_vec(), 1),
    ]
  );
  assert_eq!(
    drain_core_events(&worker_li, 2)?,
    vec![(WatchKind::Generic as u8, b"tenant/a/k1".to_vec(), 1)]
  );
  assert_eq!(
    drain_core_events(&worker_li, 3)?,
    vec![(WatchKind::StreamRead as u8, b"tenant/a/k1".to_vec(), 1)]
  );

  // Empty prefix matches an empty key without touching non-empty prefix watches.
  let r_empty = router.publish(b"", Tso::new(2))?;
  assert_eq!(r_empty.matched_sub_cnt, 1);
  assert_eq!(r_empty.queued_core_cnt, 1);
  assert!(drain_core_events(&worker_li, 1)?.is_empty());
  assert!(drain_core_events(&worker_li, 2)?.is_empty());
  assert_eq!(
    drain_core_events(&worker_li, 3)?,
    vec![(WatchKind::StreamRead as u8, Vec::new(), 2)]
  );

  // Removing one duplicate `(core=1, Generic)` subscription preserves delivery via `id2`.
  assert!(router.unsubscribe(id1));
  let r2 = router.publish(b"tenant/a/k2", Tso::new(3))?;
  assert_eq!(r2.matched_sub_cnt, 4);
  assert_eq!(
    drain_core_events(&worker_li, 1)?,
    vec![
      (WatchKind::Generic as u8, b"tenant/a/k2".to_vec(), 3),
      (WatchKind::BlockingList as u8, b"tenant/a/k2".to_vec(), 3),
    ]
  );
  let _ = drain_core_events(&worker_li, 2)?;
  let _ = drain_core_events(&worker_li, 3)?;

  // Removing the second `(core=1, Generic)` leaves only `BlockingList` on core 1.
  assert!(router.unsubscribe(id2));
  let r3 = router.publish(b"tenant/a/k3", Tso::new(4))?;
  assert_eq!(r3.matched_sub_cnt, 3);
  assert_eq!(
    drain_core_events(&worker_li, 1)?,
    vec![(WatchKind::BlockingList as u8, b"tenant/a/k3".to_vec(), 4)]
  );
  let _ = drain_core_events(&worker_li, 2)?;
  let _ = drain_core_events(&worker_li, 3)?;

  for id in [id3, id4, id5] {
    assert!(router.unsubscribe(id));
  }
  assert_eq!(
    router.publish(b"tenant/a/k4", Tso::new(5))?.matched_sub_cnt,
    0
  );
  Ok(())
}

#[test]
fn ancestor_and_descendant_prefix_and_exact_overlap() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 4], 8)?;
  let (mut router, worker_li) = watcher.split()?;

  let anc = router.subscribe(1, pfx(b"db/"), WatchKind::Generic)?;
  let mid1 = router.subscribe(1, pfx(b"db/t1/"), WatchKind::Generic)?;
  let _mid2 = router.subscribe(2, pfx(b"db/t1/"), WatchKind::BlockingList)?;
  let _desc1 = router.subscribe(1, pfx(b"db/t1/row/"), WatchKind::StreamRead)?;
  let _desc2 = router.subscribe(2, pfx(b"db/t1/row/"), WatchKind::Generic)?;
  let _exact1 = router.subscribe(1, WatchScope::key(b"db/t1/row/42"), WatchKind::Generic)?;
  let _exact3 = router.subscribe(3, WatchScope::key(b"db/t1/row/42"), WatchKind::Generic)?;

  // Only ancestor matches.
  let r1 = router.publish(b"db/other", Tso::new(10))?;
  assert_eq!(r1.matched_sub_cnt, 1);
  assert_eq!(r1.queued_core_cnt, 1);
  assert_eq!(
    drain_core_events(&worker_li, 1)?,
    vec![(WatchKind::Generic as u8, b"db/other".to_vec(), 10)]
  );

  // Ancestor + mid match; core 1 dedups `(1, Generic)` across `db/` and `db/t1/`.
  let r2 = router.publish(b"db/t1/x", Tso::new(11))?;
  assert_eq!(r2.matched_sub_cnt, 3);
  assert_eq!(r2.queued_core_cnt, 2);
  assert_eq!(
    drain_core_events(&worker_li, 1)?,
    vec![(WatchKind::Generic as u8, b"db/t1/x".to_vec(), 11)]
  );
  assert_eq!(
    drain_core_events(&worker_li, 2)?,
    vec![(WatchKind::BlockingList as u8, b"db/t1/x".to_vec(), 11)]
  );

  // Ancestor + mid + descendant match.
  let r3 = router.publish(b"db/t1/row/99", Tso::new(12))?;
  assert_eq!(r3.matched_sub_cnt, 5);
  assert_eq!(r3.queued_core_cnt, 2);
  assert_eq!(
    drain_core_events(&worker_li, 1)?,
    vec![
      (WatchKind::Generic as u8, b"db/t1/row/99".to_vec(), 12),
      (WatchKind::StreamRead as u8, b"db/t1/row/99".to_vec(), 12),
    ]
  );
  assert_eq!(
    drain_core_events(&worker_li, 2)?,
    vec![
      (WatchKind::BlockingList as u8, b"db/t1/row/99".to_vec(), 12),
      (WatchKind::Generic as u8, b"db/t1/row/99".to_vec(), 12),
    ]
  );

  // All prefixes plus exact key match.
  let r4 = router.publish(b"db/t1/row/42", Tso::new(13))?;
  assert_eq!(r4.matched_sub_cnt, 7);
  assert_eq!(r4.queued_core_cnt, 3);
  assert_eq!(
    drain_core_events(&worker_li, 1)?,
    vec![
      (WatchKind::Generic as u8, b"db/t1/row/42".to_vec(), 13),
      (WatchKind::StreamRead as u8, b"db/t1/row/42".to_vec(), 13),
    ]
  );
  assert_eq!(
    drain_core_events(&worker_li, 2)?,
    vec![
      (WatchKind::BlockingList as u8, b"db/t1/row/42".to_vec(), 13),
      (WatchKind::Generic as u8, b"db/t1/row/42".to_vec(), 13),
    ]
  );
  assert_eq!(
    drain_core_events(&worker_li, 3)?,
    vec![(WatchKind::Generic as u8, b"db/t1/row/42".to_vec(), 13)]
  );

  // Unsubscribing ancestor and mid preserves descendant and exact matching.
  assert!(router.unsubscribe(anc));
  assert!(router.unsubscribe(mid1));
  let r5 = router.publish(b"db/t1/row/42", Tso::new(14))?;
  assert_eq!(r5.matched_sub_cnt, 5);
  assert_eq!(r5.queued_core_cnt, 3);
  assert_eq!(
    drain_core_events(&worker_li, 1)?,
    vec![
      (WatchKind::Generic as u8, b"db/t1/row/42".to_vec(), 14),
      (WatchKind::StreamRead as u8, b"db/t1/row/42".to_vec(), 14),
    ]
  );
  let _ = drain_core_events(&worker_li, 2)?;
  let _ = drain_core_events(&worker_li, 3)?;
  Ok(())
}

#[test]
fn slot_reuse_and_prefix_churn_matches_naive_oracle() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 4], 32)?;
  let (mut router, worker_li) = watcher.split()?;
  let producer = router.producer();
  let mut oracle: Vec<(WatchId, usize, WatchScope, WatchKind)> = Vec::new();
  let mut ts_seq = 1_u64;

  let probe_li: &[&[u8]] = &[
    b"",
    b"a/",
    b"a/1",
    b"a/b/",
    b"a/b/1",
    b"a/b/c/9",
    b"b/x",
    b"z/0",
    b"unrelated",
  ];

  let mut verify_all = |router: &mut WatchRouter<TestWake>,
                        oracle: &[(WatchId, usize, WatchScope, WatchKind)],
                        use_pump: bool|
   -> TestResult {
    for &key in probe_li {
      let ts = ts_seq;
      ts_seq += 1;
      let mut expected_matched = 0_usize;
      let mut expected_targets = BTreeSet::new();
      for (_, core, scope, kind) in oracle {
        if scope.matches(key) {
          expected_matched += 1;
          expected_targets.insert((*core, *kind as u8, key.to_vec(), ts));
        }
      }
      let report = if use_pump {
        producer.submit(key, Tso::new(ts))?;
        router.pump(4)?
      } else {
        router.publish(key, Tso::new(ts))?
      };
      assert_eq!(report.matched_sub_cnt, expected_matched);
      let mut actual_targets = BTreeSet::new();
      let mut total_drained = 0_usize;
      for core in 1..=3 {
        let ev_li = drain_core_events(&worker_li, core)?;
        total_drained += ev_li.len();
        for (kind, ev_key, ev_ts) in ev_li {
          actual_targets.insert((core, kind, ev_key, ev_ts));
        }
      }
      assert_eq!(total_drained, expected_targets.len());
      assert_eq!(actual_targets, expected_targets);
    }
    Ok(())
  };

  // Round 1: overlapping prefixes, duplicate prefix, empty prefix, exact key.
  for (core, scope, kind) in [
    (1, pfx(b"a/"), WatchKind::Generic),
    (2, pfx(b"a/"), WatchKind::Generic),
    (1, pfx(b"a/b/"), WatchKind::BlockingList),
    (2, pfx(b"a/b/"), WatchKind::Generic),
    (3, pfx(b""), WatchKind::StreamRead),
    (1, WatchScope::key(b"a/b/1"), WatchKind::Generic),
  ] {
    let id = router.subscribe(core, scope.clone(), kind)?;
    oracle.push((id, core, scope, kind));
  }
  verify_all(&mut router, &oracle, false)?;

  // Round 2: unsubscribe half, verify double-unsubscribe fails, probe via pump.
  for idx in [4_usize, 2, 0] {
    let (id, ..) = oracle.remove(idx);
    assert!(router.unsubscribe(id));
    assert!(!router.unsubscribe(id));
  }
  verify_all(&mut router, &oracle, true)?;

  // Round 3: re-subscribe new scopes reusing freed slots.
  for (core, scope, kind) in [
    (1, pfx(b"a/b/c/"), WatchKind::StreamRead),
    (3, pfx(b"z/"), WatchKind::Generic),
    (2, pfx(b"a/"), WatchKind::BlockingList),
  ] {
    let id = router.subscribe(core, scope.clone(), kind)?;
    oracle.push((id, core, scope, kind));
  }
  verify_all(&mut router, &oracle, false)?;
  verify_all(&mut router, &oracle, true)?;

  // Round 4: remove all remaining subscriptions.
  for (id, ..) in oracle.drain(..) {
    assert!(router.unsubscribe(id));
  }
  verify_all(&mut router, &oracle, false)?;
  Ok(())
}

#[test]
fn multi_prefix_paused_core_pause_and_resume_preserves_budget_and_order() -> TestResult {
  // Core 1 ring holds 2 events; pending holds 3 entries / 72 bytes; intake holds 4 entries.
  let watcher = ChangeWatcher::new(0, vec![TestWake; 3], 2)?.with_budget(4, 3, 72);
  let (mut router, worker_li) = watcher.split()?;

  let _p1 = router.subscribe(1, pfx(b"ns/"), WatchKind::Generic)?;
  let _p2 = router.subscribe(1, pfx(b"ns/hot/"), WatchKind::Generic)?;
  let p3 = router.subscribe(1, pfx(b"ns/hot/"), WatchKind::StreamRead)?;
  let _p4 = router.subscribe(2, pfx(b"ns/"), WatchKind::Generic)?;

  // Event 1 delivers `(1, Generic)` and `(1, StreamRead)`, filling core 1's 2-slot ring.
  router.publish(b"ns/hot/01", Tso::new(1))?;
  // Events 2..=4 hit core 1 full ring and enter pending (3 entries, 27B <= 72B) while
  // still delivering immediately to core 2.
  for seq in 2..=4_u64 {
    let err = router
      .publish(format!("ns/hot/{seq:02}").as_bytes(), Tso::new(seq))
      .err()
      .ok_or("full core 1 ring must defer to pending")?;
    assert!(matches!(err, Error::Mesh(MeshError::QueueFull { core: 1 })));
  }
  assert_eq!(router.pending_len(), 3);
  assert_eq!(router.pending_byte(), 27);

  // Fill bounded intake (4 entries -> 36B; total 63B <= 72B) and verify 5th rejects.
  let producer = router.producer();
  for seq in 5..=8_u64 {
    producer.submit(format!("ns/hot/{seq:02}").as_bytes(), Tso::new(seq))?;
  }
  assert_eq!(router.intake_len(), 4);
  let intake_full = producer
    .submit(b"ns/hot/09", Tso::new(9))
    .err()
    .ok_or("full intake must reject before copying")?;
  assert!(matches!(
    intake_full,
    Error::Mesh(MeshError::QueueFull { core: 0 })
  ));

  // Unsubscribe `StreamRead` while core 1 is paused and intake holds events 5..=8.
  // Pending events 2..=4 retain their already-collected targets; intake events 5..=8
  // will be matched against the rebuilt PrefixIndex once pumped.
  assert!(router.unsubscribe(p3));
  let _ = router.pump(8);
  assert_eq!(router.pending_len(), 3);
  assert_eq!(router.intake_len(), 4);

  let w1 = worker_by_core(&worker_li, 1)?;
  let w2 = worker_by_core(&worker_li, 2)?;
  let mut got_1_generic = Vec::new();
  let mut got_1_stream = Vec::new();
  let mut got_2_generic = Vec::new();
  let mut batch = Vec::new();
  for _ in 0..32 {
    w1.drain(&mut batch, 8);
    for ev in batch.drain(..) {
      match ev.kind {
        WatchKind::Generic => got_1_generic.push(ev.resolved_ts.get()),
        WatchKind::StreamRead => got_1_stream.push(ev.resolved_ts.get()),
        other => return Err(format!("unexpected kind {other:?} on core 1").into()),
      }
    }
    w2.drain(&mut batch, 8);
    for ev in batch.drain(..) {
      assert_eq!(ev.kind, WatchKind::Generic);
      got_2_generic.push(ev.resolved_ts.get());
    }
    if !router.has_pending() {
      break;
    }
    let _ = router.pump(8);
  }

  assert!(!router.has_pending());
  assert_eq!(router.pending_byte(), 0);
  assert_eq!(router.reserved_byte(), 0);
  assert_eq!(got_1_generic, (1..=8).collect::<Vec<_>>());
  assert_eq!(got_1_stream, (1..=4).collect::<Vec<_>>());
  assert_eq!(got_2_generic, (1..=8).collect::<Vec<_>>());
  Ok(())
}

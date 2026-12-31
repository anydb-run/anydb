//! HG1_12 & HG1_13: non-blocking `MpscInbox::try_pop` contract, fair round-robin
//! `MeshSpscMatrix::drain_to` / `SockCorePort::drain_inbox` anti-starvation, and
//! `CoreLoadTable` grid limit enforcement.

use core::sync::atomic::{AtomicUsize, Ordering};
use std::{
  net::{Ipv4Addr, SocketAddr},
  sync::Arc,
  time::{Duration, Instant},
};

use hio_mesh::{CoreLoadTable, MeshError, MeshSpscMatrix, MpscInbox, SelectPolicy, SockDispatcher};
use hio_trait::{IoResult, RemoteWake};

#[derive(Clone, Default)]
struct NoopWake;

impl RemoteWake for NoopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

struct MockSock {
  id: usize,
}

fn loop_addr(port: u16) -> SocketAddr {
  SocketAddr::from((Ipv4Addr::LOCALHOST, port))
}

#[test]
fn hg1_12_try_pop_returns_quickly_without_blocking_consumer_core() {
  let inbox = MpscInbox::<usize>::new();
  assert_eq!(inbox.try_pop(), None);

  let start = Instant::now();
  for _ in 0..1_000 {
    assert_eq!(inbox.try_pop(), None);
  }
  assert!(
    start.elapsed() < Duration::from_millis(50),
    "try_pop on empty inbox took {:?}",
    start.elapsed()
  );

  let push = inbox.producer();
  push.push(42);
  assert_eq!(inbox.try_pop(), Some(42));
  assert_eq!(inbox.try_pop(), None);
}

#[test]
fn hg1_13_core_load_table_enforces_grid_limit() {
  let edge = usize::from(u16::MAX);
  let over = edge + 1;
  assert_eq!(
    CoreLoadTable::new(over).err(),
    Some(MeshError::CoreLimit { core_cnt: over })
  );
  let table = CoreLoadTable::new(edge);
  assert_eq!(
    table
      .as_ref()
      .map(|table| (table.core_cnt(), table.load(edge - 1).ok()))
      .ok(),
    Some((edge, Some(0)))
  );
  assert!(CoreLoadTable::new(4).is_ok());
}

#[test]
fn hg1_13_drain_to_round_robin_prevents_high_core_starvation() {
  const CORE_CNT: usize = 4;
  const TARGET: usize = 2;
  const BATCH: usize = 4;

  let mesh = MeshSpscMatrix::<(usize, usize)>::new(CORE_CNT, 64).expect("matrix");
  let mut out = Vec::new();
  let mut high_seen = 0_usize;

  for round in 0..8_usize {
    // Core 0 floods at least a full drain quota every round.
    for seq in 0..BATCH {
      // SAFETY: the test thread is the only producer for core 0 to core 2.
      unsafe { mesh.try_push(0, TARGET, (0, round * BATCH + seq)) }.expect("push core 0");
    }
    // High-numbered core 3 sends one low-frequency message per round.
    // SAFETY: the test thread is the only producer for core 3 to core 2.
    unsafe { mesh.try_push(3, TARGET, (3, round)) }.expect("push core 3");

    out.clear();
    // SAFETY: the test thread is the only consumer draining into core 2.
    let got = unsafe { mesh.drain_to(TARGET, &mut out, BATCH) }.expect("drain");
    assert!(got > 0 && got <= BATCH);
    for (from, _) in &out {
      if *from == 3 {
        high_seen += 1;
      }
    }
  }
  assert!(
    high_seen >= 4,
    "high-numbered core starved under core 0 flood: high_seen={high_seen}"
  );

  // Draining remaining backlog still yields every queued core 3 message.
  out.clear();
  // SAFETY: the test thread remains the only consumer draining into core 2.
  while unsafe { mesh.drain_to(TARGET, &mut out, BATCH) }.expect("drain rest") > 0 {}
  for (from, _) in &out {
    if *from == 3 {
      high_seen += 1;
    }
  }
  assert_eq!(high_seen, 8);
}

#[test]
fn hg1_13_drain_inbox_round_robin_prevents_high_core_starvation() {
  const CORE_CNT: usize = 4;
  const TARGET: usize = 1;
  const BATCH: usize = 4;

  let wakes: Vec<_> = (0..CORE_CNT).map(|_| NoopWake).collect();
  let dispatcher = SockDispatcher::<MockSock, NoopWake>::new_from_remote_li(
    CORE_CNT,
    64,
    wakes,
    SelectPolicy::RoundRobin,
  )
  .expect("dispatcher");
  let (mut ports, load_table, _) = dispatcher.split();

  let mut out = Vec::with_capacity(BATCH);
  let high_hits = Arc::new(AtomicUsize::new(0));
  for round in 0..6_usize {
    for seq in 0..BATCH {
      ports[0]
        .dispatch_to(
          TARGET,
          MockSock {
            id: round * BATCH + seq,
          },
          loop_addr(8000),
        )
        .expect("flood core 0");
    }
    ports[3]
      .dispatch_to(TARGET, MockSock { id: 10_000 + round }, loop_addr(9000))
      .expect("send core 3");

    out.clear();
    let got = ports[TARGET].drain_inbox(&mut out, BATCH);
    assert!(got > 0 && got <= BATCH);
    for sock in &out {
      if sock.sock.id >= 10_000 {
        high_hits.fetch_add(1, Ordering::Relaxed);
      }
    }
    drop(out.drain(..));
  }
  assert!(
    high_hits.load(Ordering::Relaxed) >= 3,
    "sock drain_inbox starved high-numbered core: {}",
    high_hits.load(Ordering::Relaxed)
  );

  while ports[TARGET].drain_inbox(&mut out, BATCH) > 0 {
    for sock in out.drain(..) {
      if sock.sock.id >= 10_000 {
        high_hits.fetch_add(1, Ordering::Relaxed);
      }
    }
  }
  assert_eq!(high_hits.load(Ordering::Relaxed), 6);
  assert_eq!(load_table.total(), 0);
}

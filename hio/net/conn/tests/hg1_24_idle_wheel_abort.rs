//! Regression tests for `HG1_24`: high-level timing wheel deadlines must not
//! drift by a whole coarse slot, and independent external abort tokens must
//! cancel parked connections without spawning per-connection watcher tasks.

#[path = "../src/idle/wheel.rs"]
mod wheel;

use std::rc::Rc;

use hio_conn::{DehydratedOverlay, IdleConnPool, IdleParkReq, IdleSession, IdleTls, Result};
use hio_exec::Executor;
use hio_mock::{MockDriver, MockSock};
use hio_net::NetCore;
use hio_sync::{AbortSource, mpsc};
use hio_tcp::TcpStream;
use hio_trait::{DriverCfg, IdleKey};

/// Deadlines spanning every wheel level up to five hours.
const WHEEL_DEADLINE_LI: [u64; 7] = [1, 255, 256, 65_535, 65_536, 10_800_000, 18_000_000];

/// Number of independent abort tokens parked in the stress test.
const TOTAL: usize = 10_000;

/// Connection indices whose independent abort tokens are triggered first.
const SAMPLE_LI: [usize; 3] = [0, 5_000, 9_999];

struct SteadySession;

impl IdleSession for SteadySession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> Result<()> {
    Ok(())
  }
}

#[test]
fn timer_wheel_high_level_deadlines_fire_at_exact_deadline() {
  for (idx, &deadline) in WHEEL_DEADLINE_LI.iter().enumerate() {
    let mut wheel = wheel::TimerWheel::new();
    assert_eq!(wheel.node_stat().0, 0);
    assert!(!wheel.has_due(deadline));
    let key = IdleKey::from_u64(idx as u64 + 1);
    let node = wheel.insert(key, deadline, 0);
    assert_ne!(node, wheel::NO_NODE);
    assert_eq!(wheel.node_stat().0, 1);
    let mut out = Vec::new();
    wheel.drain(deadline - 1, &mut out);
    assert!(out.is_empty(), "deadline {deadline} fired early");
    assert_eq!(wheel.node_stat().0, 1);
    assert!(!wheel.has_due(deadline - 1));
    assert!(wheel.has_due(deadline));
    wheel.drain(deadline, &mut out);
    assert_eq!(out, vec![key], "deadline {deadline} fired late");
    assert_eq!(wheel.node_stat().0, 0);
    assert!(!wheel.has_due(deadline));
  }
}

#[test]
fn timer_wheel_remove_detaches_and_reuses_released_nodes() {
  let mut wheel = wheel::TimerWheel::new();
  let k1 = IdleKey::from_u64(1);
  let k2 = IdleKey::from_u64(2);
  let k3 = IdleKey::from_u64(3);
  let n1 = wheel.insert(k1, 65_536, 0);
  let n2 = wheel.insert(k2, 65_536, 0);
  let _n3 = wheel.insert(k3, 65_536, 0);
  assert_eq!(wheel.node_stat().0, 3);
  let cap_before = wheel.node_stat().1;

  // Removing a middle node (`n2`), a tail node (`n1`), and `NO_NODE` keeps
  // the remaining node armed and returns freed indices to the free list.
  wheel.remove(wheel::NO_NODE);
  wheel.remove(n2);
  wheel.remove(n1);
  assert_eq!(wheel.node_stat().0, 1);
  assert!(wheel.has_due(65_536));

  // Re-inserting reuses a released slot without growing node storage, and
  // removing the sole node of another slot clears its occupancy bit.
  let k4 = IdleKey::from_u64(4);
  let n4 = wheel.insert(k4, 65_536, 0);
  assert_ne!(n4, wheel::NO_NODE);
  assert_eq!(wheel.node_stat(), (2, cap_before));
  let n5 = wheel.insert(IdleKey::from_u64(5), 256, 0);
  assert_ne!(n5, wheel::NO_NODE);
  assert!(wheel.has_due(256));
  wheel.remove(n5);
  assert!(!wheel.has_due(256));
  assert_eq!(wheel.node_stat(), (2, cap_before));

  let mut out = Vec::new();
  wheel.drain(65_536, &mut out);
  out.sort_by_key(|key| key.to_u64());
  assert_eq!(out, vec![k3, k4]);
  assert_eq!(wheel.node_stat().0, 0);
  assert!(!wheel.has_due(65_536));
}

#[test]
fn idle_pool_10000_independent_abort_tokens_zero_tasks_and_immediate_wake() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let exec_ref = &exec;
  exec.block_on(async move {
    let core = NetCore::new(Rc::clone(&driver));
    let (wake, mut wake_rx) = mpsc::channel(1);
    let mut pool = IdleConnPool::<MockDriver, SteadySession>::new_with_wake(core.clone(), 64, wake)
      .expect("pool");
    let mut sources: Vec<AbortSource> = Vec::with_capacity(TOTAL);
    let mut clients: Vec<MockSock> = Vec::with_capacity(TOTAL);
    for idx in 0..TOTAL {
      let source = AbortSource::new();
      let (client, server) = driver.uds_pair().expect("uds_pair");
      sources.push(source);
      clients.push(client);
      pool
        .park_keyed(
          idx as u64,
          IdleParkReq {
            io: TcpStream::from_raw_sock(core.clone(), server),
            tls: IdleTls::Plain,
            abort: sources[idx].token(),
            session: SteadySession,
            idle_timeout_ms: 0,
            deep_delay_ms: 0,
            tenant_id: None,
            deadline_ms: None,
          },
        )
        .expect("park");
    }
    assert_eq!(pool.len(), TOTAL);
    assert!(
      !exec_ref.ctx().has_active(),
      "parking independent abort tokens must not spawn watcher tasks"
    );

    for &idx in &SAMPLE_LI {
      sources[idx].abort();
    }
    // Cancellation callbacks enqueue and wake synchronously, so the next sweep
    // observes the aborted slots without yielding to the executor.
    assert!(wake_rx.try_recv().is_ok());
    let sweep = pool.sweep();
    let mut ids: Vec<u64> = sweep.resumed_li.iter().map(|conn| conn.id).collect();
    ids.sort_unstable();
    let expected: Vec<u64> = SAMPLE_LI.iter().map(|&idx| idx as u64).collect();
    assert_eq!(ids, expected);
    assert_eq!(pool.len(), TOTAL - SAMPLE_LI.len());
    assert!(!exec_ref.ctx().has_active());

    assert_eq!(pool.close_remaining().len(), TOTAL - SAMPLE_LI.len());
    drop(clients);
  });
}

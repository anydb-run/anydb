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
    let key = IdleKey::from_u64(idx as u64 + 1);
    let node = wheel.insert(key, deadline, 0);
    assert_ne!(node, wheel::NO_NODE);
    let mut out = Vec::new();
    wheel.drain(deadline - 1, &mut out);
    assert!(out.is_empty(), "deadline {deadline} fired early");
    wheel.drain(deadline, &mut out);
    assert_eq!(out, vec![key], "deadline {deadline} fired late");
  }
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

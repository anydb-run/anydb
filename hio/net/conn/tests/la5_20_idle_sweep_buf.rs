//! Regression tests for `LA5_20`: a sweep must not reserve room in the expired
//! result list for timing-wheel keys that only reach their deep-sleep deadline.

use core::time::Duration;
use std::rc::Rc;

use hio_conn::{
  DehydratedOverlay, IdleConnPool, IdleParkReq, IdleSession, IdleSweep, IdleTake, IdleTls, Result,
};
use hio_exec::{Executor, yield_now};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_sync::AbortSource;
use hio_tcp::TcpStream;
use hio_trait::{DriverCfg, IdleEvent, IdleKey};

/// Number of parked connections in one bulk batch.
const TOTAL: usize = 10_000;
/// Relative idle timeout long enough to never expire during the test.
const LONG_IDLE_MS: u64 = 100_000;
/// Delay before a hot overlay moves to Tier 2A.
const DEEP_DELAY_MS: u64 = 20;
/// Relative idle timeout of the ten connections that really expire.
const SHORT_IDLE_MS: u64 = 30;
/// Connection indices that really expire in the mixed batch.
const EXPIRED_ID_LI: [u64; 10] = [
  0, 999, 2_000, 3_333, 4_444, 5_555, 6_666, 7_777, 8_888, 9_999,
];
/// Upper bound for the expired result capacity after ten timeouts.
const EXPIRED_CAP_LIMIT: usize = 100;

struct HotSession;

impl IdleSession for HotSession {
  fn idle_timeout_ms(&self) -> u64 {
    LONG_IDLE_MS
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    Some(DehydratedOverlay {
      payload: Box::new([7u8; 4]),
    })
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> Result<()> {
    Ok(())
  }
}

/// Deadlines of one parked test connection.
struct ParkCfg {
  /// Relative idle session timeout in milliseconds.
  idle_ms: u64,
  /// Relative deep-sleep delay in milliseconds.
  deep_delay_ms: u64,
}

/// Parks one hot connection that stays live for `cfg.idle_ms` and deep sleeps after
/// `cfg.deep_delay_ms`.
fn park_hot(
  pool: &mut IdleConnPool<MockDriver, HotSession>,
  driver: &MockDriver,
  core: &NetCore<MockDriver>,
  abort: &AbortSource,
  id: u64,
  cfg: ParkCfg,
) -> IdleKey {
  let (_peer, socket) = driver.tcp_pair().expect("tcp_pair");
  pool
    .park_keyed(
      id,
      IdleParkReq {
        io: TcpStream::from_raw_sock(core.clone(), socket),
        tls: IdleTls::Plain,
        abort: abort.token(),
        session: HotSession,
        idle_timeout_ms: cfg.idle_ms,
        deep_delay_ms: cfg.deep_delay_ms,
        tenant_id: None,
        deadline_ms: None,
      },
    )
    .expect("park")
}

/// Advances the mock clock and lets the executor observe the new timestamp.
async fn advance(driver: &MockDriver, ms: u64) {
  driver.advance_clock(Duration::from_millis(ms));
  yield_now().await;
}

/// Asserts every sweep result list stayed empty without reserving capacity.
fn assert_empty(out: &IdleSweep<MockDriver, HotSession>) {
  assert!(out.first_err.is_none());
  assert!(out.resumed_li.is_empty());
  assert!(out.expired_li.is_empty());
  assert!(out.lost_id_li.is_empty());
  assert_eq!(out.expired_li.capacity(), 0);
  assert_eq!(out.resumed_li.capacity(), 0);
}

#[test]
fn deep_sleep_only_batch_keeps_expired_result_capacity_zero() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let core = NetCore::new(Rc::clone(&driver));
    let mut pool = IdleConnPool::<MockDriver, HotSession>::new(core.clone(), 64).expect("pool");
    let abort = AbortSource::new();
    let mut key_li = Vec::with_capacity(TOTAL);
    for id in 0..TOTAL as u64 {
      key_li.push(park_hot(
        &mut pool,
        &driver,
        &core,
        &abort,
        id,
        ParkCfg {
          idle_ms: LONG_IDLE_MS,
          deep_delay_ms: DEEP_DELAY_MS,
        },
      ));
    }

    advance(&driver, DEEP_DELAY_MS).await;
    let out = pool.sweep();
    assert_empty(&out);
    assert_eq!(pool.len(), TOTAL);
    assert_eq!(pool.wheel_node_stat().0, TOTAL);

    // Every deep-slept connection is still recoverable.
    for (idx, &key) in key_li.iter().enumerate() {
      let resumed = pool.resume_event(IdleEvent { key, hup: false });
      assert!(resumed.err.is_none());
      let Some(IdleTake::Resumed(conn)) = resumed.take else {
        panic!("connection {idx} was not resumable");
      };
      assert_eq!(conn.id, idx as u64);
    }
    assert!(pool.is_empty());
  });
}

#[test]
fn mixed_timeouts_return_exact_ids_and_reschedule_the_rest_once() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    let core = NetCore::new(Rc::clone(&driver));
    let mut pool = IdleConnPool::<MockDriver, HotSession>::new(core.clone(), 64).expect("pool");
    let abort = AbortSource::new();
    let mut key_li = Vec::with_capacity(TOTAL);
    for id in 0..TOTAL as u64 {
      let expires = EXPIRED_ID_LI.contains(&id);
      let cfg = if expires {
        ParkCfg {
          idle_ms: SHORT_IDLE_MS,
          deep_delay_ms: 0,
        }
      } else {
        ParkCfg {
          idle_ms: LONG_IDLE_MS,
          deep_delay_ms: SHORT_IDLE_MS,
        }
      };
      key_li.push(park_hot(&mut pool, &driver, &core, &abort, id, cfg));
    }

    advance(&driver, SHORT_IDLE_MS).await;
    let out = pool.sweep();
    assert!(out.first_err.is_none());
    assert!(out.resumed_li.is_empty());
    assert!(out.lost_id_li.is_empty());
    let mut expired_id_li: Vec<u64> = out.expired_li.iter().map(|conn| conn.id).collect();
    assert_eq!(out.expired_li.len(), EXPIRED_ID_LI.len());
    assert!(out.expired_li.capacity() < EXPIRED_CAP_LIMIT);
    expired_id_li.sort_unstable();
    assert_eq!(expired_id_li, EXPIRED_ID_LI);

    // The remaining connections stay parked, each armed once at the later deadline.
    assert_eq!(pool.len(), TOTAL - EXPIRED_ID_LI.len());
    assert_eq!(pool.wheel_node_stat().0, TOTAL - EXPIRED_ID_LI.len());
    let same_now = pool.sweep();
    assert_empty(&same_now);
    assert_eq!(pool.wheel_node_stat().0, TOTAL - EXPIRED_ID_LI.len());

    // No further deadline fires before the long idle timeout.
    advance(&driver, SHORT_IDLE_MS).await;
    let idle_out = pool.sweep();
    assert_empty(&idle_out);
    assert_eq!(pool.len(), TOTAL - EXPIRED_ID_LI.len());
    assert_eq!(pool.wheel_node_stat().0, TOTAL - EXPIRED_ID_LI.len());

    // Every rescheduled connection resumes exactly once with its original identifier.
    let mut resumed_cnt = 0usize;
    for (idx, &key) in key_li.iter().enumerate() {
      if EXPIRED_ID_LI.contains(&(idx as u64)) {
        continue;
      }
      let resumed = pool.resume_event(IdleEvent { key, hup: false });
      assert!(resumed.err.is_none());
      let Some(IdleTake::Resumed(conn)) = resumed.take else {
        panic!("connection {idx} was not resumable");
      };
      assert_eq!(conn.id, idx as u64);
      let again = pool.resume_event(IdleEvent { key, hup: false });
      assert!(again.err.is_none());
      assert!(again.take.is_none());
      assert!(again.lost_id.is_none());
      resumed_cnt += 1;
    }
    assert_eq!(resumed_cnt, TOTAL - EXPIRED_ID_LI.len());
    assert!(pool.is_empty());
  });
}

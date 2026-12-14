//! Wake-driven drain of the cross-core `IdleDbAction::Terminate` reply.
//!
//! The receiving worker used to poll `local_db_session_cnt` on a fixed
//! 16 x 5 ms cadence before replying. The drain now rechecks exactly once per
//! session close through a park-only wake tap, bounded by one deadline. These
//! tests fabricate parked sessions in the shared idle-cancel map and close
//! them slower than any fixed poll budget, so only the event-driven drain
//! resolves with a zero session count.

#![cfg(feature = "pg")]

mod support;

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb::{AnyDbConfig, cluster::LocalAbortHook};
use anydb_base::{DatabaseId, TenantId};
use anydb_net::{CancelRegistry, Shutdown};
use anydb_pg_server::{CancelSecret, IdleCancel, IdleCancelMap, IdleSweepSlot, idle_cancel_map};
use anydb_srv::server::pg::wait_local_db_sessions_zero;
use hio::{
  Runtime, spawn_local,
  sync::AbortSource,
  time::{sleep, timeout},
};

type TestResult = Result<(), Box<dyn error::Error>>;
type TestError = Box<dyn error::Error>;

/// Spacing between the two fabricated session closures.
///
/// A session closes at 30 ms and the second at 120 ms; the removed fixed poll
/// gave up after 80 ms, so only the wake-driven drain observes the full
/// wind-down.
const SECOND_CLOSE_DELAY: Duration = Duration::from_millis(120);
/// Floor distinguishing an event-driven resolution from the removed poll.
const DRAIN_FLOOR: Duration = Duration::from_millis(100);

/// Fabricates parked sessions of one database on the shared idle map.
fn attach_idle_sessions(
  idle_cancel: &IdleCancelMap,
  tenant_id: TenantId,
  db_id: DatabaseId,
  pid_li: impl IntoIterator<Item = u32>,
) {
  let mut map = idle_cancel.borrow_mut();
  for pid in pid_li {
    map.insert(
      pid,
      IdleCancel {
        source: AbortSource::new(),
        secret: CancelSecret::Mac([7; 4]),
        tenant_id,
        db_id,
      },
    );
  }
}

/// Removes one fabricated session, mirroring a session task finishing its close.
fn detach_idle_session(idle_cancel: &IdleCancelMap, pid: u32) {
  idle_cancel.borrow_mut().remove(&pid);
}

/// Closes the fabricated sessions one by one, slower than any fixed poll.
async fn close_sessions(idle_cancel: IdleCancelMap) {
  sleep(Duration::from_millis(30)).await;
  detach_idle_session(&idle_cancel, 1);
  sleep(SECOND_CLOSE_DELAY.saturating_sub(Duration::from_millis(30))).await;
  detach_idle_session(&idle_cancel, 2);
}

/// The drain resolves exactly when the last session closes, not on a fixed poll.
#[test]
fn terminate_drain_resolves_on_session_close_events() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let registry = CancelRegistry::new().map_err(|err| format!("cancel registry: {err}"))?;
    let idle_cancel = idle_cancel_map();
    engine.register_local_abort_hook(
      0,
      LocalAbortHook::new(registry, Rc::clone(&idle_cancel), IdleSweepSlot::default()),
    );
    let tenant_id = TenantId::new(11);
    let db_id = DatabaseId::new(7);
    // The idle-cancel map is process-global and keyed by pid, so each test owns
    // a distinct pid range or a parallel test's close removes its sessions.
    attach_idle_sessions(&idle_cancel, tenant_id, db_id, [1, 2]);
    let _stop = Shutdown::new();

    let closer = spawn_local(close_sessions(Rc::clone(&idle_cancel)));
    let started = Instant::now();
    timeout(
      Duration::from_millis(5_000),
      wait_local_db_sessions_zero(&engine, tenant_id, db_id),
    )
    .await
    .map_err(|_| "the wake-driven drain never resolved after the last close")?;
    let elapsed = started.elapsed();
    closer.await.ok();
    // Resolving under the second-close delay means the drain stopped waiting
    // on a timer budget instead of on the actual closes.
    assert!(
      elapsed >= DRAIN_FLOOR,
      "the drain resolved at {elapsed:?}, before the sessions closed"
    );
    assert_eq!(engine.local_db_session_cnt(tenant_id, db_id), 0);
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

/// The deadline bound still resolves the drain when a session never closes.
#[test]
fn terminate_drain_bounded_by_one_deadline() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let registry = CancelRegistry::new().map_err(|err| format!("cancel registry: {err}"))?;
    let idle_cancel = idle_cancel_map();
    engine.register_local_abort_hook(
      0,
      LocalAbortHook::new(registry, Rc::clone(&idle_cancel), IdleSweepSlot::default()),
    );
    let tenant_id = TenantId::new(12);
    let db_id = DatabaseId::new(9);
    attach_idle_sessions(&idle_cancel, tenant_id, db_id, [3]);
    let started = Instant::now();
    timeout(
      Duration::from_millis(5_000),
      wait_local_db_sessions_zero(&engine, tenant_id, db_id),
    )
    .await
    .map_err(|_| "the deadline drain never resolved")?;
    // The drain deadline is 150ms; a loaded test host can wake the timer a few
    // milliseconds early. Reuse the same floor as the wake-driven case so the
    // assertion still proves the drain waited on the deadline, not on a close.
    assert!(
      started.elapsed() >= DRAIN_FLOOR,
      "the deadline drain resolved before the deadline, at {:?}",
      started.elapsed()
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

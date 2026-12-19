//! Event-driven heartbeat hub shared by every transaction of one core.
//!
//! A pessimistic transaction no longer owns an `interval` task. It registers
//! its primary key and lease once, and one hub driver arms a single tickless
//! timer for the earliest renewal. With no registered lease the scheduler is
//! empty, so the core holds no timer and wakes for no heartbeat at all.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TicklessHandle, TicklessScheduler, TimeoutBudget};
use anydb_grpc::sched::OLTP_GROUP;
use hio::{Either, select, sync::Notify, try_spawn_local_in};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  backend::{HeartbeatReq, KvClient},
  error::{KvError, KvResult},
};

/// Consecutive transient failures a heartbeat tolerates before it stops.
const MAX_HEARTBEAT_RETRY: u32 = 8;
/// Timeout of one renewal RPC; independent of statement and lock budgets.
const HEARTBEAT_RPC_TIMEOUT: Duration = Duration::from_secs(5);

/// Inputs of one lease registration.
pub struct HeartbeatLease {
  pub(crate) primary_cell: Rc<RefCell<Option<Vec<u8>>>>,
  pub(crate) start_ts: u64,
  pub(crate) ttl_ms: u64,
  pub(crate) txn_deadline: Rc<Cell<Option<Instant>>>,
  pub(crate) request_source: Option<LocalHipStr<'static>>,
  pub(crate) started: Instant,
}

/// One registered lease renewal.
#[derive(Clone)]
struct HubEntry {
  primary_cell: Rc<RefCell<Option<Vec<u8>>>>,
  ttl_ms: u64,
  txn_deadline: Rc<Cell<Option<Instant>>>,
  request_source: Option<LocalHipStr<'static>>,
  started: Instant,
  retry: u32,
}

/// One queued lease re-registration: start timestamp and delay.
type PendingLease = (u64, Duration);

/// Clears the started flag when the driver task exits or is cancelled.
struct DriverGuard(Rc<Cell<bool>>);

impl Drop for DriverGuard {
  fn drop(&mut self) {
    self.0.set(false);
  }
}

/// Per-core registry and single timer for transaction lease renewal.
pub struct TxnHeartbeatHub<C: KvClient + Clone + 'static> {
  entry_map: Rc<RefCell<HashMap<u64, HubEntry>>>,
  pending: Rc<RefCell<Vec<PendingLease>>>,
  notify: Rc<Notify>,
  driver_started: Rc<Cell<bool>>,
  client: C,
}

impl<C: KvClient + Clone + 'static> TxnHeartbeatHub<C> {
  /// Creates one hub; its driver starts on the first registration.
  pub fn spawn(client: C) -> Rc<Self> {
    Rc::new(Self {
      entry_map: Rc::new(RefCell::new(HashMap::new())),
      pending: Rc::new(RefCell::new(Vec::new())),
      notify: Rc::new(Notify::new()),
      driver_started: Rc::new(Cell::new(false)),
      client,
    })
  }

  /// Spawns the driver task on the OLTP scheduling group once.
  ///
  /// The driver owns the scheduler, so a failed spawn drops it and leaves the
  /// hub unstarted for the next registration to retry. Outside an entered
  /// executor the spawn fails instead of silently yielding a dead hub.
  fn ensure_driver(&self) -> KvResult<()> {
    if self.driver_started.get() {
      return Ok(());
    }
    let scheduler = TicklessScheduler::new();
    let handle = scheduler.handle();
    let driver_map = Rc::clone(&self.entry_map);
    let driver_pending = Rc::clone(&self.pending);
    let driver_notify = Rc::clone(&self.notify);
    let driver_client = self.client.clone();
    let guard = DriverGuard(Rc::clone(&self.driver_started));
    try_spawn_local_in(OLTP_GROUP, async move {
      let _guard = guard;
      drive(
        driver_client,
        scheduler,
        driver_map,
        handle,
        driver_pending,
        driver_notify,
      )
      .await;
    })
    .map_err(|_| KvError::RegionError("heartbeat driver task failed to spawn"))?;
    self.driver_started.set(true);
    Ok(())
  }

  /// Registers one transaction primary and arms its first renewal.
  ///
  /// Returns an error when no executor is entered to run the shared driver;
  /// the lease is not recorded in that case, so the caller may retry.
  pub fn register(&self, lease: HeartbeatLease) -> KvResult<()> {
    self.ensure_driver()?;
    let HeartbeatLease {
      primary_cell,
      start_ts,
      ttl_ms,
      txn_deadline,
      request_source,
      started,
    } = lease;
    let period = heartbeat_period(ttl_ms);
    let entry = HubEntry {
      primary_cell,
      ttl_ms,
      txn_deadline,
      request_source,
      started,
      retry: 0,
    };
    let replaced = self
      .entry_map
      .borrow_mut()
      .insert(start_ts, entry)
      .is_some();
    if replaced {
      // A duplicate registration supersedes the queued deadline; the extra
      // heap entry is skipped because the transaction is already registered.
      return Ok(());
    }
    // Arming a timer needs the executor that owns the wheel, so the caller
    // hands the deadline to the driver instead of scheduling it here.
    self.pending.borrow_mut().push((start_ts, period));
    self.notify.notify_one();
    Ok(())
  }

  /// Removes one transaction lease, leaving no timer when it was the last one.
  pub fn unregister(&self, start_ts: u64) {
    self.entry_map.borrow_mut().remove(&start_ts);
  }

  /// Number of registered leases.
  pub fn len(&self) -> usize {
    self.entry_map.borrow().len()
  }

  /// Whether no lease is registered.
  pub fn is_empty(&self) -> bool {
    self.entry_map.borrow().is_empty()
  }

  /// Backend whose leases this hub renews.
  #[inline]
  pub const fn client(&self) -> &C {
    &self.client
  }
}

/// Renewal period of one lease: one third of its TTL, at least one millisecond.
fn heartbeat_period(ttl_ms: u64) -> Duration {
  Duration::from_millis((ttl_ms / 3).max(1))
}

/// Drives the shared scheduler until the core shuts down.
async fn drive<C: KvClient + Clone + 'static>(
  client: C,
  mut scheduler: TicklessScheduler<u64>,
  entry_map: Rc<RefCell<HashMap<u64, HubEntry>>>,
  handle: TicklessHandle<u64>,
  pending: Rc<RefCell<Vec<PendingLease>>>,
  notify: Rc<Notify>,
) {
  loop {
    let start_ts = match select(notify.notified(), scheduler.next()).await {
      Either::Left(()) => {
        let due_li: Vec<(u64, Duration)> = pending.borrow_mut().drain(..).collect();
        for (key, delay) in due_li {
          handle.schedule_after(key, delay);
        }
        continue;
      }
      Either::Right(start_ts) => start_ts,
    };
    let Some(entry) = entry_map.borrow().get(&start_ts).cloned() else {
      continue;
    };
    let Some(primary) = entry.primary_cell.borrow().clone() else {
      // `sync_primary` unregisters a cleared primary, so this is only a race
      // with a rollback; drop the lease instead of waking again.
      entry_map.borrow_mut().remove(&start_ts);
      continue;
    };
    let elapsed_ms = u64::try_from(entry.started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let now = Instant::now();
    let budget = TimeoutBudget::new(
      Some(now + HEARTBEAT_RPC_TIMEOUT),
      entry.txn_deadline.get(),
      None,
    );
    let req = HeartbeatReq {
      primary,
      start_ts,
      ttl: entry.ttl_ms.saturating_add(elapsed_ms),
      budget,
      now,
      request_source: entry.request_source.clone(),
    };
    let outcome = client.heartbeat(req).await;
    let mut live = entry_map.borrow_mut();
    let Some(current) = live.get_mut(&start_ts) else {
      continue;
    };
    match outcome {
      Ok(_) => current.retry = 0,
      Err(err) if heartbeat_transient(&err) => {
        current.retry = current.retry.saturating_add(1);
        if current.retry > MAX_HEARTBEAT_RETRY {
          live.remove(&start_ts);
          continue;
        }
      }
      Err(_) => {
        live.remove(&start_ts);
        continue;
      }
    }
    drop(live);
    handle.schedule_after(start_ts, heartbeat_period(entry.ttl_ms));
  }
}

/// Whether a heartbeat failure is worth retrying.
fn heartbeat_transient(err: &KvError) -> bool {
  matches!(
    err,
    KvError::Timeout(_)
      | KvError::RegionError(_)
      | KvError::DataNotReady
      | KvError::Grpc(_)
      | KvError::Flow(_)
  )
}

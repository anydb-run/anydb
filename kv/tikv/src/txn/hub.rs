//! Event-driven heartbeat hub shared by every transaction of one keyspace.
//!
//! A pessimistic transaction no longer owns an `interval` task. It registers
//! its primary key and lease once, and one hub driver arms a single reusable
//! [`TimerSlot`] for the earliest renewal. Entries live in an indexed min-heap
//! so `unregister` removes a lease synchronously without leaving dead entries
//! behind. Due renewals fan out concurrently up to [`HEARTBEAT_CONCURRENCY`] so
//! one stalled region cannot head-of-line block other transactions, and due
//! work is always drained before waiting on notifications.

use core::{
  cell::{Cell, RefCell},
  cmp::Ordering,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll},
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_grpc::sched::OLTP_GROUP;
use hio::{
  select,
  sync::Notify,
  time::{TimerSlot, now_ns},
  try_spawn_local_in,
};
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
/// Maximum concurrent heartbeat RPCs issued by one hub driver.
pub(crate) const HEARTBEAT_CONCURRENCY: usize = 32;

/// Internal RPC sender used by the heartbeat driver.
pub(crate) trait HeartbeatSend: Clone + 'static {
  fn send_heartbeat(&self, req: HeartbeatReq) -> impl Future<Output = KvResult<u64>>;
}

impl<C: KvClient + Clone + 'static> HeartbeatSend for C {
  #[inline]
  fn send_heartbeat(&self, req: HeartbeatReq) -> impl Future<Output = KvResult<u64>> {
    self.heartbeat(req)
  }
}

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
  lease_gen: u64,
}

/// One deadline node inside [`IndexedTimerHeap`].
struct HeapNode {
  start_ts: u64,
  deadline_ns: u64,
  seq: u64,
}

impl HeapNode {
  #[inline]
  fn is_before(&self, other: &Self) -> bool {
    match self.deadline_ns.cmp(&other.deadline_ns) {
      Ordering::Less => true,
      Ordering::Greater => false,
      Ordering::Equal => self.seq < other.seq,
    }
  }
}

/// Indexed binary min-heap supporting O(log N) upsert and synchronous removal.
///
/// Every live `start_ts` occupies at most one slot in `node_li`, tracked by
/// `index_map`, so registering and unregistering short transactions never leaks
/// dead entries into the timer heap.
struct IndexedTimerHeap {
  node_li: Vec<HeapNode>,
  index_map: HashMap<u64, usize>,
  seq: u64,
}

impl IndexedTimerHeap {
  fn new() -> Self {
    Self {
      node_li: Vec::new(),
      index_map: HashMap::new(),
      seq: 0,
    }
  }

  #[inline]
  fn len(&self) -> usize {
    self.node_li.len()
  }

  #[inline]
  fn peek_deadline(&self) -> Option<u64> {
    self.node_li.first().map(|node| node.deadline_ns)
  }

  fn clear(&mut self) {
    self.node_li.clear();
    self.index_map.clear();
  }

  /// Inserts or updates `start_ts` with `deadline_ns`.
  ///
  /// Returns `true` when the earliest deadline may have moved earlier (or the
  /// heap became non-empty) and the driver should wake up to re-arm.
  fn upsert(&mut self, start_ts: u64, deadline_ns: u64) -> bool {
    let old_head = self.peek_deadline();
    self.seq = self.seq.wrapping_add(1);
    let seq = self.seq;
    if let Some(&idx) = self.index_map.get(&start_ts) {
      self.node_li[idx].deadline_ns = deadline_ns;
      self.node_li[idx].seq = seq;
      let moved_up = self.sift_up(idx);
      if !moved_up {
        self.sift_down(idx);
      }
    } else {
      let idx = self.node_li.len();
      self.node_li.push(HeapNode {
        start_ts,
        deadline_ns,
        seq,
      });
      self.index_map.insert(start_ts, idx);
      let _ = self.sift_up(idx);
    }
    let new_head = self.peek_deadline();
    match (old_head, new_head) {
      (None, Some(_)) => true,
      (Some(old), Some(new)) => new < old,
      _ => false,
    }
  }

  /// Removes `start_ts` synchronously in O(log N).
  ///
  /// Returns `true` when the removed node was the root (earliest deadline).
  fn remove(&mut self, start_ts: u64) -> bool {
    let Some(idx) = self.index_map.remove(&start_ts) else {
      return false;
    };
    let was_root = idx == 0;
    let Some(last) = self.node_li.pop() else {
      return was_root;
    };
    if idx < self.node_li.len() {
      let last_key = last.start_ts;
      self.node_li[idx] = last;
      self.index_map.insert(last_key, idx);
      if !self.sift_up(idx) {
        self.sift_down(idx);
      }
    }
    was_root
  }

  /// Pops the root entry when its deadline is at or before `now`.
  fn pop_due(&mut self, now: u64) -> Option<u64> {
    let head = self.node_li.first()?;
    if head.deadline_ns > now {
      return None;
    }
    let start_ts = head.start_ts;
    let _ = self.remove(start_ts);
    Some(start_ts)
  }

  fn swap_node(&mut self, a: usize, b: usize) {
    self.node_li.swap(a, b);
    let key_a = self.node_li[a].start_ts;
    let key_b = self.node_li[b].start_ts;
    self.index_map.insert(key_a, a);
    self.index_map.insert(key_b, b);
  }

  fn sift_up(&mut self, mut idx: usize) -> bool {
    let mut moved = false;
    while idx > 0 {
      let parent = (idx - 1) / 2;
      if self.node_li[idx].is_before(&self.node_li[parent]) {
        self.swap_node(idx, parent);
        idx = parent;
        moved = true;
      } else {
        break;
      }
    }
    moved
  }

  fn sift_down(&mut self, mut idx: usize) {
    let len = self.node_li.len();
    loop {
      let left = idx * 2 + 1;
      if left >= len {
        break;
      }
      let right = left + 1;
      let mut best = left;
      if right < len && self.node_li[right].is_before(&self.node_li[left]) {
        best = right;
      }
      if self.node_li[best].is_before(&self.node_li[idx]) {
        self.swap_node(idx, best);
        idx = best;
      } else {
        break;
      }
    }
  }
}

/// Callback that spawns the driver task for a [`HubCore`].
pub(crate) type HubStarter = Rc<dyn Fn(Rc<HubCore>) -> KvResult<()>>;

/// Shared driver state that carries no strong reference back to a transport.
pub(crate) struct HubCore {
  entry_map: RefCell<HashMap<u64, HubEntry>>,
  heap: RefCell<IndexedTimerHeap>,
  notify: Notify,
  driver_started: Cell<bool>,
  inflight_cnt: Cell<usize>,
  closed: Cell<bool>,
  next_gen: Cell<u64>,
  starter: HubStarter,
}

impl HubCore {
  /// Creates an idle hub core whose driver spawns through `starter`.
  pub(crate) fn new(starter: HubStarter) -> Rc<Self> {
    Rc::new(Self {
      entry_map: RefCell::new(HashMap::new()),
      heap: RefCell::new(IndexedTimerHeap::new()),
      notify: Notify::new(),
      driver_started: Cell::new(false),
      inflight_cnt: Cell::new(0),
      closed: Cell::new(false),
      next_gen: Cell::new(0),
      starter,
    })
  }

  /// Marks this core closed, clears all queued leases and wakes the driver.
  pub(crate) fn close(&self) {
    self.closed.set(true);
    self.entry_map.borrow_mut().clear();
    self.heap.borrow_mut().clear();
    self.notify.notify_one();
  }

  fn ensure_driver(self: &Rc<Self>) -> KvResult<()> {
    if self.driver_started.get() {
      return Ok(());
    }
    if self.closed.get() {
      return Err(KvError::RegionError("heartbeat hub is closed"));
    }
    (self.starter)(Rc::clone(self))?;
    self.driver_started.set(true);
    Ok(())
  }
}

/// Clears the started flag when the driver task exits or is cancelled.
struct DriverGuard(Rc<HubCore>);

impl Drop for DriverGuard {
  fn drop(&mut self) {
    self.0.driver_started.set(false);
  }
}

/// Releases one concurrent heartbeat slot and wakes the driver when exiting cap.
struct InflightGuard(Rc<HubCore>);

impl Drop for InflightGuard {
  fn drop(&mut self) {
    let prev = self.0.inflight_cnt.get();
    self.0.inflight_cnt.set(prev.saturating_sub(1));
    if prev >= HEARTBEAT_CONCURRENCY {
      self.0.notify.notify_one();
    }
  }
}

/// Spawns the shared driver task for `core` using `sender`.
pub(crate) fn spawn_driver<S: HeartbeatSend>(sender: S, core: Rc<HubCore>) -> KvResult<()> {
  let guard = DriverGuard(Rc::clone(&core));
  try_spawn_local_in(OLTP_GROUP, async move {
    let _guard = guard;
    drive(sender, core).await;
  })
  .map(|_| ())
  .map_err(|_| KvError::RegionError("heartbeat driver task failed to spawn"))
}

/// Per-keyspace registry and single timer for transaction lease renewal.
pub struct TxnHeartbeatHub<C: KvClient + Clone + 'static> {
  core: Rc<HubCore>,
  client: C,
}

impl<C: KvClient + Clone + 'static> TxnHeartbeatHub<C> {
  /// Creates one hub; its driver starts on the first registration.
  pub fn spawn(client: C) -> Rc<Self> {
    let driver_client = client.clone();
    let core = HubCore::new(Rc::new(move |core_rc| {
      spawn_driver(driver_client.clone(), core_rc)
    }));
    Rc::new(Self { core, client })
  }

  /// Wraps an already-registered [`HubCore`] with a clean client view.
  pub(crate) const fn from_core(core: Rc<HubCore>, client: C) -> Self {
    Self { core, client }
  }

  /// Registers one transaction primary and arms its first renewal.
  ///
  /// Returns an error when no executor is entered to run the shared driver;
  /// the lease is not recorded in that case, so the caller may retry.
  pub fn register(&self, lease: HeartbeatLease) -> KvResult<()> {
    self.core.ensure_driver()?;
    let HeartbeatLease {
      primary_cell,
      start_ts,
      ttl_ms,
      txn_deadline,
      request_source,
      started,
    } = lease;
    let lease_gen = self.core.next_gen.get().wrapping_add(1);
    self.core.next_gen.set(lease_gen);
    let entry = HubEntry {
      primary_cell,
      ttl_ms,
      txn_deadline,
      request_source,
      started,
      retry: 0,
      lease_gen,
    };
    let replaced = self
      .core
      .entry_map
      .borrow_mut()
      .insert(start_ts, entry)
      .is_some();
    if replaced {
      // A duplicate registration keeps the existing scheduled slot (or lets
      // the in-flight renewal re-arm it upon completion).
      return Ok(());
    }
    let deadline_ns = deadline_after(heartbeat_period(ttl_ms));
    let earliest_changed = self.core.heap.borrow_mut().upsert(start_ts, deadline_ns);
    if earliest_changed {
      self.core.notify.notify_one();
    }
    Ok(())
  }

  /// Whether `start_ts` still has a live lease in this hub.
  pub fn contains(&self, start_ts: u64) -> bool {
    self.core.entry_map.borrow().contains_key(&start_ts)
  }

  /// Removes one transaction lease synchronously from both the registry and
  /// the timer heap.
  pub fn unregister(&self, start_ts: u64) {
    self.core.entry_map.borrow_mut().remove(&start_ts);
    let was_root = self.core.heap.borrow_mut().remove(start_ts);
    if was_root {
      self.core.notify.notify_one();
    }
  }

  /// Number of registered leases.
  pub fn len(&self) -> usize {
    self.core.entry_map.borrow().len()
  }

  /// Whether no lease is registered.
  pub fn is_empty(&self) -> bool {
    self.core.entry_map.borrow().is_empty()
  }

  /// Number of deadlines currently resident in the timer heap.
  pub fn pending_len(&self) -> usize {
    self.core.heap.borrow().len()
  }

  /// Number of heartbeat RPCs currently in flight.
  pub fn inflight_cnt(&self) -> usize {
    self.core.inflight_cnt.get()
  }

  /// Backend whose leases this hub renews.
  #[inline]
  pub const fn client(&self) -> &C {
    &self.client
  }
}

/// Renewal period of one lease: one third of its TTL, at least one millisecond.
#[inline]
fn heartbeat_period(ttl_ms: u64) -> Duration {
  Duration::from_millis((ttl_ms / 3).max(1))
}

/// Absolute runtime-nanosecond deadline `delay` from now.
#[inline]
fn deadline_after(delay: Duration) -> u64 {
  now_ns().saturating_add(u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX))
}

/// Dispatches one due renewal onto the OLTP scheduling group.
fn dispatch_one<S: HeartbeatSend>(sender: &S, core: &Rc<HubCore>, start_ts: u64) {
  let Some(entry) = core.entry_map.borrow().get(&start_ts).cloned() else {
    return;
  };
  let Some(primary) = entry.primary_cell.borrow().clone() else {
    // `sync_primary` unregisters a cleared primary, so this is only a race
    // with a rollback; drop the lease instead of waking again.
    core.entry_map.borrow_mut().remove(&start_ts);
    return;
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
  let lease_gen = entry.lease_gen;
  let ttl_ms = entry.ttl_ms;
  core.inflight_cnt.set(core.inflight_cnt.get().saturating_add(1));
  let guard = InflightGuard(Rc::clone(core));
  let task_core = Rc::clone(core);
  let task_sender = sender.clone();
  let spawned = try_spawn_local_in(OLTP_GROUP, async move {
    let _guard = guard;
    let outcome = task_sender.send_heartbeat(req).await;
    if task_core.closed.get() {
      return;
    }
    let next_ttl = {
      let mut live = task_core.entry_map.borrow_mut();
      let Some(current) = live.get_mut(&start_ts) else {
        return;
      };
      if current.lease_gen != lease_gen {
        // A newer registration superseded this attempt; preserve it and wait.
        return;
      }
      match outcome {
        Ok(_) => current.retry = 0,
        Err(err) if heartbeat_transient(&err) => {
          current.retry = current.retry.saturating_add(1);
          if current.retry > MAX_HEARTBEAT_RETRY {
            live.remove(&start_ts);
            return;
          }
        }
        Err(_) => {
          live.remove(&start_ts);
          return;
        }
      }
      current.ttl_ms
    };
    let next_deadline = deadline_after(heartbeat_period(next_ttl));
    let earliest_changed = task_core
      .heap
      .borrow_mut()
      .upsert(start_ts, next_deadline);
    if earliest_changed {
      task_core.notify.notify_one();
    }
  });
  if spawned.is_err() {
    let retry_deadline = deadline_after(heartbeat_period(ttl_ms));
    let earliest_changed = core.heap.borrow_mut().upsert(start_ts, retry_deadline);
    if earliest_changed {
      core.notify.notify_one();
    }
  }
}

/// Drives the shared timer heap without left-biased notification starvation.
async fn drive<S: HeartbeatSend>(sender: S, core: Rc<HubCore>) {
  let mut timer = pin!(TimerSlot::new());
  loop {
    if core.closed.get() {
      timer.as_mut().disarm();
      break;
    }
    // Drain due renewals before checking notifications or re-arming so
    // high-rate register/unregister churn can never starve live leases.
    let now = now_ns();
    while core.inflight_cnt.get() < HEARTBEAT_CONCURRENCY {
      let Some(start_ts) = core.heap.borrow_mut().pop_due(now) else {
        break;
      };
      dispatch_one(&sender, &core, start_ts);
    }
    if core.inflight_cnt.get() >= HEARTBEAT_CONCURRENCY {
      timer.as_mut().disarm();
      if core.closed.get() {
        break;
      }
      core.notify.notified().await;
      continue;
    }
    let Some(deadline_ns) = core.heap.borrow().peek_deadline() else {
      timer.as_mut().disarm();
      if core.closed.get() {
        break;
      }
      core.notify.notified().await;
      continue;
    };
    if deadline_ns <= now_ns() {
      continue;
    }
    timer.as_mut().rearm(deadline_ns);
    let wait = SlotWait {
      slot: timer.as_mut(),
    };
    let _ = select(core.notify.notified(), wait).await;
  }
}

/// Future adapter polling one borrowed timer slot.
struct SlotWait<'a> {
  slot: Pin<&'a mut TimerSlot>,
}

impl Future for SlotWait<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    self.get_mut().slot.as_mut().poll_elapsed(cx)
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

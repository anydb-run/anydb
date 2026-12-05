//! Key and prefix change hooks for metadata invalidation and blocked consumers.
//!
//! The watcher reuses `hio::mesh` primitives instead of a second channel layer:
//! [`MpscInbox`] carries submits from external producers, [`MeshSpscMatrix`]
//! routes one [`WatchEvent`] to each subscribed worker core, and
//! [`CoreWakeGate`] wakes exactly the cores that received an event.
//!
//! Exact-key subscriptions are indexed by key, prefix subscriptions live in a
//! small separate list, and both are removed in O(1) through slot indices.
//! Publication uses one preallocated per-core kind mask, so a hot write path
//! allocates nothing until a partial enqueue really has to be retried.

use core::{mem, result::Result as CoreResult};
use std::collections::VecDeque;

use anydb_base::Tso;
use hio::{RemoteWake, rt::tuning::CoreState};
use hio_mesh::{
  CoreEndpoint, CoreWakeGate, MeshError, MeshSpscMatrix, MpscInbox, MpscPush, WakeMatrix,
};
use hio_trait::CoreId;
use ihash::{HashMap, HashMapExt};

use crate::Result;

/// Consumer class a watch was registered for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum WatchKind {
  /// `<prefix>_sys` control-plane metadata invalidation.
  SysMeta = 0,
  /// Valkey `BLPOP`/`BRPOP`/`BLMOVE` waiter.
  BlockingList = 1,
  /// Valkey `XREAD BLOCK` consumer.
  StreamRead = 2,
  /// Any other key or prefix observer.
  Generic = 3,
}

impl WatchKind {
  /// One-bit mask of this kind inside the per-core dedup word.
  #[inline]
  const fn bit(self) -> u8 {
    1 << self as u8
  }
}

/// Exact key or prefix watched by one subscriber.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WatchScope {
  /// One exact logical key.
  Key(Vec<u8>),
  /// Every logical key starting with the prefix.
  Prefix(Vec<u8>),
}

impl WatchScope {
  /// Watches one exact key.
  #[must_use]
  pub fn key(key: impl Into<Vec<u8>>) -> Self {
    Self::Key(key.into())
  }

  /// Watches every key under one prefix.
  #[must_use]
  pub fn prefix(prefix: impl Into<Vec<u8>>) -> Self {
    Self::Prefix(prefix.into())
  }

  /// Whether `key` falls inside this scope.
  #[must_use]
  pub fn matches(&self, key: &[u8]) -> bool {
    match self {
      Self::Key(exact) => exact.as_slice() == key,
      Self::Prefix(prefix) => key.starts_with(prefix),
    }
  }
}

/// One delivered change notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchEvent {
  /// Logical key that changed.
  pub key: Vec<u8>,
  /// Safe watermark when the change was published.
  pub resolved_ts: Tso,
  /// Consumer class of the matched subscription.
  pub kind: WatchKind,
}

/// Change submitted by an external producer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchSourceEvent {
  /// Logical key that changed.
  pub key: Vec<u8>,
  /// Safe watermark of the publishing batch.
  pub resolved_ts: Tso,
}

/// One registration handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WatchId(u64);

impl WatchId {
  /// Raw identifier.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0
  }
}

/// Outcome of publishing or pumping one change.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WatchReport {
  /// Subscriptions whose scope matched the key.
  pub matched_sub_cnt: usize,
  /// Distinct worker cores that received at least one event.
  pub queued_core_cnt: usize,
  /// Worker cores whose wake gate accepted the notification.
  pub woken_core_cnt: usize,
}

impl WatchReport {
  /// Folds another report into this one.
  fn merge(&mut self, other: Self) {
    self.matched_sub_cnt += other.matched_sub_cnt;
    self.queued_core_cnt += other.queued_core_cnt;
    self.woken_core_cnt += other.woken_core_cnt;
  }
}

/// One registered subscription.
#[derive(Debug)]
struct WatchSub {
  core: usize,
  scope: WatchScope,
  kind: WatchKind,
}

/// One event whose publication was only partially delivered.
#[derive(Debug)]
struct PendingPublish {
  key: Vec<u8>,
  resolved_ts: Tso,
  /// Targets whose push has not succeeded yet.
  target_li: Vec<(usize, WatchKind)>,
  /// Cores that received an event but whose wake has not succeeded yet.
  wake_li: Vec<usize>,
  matched_sub_cnt: usize,
  report_matched: bool,
}

impl PendingPublish {
  fn is_empty(&self) -> bool {
    self.target_li.is_empty() && self.wake_li.is_empty()
  }
}

/// Router and worker endpoints produced by [`ChangeWatcher::split`].
pub type WatchSplit<'a, W> = (WatchRouter<'a, W>, Vec<WatchWorker<'a, W>>);

/// Push side of a publication, abstracting the matrix and a split endpoint.
trait EventPush {
  fn push(&self, core: usize, event: WatchEvent) -> CoreResult<(), MeshError>;
}

/// Matrix-wide push from the origin core.
struct MatrixPush<'a> {
  mesh: &'a MeshSpscMatrix<WatchEvent>,
  origin: usize,
}

impl EventPush for MatrixPush<'_> {
  fn push(&self, core: usize, event: WatchEvent) -> CoreResult<(), MeshError> {
    self
      .mesh
      .try_push(self.origin, core, event)
      .map_err(|(_, error)| error)
  }
}

impl EventPush for CoreEndpoint<'_, WatchEvent> {
  fn push(&self, core: usize, event: WatchEvent) -> CoreResult<(), MeshError> {
    self.try_push(core, event).map_err(|(_, error)| error)
  }
}

/// Cross-core key and prefix change router.
pub struct ChangeWatcher<W: RemoteWake> {
  mesh: MeshSpscMatrix<WatchEvent>,
  wake: WakeMatrix<W>,
  intake: MpscInbox<WatchSourceEvent>,
  pending_li: VecDeque<PendingPublish>,
  exact_map: HashMap<Vec<u8>, Vec<usize>>,
  prefix_li: Vec<usize>,
  prefix_pos: HashMap<usize, usize>,
  sub_slot_li: Vec<Option<WatchSub>>,
  free_li: Vec<usize>,
  sub_index: HashMap<WatchId, usize>,
  next_id: u64,
  origin_core: usize,
  scratch_mask: Vec<u8>,
  scratch_target: Vec<(usize, WatchKind)>,
  scratch_wake_mask: Vec<u8>,
  scratch_pushed_mask: Vec<u8>,
  scratch_wake_li: Vec<usize>,
}

impl<W: RemoteWake> ChangeWatcher<W> {
  /// Builds a watcher with one wake handle per worker core.
  ///
  /// # Errors
  ///
  /// Rejects an empty core set, a zero ring capacity, an out-of-range
  /// `origin_core` or a wake matrix construction failure.
  pub fn new(origin_core: usize, wake_li: Vec<W>, ring_cap: usize) -> Result<Self> {
    let wake_state_li = wake_li
      .into_iter()
      .map(|remote| (remote, CoreState::new()))
      .collect();
    Self::new_with_state(origin_core, wake_state_li, ring_cap)
  }

  /// Builds a watcher whose gates drive the real executor core states.
  ///
  /// Pass each worker's `executor.core_state().clone()` so a producer-side
  /// notification and the executor park loop share one state machine. A gate
  /// built over a private state would never observe `CORE_SLEEPING` and would
  /// silently swallow every cross-core wake.
  ///
  /// # Errors
  ///
  /// Rejects an empty core set, a zero ring capacity or an out-of-range
  /// `origin_core`.
  pub fn new_with_state(
    origin_core: usize,
    wake_state_li: Vec<(W, CoreState)>,
    ring_cap: usize,
  ) -> Result<Self> {
    let core_cnt = wake_state_li.len();
    let mesh = MeshSpscMatrix::new(core_cnt, ring_cap)?;
    let wake = WakeMatrix::new_with_state(wake_state_li)?;
    if origin_core >= core_cnt {
      return Err(
        MeshError::InvalidCore {
          core: origin_core,
          core_cnt,
        }
        .into(),
      );
    }
    Ok(Self {
      mesh,
      wake,
      intake: MpscInbox::new(),
      pending_li: VecDeque::new(),
      exact_map: HashMap::new(),
      prefix_li: Vec::new(),
      prefix_pos: HashMap::new(),
      sub_slot_li: Vec::new(),
      free_li: Vec::new(),
      sub_index: HashMap::new(),
      next_id: 1,
      origin_core,
      scratch_mask: vec![0; core_cnt],
      scratch_target: Vec::new(),
      scratch_wake_mask: vec![0; core_cnt],
      scratch_pushed_mask: vec![0; core_cnt],
      scratch_wake_li: Vec::new(),
    })
  }

  /// Number of worker cores addressed by this watcher.
  #[inline]
  pub fn core_cnt(&self) -> usize {
    self.mesh.core_cnt()
  }

  /// Registers one scope on `core`.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn subscribe(&mut self, core: usize, scope: WatchScope, kind: WatchKind) -> Result<WatchId> {
    self.wake.gate(core)?;
    let id = WatchId(self.next_id);
    self.next_id = self.next_id.saturating_add(1);
    let slot = self.alloc_slot(WatchSub {
      core,
      scope: scope.clone(),
      kind,
    });
    match scope {
      WatchScope::Key(key) => self.exact_map.entry(key).or_default().push(slot),
      WatchScope::Prefix(_) => {
        self.prefix_pos.insert(slot, self.prefix_li.len());
        self.prefix_li.push(slot);
      }
    }
    self.sub_index.insert(id, slot);
    Ok(id)
  }

  /// Registers `<prefix>_sys` metadata invalidation on `core`.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn watch_sys_meta(
    &mut self,
    core: usize,
    meta_prefix: impl Into<Vec<u8>>,
  ) -> Result<WatchId> {
    self.subscribe(
      core,
      WatchScope::prefix(meta_prefix.into()),
      WatchKind::SysMeta,
    )
  }

  /// Registers a Valkey blocking-list wakeup on `core`.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn watch_blocking_list(&mut self, core: usize, key: impl Into<Vec<u8>>) -> Result<WatchId> {
    self.subscribe(core, WatchScope::key(key.into()), WatchKind::BlockingList)
  }

  /// Registers a Valkey stream blocking read on `core`.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn watch_stream(&mut self, core: usize, key: impl Into<Vec<u8>>) -> Result<WatchId> {
    self.subscribe(core, WatchScope::key(key.into()), WatchKind::StreamRead)
  }

  /// Removes one registration in O(1).
  pub fn unsubscribe(&mut self, id: WatchId) -> bool {
    let Some(slot) = self.sub_index.remove(&id) else {
      return false;
    };
    let Some(sub) = self.sub_slot_li.get_mut(slot).and_then(Option::take) else {
      return false;
    };
    match sub.scope {
      WatchScope::Key(key) => {
        if let Some(slot_li) = self.exact_map.get_mut(&key) {
          slot_li.retain(|one| *one != slot);
          if slot_li.is_empty() {
            self.exact_map.remove(&key);
          }
        }
      }
      WatchScope::Prefix(_) => {
        if let Some(pos) = self.prefix_pos.remove(&slot) {
          let last = self.prefix_li.swap_remove(pos);
          if pos < self.prefix_li.len() {
            self.prefix_pos.insert(last, pos);
          }
        }
      }
    }
    self.free_li.push(slot);
    true
  }

  /// Pushes one change into the external-producer inbox.
  pub fn submit(&self, key: impl Into<Vec<u8>>, resolved_ts: Tso) {
    self.intake.push(WatchSourceEvent {
      key: key.into(),
      resolved_ts,
    });
  }

  /// Creates a producer handle for another core or thread.
  #[inline]
  pub fn producer(&self) -> MpscPush<'_, WatchSourceEvent> {
    self.intake.producer()
  }

  /// Publishes up to `max` submitted changes.
  ///
  /// A partially delivered event keeps its unfinished targets and unwoken cores
  /// and is retried before the intake queue, so a full ring on one worker never
  /// loses the wake of a worker that already accepted the event.
  ///
  /// # Errors
  ///
  /// Forwards a full mesh ring or a failed core wake, after waking every core
  /// that did accept the event in this call.
  pub fn pump(&mut self, max: usize) -> Result<WatchReport> {
    let mut report = WatchReport::default();
    let mut done = 0_usize;
    while done < max {
      if !self.pending_li.is_empty() {
        let (one, error) = self.retry_pending();
        report.merge(one);
        done += 1;
        if let Some(error) = error {
          return Err(error.into());
        }
        continue;
      }
      let Some(event) = self.intake.try_pop() else {
        break;
      };
      let (one, error) = self.publish_event(&event.key, event.resolved_ts);
      report.merge(one);
      done += 1;
      if let Some(error) = error {
        return Err(error.into());
      }
    }
    Ok(report)
  }

  /// Publishes one key change to every matching subscription.
  ///
  /// # Errors
  ///
  /// Returns the mesh failure when a destination ring is full or a wake cannot
  /// be delivered. Changes already queued stay queued and are retried by
  /// [`Self::pump`].
  pub fn publish(&mut self, key: &[u8], resolved_ts: Tso) -> Result<WatchReport> {
    let (report, error) = self.publish_event(key, resolved_ts);
    match error {
      Some(error) => Err(error.into()),
      None => Ok(report),
    }
  }

  /// Builds and delivers one event, retaining a partial delivery for retry.
  fn publish_event(&mut self, key: &[u8], resolved_ts: Tso) -> (WatchReport, Option<MeshError>) {
    let matched_sub_cnt = collect_targets(
      &self.exact_map,
      &self.prefix_li,
      &self.sub_slot_li,
      key,
      &mut self.scratch_mask,
      &mut self.scratch_target,
    );
    self.scratch_wake_li.clear();
    self.scratch_wake_mask.fill(0);
    self.scratch_pushed_mask.fill(0);
    let push = MatrixPush {
      mesh: &self.mesh,
      origin: self.origin_core,
    };
    let (queued_core_cnt, woken_core_cnt, error) = deliver(
      &push,
      &self.wake,
      &mut DeliverScratch {
        target_li: &mut self.scratch_target,
        wake_li: &mut self.scratch_wake_li,
        wake_mask: &mut self.scratch_wake_mask,
        pushed_mask: &mut self.scratch_pushed_mask,
      },
      key,
      resolved_ts,
    );
    let report = WatchReport {
      matched_sub_cnt,
      queued_core_cnt,
      woken_core_cnt,
    };
    if error.is_some() {
      let pending = PendingPublish {
        key: key.to_vec(),
        resolved_ts,
        target_li: mem::take(&mut self.scratch_target),
        wake_li: mem::take(&mut self.scratch_wake_li),
        matched_sub_cnt,
        report_matched: false,
      };
      if !pending.is_empty() {
        self.pending_li.push_back(pending);
      }
    }
    (report, error)
  }

  /// Retries the front pending event without re-pushing finished targets.
  fn retry_pending(&mut self) -> (WatchReport, Option<MeshError>) {
    self.scratch_wake_mask.fill(0);
    self.scratch_pushed_mask.fill(0);
    let (report, error) = {
      let front = self
        .pending_li
        .front_mut()
        .expect("pending queue checked non-empty");
      let push = MatrixPush {
        mesh: &self.mesh,
        origin: self.origin_core,
      };
      let (queued_core_cnt, woken_core_cnt, error) = deliver(
        &push,
        &self.wake,
        &mut DeliverScratch {
          target_li: &mut front.target_li,
          wake_li: &mut front.wake_li,
          wake_mask: &mut self.scratch_wake_mask,
          pushed_mask: &mut self.scratch_pushed_mask,
        },
        &front.key,
        front.resolved_ts,
      );
      let matched_sub_cnt = if front.report_matched {
        front.report_matched = false;
        front.matched_sub_cnt
      } else {
        0
      };
      (
        WatchReport {
          matched_sub_cnt,
          queued_core_cnt,
          woken_core_cnt,
        },
        error,
      )
    };
    if self
      .pending_li
      .front()
      .is_some_and(PendingPublish::is_empty)
    {
      self.pending_li.pop_front();
    }
    (report, error)
  }

  /// Drains up to `max` events delivered to `core` in O(1).
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn drain(&self, core: usize, out_li: &mut Vec<WatchEvent>, max: usize) -> Result<usize> {
    Ok(self.mesh.pop_batch(self.origin_core, core, out_li, max)?)
  }

  /// Whether `core` has a queued event.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn has_pending(&self, core: usize) -> Result<bool> {
    Ok(self.mesh.has_pending(core)?)
  }

  /// Raw wake state of `core`, used when deciding whether to park.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn wake_state(&self, core: usize) -> Result<u8> {
    Ok(self.wake.state(core)?)
  }

  /// Arms `core` for sleep and rechecks its queue under the wake barrier.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn prepare_sleep(&self, core: usize, has_pending: impl FnOnce() -> bool) -> Result<bool> {
    Ok(self.wake.prepare_sleep(core, has_pending)?)
  }

  /// Restores the running state after a parked core wakes.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn finish_sleep(&self, core: usize) -> Result<()> {
    Ok(self.wake.finish_sleep(core)?)
  }

  /// Splits the routing mesh into one `Send` endpoint per worker core.
  ///
  /// The returned router owns the origin endpoint and the zero-allocation
  /// publication scratch state; each worker receives its own receive endpoint
  /// and the real executor wake gate, so a worker thread can drain, park and
  /// wake without touching the router's `!Sync` state.
  ///
  /// # Errors
  ///
  /// Rejects a core whose wake gate cannot be resolved.
  pub fn split(&mut self) -> Result<WatchSplit<'_, W>> {
    let origin = self.origin_core;
    let Self {
      mesh,
      wake,
      exact_map,
      prefix_li,
      sub_slot_li,
      scratch_mask,
      scratch_target,
      scratch_wake_mask,
      scratch_pushed_mask,
      scratch_wake_li,
      ..
    } = self;
    let mut endpoint_li = mesh.split();
    let mut origin_endpoint = None;
    let mut worker_li = Vec::with_capacity(endpoint_li.len().saturating_sub(1));
    for endpoint in endpoint_li.drain(..) {
      let core = endpoint.core();
      if core == origin {
        origin_endpoint = Some(endpoint);
      } else {
        let gate = wake.gate(core)?;
        worker_li.push(WatchWorker {
          core,
          origin_core: origin,
          endpoint,
          gate,
        });
      }
    }
    let router = WatchRouter {
      core: origin,
      endpoint: origin_endpoint.expect("the origin core always owns an endpoint"),
      wake: &*wake,
      exact_map: &*exact_map,
      prefix_li: &*prefix_li,
      sub_slot_li: &*sub_slot_li,
      scratch_mask,
      scratch_target,
      scratch_wake_mask,
      scratch_pushed_mask,
      scratch_wake_li,
    };
    Ok((router, worker_li))
  }

  /// Allocates one subscription slot, reusing a freed index.
  fn alloc_slot(&mut self, sub: WatchSub) -> usize {
    match self.free_li.pop() {
      Some(slot) => {
        self.sub_slot_li[slot] = Some(sub);
        slot
      }
      None => {
        self.sub_slot_li.push(Some(sub));
        self.sub_slot_li.len() - 1
      }
    }
  }
}

/// Origin-core publication handle produced by [`ChangeWatcher::split`].
pub struct WatchRouter<'a, W: RemoteWake> {
  core: usize,
  endpoint: CoreEndpoint<'a, WatchEvent>,
  wake: &'a WakeMatrix<W>,
  exact_map: &'a HashMap<Vec<u8>, Vec<usize>>,
  prefix_li: &'a Vec<usize>,
  sub_slot_li: &'a Vec<Option<WatchSub>>,
  scratch_mask: &'a mut Vec<u8>,
  scratch_target: &'a mut Vec<(usize, WatchKind)>,
  scratch_wake_mask: &'a mut Vec<u8>,
  scratch_pushed_mask: &'a mut Vec<u8>,
  scratch_wake_li: &'a mut Vec<usize>,
}

impl<W: RemoteWake> WatchRouter<'_, W> {
  /// Origin core index.
  #[inline]
  pub const fn core(&self) -> usize {
    self.core
  }

  /// Publishes one key change from the origin core.
  ///
  /// # Errors
  ///
  /// Returns the first queue or wake failure; already queued events remain.
  pub fn publish(&mut self, key: &[u8], resolved_ts: Tso) -> Result<WatchReport> {
    let matched_sub_cnt = collect_targets(
      self.exact_map,
      self.prefix_li,
      self.sub_slot_li,
      key,
      self.scratch_mask,
      self.scratch_target,
    );
    self.scratch_wake_li.clear();
    self.scratch_wake_mask.fill(0);
    self.scratch_pushed_mask.fill(0);
    let (queued_core_cnt, woken_core_cnt, error) = deliver(
      &self.endpoint,
      self.wake,
      &mut DeliverScratch {
        target_li: self.scratch_target,
        wake_li: self.scratch_wake_li,
        wake_mask: self.scratch_wake_mask,
        pushed_mask: self.scratch_pushed_mask,
      },
      key,
      resolved_ts,
    );
    if let Some(error) = error {
      return Err(error.into());
    }
    Ok(WatchReport {
      matched_sub_cnt,
      queued_core_cnt,
      woken_core_cnt,
    })
  }

  /// Drains events delivered to the origin core.
  ///
  /// # Errors
  ///
  /// Forwards the mesh range failure.
  pub fn drain(&self, out_li: &mut Vec<WatchEvent>, max: usize) -> Result<usize> {
    Ok(self.endpoint.drain(out_li, max)?)
  }
}

/// One worker-core receive endpoint produced by [`ChangeWatcher::split`].
pub struct WatchWorker<'a, W: RemoteWake> {
  core: usize,
  origin_core: usize,
  endpoint: CoreEndpoint<'a, WatchEvent>,
  gate: &'a CoreWakeGate<W>,
}

impl<W: RemoteWake> WatchWorker<'_, W> {
  /// Worker core index.
  #[inline]
  pub const fn core(&self) -> usize {
    self.core
  }

  /// Drains up to `max` events delivered to this core in O(1).
  ///
  /// # Errors
  ///
  /// Forwards the mesh range failure.
  pub fn drain(&self, out_li: &mut Vec<WatchEvent>, max: usize) -> Result<usize> {
    Ok(self.endpoint.pop_batch(self.origin_core, out_li, max)?)
  }

  /// Whether this core has a queued event.
  ///
  /// # Errors
  ///
  /// Forwards the mesh range failure.
  pub fn has_pending(&self) -> Result<bool> {
    Ok(self.endpoint.has_pending()?)
  }

  /// Raw wake state of this core.
  #[inline]
  pub fn wake_state(&self) -> u8 {
    self.gate.state()
  }

  /// Arms this core for sleep and rechecks its queue under the wake barrier.
  #[inline]
  pub fn prepare_sleep(&self) -> bool {
    self
      .gate
      .prepare_sleep(|| self.endpoint.has_pending().unwrap_or(true))
  }

  /// Restores the running state after this core wakes.
  #[inline]
  pub fn finish_sleep(&self) {
    self.gate.finish_sleep();
  }
}

/// Builds the deduplicated `(core, kind)` target list and returns the match count.
fn collect_targets(
  exact_map: &HashMap<Vec<u8>, Vec<usize>>,
  prefix_li: &[usize],
  sub_slot_li: &[Option<WatchSub>],
  key: &[u8],
  mask: &mut [u8],
  out: &mut Vec<(usize, WatchKind)>,
) -> usize {
  mask.fill(0);
  out.clear();
  let mut matched = 0_usize;
  if let Some(slot_li) = exact_map.get(key) {
    for &slot in slot_li {
      if let Some(sub) = sub_slot_li.get(slot).and_then(Option::as_ref) {
        matched += 1;
        push_target(sub, mask, out);
      }
    }
  }
  for &slot in prefix_li {
    if let Some(sub) = sub_slot_li.get(slot).and_then(Option::as_ref)
      && sub.scope.matches(key)
    {
      matched += 1;
      push_target(sub, mask, out);
    }
  }
  matched
}

/// Adds one subscription target once per `(core, kind)`.
fn push_target(sub: &WatchSub, mask: &mut [u8], out: &mut Vec<(usize, WatchKind)>) {
  let Some(bits) = mask.get_mut(sub.core) else {
    return;
  };
  let bit = sub.kind.bit();
  if *bits & bit == 0 {
    *bits |= bit;
    out.push((sub.core, sub.kind));
  }
}

/// Mutable scratch state reused by one publication.
struct DeliverScratch<'a> {
  target_li: &'a mut Vec<(usize, WatchKind)>,
  wake_li: &'a mut Vec<usize>,
  wake_mask: &'a mut [u8],
  pushed_mask: &'a mut [u8],
}

/// Pushes every target and wakes every core that accepted one.
fn deliver<P: EventPush, W: RemoteWake>(
  push: &P,
  wake: &WakeMatrix<W>,
  scratch: &mut DeliverScratch<'_>,
  key: &[u8],
  resolved_ts: Tso,
) -> (usize, usize, Option<MeshError>) {
  for &core in scratch.wake_li.iter() {
    if let Some(slot) = scratch.wake_mask.get_mut(core) {
      *slot = 1;
    }
  }
  let mut first_error = None;
  let mut remaining_li = Vec::new();
  for (core, kind) in scratch.target_li.drain(..) {
    let event = WatchEvent {
      key: key.to_vec(),
      resolved_ts,
      kind,
    };
    match push.push(core, event) {
      Ok(()) => {
        if let Some(slot) = scratch.pushed_mask.get_mut(core) {
          *slot = 1;
        }
        if let Some(slot) = scratch.wake_mask.get_mut(core)
          && *slot == 0
        {
          *slot = 1;
          scratch.wake_li.push(core);
        }
      }
      Err(error) => {
        remaining_li.push((core, kind));
        first_error.get_or_insert(error);
      }
    }
  }
  *scratch.target_li = remaining_li;
  let queued_core_cnt = scratch
    .pushed_mask
    .iter()
    .filter(|mask| **mask != 0)
    .count();
  let mut wake_remain_li = Vec::new();
  let mut woken_core_cnt = 0_usize;
  for &core in scratch.wake_li.iter() {
    let notified = match wake.gate(core) {
      Ok(gate) => {
        let core_id = u16::try_from(core).map_or(CoreId(u16::MAX), CoreId);
        gate.notify_from(core_id).map_err(MeshError::WakeFailed)
      }
      Err(error) => Err(error),
    };
    match notified {
      Ok(()) => woken_core_cnt += 1,
      Err(error) => {
        wake_remain_li.push(core);
        first_error.get_or_insert(error);
      }
    }
  }
  *scratch.wake_li = wake_remain_li;
  (queued_core_cnt, woken_core_cnt, first_error)
}

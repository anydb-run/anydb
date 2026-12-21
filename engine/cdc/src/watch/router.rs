//! Router and worker endpoints of the cross-core watch subsystem.

use core::{marker::PhantomData, mem};

use anydb_base::{OrgId, Tso};
use hio::{
  chan::{TrySendErr, mpmc},
  rt::tuning::CoreState,
};
use hio_mesh::{InboxTx, MeshError, WakeMatrix};
use hio_trait::RemoteWake;

use super::{
  DEFAULT_PENDING_CAP, InvalidationKey, WatchEvent, WatchId, WatchKind, WatchPayload, WatchReport,
  WatchRx, WatchScope, WatchSourceEvent, WatchSplit, WatchTx, WatchWorker,
  deliver::{DeliverScratch, collect_sys_target_li, collect_target_li, deliver, source_core},
  state::{DirtyMeta, PendingPublish, WatchState},
};
use crate::Result;

/// One retry pass result: report, first failure and whether the front finished.
type RetryStep = (WatchReport, Option<MeshError>, bool);

/// Cross-core key and prefix change watcher before it is split.
pub struct ChangeWatcher<W: RemoteWake> {
  wake: WakeMatrix<W>,
  origin_core: usize,
  ring_cap: usize,
  core_cnt: usize,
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
    if ring_cap == 0 {
      return Err(MeshError::ZeroRingCap.into());
    }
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
      wake,
      origin_core,
      ring_cap,
      core_cnt,
    })
  }

  /// Number of worker cores addressed by this watcher.
  #[inline]
  pub const fn core_cnt(&self) -> usize {
    self.core_cnt
  }

  /// Splits the watcher into one owned router and one owned endpoint per worker.
  ///
  /// Every endpoint owns a bounded ring, so a topology launcher can move one
  /// endpoint to each pinned core before it starts running. The origin core
  /// keeps its own receive ring on the router.
  ///
  /// # Errors
  ///
  /// Rejects a watcher whose origin ring cannot be created.
  pub fn split(self) -> Result<WatchSplit<W>> {
    let Self {
      wake,
      origin_core,
      ring_cap,
      core_cnt,
    } = self;
    // Each worker owns its receive ring so the topology launcher can move the
    // endpoint to a pinned core before the router starts. The shared
    // multi-consumer flavor keeps the router as the only producer while
    // allowing several coroutines on one core to wait on the same endpoint.
    let mut tx_li: Vec<WatchTx> = Vec::with_capacity(core_cnt);
    let mut worker_li = Vec::with_capacity(core_cnt.saturating_sub(1));
    let mut origin_rx: Option<WatchRx> = None;
    for core in 0..core_cnt {
      let (tx, rx) = mpmc::bounded_async::<WatchEvent>(ring_cap);
      tx_li.push(tx);
      if core == origin_core {
        origin_rx = Some(rx);
      } else {
        worker_li.push(WatchWorker {
          core,
          origin_core,
          rx,
          _no_sync: PhantomData,
        });
      }
    }
    let Some(origin_rx) = origin_rx else {
      return Err(
        MeshError::InvalidCore {
          core: origin_core,
          core_cnt,
        }
        .into(),
      );
    };
    Ok((
      WatchRouter {
        core: origin_core,
        tx_li,
        origin_rx,
        wake,
        state: WatchState::new(core_cnt),
      },
      worker_li,
    ))
  }
}

/// Origin-core publication handle produced by [`ChangeWatcher::split`].
pub struct WatchRouter<W: RemoteWake> {
  core: usize,
  tx_li: Vec<WatchTx>,
  origin_rx: WatchRx,
  wake: WakeMatrix<W>,
  state: WatchState,
}

impl<W: RemoteWake> WatchRouter<W> {
  /// Origin core index.
  #[inline]
  pub const fn core(&self) -> usize {
    self.core
  }

  /// Registers one scope on `core`.
  ///
  /// # Errors
  ///
  /// Rejects a core outside the configured matrix.
  pub fn subscribe(&mut self, core: usize, scope: WatchScope, kind: WatchKind) -> Result<WatchId> {
    self.wake.gate(core)?;
    Ok(self.state.subscribe(core, scope, kind))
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
    self.state.unsubscribe(id)
  }

  /// Enables per-organization delivery filtering for metadata invalidations.
  pub fn enable_org_routing(&mut self) {
    self.state.org_routing = true;
  }

  /// Updates one worker core's cached-org interest bitmap.
  pub fn set_org_interest(&mut self, core: usize, org_id: OrgId, active: bool) {
    if core < self.tx_li.len() {
      self.state.set_org_interest(core, org_id, active);
    }
  }

  /// Pushes one change into the external-producer inbox.
  pub fn submit(&self, key: impl Into<Vec<u8>>, resolved_ts: Tso) {
    // The receive half lives in the same state, so it cannot be dropped first.
    let _ = self.state.intake_tx.send(WatchSourceEvent {
      key: key.into(),
      resolved_ts,
    });
  }

  /// Creates an owned producer handle for another core or thread.
  #[inline]
  pub fn producer(&self) -> InboxTx<WatchSourceEvent> {
    self.state.intake_tx.clone()
  }

  /// Publishes one key change to every matching subscription.
  ///
  /// Pending publications are retried first, so a new event can never overtake
  /// one that is still waiting for a full destination ring.
  ///
  /// # Errors
  ///
  /// Returns the first mesh failure when a destination ring stays full or a
  /// wake cannot be delivered. Changes already queued stay queued and are
  /// retried by [`Self::pump`].
  pub fn publish(&mut self, key: &[u8], resolved_ts: Tso) -> Result<WatchReport> {
    let matched = {
      let state = &mut self.state;
      collect_target_li(
        &state.exact_map,
        &state.prefix_li,
        &state.sub_slot_li,
        key,
        &mut state.scratch_mask,
        &mut state.scratch_target,
      )
    };
    if matched == 0 {
      // No subscriber owns this key, so no payload buffer has to be built.
      return self.finish_publish(None, resolved_ts, matched);
    }
    self.finish_publish(Some(WatchPayload::Key(key.to_vec())), resolved_ts, matched)
  }

  /// Publishes one control-plane metadata invalidation to every `SysMeta` core.
  ///
  /// The payload is copied by value, so no key buffer is cloned per core. A
  /// destination ring that is momentarily full keeps an ordered, bounded dirty
  /// mark instead of blocking the healthy cores; the mark coalesces per
  /// database bucket once it reaches its cap and is delivered as soon as that
  /// ring recovers. A metadata invalidation never enters the key retry queue,
  /// so a key backlog cannot delay or reorder a control-plane refresh.
  ///
  /// # Errors
  ///
  /// Returns a wake failure or a saturated revocation queue. Retry before advancing.
  pub fn publish_invalidation(
    &mut self,
    key: InvalidationKey,
    resolved_ts: Tso,
  ) -> Result<WatchReport> {
    let mut filter_mask: Option<Vec<u64>> = None;
    let mut filter_empty = false;
    if self.state.org_routing
      && let Some(org_id) = key.routing_org_id()
    {
      match self.state.org_interest.get(&org_id) {
        Some(mask) => filter_mask = Some(mask.clone()),
        None => filter_empty = true,
      }
    }
    let allowed_mask = if filter_empty {
      Some(&[][..])
    } else {
      filter_mask.as_deref()
    };
    let matched = {
      let state = &mut self.state;
      collect_sys_target_li(
        &state.sub_slot_li,
        &state.sys_meta_li,
        allowed_mask,
        &mut state.scratch_mask,
        &mut state.scratch_target,
      )
    };
    let mut report = WatchReport::default();
    let error = self.flush_sys_dirty(&mut report);
    if matched > 0 {
      if key.is_org_revoked()
        && let Some(&(core, _)) = self.state.scratch_target.iter().find(|(core, _)| {
          self.state.sys_meta_dirty[*core]
            .as_ref()
            .is_some_and(|dirty| dirty.full_for(key))
        })
      {
        return Err(MeshError::QueueFull { core }.into());
      }
      let payload = WatchPayload::Invalidation(key);
      let (one, _) = self.dispatch_scratch(&payload, resolved_ts, matched);
      report.merge(one);
    }
    match error {
      Some(err) => Err(err.into()),
      None => Ok(report),
    }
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
    let mut error = None;
    if let Some(err) = self.flush_sys_dirty(&mut report) {
      error.get_or_insert(err);
    }
    let mut done = 0_usize;
    while done < max {
      if !self.state.pending_li.is_empty() {
        let Some((one, one_error, finished)) = self.retry_front() else {
          break;
        };
        report.merge(one);
        if let Some(err) = one_error {
          error.get_or_insert(err);
        }
        if !finished {
          break;
        }
        self.state.pending_li.pop_front();
        done += 1;
        continue;
      }
      let Some(event) = self.state.intake_rx.try_pop() else {
        break;
      };
      let matched = {
        let state = &mut self.state;
        collect_target_li(
          &state.exact_map,
          &state.prefix_li,
          &state.sub_slot_li,
          &event.key,
          &mut state.scratch_mask,
          &mut state.scratch_target,
        )
      };
      let payload = WatchPayload::Key(event.key);
      let (one, one_error) = self.dispatch_scratch(&payload, event.resolved_ts, matched);
      report.merge(one);
      if let Some(err) = one_error {
        error.get_or_insert(err);
      }
      if !self.state.scratch_target.is_empty() || !self.state.scratch_wake_li.is_empty() {
        self.store_pending(payload, event.resolved_ts, matched, false, &mut error);
      }
      done += 1;
    }
    match error {
      Some(err) => Err(err.into()),
      None => Ok(report),
    }
  }

  /// Drains events delivered to the origin core in O(1).
  pub fn drain(&self, out_li: &mut Vec<WatchEvent>, max: usize) -> usize {
    self.origin_rx.try_recv_batch(out_li, max)
  }

  /// Whether the router still owes an event, a retry or a dirty flush.
  pub fn has_pending(&self) -> bool {
    if !self.origin_rx.is_empty() {
      return true;
    }
    let dirty = self.state.sys_meta_dirty.iter().any(Option::is_some);
    !self.state.pending_li.is_empty() || dirty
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

  fn finish_publish(
    &mut self,
    payload: Option<WatchPayload>,
    resolved_ts: Tso,
    matched: usize,
  ) -> Result<WatchReport> {
    let mut report = WatchReport::default();
    let mut error = None;
    self.retry_pending(&mut report, &mut error);
    if let Some(err) = self.flush_sys_dirty(&mut report) {
      error.get_or_insert(err);
    }
    let Some(payload) = payload else {
      return match error {
        Some(err) => Err(err.into()),
        None => Ok(report),
      };
    };
    if !self.state.pending_li.is_empty() {
      self.store_pending(payload, resolved_ts, matched, true, &mut error);
      return match error {
        Some(err) => Err(err.into()),
        None => Ok(report),
      };
    }
    let (one, direct_error) = self.dispatch_scratch(&payload, resolved_ts, matched);
    report.merge(one);
    if let Some(err) = direct_error {
      error.get_or_insert(err);
    }
    if !self.state.scratch_target.is_empty() || !self.state.scratch_wake_li.is_empty() {
      self.store_pending(payload, resolved_ts, matched, false, &mut error);
    }
    match error {
      Some(err) => Err(err.into()),
      None => Ok(report),
    }
  }

  /// Pushes one prepared event and leaves any unfinished target for a retry.
  fn dispatch_scratch(
    &mut self,
    payload: &WatchPayload,
    resolved_ts: Tso,
    matched: usize,
  ) -> (WatchReport, Option<MeshError>) {
    let Self {
      core,
      tx_li,
      wake,
      state,
      ..
    } = self;
    state.scratch_wake_li.clear();
    state.scratch_wake_mask.fill(0);
    state.scratch_pushed_mask.fill(0);
    defer_dirty_invalidation(
      payload,
      resolved_ts,
      &mut state.scratch_target,
      &mut state.sys_meta_dirty,
    );
    let (queued_core_cnt, woken_core_cnt, error) = deliver(
      tx_li,
      wake,
      &mut DeliverScratch {
        target_li: &mut state.scratch_target,
        wake_li: &mut state.scratch_wake_li,
        wake_mask: &mut state.scratch_wake_mask,
        pushed_mask: &mut state.scratch_pushed_mask,
        remain_target: &mut state.scratch_remain_target,
        remain_wake: &mut state.scratch_remain_wake,
      },
      *core,
      payload,
      resolved_ts,
    );
    if let WatchPayload::Invalidation(key) = payload {
      // A failed push and a queued event whose wake failed both defer the same
      // concrete key, so the metadata path never shares the key queue.
      for (target_core, _) in state.scratch_target.drain(..) {
        merge_dirty(&mut state.sys_meta_dirty, target_core, *key, resolved_ts);
      }
      for target_core in state.scratch_wake_li.drain(..) {
        merge_dirty(&mut state.sys_meta_dirty, target_core, *key, resolved_ts);
      }
      return (
        WatchReport {
          matched_sub_cnt: matched,
          queued_core_cnt,
          woken_core_cnt,
        },
        None,
      );
    }
    let error = if state.scratch_target.is_empty() && state.scratch_wake_li.is_empty() {
      None
    } else {
      error
    };
    (
      WatchReport {
        matched_sub_cnt: matched,
        queued_core_cnt,
        woken_core_cnt,
      },
      error,
    )
  }

  /// Retries the queue front until it is delivered or stops making progress.
  fn retry_pending(&mut self, report: &mut WatchReport, error: &mut Option<MeshError>) {
    while !self.state.pending_li.is_empty() {
      let Some((one, one_error, done)) = self.retry_front() else {
        break;
      };
      report.merge(one);
      if let Some(err) = one_error {
        error.get_or_insert(err);
      }
      if done {
        self.state.pending_li.pop_front();
      } else {
        break;
      }
    }
  }

  /// Retries one pending event without re-pushing finished targets.
  fn retry_front(&mut self) -> Option<RetryStep> {
    let Self {
      core,
      tx_li,
      wake,
      state,
      ..
    } = self;
    let front = state.pending_li.front_mut()?;
    state.scratch_wake_mask.fill(0);
    state.scratch_pushed_mask.fill(0);
    let resolved_ts = front.resolved_ts;
    defer_dirty_invalidation(
      &front.payload,
      resolved_ts,
      &mut front.target_li,
      &mut state.sys_meta_dirty,
    );
    let (queued_core_cnt, woken_core_cnt, error) = deliver(
      tx_li,
      wake,
      &mut DeliverScratch {
        target_li: &mut front.target_li,
        wake_li: &mut front.wake_li,
        wake_mask: &mut state.scratch_wake_mask,
        pushed_mask: &mut state.scratch_pushed_mask,
        remain_target: &mut state.scratch_remain_target,
        remain_wake: &mut state.scratch_remain_wake,
      },
      *core,
      &front.payload,
      resolved_ts,
    );
    if let WatchPayload::Invalidation(key) = &front.payload {
      for (target_core, _) in front.target_li.drain(..) {
        merge_dirty(&mut state.sys_meta_dirty, target_core, *key, resolved_ts);
      }
      for target_core in front.wake_li.drain(..) {
        merge_dirty(&mut state.sys_meta_dirty, target_core, *key, resolved_ts);
      }
    }
    let matched_sub_cnt = if front.report_matched {
      front.report_matched = false;
      front.matched_sub_cnt
    } else {
      0
    };
    let done = front.is_empty();
    let error = if done { None } else { error };
    Some((
      WatchReport {
        matched_sub_cnt,
        queued_core_cnt,
        woken_core_cnt,
      },
      error,
      done,
    ))
  }

  /// Emits every deferred invalidation of each recovered slow core.
  ///
  /// Each concrete key is delivered in the order it was deferred, so a slow
  /// ring never loses the identity of a changed table and never evicts an
  /// unrelated database. A full ring keeps its remaining keys for the next
  /// pump.
  fn flush_sys_dirty(&mut self, report: &mut WatchReport) -> Option<MeshError> {
    let Self {
      core,
      tx_li,
      wake,
      state,
      ..
    } = self;
    let mut first_error = None;
    for target_core in 0..state.sys_meta_dirty.len() {
      let Some(dirty) = state.sys_meta_dirty[target_core].as_mut() else {
        continue;
      };
      let mut pushed_cnt = 0_usize;
      let mut dead = false;
      while let Some(&(key, resolved_ts)) = dirty.entry_li.front() {
        let event = WatchEvent {
          payload: WatchPayload::Invalidation(key),
          resolved_ts,
          kind: WatchKind::SysMeta,
        };
        let pushed = match tx_li.get(target_core) {
          Some(tx) => match tx.try_send(event) {
            Ok(()) => Ok(()),
            Err(TrySendErr::Full(_)) => Err(MeshError::QueueFull { core: target_core }),
            Err(TrySendErr::Closed(_)) => Err(MeshError::ChannelClosed),
          },
          None => Err(MeshError::InvalidCore {
            core: target_core,
            core_cnt: tx_li.len(),
          }),
        };
        match pushed {
          Ok(()) => {
            // Popping the delivered front keeps the flush linear in the number
            // of queued keys instead of shifting the whole mark per event.
            dirty.entry_li.pop_front();
            pushed_cnt += 1;
            report.queued_core_cnt += 1;
          }
          // A full ring keeps its remaining keys and is retried by the next pump.
          Err(MeshError::QueueFull { .. }) => break,
          // A closed ring can never recover, so the mark is retired instead of
          // pinning every later flush behind a dead worker.
          Err(err) => {
            dead = true;
            first_error.get_or_insert(err);
            break;
          }
        }
      }
      if pushed_cnt > 0 {
        let notified = match wake.gate(target_core) {
          Ok(gate) => gate
            .notify_from(source_core(*core))
            .map_err(MeshError::WakeFailed),
          Err(err) => Err(err),
        };
        match notified {
          Ok(()) => report.woken_core_cnt += 1,
          // The events are already queued; the remaining keys stay deferred and
          // the next pump retries the wake.
          Err(err) => {
            first_error.get_or_insert(err);
          }
        }
      }
      if dead || dirty.entry_li.is_empty() {
        state.sys_meta_dirty[target_core] = None;
      }
    }
    first_error
  }

  /// Moves the prepared scratch target list into the bounded retry queue.
  fn store_pending(
    &mut self,
    payload: WatchPayload,
    resolved_ts: Tso,
    matched: usize,
    report_matched: bool,
    error: &mut Option<MeshError>,
  ) {
    let core = self.core;
    let state = &mut self.state;
    if let WatchPayload::Invalidation(key) = &payload {
      for (target_core, _) in state.scratch_target.drain(..) {
        merge_dirty(&mut state.sys_meta_dirty, target_core, *key, resolved_ts);
      }
      for target_core in state.scratch_wake_li.drain(..) {
        merge_dirty(&mut state.sys_meta_dirty, target_core, *key, resolved_ts);
      }
      return;
    }
    if state.pending_li.len() >= DEFAULT_PENDING_CAP {
      let rejected = match state.scratch_target.first() {
        Some((target_core, _)) => *target_core,
        None => match state.scratch_wake_li.first() {
          Some(target_core) => *target_core,
          None => core,
        },
      };
      error.get_or_insert(MeshError::QueueFull { core: rejected });
      return;
    }
    let target_li = mem::replace(
      &mut state.scratch_target,
      mem::take(&mut state.scratch_remain_target),
    );
    let wake_li = mem::replace(
      &mut state.scratch_wake_li,
      mem::take(&mut state.scratch_remain_wake),
    );
    state.pending_li.push_back(PendingPublish {
      payload,
      resolved_ts,
      target_li,
      wake_li,
      matched_sub_cnt: matched,
      report_matched,
    });
  }
}

/// Defers an invalidation for every core that still owes earlier keys.
///
/// A slow core holds an ordered `sys_meta_dirty` mark until its ring recovers.
/// Sending a newer key ahead of that mark would let the worker observe the newer
/// key before the older one, so the key is folded into the mark instead.
fn defer_dirty_invalidation(
  payload: &WatchPayload,
  resolved_ts: Tso,
  target_li: &mut Vec<(usize, WatchKind)>,
  dirty_li: &mut [Option<DirtyMeta>],
) {
  let Some(key) = payload.invalidation() else {
    return;
  };
  target_li.retain(|(target_core, _)| {
    if dirty_li.get(*target_core).is_some_and(Option::is_some) {
      merge_dirty(dirty_li, *target_core, key, resolved_ts);
      false
    } else {
      true
    }
  });
}

/// Merges one invalidation into the per-core deferred mark.
fn merge_dirty(
  dirty_li: &mut [Option<DirtyMeta>],
  core: usize,
  key: InvalidationKey,
  resolved_ts: Tso,
) {
  if let Some(slot) = dirty_li.get_mut(core) {
    slot
      .get_or_insert_with(DirtyMeta::default)
      .merge(key, resolved_ts);
  }
}

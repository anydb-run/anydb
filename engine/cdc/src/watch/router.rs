//! Router endpoint of the cross-core watch subsystem.

use core::mem;

use anydb_base::{OrgId, Tso};
use hio_chan::{TryRecvErr, TrySendErr};
use hio_mesh::{MeshError, WakeMatrix};
use hio_trait::RemoteWake;

use super::{
  InvalidationKey, WatchEvent, WatchId, WatchKind, WatchPayload, WatchProducer, WatchReport,
  WatchRx, WatchScope, WatchSourceEvent, WatchTx,
  deliver::{DeliverScratch, collect_sys_target_li, collect_target_li, deliver, source_core},
  intake::send_reserved,
  state::{DirtyMeta, PendingPublish, WatchState, payload_byte},
};
use crate::Result;

/// One retry pass result: report, first failure and whether the front finished.
type RetryStep = (WatchReport, Option<MeshError>, bool);

/// Origin-core publication handle produced by [`super::ChangeWatcher::split`].
pub struct WatchRouter<W: RemoteWake> {
  core: usize,
  tx_li: Vec<WatchTx>,
  origin_rx: WatchRx,
  wake: WakeMatrix<W>,
  state: WatchState,
}

impl<W: RemoteWake> WatchRouter<W> {
  /// Assembles a router from its split channel halves and wake matrix.
  pub(super) fn from_parts(
    core: usize,
    tx_li: Vec<WatchTx>,
    origin_rx: WatchRx,
    wake: WakeMatrix<W>,
    state: WatchState,
  ) -> Self {
    Self {
      core,
      tx_li,
      origin_rx,
      wake,
      state,
    }
  }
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

  /// Checks intake + pending capacity and byte budget, then pushes one change.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::QueueFull`] when the unified entry or byte budget is
  /// exhausted before copying `key`.
  pub fn submit(&self, key: impl AsRef<[u8]>, resolved_ts: Tso) -> Result<()> {
    let bytes = key.as_ref();
    let queued = self.state.intake_tx.len() + self.state.pending_li.len();
    if queued >= self.state.pending_cap
      || self.state.intake_tx.is_full()
      || !self.state.budget.try_reserve(bytes.len())
    {
      return Err(MeshError::QueueFull { core: self.core }.into());
    }
    send_reserved(
      self.core,
      &self.state.intake_tx,
      &self.state.budget,
      WatchSourceEvent {
        key: bytes.to_vec(),
        resolved_ts,
      },
    )
  }

  /// Creates an owned bounded producer handle for another core or thread.
  #[inline]
  pub fn producer(&self) -> WatchProducer {
    WatchProducer::new(
      self.core,
      self.state.budget.clone(),
      self.state.intake_tx.clone(),
    )
  }

  /// Number of key changes currently waiting in the intake ring.
  #[inline]
  pub fn intake_len(&self) -> usize {
    self.state.intake_rx.len()
  }

  /// Number of partially delivered events queued for retry.
  #[inline]
  pub fn pending_len(&self) -> usize {
    self.state.pending_li.len()
  }

  /// Key payload bytes currently retained in the retry queue.
  #[inline]
  pub const fn pending_byte(&self) -> usize {
    self.state.pending_byte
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
        self.pop_pending_front();
        done += 1;
        continue;
      }
      if self.state.pending_li.len() >= self.state.pending_cap {
        break;
      }
      let event = match self.state.intake_rx.try_recv() {
        Ok(event) => event,
        Err(TryRecvErr::Empty | TryRecvErr::Closed) => break,
      };
      let event_byte = event.key.len();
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
        self.store_pending_reserved(payload, event.resolved_ts, matched, false);
      } else {
        self.state.budget.release(event_byte);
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
    if !self.origin_rx.is_empty() || !self.state.intake_rx.is_empty() {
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
        self.pop_pending_front();
      } else {
        break;
      }
    }
  }

  /// Removes the completed front pending entry and releases its byte reservation.
  fn pop_pending_front(&mut self) {
    if let Some(done) = self.state.pending_li.pop_front() {
      let bytes = done.payload_byte();
      self.state.pending_byte = self.state.pending_byte.saturating_sub(bytes);
      self.state.budget.release(bytes);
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

  /// Moves a `pump`-popped event whose bytes are already reserved into the retry queue.
  fn store_pending_reserved(
    &mut self,
    payload: WatchPayload,
    resolved_ts: Tso,
    matched: usize,
    report_matched: bool,
  ) {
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
    let item_byte = payload_byte(&payload);
    push_pending_entry(
      state,
      payload,
      item_byte,
      resolved_ts,
      matched,
      report_matched,
    );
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
    let item_byte = payload_byte(&payload);
    if state.pending_li.len() >= state.pending_cap || !state.budget.try_reserve(item_byte) {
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
    push_pending_entry(
      state,
      payload,
      item_byte,
      resolved_ts,
      matched,
      report_matched,
    );
  }
}

fn push_pending_entry(
  state: &mut WatchState,
  payload: WatchPayload,
  item_byte: usize,
  resolved_ts: Tso,
  matched: usize,
  report_matched: bool,
) {
  let target_li = mem::replace(
    &mut state.scratch_target,
    mem::take(&mut state.scratch_remain_target),
  );
  let wake_li = mem::replace(
    &mut state.scratch_wake_li,
    mem::take(&mut state.scratch_remain_wake),
  );
  state.pending_byte = state.pending_byte.saturating_add(item_byte);
  state.pending_li.push_back(PendingPublish {
    payload,
    resolved_ts,
    target_li,
    wake_li,
    matched_sub_cnt: matched,
    report_matched,
  });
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

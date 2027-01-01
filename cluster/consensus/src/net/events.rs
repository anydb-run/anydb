//! Consensus event queue, async drain serialization, and external snapshot epoch pinning.

use std::{collections::VecDeque, mem::take, pin::pin, rc::Rc};

use anydb_spi_cluster::{
  ConsensusEvent, DropReason as SpiDropReason, Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::NodeId as SpiNodeId;
use hio_rpc::RpcConn;
use hio_trait::UdpDriver;
use quepaxa_io::{Action, ConsensusErr, DropReason, Snapshot, SnapshotMeta};

use super::{NodeInner, WitnessNode};
use crate::{
  driver::StoredSnapshot,
  error::{DriverErr, DriverResult},
  store::{DurableLog, SnapPayloadStore},
};

pub(super) enum NodeEvent {
  Ready(ConsensusEvent),
  ExternalSnapshot { epoch: u64, meta: SnapshotMeta },
}

/// Hard upper bound on queued consensus events before the node self-fences.
pub(super) const MAX_EVENT_QUEUE_ITEMS: usize = 65_536;
/// Hard upper bound on queued consensus event payload bytes before the node self-fences.
pub(super) const MAX_EVENT_QUEUE_BYTES: usize = 64 * 1024 * 1024;

pub(super) fn event_size_bytes(ev: &NodeEvent) -> usize {
  match ev {
    NodeEvent::Ready(ConsensusEvent::Commit(entry)) => entry.payload.len(),
    NodeEvent::Ready(ConsensusEvent::Snapshot { state_byte, .. }) => state_byte.len(),
    NodeEvent::Ready(_) | NodeEvent::ExternalSnapshot { .. } => 64,
  }
}

pub(super) fn map_drop_reason(reason: DropReason) -> SpiDropReason {
  match reason {
    DropReason::Preempted => SpiDropReason::Preempted,
    DropReason::SnapshotCovered => SpiDropReason::SnapshotCovered,
    DropReason::Fenced => SpiDropReason::Fenced,
  }
}

pub(super) enum PushEventStatus {
  Pushed,
  Fenced,
  Overflow,
}

/// RAII pin preventing `PruneSnapshots` from unlinking an external snapshot while a reader owns it.
pub(super) struct SnapEpochPin<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  C: RpcConn + 'static,
> {
  inner: Rc<NodeInner<D, L, C>>,
  epoch: u64,
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> Drop
  for SnapEpochPin<D, L, C>
{
  fn drop(&mut self) {
    let dropped_last = {
      let mut readers = self.inner.active_snap_readers.borrow_mut();
      match readers.get_mut(&self.epoch) {
        Some(cnt) if *cnt > 1 => {
          *cnt -= 1;
          false
        }
        Some(_) => {
          readers.remove(&self.epoch);
          true
        }
        None => false,
      }
    };
    if dropped_last && self.inner.current_keep_snap_epoch() != Some(self.epoch) {
      self.inner.schedule_prune_snapshots();
    }
  }
}

fn is_superseded_by_snapshot(ev: &NodeEvent, max_through: u64) -> bool {
  match ev {
    NodeEvent::ExternalSnapshot { meta, .. } => meta.through_slot.0 <= max_through,
    NodeEvent::Ready(ConsensusEvent::Commit(entry)) => entry.slot.0 <= max_through,
    NodeEvent::Ready(ConsensusEvent::Skip { slot })
    | NodeEvent::Ready(ConsensusEvent::ConfigChanged { slot })
    | NodeEvent::Ready(ConsensusEvent::Snapshot { through: slot, .. }) => slot.0 <= max_through,
    // Always retain ProposalDropped so waiting local proposers receive rejection promptly.
    NodeEvent::Ready(ConsensusEvent::ProposalDropped { .. }) => false,
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> NodeInner<D, L, C> {
  pub(super) fn clear_events(&self) {
    self.events.borrow_mut().clear();
    self.event_bytes.set(0);
  }

  pub(super) fn push_event(&self, ev: NodeEvent) -> PushEventStatus {
    if self.replica.borrow().is_fenced() {
      return PushEventStatus::Fenced;
    }
    let is_ext = matches!(ev, NodeEvent::ExternalSnapshot { .. });
    let sz = event_size_bytes(&ev);
    {
      let mut queue = self.events.borrow_mut();
      let next_bytes = self.event_bytes.get().saturating_add(sz);
      if queue.len() >= MAX_EVENT_QUEUE_ITEMS || next_bytes > MAX_EVENT_QUEUE_BYTES {
        return PushEventStatus::Overflow;
      }
      queue.push_back(ev);
      self.event_bytes.set(next_bytes);
    }
    if is_ext && self.fold_superseded_external_snapshots() {
      self.schedule_prune_snapshots();
    }
    PushEventStatus::Pushed
  }

  pub(super) fn pop_event_front(&self) -> Option<NodeEvent> {
    let ev = self.events.borrow_mut().pop_front()?;
    let next = self.event_bytes.get().saturating_sub(event_size_bytes(&ev));
    self.event_bytes.set(next);
    Some(ev)
  }

  pub(super) fn push_event_front(&self, ev: NodeEvent) {
    if self.replica.borrow().is_fenced() {
      return;
    }
    let sz = event_size_bytes(&ev);
    self.events.borrow_mut().push_front(ev);
    self
      .event_bytes
      .set(self.event_bytes.get().saturating_add(sz));
  }

  pub(super) fn push_dropped_events(&self, actions: &[Action]) -> bool {
    let mut queue = self.events.borrow_mut();
    let mut bytes = self.event_bytes.get();
    let mut pushed = false;
    for act in actions {
      if let Action::Dropped { key, slot, reason } = act {
        // Bypass `push_event`'s `is_fenced()` guard so waiting proposers see `ProposalDropped`.
        let ev = NodeEvent::Ready(ConsensusEvent::ProposalDropped {
          key: SpiValueKey {
            origin: SpiNodeId(key.origin.0),
            incarnation: key.incarnation,
            seq: key.seq,
          },
          slot: slot.map(|s| SpiSlot(s.0)),
          reason: map_drop_reason(*reason),
        });
        bytes = bytes.saturating_add(event_size_bytes(&ev));
        queue.push_back(ev);
        pushed = true;
      }
    }
    self.event_bytes.set(bytes);
    pushed
  }

  /// Finalizes terminal fence cleanup by clearing pre-fence queued events, preserving
  /// `ProposalDropped` notifications, failing queued persistence jobs, and waking all waiters.
  pub(super) fn finish_fence(&self, dropped_acts: &[Action], err: DriverErr) {
    self.fenced_notified.set(true);
    self.clear_events();
    let _ = self.push_dropped_events(dropped_acts);
    self.fail_all_persist(err);
    self.wake_tick();
    self.sync_read_barrier_wake();
    self.event_notify.notify_waiter_li();
  }

  /// Permanently fences the replica, retains `ProposalDropped` events for waiting
  /// proposers, fails all pending persist jobs, and wakes tick/read/event waiters.
  pub(super) fn fence_and_notify(&self, err: DriverErr) {
    let fence_acts = self.replica.borrow_mut().fence();
    if self.fenced_notified.get() && fence_acts.is_empty() {
      self.fail_all_persist(err);
      return;
    }
    self.finish_fence(&fence_acts, err);
  }

  pub(super) fn record_event(&self, ev: NodeEvent, pushed: &mut bool) -> bool {
    match self.push_event(ev) {
      PushEventStatus::Pushed => {
        *pushed = true;
        true
      }
      PushEventStatus::Fenced => {
        if !self.fenced_notified.get() {
          self.finish_fence(&[], DriverErr::Consensus(ConsensusErr::Fenced));
        }
        false
      }
      PushEventStatus::Overflow => {
        self.fence_and_notify(DriverErr::Consensus(ConsensusErr::Fenced));
        false
      }
    }
  }

  pub(super) async fn wait_drain_idle(&self) {
    loop {
      if !self.drain_in_flight.get() {
        return;
      }
      let mut fut = pin!(self.drain_in_flight_done.notified());
      fut.as_mut().enable();
      if !self.drain_in_flight.get() {
        return;
      }
      fut.await;
    }
  }

  pub(super) fn pin_snap_epoch(self: &Rc<Self>, epoch: u64) -> SnapEpochPin<D, L, C> {
    let mut readers = self.active_snap_readers.borrow_mut();
    *readers.entry(epoch).or_insert(0) += 1;
    drop(readers);
    SnapEpochPin {
      inner: Rc::clone(self),
      epoch,
    }
  }

  pub(super) fn current_keep_snap_epoch(&self) -> Option<u64> {
    match self.last_snapshot.borrow().as_ref() {
      Some(StoredSnapshot::External { epoch, .. }) => Some(*epoch),
      Some(StoredSnapshot::Inline(_)) | None => None,
    }
  }

  pub(super) fn collect_pinned_snap_epochs(&self) -> Vec<u64> {
    let mut pinned: Vec<u64> = self.active_snap_readers.borrow().keys().copied().collect();
    for ev in self.events.borrow().iter() {
      if let NodeEvent::ExternalSnapshot { epoch, .. } = ev
        && !pinned.contains(epoch)
      {
        pinned.push(*epoch);
      }
    }
    pinned
  }

  /// Drops superseded `ExternalSnapshot` entries and covered non-drop events between the
  /// first and last `ExternalSnapshot` while preserving pre-first-snapshot events and all
  /// `ProposalDropped` notifications. Returns `true` if any `ExternalSnapshot` was dropped.
  pub(super) fn fold_superseded_external_snapshots(&self) -> bool {
    let mut queue = self.events.borrow_mut();
    let mut first_ext = None;
    let mut last_ext = None;
    for (idx, ev) in queue.iter().enumerate() {
      if let NodeEvent::ExternalSnapshot { meta, .. } = ev {
        if first_ext.is_none() {
          first_ext = Some(idx);
        }
        let slot = meta.through_slot.0;
        if last_ext.is_none_or(|(_, best)| slot >= best) {
          last_ext = Some((idx, slot));
        }
      }
    }
    let (Some(first_idx), Some((last_idx, max_through))) = (first_ext, last_ext) else {
      return false;
    };
    if first_idx >= last_idx {
      return false;
    }
    let old = take(&mut *queue);
    let mut new_queue = VecDeque::with_capacity(old.len());
    let mut new_bytes = 0_usize;
    let mut dropped_ext = false;
    for (idx, ev) in old.into_iter().enumerate() {
      let drop_it =
        idx >= first_idx && idx < last_idx && is_superseded_by_snapshot(&ev, max_through);
      if drop_it {
        if matches!(ev, NodeEvent::ExternalSnapshot { .. }) {
          dropped_ext = true;
        }
      } else {
        new_bytes = new_bytes.saturating_add(event_size_bytes(&ev));
        new_queue.push_back(ev);
      }
    }
    *queue = new_queue;
    self.event_bytes.set(new_bytes);
    dropped_ext
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> WitnessNode<D, L, C> {
  /// Returns `true` while an asynchronous event drain owns the front of the event queue.
  pub(crate) fn is_drain_in_flight(&self) -> bool {
    self.inner.drain_in_flight.get()
  }

  /// Waits until no asynchronous event drain is currently in flight.
  pub(crate) async fn wait_drain_idle(&self) {
    self.inner.wait_drain_idle().await;
  }

  /// Drains ordered commits, inline snapshots, and dropped-proposal notifications
  /// without blocking on external snapshot file I/O.
  ///
  /// When a [`NodeEvent::ExternalSnapshot`] is reached or an async drain is in flight,
  /// draining stops without discarding state so FIFO ordering is preserved;
  /// use [`Self::drain_events_meta`] with [`Self::stream_external_snapshot`] or
  /// [`Self::drain_events_async`] to consume external snapshots safely.
  pub fn drain_events(&self) -> Vec<ConsensusEvent> {
    if self.inner.drain_in_flight.get() {
      return Vec::new();
    }
    let mut queue = self.inner.events.borrow_mut();
    let mut out = Vec::new();
    let mut freed = 0_usize;
    while matches!(queue.front(), Some(NodeEvent::Ready(_))) {
      if let Some(ev) = queue.pop_front() {
        freed = freed.saturating_add(event_size_bytes(&ev));
        if let NodeEvent::Ready(ready) = ev {
          out.push(ready);
        }
      }
    }
    if freed > 0 {
      self
        .inner
        .event_bytes
        .set(self.inner.event_bytes.get().saturating_sub(freed));
    }
    out
  }

  /// Drains queued events, returning an explicit error without discarding state if
  /// an external snapshot event or in-flight async drain requires async consumption.
  pub fn try_drain_events(&self) -> DriverResult<Vec<ConsensusEvent>> {
    if self.inner.drain_in_flight.get() {
      return Err(DriverErr::InvalidState(
        "external snapshot drain already in flight".into(),
      ));
    }
    let mut queue = self.inner.events.borrow_mut();
    if queue
      .iter()
      .any(|ev| matches!(ev, NodeEvent::ExternalSnapshot { .. }))
    {
      return Err(DriverErr::InvalidState(
        "external snapshot must be drained via drain_events_async or stream_external_snapshot"
          .into(),
      ));
    }
    let mut out = Vec::with_capacity(queue.len());
    while let Some(NodeEvent::Ready(ev)) = queue.pop_front() {
      out.push(ev);
    }
    self.inner.event_bytes.set(0);
    Ok(out)
  }

  /// Drains queued consensus events along with external snapshot metadata without
  /// reading external snapshot payloads from disk or growing heap usage.
  ///
  /// Returns empty while an async drain is in flight and stops before any non-snapshot
  /// event that follows an external snapshot so causal event ordering is preserved.
  pub fn drain_events_meta(&self) -> (Vec<ConsensusEvent>, Vec<(u64, SnapshotMeta)>) {
    if self.inner.drain_in_flight.get() {
      return (Vec::new(), Vec::new());
    }
    let mut queue = self.inner.events.borrow_mut();
    let mut out = Vec::new();
    let mut external = Vec::new();
    let mut freed = 0_usize;
    while let Some(front) = queue.front() {
      match front {
        NodeEvent::Ready(_) if external.is_empty() => {
          if let Some(ev) = queue.pop_front() {
            freed = freed.saturating_add(event_size_bytes(&ev));
            if let NodeEvent::Ready(ready) = ev {
              out.push(ready);
            }
          }
        }
        NodeEvent::ExternalSnapshot { .. } => {
          if let Some(ev) = queue.pop_front() {
            freed = freed.saturating_add(event_size_bytes(&ev));
            if let NodeEvent::ExternalSnapshot { epoch, meta } = ev {
              external.push((epoch, meta));
            }
          }
        }
        NodeEvent::Ready(_) => break,
      }
    }
    if freed > 0 {
      self
        .inner
        .event_bytes
        .set(self.inner.event_bytes.get().saturating_sub(freed));
    }
    (out, external)
  }

  /// Streams an external snapshot payload in bounded chunks via [`SnapPayloadStore::open_reader`],
  /// pinning the snapshot epoch until reading finishes.
  pub async fn stream_external_snapshot<F>(
    &self,
    epoch: u64,
    meta: &SnapshotMeta,
    on_chunk: F,
  ) -> DriverResult<()>
  where
    F: FnMut(&[u8]) -> DriverResult<()>,
  {
    let _pin = self.inner.pin_snap_epoch(epoch);
    match self
      .inner
      .snap_store
      .stream_snapshot_chunks(epoch, meta, on_chunk)
      .await
    {
      Ok(()) => Ok(()),
      Err(err) => {
        self.inner.update_stats(|s| {
          s.snap_install_err = s.snap_install_err.saturating_add(1);
        });
        Err(err)
      }
    }
  }

  /// Asynchronously reads and verifies one external snapshot via [`SnapPayloadStore::open_reader`],
  /// pinning the snapshot epoch until reading finishes.
  pub async fn read_external_snapshot(
    &self,
    epoch: u64,
    meta: &SnapshotMeta,
  ) -> DriverResult<Snapshot> {
    let _pin = self.inner.pin_snap_epoch(epoch);
    match self.inner.snap_store.read_snapshot_async(epoch, meta).await {
      Ok(snap) => Ok(snap),
      Err(err) => {
        self.inner.update_stats(|s| {
          s.snap_install_err = s.snap_install_err.saturating_add(1);
        });
        Err(err)
      }
    }
  }

  /// Drains all queued consensus events asynchronously, serializing concurrent callers,
  /// loading external snapshots via [`SnapPayloadStore::open_reader`], and propagating errors.
  ///
  /// Both disk read failures and external future cancellation restore all dequeued
  /// `Ready` and `ExternalSnapshot` items in original FIFO order so zero events are lost.
  pub async fn drain_events_async(&self) -> DriverResult<Vec<ConsensusEvent>> {
    struct DrainRestoreGuard<
      'a,
      D: UdpDriver + 'static,
      L: DurableLog + 'static,
      C: RpcConn + 'static,
    > {
      node: &'a WitnessNode<D, L, C>,
      consumed: Vec<NodeEvent>,
      pending_ext: Option<(u64, SnapshotMeta)>,
      committed: bool,
    }

    impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> Drop
      for DrainRestoreGuard<'_, D, L, C>
    {
      fn drop(&mut self) {
        if !self.committed {
          if let Some((epoch, meta)) = self.pending_ext.take() {
            self
              .node
              .inner
              .push_event_front(NodeEvent::ExternalSnapshot { epoch, meta });
          }
          for ev in self.consumed.drain(..).rev() {
            self.node.inner.push_event_front(ev);
          }
          if self.node.inner.fold_superseded_external_snapshots() {
            self.node.inner.schedule_prune_snapshots();
          }
        }
        self.node.inner.drain_in_flight.set(false);
        self.node.inner.drain_in_flight_done.notify_waiter_li();
      }
    }

    loop {
      if !self.inner.drain_in_flight.get() {
        self.inner.drain_in_flight.set(true);
        break;
      }
      self.inner.wait_drain_idle().await;
    }

    let mut guard = DrainRestoreGuard {
      node: self,
      consumed: Vec::new(),
      pending_ext: None,
      committed: false,
    };

    if self.inner.fold_superseded_external_snapshots() {
      self.inner.schedule_prune_snapshots();
    }

    loop {
      let next = self.inner.pop_event_front();
      let Some(ev) = next else {
        break;
      };
      match ev {
        NodeEvent::Ready(e) => {
          guard.consumed.push(NodeEvent::Ready(e));
        }
        NodeEvent::ExternalSnapshot { epoch, meta } => {
          guard.pending_ext = Some((epoch, meta.clone()));
          let snap = self.read_external_snapshot(epoch, &meta).await?;
          guard.pending_ext = None;
          guard
            .consumed
            .push(NodeEvent::Ready(ConsensusEvent::Snapshot {
              through: SpiSlot(snap.through_slot.0),
              state_byte: snap.state_byte,
            }));
          if self.inner.current_keep_snap_epoch() != Some(epoch) {
            self.inner.schedule_prune_snapshots();
          }
        }
      }
    }
    guard.committed = true;
    let out = guard
      .consumed
      .drain(..)
      .filter_map(|ev| match ev {
        NodeEvent::Ready(e) => Some(e),
        NodeEvent::ExternalSnapshot { .. } => None,
      })
      .collect();
    Ok(out)
  }

  /// Latest verified snapshot persisted or installed on this node, loading any
  /// external snapshot asynchronously via [`SnapPayloadStore::open_reader`].
  pub async fn last_snapshot_async(&self) -> DriverResult<Option<Snapshot>> {
    let stored = self.inner.last_snapshot.borrow().clone();
    let Some(stored) = stored else {
      return Ok(None);
    };
    match stored {
      StoredSnapshot::Inline(snap) => Ok(Some(snap)),
      StoredSnapshot::External { epoch, meta } => {
        Ok(Some(self.read_external_snapshot(epoch, &meta).await?))
      }
    }
  }
}

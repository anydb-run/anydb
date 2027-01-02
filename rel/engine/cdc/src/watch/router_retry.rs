//! Deferred metadata dirty-mark flushing and bounded retry-queue storage.

use core::mem;

use anydb_base::Tso;
use hio_chan::TrySendErr;
use hio_mesh::MeshError;
use hio_trait::RemoteWake;

use super::{
  InvalidationKey, WatchEvent, WatchKind, WatchPayload, WatchReport,
  deliver::source_core,
  router::WatchRouter,
  state::{DirtyMeta, PendingPublish, WatchState, payload_byte},
};

impl<W: RemoteWake> WatchRouter<W> {
  /// Emits every deferred invalidation of each recovered slow core.
  ///
  /// Each concrete key is delivered in the order it was deferred, so a slow
  /// ring never loses the identity of a changed table and never evicts an
  /// unrelated database. A full ring keeps its remaining keys for the next
  /// pump.
  pub(super) fn flush_sys_dirty(&mut self, report: &mut WatchReport) -> Option<MeshError> {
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
      if pushed_cnt > 0 || dirty.wake_pending {
        let notified = match wake.gate(target_core) {
          Ok(gate) => gate
            .notify_from(source_core(*core))
            .map_err(MeshError::WakeFailed),
          Err(err) => Err(err),
        };
        match notified {
          Ok(()) => {
            dirty.wake_pending = false;
            report.woken_core_cnt += 1;
          }
          // The events are already queued; keep `wake_pending` set so the
          // next pump retries the wake even if `entry_li` is now empty.
          Err(err) => {
            dirty.wake_pending = true;
            first_error.get_or_insert(err);
          }
        }
      }
      if dead || (dirty.entry_li.is_empty() && !dirty.wake_pending) {
        state.sys_meta_dirty[target_core] = None;
      }
    }
    first_error
  }

  /// Moves a `pump`-popped key event whose bytes are already reserved into the retry queue.
  pub(super) fn store_pending_reserved(&mut self, key: Vec<u8>, resolved_ts: Tso, matched: usize) {
    let item_byte = key.len();
    push_pending_entry(
      &mut self.state,
      WatchPayload::Key(key),
      item_byte,
      resolved_ts,
      matched,
      false,
    );
  }

  /// Moves the prepared scratch target list into the bounded retry queue.
  pub(super) fn store_pending(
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
pub(super) fn defer_dirty_invalidation(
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
pub(super) fn merge_dirty(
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

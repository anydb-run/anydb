//! Target collection and one ordered publication pass.

use core::mem;

use anydb_base::Tso;
use hio_chan::TrySendErr;
use hio_mesh::{MeshError, WakeMatrix};
use hio_trait::{CoreId, RemoteWake};

use super::{
  WatchEvent, WatchKind, WatchPayload, WatchSub, WatchTx,
  state::{SlotEntry, SlotRef, WatchState},
};

/// Mutable scratch buffers reused by one publication.
pub(super) struct DeliverScratch<'a> {
  /// Targets whose push has not succeeded yet.
  pub(super) target_li: &'a mut Vec<(usize, WatchKind)>,
  /// Cores that received an event but whose wake has not succeeded yet.
  pub(super) wake_li: &'a mut Vec<usize>,
  /// Per-core dedup word of cores already queued in this pass.
  pub(super) wake_mask: &'a mut [u8],
  /// Per-core dedup word of cores that accepted an event in this pass.
  pub(super) pushed_mask: &'a mut [u8],
  /// Reusable buffer for the targets that still need a retry.
  pub(super) remain_target: &'a mut Vec<(usize, WatchKind)>,
  /// Reusable buffer for the cores whose wake still needs a retry.
  pub(super) remain_wake: &'a mut Vec<usize>,
}

/// Resolves one slot reference when its generation matches an active watch.
#[inline]
fn resolve_slot(sub_slot_li: &[SlotEntry], slot_ref: SlotRef) -> Option<&WatchSub> {
  let entry = sub_slot_li.get(slot_ref.slot)?;
  if entry.generation != slot_ref.generation {
    return None;
  }
  entry.sub.as_ref()
}

/// Builds the deduplicated `(core, kind)` target list and returns the match count.
pub(super) fn collect_target_li(state: &mut WatchState, key: &[u8]) -> usize {
  state.ensure_prefix_index();
  let WatchState {
    exact_map,
    prefix_index,
    prefix_slot_li,
    sub_slot_li,
    scratch_mask,
    scratch_target,
    ..
  } = state;
  scratch_mask.fill(0);
  scratch_target.clear();
  let mut matched = 0_usize;
  if let Some(slot_li) = exact_map.get(key) {
    for &slot_ref in slot_li {
      if let Some(sub) = resolve_slot(sub_slot_li, slot_ref) {
        matched += 1;
        push_target(sub, scratch_mask, scratch_target);
      }
    }
  }
  for (_, span) in prefix_index.matching(key) {
    let Some(slot_li) = prefix_slot_li.get(span.start..span.end) else {
      continue;
    };
    for &slot_ref in slot_li {
      if let Some(sub) = resolve_slot(sub_slot_li, slot_ref) {
        matched += 1;
        push_target(sub, scratch_mask, scratch_target);
      }
    }
  }
  matched
}

/// Adds one subscription target once per `(core, kind)`.
fn push_target(sub: &WatchSub, mask: &mut [u8], out: &mut Vec<(usize, WatchKind)>) {
  let Some(mask_word) = mask.get_mut(sub.core) else {
    return;
  };
  let bit = sub.kind.bit();
  if *mask_word & bit == 0 {
    *mask_word |= bit;
    out.push((sub.core, sub.kind));
  }
}

/// Pushes every target and wakes every core that accepted one.
///
/// The source core passed to `notify_from` is the router's origin core, not the
/// destination core: a backend that can address the target ring directly needs
/// to know who produced the notification. A full destination ring keeps its
/// target for a later retry and reports [`MeshError::QueueFull`]; it never drops
/// the event.
pub(super) fn deliver<W: RemoteWake>(
  tx_li: &[WatchTx],
  wake: &WakeMatrix<W>,
  scratch: &mut DeliverScratch<'_>,
  origin_core: usize,
  payload: &WatchPayload,
  resolved_ts: Tso,
) -> (usize, usize, Option<MeshError>) {
  for &core in scratch.wake_li.iter() {
    if let Some(slot) = scratch.wake_mask.get_mut(core) {
      *slot = 1;
    }
  }
  let mut first_error = None;
  scratch.remain_target.clear();
  for (core, kind) in scratch.target_li.drain(..) {
    let event = WatchEvent {
      payload: payload_for(payload),
      resolved_ts,
      kind,
    };
    let pushed = match tx_li.get(core) {
      Some(tx) => match tx.try_send(event) {
        Ok(()) => Ok(()),
        Err(TrySendErr::Full(_)) => Err(MeshError::QueueFull { core }),
        Err(TrySendErr::Closed(_)) => Err(MeshError::ChannelClosed),
      },
      None => Err(MeshError::InvalidCore {
        core,
        core_cnt: tx_li.len(),
      }),
    };
    match pushed {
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
        // A closed ring can never recover; keeping it in the retry list would
        // pin every later publication behind a dead worker.
        if !matches!(error, MeshError::ChannelClosed) {
          scratch.remain_target.push((core, kind));
        }
        first_error.get_or_insert(error);
      }
    }
  }
  mem::swap(scratch.target_li, scratch.remain_target);
  let queued_core_cnt = scratch
    .pushed_mask
    .iter()
    .filter(|mask| **mask != 0)
    .count();
  let mut woken_core_cnt = 0_usize;
  scratch.remain_wake.clear();
  for &core in scratch.wake_li.iter() {
    let result = match wake.gate(core) {
      Ok(gate) => gate
        .notify_from(source_core(origin_core))
        .map_err(MeshError::WakeFailed),
      Err(error) => Err(error),
    };
    match result {
      Ok(()) => woken_core_cnt += 1,
      Err(error) => {
        scratch.remain_wake.push(core);
        first_error.get_or_insert(error);
      }
    }
  }
  mem::swap(scratch.wake_li, scratch.remain_wake);
  (queued_core_cnt, woken_core_cnt, first_error)
}

/// Clones a key payload per target but copies an invalidation by value.
fn payload_for(payload: &WatchPayload) -> WatchPayload {
  match payload {
    WatchPayload::Key(key) => WatchPayload::Key(key.clone()),
    WatchPayload::Invalidation(key) => WatchPayload::Invalidation(*key),
  }
}

/// Collects every core that registered a control-plane metadata watch.
///
/// The match count is the number of `SysMeta` subscriptions, while the target
/// list holds one `(core, kind)` entry per core so the same invalidation is
/// broadcast once to every worker.
pub(super) fn collect_sys_target_li(
  sub_slot_li: &[SlotEntry],
  sys_meta_li: &[SlotRef],
  allowed_mask: Option<&[u64]>,
  mask: &mut [u8],
  out: &mut Vec<(usize, WatchKind)>,
) -> usize {
  mask.fill(0);
  out.clear();
  let mut matched = 0_usize;
  for &slot_ref in sys_meta_li {
    if let Some(sub) = resolve_slot(sub_slot_li, slot_ref) {
      if let Some(bits) = allowed_mask {
        let word = bits.get(sub.core / 64).copied().unwrap_or(0);
        if word & (1_u64 << (sub.core % 64)) == 0 {
          continue;
        }
      }
      matched += 1;
      push_target(sub, mask, out);
    }
  }
  matched
}

/// Converts a dense core index into the topology identifier of the source core.
#[inline]
pub(super) fn source_core(core: usize) -> CoreId {
  u16::try_from(core).map_or(CoreId(u16::MAX), CoreId)
}

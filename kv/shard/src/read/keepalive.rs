//! Demand-driven keepalive state machine for unregistered snapshot read ceilings.

use anydb_spi_cache::BlockCache;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, HlcTs, ShardId};

use super::{LATEST, READ_RESERVE_MS, READ_RESERVE_PREFETCH_LEAD_MS, ReadGuard};
use crate::mgr::ShardMgr;

const UNREG_KEEPALIVE_IDLE_MS: u64 = 2_500;
const UNREG_KEEPALIVE_MIN_SLEEP_MS: u64 = 10;
const UNREG_KEEPALIVE_MAX_SLEEP_MS: u64 = 200;
const UNREG_KEEPALIVE_INFLIGHT_WAIT_MS: u64 = 25;

/// Next action for a demand-driven unregistered read-guard keepalive loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeepaliveStep {
  /// Sleep for the given milliseconds before re-evaluating the reservation window.
  SleepMs(u64),
  /// Advance the durable reservation ceiling up to `ceiling_ms` (or stop on `None` overflow).
  Prefetch {
    /// Target reservation ceiling in Unix wall-clock milliseconds, or `None` on overflow.
    ceiling_ms: Option<u64>,
  },
}

impl<O, D, C> ShardMgr<O, D, C> {
  /// Clears the queued prefetch flag for `(shard, epoch)` when keepalive aborts before dispatch.
  pub fn clear_reserve_prefetch_queued_for(&self, shard: ShardId, epoch: Epoch) {
    if let Some(window) = self.held_window(shard, epoch) {
      window.reserve_prefetch_queued.set(false);
    }
  }

  /// Records an unregistered snapshot read on `guard` and returns `true` when the
  /// caller should spawn the demand-driven keepalive loop for this shard epoch.
  pub fn note_unregistered_read(&self, guard: &ReadGuard, now_ms: u64) -> bool {
    if guard.read_ts == LATEST || guard.read_ts == HlcTs::ZERO {
      return false;
    }
    if self.check_window_active(&guard.window, now_ms).is_err() {
      return false;
    }
    let prev = guard.window.last_unreg_read_ms.get();
    if prev > 0 && now_ms.saturating_sub(prev) <= UNREG_KEEPALIVE_IDLE_MS {
      let next_until = now_ms.saturating_add(UNREG_KEEPALIVE_IDLE_MS);
      guard
        .window
        .keepalive_until_ms
        .set(guard.window.keepalive_until_ms.get().max(next_until));
    }
    guard.window.last_unreg_read_ms.set(now_ms);
    if now_ms < guard.window.keepalive_until_ms.get() && !guard.window.keepalive_running.get() {
      guard.window.keepalive_running.set(true);
      true
    } else {
      false
    }
  }

  /// Clears the active unregistered keepalive flag for `(shard, epoch)`.
  pub fn clear_keepalive_running(&self, shard: ShardId, epoch: Epoch) {
    if let Some(window) = self.held_window(shard, epoch) {
      window.keepalive_running.set(false);
    }
  }
}

impl<O: ObjStore + Clone, D, C: BlockCache + Clone> ShardMgr<O, D, C> {
  /// Computes the next step for the unregistered keepalive loop on `(shard, epoch)`.
  ///
  /// Window activity and idle expiration are checked in the monotonic `now_ms` domain,
  /// while comparison against `window.reserved` and `ceiling_ms` calculation use
  /// [`Self::try_current_wall_ms`] so live Unix wall-clock ceilings match HLC timestamps.
  pub fn next_keepalive_step(
    &self,
    shard: ShardId,
    epoch: Epoch,
    now_ms: u64,
  ) -> Option<KeepaliveStep> {
    let window = self.held_window(shard, epoch)?;
    if self.check_window_active(&window, now_ms).is_err() {
      return None;
    }
    if window.loss_detail().is_some() {
      return None;
    }
    if now_ms >= window.keepalive_until_ms.get() {
      return None;
    }
    let wall_now_ms = self.try_current_wall_ms().ok()?;
    let reserved_ms = window.reserved.get().physical_ms;
    let lead_at = reserved_ms.saturating_sub(READ_RESERVE_PREFETCH_LEAD_MS);
    if reserved_ms == 0 || wall_now_ms >= lead_at {
      if window.reserve_prefetch_queued.get()
        || window.reserve_flight.borrow().is_some()
        || window.guard_in_flight()
      {
        return Some(KeepaliveStep::SleepMs(UNREG_KEEPALIVE_INFLIGHT_WAIT_MS));
      }
      let ceiling_ms = wall_now_ms.checked_add(READ_RESERVE_MS);
      if ceiling_ms.is_some() {
        window.reserve_prefetch_queued.set(true);
      }
      Some(KeepaliveStep::Prefetch { ceiling_ms })
    } else {
      let wait_ms = lead_at
        .saturating_sub(wall_now_ms)
        .clamp(UNREG_KEEPALIVE_MIN_SLEEP_MS, UNREG_KEEPALIVE_MAX_SLEEP_MS);
      Some(KeepaliveStep::SleepMs(wait_ms))
    }
  }
}

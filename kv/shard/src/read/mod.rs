//! Epoch-wide historical retention, bounded reader leases, and durable floor proofs.

mod codec;
mod floor;
mod keepalive;
mod publish;
mod window;

use std::{cell::Cell, rc::Rc};

use anydb_spi_cache::BlockCache;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, HlcTs, ShardId};
use hio_sync::Notify;

pub(crate) use self::window::ReadWindow;
pub use self::{
  codec::{
    CoverageMember, CoverageRoster, GcFloorProof, MemberSafeReport, ReaderLease, ReaderRegReq,
  },
  keepalive::KeepaliveStep,
};
use self::{
  codec::{GuardRecord, publish_guard_record, read_protection_err},
  publish::{GuardPublishState, GuardWritePhase, PublishGuard},
};
use crate::{
  error::{ReadProtectionKind, ShardErr, ShardResult},
  mgr::{HeldShard, ShardMgr},
};

/// Duration in milliseconds added beyond a fixed read timestamp when persisting
/// a durable reservation ceiling. Kept at `400ms` (well under
/// `HlcClock::DEFAULT_MAX_DRIFT_MS = 500ms`) so snapshot reads coalesce without
/// triggering a durable EC read-guard write every few milliseconds.
pub const READ_RESERVE_MS: u64 = 400;
/// Remaining reservation margin in milliseconds at or below which a cached read
/// triggers a background ceiling prefetch so subsequent reads avoid blocking.
pub const READ_RESERVE_PREFETCH_LEAD_MS: u64 = 200;
const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);
const MAX_RETIRED_READER: usize = 4096;

/// Durable read guard publication phase for one shard epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadGuardPhase {
  /// Initial publication while inheriting a newly fenced epoch.
  Inherit,
  /// Upper ceiling expansion for a fixed read reservation.
  PublishCeiling,
  /// Rejection floor advancement backed by a full roster proof.
  PublishFloor,
}

impl ReadGuardPhase {
  /// Stable label used in diagnostics and errors.
  #[must_use]
  pub fn as_str(self) -> &'static str {
    match self {
      Self::Inherit => "inherit",
      Self::PublishCeiling => "publish_ceiling",
      Self::PublishFloor => "publish_floor",
    }
  }
}

impl From<GuardWritePhase> for ReadGuardPhase {
  fn from(phase: GuardWritePhase) -> Self {
    match phase {
      GuardWritePhase::Inherit => Self::Inherit,
      GuardWritePhase::PublishCeiling => Self::PublishCeiling,
      GuardWritePhase::PublishFloor => Self::PublishFloor,
    }
  }
}

/// First lost or cancelled durable read guard receipt for one shard epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadGuardLoss {
  /// Shard whose read guard receipt was lost.
  pub shard: ShardId,
  /// Epoch that owned the read guard write.
  pub epoch: Epoch,
  /// Publication phase interrupted by cancellation or receipt loss.
  pub phase: ReadGuardPhase,
  /// Cancellation or storage failure reason.
  pub reason: String,
}

impl ReadGuardLoss {
  /// Formatted first-loss detail for logs and errors.
  #[must_use]
  pub fn detail(&self) -> String {
    format!(
      "shard={}, epoch={}, phase={}, reason={}",
      self.shard,
      self.epoch,
      self.phase.as_str(),
      self.reason
    )
  }
}

/// Observed durable read guard publication state for one shard epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadGuardState {
  /// The durable read guard receipt is confirmed.
  Ready,
  /// A read guard write is awaiting its durable receipt.
  Pending {
    /// Publication phase currently in flight.
    phase: ReadGuardPhase,
  },
  /// The first receipt loss or cancellation is recorded and never overwritten.
  Lost(ReadGuardLoss),
}

#[derive(Debug, Clone)]
pub(super) struct ActiveRoster {
  pub(super) coverage_ver: u64,
  pub(super) digest: u64,
  pub(super) member_li: Vec<CoverageMember>,
}

impl ActiveRoster {
  pub(super) fn contains(&self, member: &CoverageMember) -> bool {
    self.member_li.binary_search(member).is_ok()
  }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct RegisteredReader {
  pub(super) token: u64,
  pub(super) member: CoverageMember,
  pub(super) read_ts: HlcTs,
  pub(super) expire_ms: u64,
  pub(super) in_flight: u64,
  pub(super) released: bool,
}

pub(super) struct InFlightFloorGuard<'a>(pub(super) &'a ReadWindow);

impl Drop for InFlightFloorGuard<'_> {
  fn drop(&mut self) {
    self.0.in_flight_floor_target.set(None);
  }
}

struct ReservePrefetchGuard<'a>(&'a ReadWindow);

impl Drop for ReservePrefetchGuard<'_> {
  fn drop(&mut self) {
    self.0.reserve_prefetch_queued.set(false);
  }
}

/// A single read admitted under one local lease incarnation.
/// Keep it across all awaits and validate it before returning the result.
#[must_use]
#[derive(Debug)]
pub struct ReadGuard {
  window: Rc<ReadWindow>,
  read_ts: HlcTs,
  pin_id: Option<u64>,
  reader_reg: Option<(u64, u64, u64)>,
}

impl Drop for ReadGuard {
  fn drop(&mut self) {
    if let Some(pin_id) = self.pin_id {
      self.window.local_pin_map.borrow_mut().remove(&pin_id);
    }
    if let Some((reader_id, token, _)) = self.reader_reg {
      let mut retired = false;
      {
        let mut map = self.window.reader_map.borrow_mut();
        if let Some(entry) = map.get_mut(&reader_id)
          && entry.token == token
        {
          entry.in_flight = entry.in_flight.saturating_sub(1);
          if entry.released && entry.in_flight == 0 {
            map.remove(&reader_id);
            retired = true;
          }
        }
      }
      if retired {
        self.window.retire_reader_id(reader_id);
      }
    }
  }
}

impl ReadGuard {
  /// Returns the shard ownership epoch bound to this guard.
  #[must_use]
  pub fn epoch(&self) -> Epoch {
    self.window.epoch
  }

  fn check<O, D, C>(&self, held: &HeldShard<O, D, C>, now_ms: u64) -> ShardResult<()> {
    held.check_active(now_ms)?;
    let shard = self.window.shard;
    let epoch = self.window.epoch;
    if held.lease.epoch != epoch || !Rc::ptr_eq(&held.read, &self.window) {
      return Err(ShardErr::Fenced {
        shard,
        expected: held.lease.epoch,
        actual: epoch,
      });
    }
    let floor = self.window.effective_floor();
    if self.read_ts != LATEST && self.read_ts < floor {
      return Err(ShardErr::SnapshotTooOld {
        shard,
        read_ts: self.read_ts,
        floor,
      });
    }
    if let Some((reader_id, token, expire_ms)) = self.reader_reg {
      if now_ms >= expire_ms {
        return Err(ShardErr::LeaseExpired(shard));
      }
      let map = self.window.reader_map.borrow();
      let Some(entry) = map.get(&reader_id) else {
        return Err(read_protection_err(
          shard,
          ReadProtectionKind::TerminalLease,
          "reader lease no longer active",
        ));
      };
      if entry.token != token || entry.released {
        return Err(read_protection_err(
          shard,
          ReadProtectionKind::TerminalLease,
          "reader lease superseded or released",
        ));
      }
      if now_ms >= entry.expire_ms {
        return Err(ShardErr::LeaseExpired(shard));
      }
    }
    Ok(())
  }
}

impl<O, D, C> ShardMgr<O, D, C> {
  fn held_window(&self, shard: ShardId, epoch: Epoch) -> Option<Rc<ReadWindow>> {
    let map = self.held_map.borrow();
    let held = map.get(&shard)?;
    if held.lease.epoch == epoch {
      Some(Rc::clone(&held.read))
    } else {
      None
    }
  }

  /// Returns formatted first-loss details when the read guard receipt at `epoch` was lost.
  pub fn unconfirmed_read_guard(&self, shard: ShardId, epoch: Epoch) -> Option<String> {
    self.held_window(shard, epoch)?.loss_detail()
  }

  /// Returns the first lost read guard receipt record for `shard` at `epoch`.
  pub fn read_guard_loss(&self, shard: ShardId, epoch: Epoch) -> Option<ReadGuardLoss> {
    match self.read_guard_state(shard, epoch)? {
      ReadGuardState::Lost(loss) => Some(loss),
      _ => None,
    }
  }

  /// Returns the observed durable read guard state for `shard` at `epoch`.
  pub fn read_guard_state(&self, shard: ShardId, epoch: Epoch) -> Option<ReadGuardState> {
    let window = self.held_window(shard, epoch)?;
    let state = window.publish_state.borrow();
    Some(match &*state {
      GuardPublishState::Ready(_) => ReadGuardState::Ready,
      GuardPublishState::InFlight { phase } => ReadGuardState::Pending {
        phase: (*phase).into(),
      },
      GuardPublishState::Lost(loss) => ReadGuardState::Lost(ReadGuardLoss {
        shard: loss.shard,
        epoch: loss.epoch,
        phase: loss.phase.into(),
        reason: loss.reason.to_string(),
      }),
    })
  }

  /// Returns whether a read guard write is currently in flight for `shard` at `epoch`.
  pub fn read_guard_in_flight(&self, shard: ShardId, epoch: Epoch) -> bool {
    self
      .held_window(shard, epoch)
      .is_some_and(|window| window.guard_in_flight())
  }

  pub(super) fn window_for(
    &self,
    shard: ShardId,
    epoch: Epoch,
    now_ms: u64,
  ) -> ShardResult<Rc<ReadWindow>> {
    let map = self.held_map.borrow();
    let held = map.get(&shard).ok_or(ShardErr::ShardNotHeld(shard))?;
    if held.lease.epoch != epoch {
      return Err(ShardErr::Fenced {
        shard,
        expected: held.lease.epoch,
        actual: epoch,
      });
    }
    held.check_active(now_ms)?;
    Ok(Rc::clone(&held.read))
  }

  pub(super) fn check_window_active(
    &self,
    window: &Rc<ReadWindow>,
    now_ms: u64,
  ) -> ShardResult<()> {
    let map = self.held_map.borrow();
    let held = map
      .get(&window.shard)
      .ok_or(ShardErr::ShardNotHeld(window.shard))?;
    held.check_active(now_ms)?;
    if held.lease.epoch != window.epoch || !Rc::ptr_eq(&held.read, window) {
      return Err(ShardErr::Fenced {
        shard: window.shard,
        expected: held.lease.epoch,
        actual: window.epoch,
      });
    }
    Ok(())
  }

  /// Joins the current epoch's pinned interval and checks its inclusive floor.
  /// The caller supplies the same live monotonic clock used for engine access.
  pub fn admit_read(
    &self,
    shard: ShardId,
    epoch: Epoch,
    read_ts: HlcTs,
    now_ms: u64,
  ) -> ShardResult<ReadGuard> {
    let map = self.held_map.borrow();
    let held = map.get(&shard).ok_or(ShardErr::ShardNotHeld(shard))?;
    if held.lease.epoch != epoch {
      return Err(ShardErr::Fenced {
        shard,
        expected: held.lease.epoch,
        actual: epoch,
      });
    }
    let mut guard = ReadGuard {
      window: Rc::clone(&held.read),
      read_ts,
      pin_id: None,
      reader_reg: None,
    };
    guard.check(held, now_ms)?;
    if read_ts != LATEST {
      let pin_id = held.read.alloc_id();
      held.read.local_pin_map.borrow_mut().insert(pin_id, read_ts);
      guard.pin_id = Some(pin_id);
    }
    Ok(guard)
  }

  /// Admits one local read bound to an active registered [`ReaderLease`].
  pub fn admit_registered_read(&self, lease: &ReaderLease, now_ms: u64) -> ShardResult<ReadGuard> {
    let map = self.held_map.borrow();
    let held = map
      .get(&lease.shard)
      .ok_or(ShardErr::ShardNotHeld(lease.shard))?;
    if held.lease.epoch != lease.epoch {
      return Err(ShardErr::Fenced {
        shard: lease.shard,
        expected: held.lease.epoch,
        actual: lease.epoch,
      });
    }
    held.check_active(now_ms)?;
    if now_ms >= lease.expire_ms {
      return Err(ShardErr::LeaseExpired(lease.shard));
    }
    if held.read.floor_uncertain.get() && !held.read.guard_in_flight() {
      return Err(held.read.transient("unconfirmed read floor"));
    }
    let floor = held.read.effective_floor();
    if lease.read_ts < floor {
      return Err(ShardErr::SnapshotTooOld {
        shard: lease.shard,
        read_ts: lease.read_ts,
        floor,
      });
    }
    let mut reader_map = held.read.reader_map.borrow_mut();
    let Some(entry) = reader_map.get_mut(&lease.reader_id) else {
      return Err(if now_ms >= lease.expire_ms {
        ShardErr::LeaseExpired(lease.shard)
      } else {
        held.read.terminal_lease("reader lease is not active")
      });
    };
    if entry.token != lease.token || entry.released || entry.member != lease.member {
      return Err(
        held
          .read
          .terminal_lease("reader lease superseded, released, or mismatched"),
      );
    }
    if now_ms >= entry.expire_ms {
      return Err(ShardErr::LeaseExpired(lease.shard));
    }
    entry.in_flight = entry.in_flight.saturating_add(1);
    Ok(ReadGuard {
      window: Rc::clone(&held.read),
      read_ts: entry.read_ts,
      pin_id: None,
      reader_reg: Some((lease.reader_id, entry.token, entry.expire_ms)),
    })
  }

  /// Validates that an existing [`ReaderLease`] remains active, unexpired, and above the floor.
  pub fn validate_reader(&self, lease: &ReaderLease, now_ms: u64) -> ShardResult<()> {
    let map = self.held_map.borrow();
    let held = map
      .get(&lease.shard)
      .ok_or(ShardErr::ShardNotHeld(lease.shard))?;
    if held.lease.epoch != lease.epoch {
      return Err(ShardErr::Fenced {
        shard: lease.shard,
        expected: held.lease.epoch,
        actual: lease.epoch,
      });
    }
    held.check_active(now_ms)?;
    if now_ms >= lease.expire_ms {
      return Err(ShardErr::LeaseExpired(lease.shard));
    }
    if held.read.floor_uncertain.get() && !held.read.guard_in_flight() {
      return Err(held.read.transient("unconfirmed read floor"));
    }
    let floor = held.read.effective_floor();
    if lease.read_ts < floor {
      return Err(ShardErr::SnapshotTooOld {
        shard: lease.shard,
        read_ts: lease.read_ts,
        floor,
      });
    }
    let reader_map = held.read.reader_map.borrow();
    let Some(entry) = reader_map.get(&lease.reader_id) else {
      return Err(held.read.terminal_lease("reader lease is not active"));
    };
    if entry.token != lease.token || entry.released || entry.member != lease.member {
      return Err(
        held
          .read
          .terminal_lease("reader lease superseded, released, or mismatched"),
      );
    }
    if now_ms >= entry.expire_ms {
      return Err(ShardErr::LeaseExpired(lease.shard));
    }
    Ok(())
  }

  /// Rejects results from expired, draining, revoked or replaced ownership.
  pub fn validate_read(&self, guard: &ReadGuard, now_ms: u64) -> ShardResult<()> {
    let shard = guard.window.shard;
    let map = self.held_map.borrow();
    let held = map.get(&shard).ok_or(ShardErr::ShardNotHeld(shard))?;
    guard.check(held, now_ms)
  }

  /// Claims a one-shot background ceiling extension when `guard` hits the cached
  /// fast path within [`READ_RESERVE_PREFETCH_LEAD_MS`] of `window.reserved`.
  pub fn try_claim_reserve_prefetch(&self, guard: &ReadGuard) -> bool {
    if guard.read_ts == LATEST || guard.read_ts == HlcTs::ZERO {
      return false;
    }
    let window = &guard.window;
    if window.reserve_prefetch_queued.get() || window.reserve_flight.borrow().is_some() {
      return false;
    }
    let reserved = window.reserved.get();
    if guard.read_ts > reserved {
      return false;
    }
    if reserved
      .physical_ms
      .saturating_sub(guard.read_ts.physical_ms)
      > READ_RESERVE_PREFETCH_LEAD_MS
    {
      return false;
    }
    window.reserve_prefetch_queued.set(true);
    true
  }

  /// Clears the queued prefetch flag when spawning a claimed prefetch fails.
  pub fn clear_reserve_prefetch_queued(&self, guard: &ReadGuard) {
    guard.window.reserve_prefetch_queued.set(false);
  }
}

#[derive(Debug)]
struct ReserveFlight {
  done: Cell<bool>,
  notify: Notify,
}

struct ReserveFlightGuard {
  window: Rc<ReadWindow>,
  flight: Rc<ReserveFlight>,
}

impl Drop for ReserveFlightGuard {
  fn drop(&mut self) {
    self.flight.done.set(true);
    self.flight.notify.notify_waiter_li();
    let mut slot = self.window.reserve_flight.borrow_mut();
    if slot
      .as_ref()
      .is_some_and(|cur| Rc::ptr_eq(cur, &self.flight))
    {
      *slot = None;
    }
  }
}

impl<O: ObjStore + Clone, D, C: BlockCache + Clone> ShardMgr<O, D, C> {
  /// Validates `guard` synchronously and advances `served_through` in place when
  /// the read timestamp is `LATEST` or already covered by `reserved`.
  /// Returns `Ok(false)` only when extending `reserved` requires durable async I/O.
  pub fn try_reserve_read_cached(&self, guard: &ReadGuard) -> ShardResult<bool> {
    self.validate_read(guard, self.try_current_cached_now_ms()?)?;
    if guard.read_ts == LATEST {
      return Ok(true);
    }
    let window = &guard.window;
    if guard.read_ts <= window.reserved.get() {
      window.served.set(window.served.get().max(guard.read_ts));
      return Ok(true);
    }
    Ok(false)
  }

  /// Validates `guard` synchronously and attempts to admit an unleased read
  /// using in-memory `served_through` without persisting `read.guard`.
  ///
  /// Returns `Ok(true)` only when `read_ts` is `LATEST`/`ZERO`, already covered
  /// by the durable `reserved` ceiling or `floor`, or strictly within the held
  /// lease's remaining monotonic lifetime minus `2 * max_drift_ms + 100ms` so
  /// a crash and successor takeover cannot commit at `<= read_ts`.
  /// Returns `Ok(false)` when durable `read.guard` persistence is required.
  pub fn try_reserve_ephemeral_read(
    &self,
    guard: &ReadGuard,
    max_drift_ms: u64,
  ) -> ShardResult<bool> {
    // Anchor remaining lease lifetime to the fresh monotonic clock so it matches
    // `try_current_wall_ms()` instead of inflating the window with stale tick cache.
    let mono_now_ms = self.try_current_fresh_now_ms()?;
    let shard = guard.window.shard;
    let lease_expire_ms = {
      let map = self.held_map.borrow();
      let held = map.get(&shard).ok_or(ShardErr::ShardNotHeld(shard))?;
      guard.check(held, mono_now_ms)?;
      held.lease.expire_ms
    };
    if guard.read_ts == LATEST || guard.read_ts == HlcTs::ZERO {
      return Ok(true);
    }
    let window = &guard.window;
    if let Some(detail) = window.loss_detail() {
      return Err(window.transient(&format!("unconfirmed read ceiling ({detail})")));
    }
    if window.floor_uncertain.get() && !window.guard_in_flight() {
      return Err(window.transient("unconfirmed read floor"));
    }
    if guard.read_ts <= window.reserved.get() || guard.read_ts <= window.floor.get() {
      window.served.set(window.served.get().max(guard.read_ts));
      return Ok(true);
    }
    let wall_now_ms = self.try_current_wall_ms()?;
    let remaining_ms = lease_expire_ms.saturating_sub(mono_now_ms);
    let margin_ms = max_drift_ms.saturating_mul(2).saturating_add(100);
    let Some(lease_wall_end_ms) = wall_now_ms.checked_add(remaining_ms) else {
      return Ok(false);
    };
    if remaining_ms > margin_ms
      && guard.read_ts.physical_ms < lease_wall_end_ms.saturating_sub(margin_ms)
    {
      window.served.set(window.served.get().max(guard.read_ts));
      return Ok(true);
    }
    Ok(false)
  }

  async fn publish_reserved_ceiling(
    &self,
    window: &Rc<ReadWindow>,
    target_upper: HlcTs,
    guard: Option<&ReadGuard>,
  ) -> ShardResult<()> {
    let is_satisfied = || -> ShardResult<bool> {
      if let Some(g) = guard {
        self.try_reserve_read_cached(g)
      } else {
        self.check_window_active(window, self.try_current_fresh_now_ms()?)?;
        Ok(target_upper <= window.reserved.get())
      }
    };
    loop {
      if is_satisfied()? {
        return Ok(());
      }
      let flight = { window.reserve_flight.borrow().clone() };
      if let Some(flight) = flight {
        if !flight.done.get() {
          // Wait for the in-flight durable ceiling batch and wake all waiters together.
          flight.notify.notified().await;
        }
        continue;
      }
      let _guard_write = window.guard_write_lock.lock().await;
      if is_satisfied()? {
        return Ok(());
      }
      if window.reserve_flight.borrow().is_some() {
        continue;
      }
      // Cancellation or an ambiguous receipt disables further expansion
      // until a new owner has fenced and inherited the durable generation.
      let previous = window.begin_guard_publish(GuardWritePhase::PublishCeiling, "read ceiling")?;
      let flight = Rc::new(ReserveFlight {
        done: Cell::new(false),
        notify: Notify::new(),
      });
      *window.reserve_flight.borrow_mut() = Some(Rc::clone(&flight));
      let flight_guard = ReserveFlightGuard {
        window: Rc::clone(window),
        flight,
      };
      let next_state = GuardRecord {
        reserved: target_upper,
        ..window.guard_record()
      };
      let publish = PublishGuard::new(window, GuardWritePhase::PublishCeiling);
      let result = match publish_guard_record(
        &self.obj,
        &window.key,
        (&window.scope, window.shard, window.epoch),
        previous,
        &next_state,
      )
      .await
      {
        Ok(current) => {
          // The confirmed receipt belongs to this window even if the requesting
          // reader expired during I/O. Only a valid reader may advance served.
          publish.confirm(current);
          window.reserved.set(target_upper);
          if let Some(g) = guard {
            self
              .validate_read(g, self.try_current_fresh_now_ms()?)
              .map(|()| {
                window.served.set(window.served.get().max(g.read_ts));
              })
          } else {
            Ok(())
          }
        }
        Err(err) => {
          publish.fail(err.to_string().into());
          Err(err)
        }
      };
      drop(_guard_write);
      drop(flight_guard);
      return result;
    }
  }

  /// Reserves a fixed timestamp before reading data. Latest reads never close
  /// time. The caller must still validate the guard before returning the result.
  /// Concurrent readers on one shard coalesce behind the single durable batch.
  pub async fn reserve_read(&self, guard: &ReadGuard) -> ShardResult<()> {
    if self.try_reserve_read_cached(guard)? {
      return Ok(());
    }
    let window = &guard.window;
    let _ = guard
      .read_ts
      .physical_ms
      .checked_add(READ_RESERVE_MS)
      .ok_or_else(|| window.invalid("read ceiling overflow"))?;
    let wall_now_ms = self.try_current_wall_ms()?;
    let target_ms = wall_now_ms
      .checked_add(READ_RESERVE_MS)
      .ok_or_else(|| window.invalid("read ceiling overflow"))?;
    let capped = HlcTs::new(target_ms, 0);
    let target_upper = if guard.read_ts < capped {
      capped
    } else {
      let next_ms = guard
        .read_ts
        .physical_ms
        .checked_add(1)
        .ok_or_else(|| window.invalid("read ceiling overflow"))?;
      HlcTs::new(next_ms, 0)
    };
    self
      .publish_reserved_ceiling(window, target_upper, Some(guard))
      .await
  }

  /// Extends the durable reservation ceiling in the background up to `ceiling_ms`
  /// without advancing `served_through`.
  pub async fn prefetch_reserve_read(
    &self,
    shard: ShardId,
    epoch: Epoch,
    ceiling_ms: u64,
  ) -> ShardResult<()> {
    let held_window = self.held_window(shard, epoch);
    let _clear_guard = held_window.as_deref().map(ReservePrefetchGuard);
    let now_ms = self.try_current_fresh_now_ms()?;
    let window = self.window_for(shard, epoch, now_ms)?;
    let wall_now_ms = self.try_current_wall_ms()?;
    let max_ceiling_ms = wall_now_ms
      .checked_add(READ_RESERVE_MS)
      .ok_or_else(|| window.invalid("read ceiling overflow"))?;
    if ceiling_ms > max_ceiling_ms {
      return Err(window.invalid("read ceiling exceeds reserve bound"));
    }
    let target_upper = HlcTs::new(ceiling_ms, 0);
    if target_upper > window.reserved.get() {
      self
        .publish_reserved_ceiling(&window, target_upper, None)
        .await?;
    }
    Ok(())
  }

  /// Inclusive write exclusion boundary for this shard incarnation.
  pub fn served_through(&self, shard: ShardId, epoch: Epoch) -> ShardResult<HlcTs> {
    let map = self.held_map.borrow();
    let held = map.get(&shard).ok_or(ShardErr::ShardNotHeld(shard))?;
    if held.lease.epoch != epoch {
      return Err(ShardErr::Fenced {
        shard,
        expected: held.lease.epoch,
        actual: epoch,
      });
    }
    held.check_active(self.try_current_cached_now_ms()?)?;
    Ok(held.read.served.get())
  }
}

//! Per-epoch read window state and durable inheritance.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_type::{Epoch, HlcTs, ShardId};
use bounded_dedup::BoundedDedup;
use hio_sync::Mutex;
use ihash::{HashMap, HashMapExt};

use super::{
  ActiveRoster, CoverageMember, LATEST, MAX_RETIRED_READER, RegisteredReader, ReserveFlight,
  codec::{
    GuardRecord, MemberSafeReport, ROSTER_DIGEST_LEN, ZERO_ROSTER_DIGEST, invalid_read_protection,
    load_inherited_roster, publish_guard_record, read_protection_err, storage_err,
  },
  publish::{
    GuardPublishState, GuardReceiptLoss, GuardWritePhase, PublishGuard, RosterPublishState,
    RosterReceiptLoss, RosterWritePhase,
  },
};
use crate::error::{ReadProtectionKind, ShardErr, ShardResult};

/// Pin the entire admissible interval for the epoch. Neither dropping the last
/// local guard nor losing contact with the prior owner proves global quiescence.
#[derive(Debug)]
pub(crate) struct ReadWindow {
  pub(super) shard: ShardId,
  pub(super) epoch: Epoch,
  pub(super) key: ObjKey,
  pub(super) roster_key: ObjKey,
  pub(super) scope: Box<str>,
  pub(super) op_lock: Mutex<()>,
  pub(super) guard_write_lock: Mutex<()>,
  pub(super) publish_state: RefCell<GuardPublishState>,
  pub(super) roster_publish_state: RefCell<RosterPublishState>,
  pub(super) floor: Cell<HlcTs>,
  pub(super) reserved: Cell<HlcTs>,
  pub(super) served: Cell<HlcTs>,
  pub(super) floor_uncertain: Cell<bool>,
  pub(super) uncertain_floor_ceiling: Cell<HlcTs>,
  pub(super) in_flight_floor_target: Cell<Option<HlcTs>>,
  pub(super) published_coverage_ver: Cell<u64>,
  pub(super) published_roster_member_cnt: Cell<u32>,
  pub(super) published_roster_digest: Cell<[u8; ROSTER_DIGEST_LEN]>,
  pub(super) proof_epoch: Cell<u64>,
  pub(super) proof_expire_ms: Cell<u64>,
  pub(super) roster_version: Cell<u64>,
  pub(super) inherited_coverage_ver: Cell<u64>,
  pub(super) inherited_roster_digest: Cell<[u8; ROSTER_DIGEST_LEN]>,
  pub(super) active_roster: RefCell<Option<ActiveRoster>>,
  pub(super) reader_map: RefCell<HashMap<u64, RegisteredReader>>,
  pub(super) retired_reader_set: RefCell<BoundedDedup<u64>>,
  pub(super) local_pin_map: RefCell<HashMap<u64, HlcTs>>,
  pub(super) member_reports: RefCell<HashMap<CoverageMember, MemberSafeReport>>,
  pub(super) reserve_flight: RefCell<Option<Rc<ReserveFlight>>>,
  pub(super) reserve_prefetch_queued: Cell<bool>,
  next_id: Cell<u64>,
}

impl ReadWindow {
  pub(super) fn invalid(&self, reason: &str) -> ShardErr {
    invalid_read_protection(self.shard, reason)
  }

  pub(super) fn transient(&self, reason: &str) -> ShardErr {
    read_protection_err(self.shard, ReadProtectionKind::Transient, reason)
  }

  pub(super) fn terminal_lease(&self, reason: &str) -> ShardErr {
    read_protection_err(self.shard, ReadProtectionKind::TerminalLease, reason)
  }

  pub(super) fn alloc_id(&self) -> u64 {
    let next = self.next_id.get().wrapping_add(1).max(1);
    self.next_id.set(next);
    next
  }

  pub(super) fn effective_floor(&self) -> HlcTs {
    let mut floor = self.floor.get();
    if self.floor_uncertain.get() {
      floor = floor.max(self.uncertain_floor_ceiling.get());
    }
    if let Some(target) = self.in_flight_floor_target.get() {
      floor = floor.max(target);
    }
    floor
  }

  pub(super) fn guard_record(&self) -> GuardRecord {
    GuardRecord {
      floor: self.floor.get(),
      reserved: self.reserved.get(),
      coverage_ver: self.published_coverage_ver.get(),
      roster_member_cnt: self.published_roster_member_cnt.get(),
      roster_digest: self.published_roster_digest.get(),
      proof_epoch: self.proof_epoch.get(),
    }
  }

  pub(super) fn guard_ready(&self) -> bool {
    matches!(&*self.publish_state.borrow(), GuardPublishState::Ready(_))
  }

  pub(super) fn guard_in_flight(&self) -> bool {
    matches!(
      &*self.publish_state.borrow(),
      GuardPublishState::InFlight { .. }
    )
  }

  pub(super) fn loss_detail(&self) -> Option<String> {
    match &*self.publish_state.borrow() {
      GuardPublishState::Lost(loss) => Some(loss.detail()),
      _ => None,
    }
  }

  pub(super) fn guard_blocked_err(&self, label: &str) -> Option<ShardErr> {
    let state = self.publish_state.borrow();
    state
      .block_reason(self.shard, self.epoch, label)
      .map(|reason| self.transient(&reason))
  }

  pub(super) fn begin_guard_publish(
    &self,
    phase: GuardWritePhase,
    label: &str,
  ) -> ShardResult<u64> {
    let mut state = self.publish_state.borrow_mut();
    let previous = match &*state {
      GuardPublishState::Ready(version) => *version,
      other => {
        let reason = other
          .block_reason(self.shard, self.epoch, label)
          .unwrap_or_else(|| format!("unconfirmed {label}"));
        return Err(self.transient(&reason));
      }
    };
    *state = GuardPublishState::InFlight { phase };
    Ok(previous)
  }

  pub(super) fn confirm_publish(&self, version: u64) {
    *self.publish_state.borrow_mut() = GuardPublishState::Ready(version);
  }

  pub(super) fn record_loss(&self, phase: GuardWritePhase, reason: Box<str>) {
    let mut state = self.publish_state.borrow_mut();
    if matches!(&*state, GuardPublishState::Lost(_)) {
      return;
    }
    let loss = GuardReceiptLoss::new(self.shard, self.epoch, phase, reason);
    *state = GuardPublishState::Lost(loss);
  }

  pub(super) fn roster_ready(&self) -> bool {
    matches!(
      &*self.roster_publish_state.borrow(),
      RosterPublishState::Ready(_)
    )
  }

  pub(super) fn roster_blocked_err(&self, label: &str) -> Option<ShardErr> {
    let state = self.roster_publish_state.borrow();
    state
      .block_reason(self.shard, self.epoch, label)
      .map(|reason| self.transient(&reason))
  }

  pub(super) fn begin_roster_publish(
    &self,
    phase: RosterWritePhase,
    label: &str,
  ) -> ShardResult<u64> {
    let mut state = self.roster_publish_state.borrow_mut();
    let previous = match &*state {
      RosterPublishState::Ready(version) => *version,
      other => {
        let reason = other
          .block_reason(self.shard, self.epoch, label)
          .unwrap_or_else(|| format!("unconfirmed {label}"));
        return Err(self.transient(&reason));
      }
    };
    *state = RosterPublishState::InFlight { phase };
    Ok(previous)
  }

  pub(super) fn confirm_roster_publish(&self, version: u64) {
    *self.roster_publish_state.borrow_mut() = RosterPublishState::Ready(version);
  }

  pub(super) fn record_roster_loss(&self, phase: RosterWritePhase, reason: Box<str>) {
    let mut state = self.roster_publish_state.borrow_mut();
    if matches!(&*state, RosterPublishState::Lost(_)) {
      return;
    }
    *state = RosterPublishState::Lost(RosterReceiptLoss::new(
      self.shard, self.epoch, phase, reason,
    ));
  }

  pub(super) fn retire_reader_id(&self, reader_id: u64) {
    self.retired_reader_set.borrow_mut().insert(reader_id);
  }

  pub(super) fn retire_expired_idle_readers(&self, now_ms: u64) {
    let mut expired_li = Vec::new();
    {
      let mut map = self.reader_map.borrow_mut();
      for (&reader_id, entry) in map.iter() {
        if entry.in_flight == 0 && (entry.released || now_ms >= entry.expire_ms) {
          expired_li.push(reader_id);
        }
      }
      for reader_id in &expired_li {
        map.remove(reader_id);
      }
    }
    for reader_id in expired_li {
      self.retire_reader_id(reader_id);
    }
  }

  pub(super) fn min_pinned_ts(&self) -> Option<HlcTs> {
    let mut min_ts: Option<HlcTs> = None;
    for entry in self.reader_map.borrow().values() {
      min_ts = Some(min_ts.map_or(entry.read_ts, |cur| cur.min(entry.read_ts)));
    }
    for &pin_ts in self.local_pin_map.borrow().values() {
      if pin_ts != LATEST {
        min_ts = Some(min_ts.map_or(pin_ts, |cur| cur.min(pin_ts)));
      }
    }
    min_ts
  }

  pub(crate) async fn inherit(
    obj: &impl ObjStore,
    shard: ShardId,
    epoch: Epoch,
    scope: Box<str>,
  ) -> ShardResult<Rc<Self>> {
    let key =
      ObjKey::parse(&format!("shard/{}/read.guard", shard.0)).map_err(|e| storage_err(shard, e))?;
    let roster_key = ObjKey::parse(&format!("shard/{}/read.roster", shard.0))
      .map_err(|e| storage_err(shard, e))?;
    let window = Self {
      shard,
      epoch,
      key,
      roster_key,
      scope,
      op_lock: Mutex::new(()),
      guard_write_lock: Mutex::new(()),
      publish_state: RefCell::new(GuardPublishState::InFlight {
        phase: GuardWritePhase::Inherit,
      }),
      roster_publish_state: RefCell::new(RosterPublishState::Ready(0)),
      floor: Cell::new(HlcTs::ZERO),
      reserved: Cell::new(HlcTs::ZERO),
      served: Cell::new(HlcTs::ZERO),
      floor_uncertain: Cell::new(false),
      uncertain_floor_ceiling: Cell::new(HlcTs::ZERO),
      in_flight_floor_target: Cell::new(None),
      published_coverage_ver: Cell::new(0),
      published_roster_member_cnt: Cell::new(0),
      published_roster_digest: Cell::new(ZERO_ROSTER_DIGEST),
      proof_epoch: Cell::new(0),
      proof_expire_ms: Cell::new(0),
      roster_version: Cell::new(0),
      inherited_coverage_ver: Cell::new(0),
      inherited_roster_digest: Cell::new(ZERO_ROSTER_DIGEST),
      active_roster: RefCell::new(None),
      reader_map: RefCell::new(HashMap::new()),
      retired_reader_set: RefCell::new(BoundedDedup::new(MAX_RETIRED_READER)),
      local_pin_map: RefCell::new(HashMap::new()),
      member_reports: RefCell::new(HashMap::new()),
      reserve_flight: RefCell::new(None),
      reserve_prefetch_queued: Cell::new(false),
      next_id: Cell::new(0),
    };
    let (previous, state) = match obj.get(&window.key).await {
      Ok(raw) => {
        if raw.meta.epoch >= epoch {
          return Err(ShardErr::Fenced {
            shard,
            expected: raw.meta.epoch,
            actual: epoch,
          });
        }
        if raw.meta.epoch == Epoch(0) || raw.meta.version == 0 {
          return Err(window.invalid("invalid read record"));
        }
        GuardRecord::verify_meta(shard, &window.key, &raw.meta, &raw.data)?;
        (
          raw.meta.version,
          GuardRecord::decode(shard, raw.meta.epoch, &raw.data)?,
        )
      }
      // Only a fresh shard without a durable guard record may start empty.
      Err(ObjErr::NotFound) => (0, GuardRecord::default()),
      Err(err) => return Err(storage_err(shard, err)),
    };
    // Validate the durable roster before publishing the inherited guard.
    let (roster_version, active_roster) =
      load_inherited_roster(obj, &window.roster_key, shard, epoch, &state).await?;
    let publish = PublishGuard::new(&window, GuardWritePhase::Inherit);
    let version = match publish_guard_record(
      obj,
      &window.key,
      (&window.scope, shard, epoch),
      previous,
      &state,
    )
    .await
    {
      Ok(version) => version,
      Err(err) => {
        publish.fail(err.to_string().into());
        return Err(err);
      }
    };
    publish.confirm(version);
    window.floor.set(state.floor);
    window.reserved.set(state.reserved);
    // The previous owner's exact usage within its reservation is unknowable.
    window.served.set(state.reserved.max(state.floor));
    window.published_coverage_ver.set(state.coverage_ver);
    window
      .published_roster_member_cnt
      .set(state.roster_member_cnt);
    window.published_roster_digest.set(state.roster_digest);
    window.proof_epoch.set(state.proof_epoch);
    let (inherited_ver, inherited_digest) = match active_roster.as_ref() {
      Some(roster) => (roster.coverage_ver, roster.digest),
      None => (state.coverage_ver, state.roster_digest),
    };
    window.roster_version.set(roster_version);
    *window.roster_publish_state.borrow_mut() = RosterPublishState::Ready(roster_version);
    window.inherited_coverage_ver.set(inherited_ver);
    window.inherited_roster_digest.set(inherited_digest);
    *window.active_roster.borrow_mut() = active_roster;
    Ok(Rc::new(window))
  }
}

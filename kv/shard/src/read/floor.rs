//! Shard-level roster coverage proofs, reader lease registration, and floor advancement.

use anydb_spi_cache::BlockCache;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, HlcTs, ShardId};
use ihash::{HashMap, HashMapExt};

use super::{
  ActiveRoster, InFlightFloorGuard, LATEST, RegisteredReader,
  codec::{
    CoverageMember, CoverageRoster, GcFloorProof, GuardRecord, MemberSafeReport, ROSTER_DIGEST_LEN,
    ReaderLease, ReaderRegReq, RosterRecord, invalid_read_protection, publish_guard_record,
    publish_roster_record,
  },
  publish::{GuardWritePhase, PublishGuard, PublishRoster, RosterWritePhase},
};
use crate::{
  error::{ShardErr, ShardResult},
  mgr::ShardMgr,
};

impl<O: ObjStore + Clone, D, C: BlockCache + Clone> ShardMgr<O, D, C> {
  /// Returns the current durable rejection floor for `shard` at `epoch`.
  pub fn read_floor(&self, shard: ShardId, epoch: Epoch) -> ShardResult<HlcTs> {
    let now_ms = self.try_current_cached_now_ms()?;
    let window = self.window_for(shard, epoch, now_ms)?;
    Ok(window.floor.get())
  }

  /// Returns the inherited coverage version and roster digest for `shard` at `epoch`.
  pub fn inherited_coverage(
    &self,
    shard: ShardId,
    epoch: Epoch,
  ) -> ShardResult<Option<(u64, [u8; ROSTER_DIGEST_LEN])>> {
    let now_ms = self.try_current_cached_now_ms()?;
    let window = self.window_for(shard, epoch, now_ms)?;
    let inherited_ver = window.inherited_coverage_ver.get();
    if inherited_ver == 0 {
      return Ok(None);
    }
    Ok(Some((inherited_ver, window.inherited_roster_digest.get())))
  }

  /// Returns the active coverage roster version and digest for `shard` at `epoch`.
  pub fn active_coverage(
    &self,
    shard: ShardId,
    epoch: Epoch,
  ) -> ShardResult<Option<(u64, [u8; ROSTER_DIGEST_LEN])>> {
    let now_ms = self.try_current_cached_now_ms()?;
    let window = self.window_for(shard, epoch, now_ms)?;
    if !window.roster_ready() {
      return Ok(None);
    }
    let roster_borrow = window.active_roster.borrow();
    Ok(
      roster_borrow
        .as_ref()
        .map(|roster| (roster.coverage_ver, roster.digest)),
    )
  }

  /// Returns the active coverage version and complete sorted roster for `shard` at `epoch`.
  ///
  /// Returns `None` while the roster publication is unconfirmed or lost so callers building
  /// member safe-point reports fail closed instead of advancing a read floor without proof.
  pub fn active_coverage_roster(
    &self,
    shard: ShardId,
    epoch: Epoch,
  ) -> ShardResult<Option<(u64, Vec<CoverageMember>)>> {
    let now_ms = self.try_current_cached_now_ms()?;
    let window = self.window_for(shard, epoch, now_ms)?;
    if !window.roster_ready() {
      return Ok(None);
    }
    let roster_borrow = window.active_roster.borrow();
    Ok(
      roster_borrow
        .as_ref()
        .map(|roster| (roster.coverage_ver, roster.member_li.clone())),
    )
  }

  /// Returns an active verifiable GC safe-point proof only when full roster coverage
  /// has been proven for the current epoch and active coverage version.
  pub fn authorized_gc_floor(
    &self,
    shard: ShardId,
    epoch: Epoch,
  ) -> ShardResult<Option<GcFloorProof>> {
    let now_ms = self.try_current_fresh_now_ms()?;
    let window = self.window_for(shard, epoch, now_ms)?;
    if window.floor_uncertain.get() || !window.guard_ready() || !window.roster_ready() {
      return Ok(None);
    }
    let floor = window.floor.get();
    if floor == HlcTs::ZERO || window.proof_epoch.get() != epoch.0 {
      return Ok(None);
    }
    if now_ms >= window.proof_expire_ms.get() {
      return Ok(None);
    }
    let roster_borrow = window.active_roster.borrow();
    let Some(roster) = roster_borrow.as_ref() else {
      return Ok(None);
    };
    let member_cnt = u32::try_from(roster.member_li.len())
      .map_err(|_| window.invalid("invalid roster member count"))?;
    if window.published_coverage_ver.get() != roster.coverage_ver
      || window.published_roster_member_cnt.get() != member_cnt
      || window.published_roster_digest.get() != roster.digest
    {
      return Ok(None);
    }
    if let Some(min_pin) = window.min_pinned_ts()
      && min_pin < floor
    {
      return Ok(None);
    }
    Ok(Some(GcFloorProof {
      shard,
      epoch,
      coverage_ver: roster.coverage_ver,
      floor,
    }))
  }

  /// Installs or advances the authoritative member coverage roster for `shard` at `epoch`.
  /// The roster is durably committed under the epoch fence before it becomes active.
  pub async fn set_coverage_roster(
    &self,
    shard: ShardId,
    epoch: Epoch,
    roster: CoverageRoster,
  ) -> ShardResult<()> {
    let (member_li, digest) = roster.canonicalize(shard)?;
    let now_ms = self.try_current_fresh_now_ms()?;
    let window = self.window_for(shard, epoch, now_ms)?;
    let _op = window.op_lock.lock().await;
    self.check_window_active(&window, self.try_current_fresh_now_ms()?)?;
    // A poisoned roster is reported before any monotonicity or digest check so
    // retries with lower versions still surface the unconfirmed receipt.
    if let Some(err) = window.roster_blocked_err("read roster") {
      return Err(err);
    }
    {
      let active = window.active_roster.borrow();
      if let Some(cur) = active.as_ref() {
        if roster.coverage_ver < cur.coverage_ver {
          return Err(window.invalid("coverage version must advance monotonically"));
        }
        if roster.coverage_ver == cur.coverage_ver && digest != cur.digest {
          return Err(window.invalid("coverage roster changed without advancing version"));
        }
      } else {
        let inherited_ver = window.inherited_coverage_ver.get();
        if inherited_ver > 0 {
          if roster.coverage_ver < inherited_ver {
            return Err(window.invalid("coverage version regressed below inherited state"));
          }
          if roster.coverage_ver == inherited_ver && digest != window.inherited_roster_digest.get()
          {
            return Err(window.invalid("coverage roster changed without advancing version"));
          }
        }
      }
    }
    let state = RosterRecord {
      coverage_ver: roster.coverage_ver,
      digest,
      member_li,
    };
    let previous = window.begin_roster_publish(RosterWritePhase::Install, "read roster")?;
    let publish = PublishRoster::new(&window, RosterWritePhase::Install);
    let version = match publish_roster_record(
      &self.obj,
      &window.roster_key,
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
    self.check_window_active(&window, self.try_current_fresh_now_ms()?)?;
    window.roster_version.set(version);
    *window.active_roster.borrow_mut() = Some(ActiveRoster {
      coverage_ver: state.coverage_ver,
      digest,
      member_li: state.member_li,
    });
    Ok(())
  }

  /// Records one member's safe-point report stamped by the shard owner's clock.
  ///
  /// The caller-supplied observation timestamp is replaced with the owner's current
  /// monotonic millisecond so remote reporters cannot forge report freshness.
  pub async fn submit_member_safe_report(
    &self,
    shard: ShardId,
    epoch: Epoch,
    mut report: MemberSafeReport,
  ) -> ShardResult<()> {
    let now_ms = self.try_current_fresh_now_ms()?;
    let window = self.window_for(shard, epoch, now_ms)?;
    let _op = window.op_lock.lock().await;
    let cur_ms = self.try_current_fresh_now_ms()?;
    self.check_window_active(&window, cur_ms)?;
    if let Some(err) = window.roster_blocked_err("read roster") {
      return Err(err);
    }
    let coverage_ver = {
      let roster_borrow = window.active_roster.borrow();
      let Some(roster) = roster_borrow.as_ref() else {
        return Err(window.transient("missing coverage roster"));
      };
      if !roster.contains(&report.member) {
        return Err(window.invalid("unexpected member report not in roster"));
      }
      roster.coverage_ver
    };
    report.observed_at_ms = cur_ms;
    let (bound, _expire_ms) = report.validate_and_floor(shard, epoch, coverage_ver, cur_ms)?;
    if bound == LATEST {
      return Err(window.invalid("invalid latest timestamp in member report"));
    }
    window
      .member_reports
      .borrow_mut()
      .insert(report.member, report);
    Ok(())
  }

  /// Collects unexpired member safe-point reports matching the active roster and epoch.
  ///
  /// Reports for removed members, stale coverage versions, or expired observation
  /// windows are pruned and never returned, so callers fail closed on missing members.
  pub fn collect_fresh_member_reports(
    &self,
    shard: ShardId,
    epoch: Epoch,
  ) -> ShardResult<Vec<MemberSafeReport>> {
    let now_ms = self.try_current_fresh_now_ms()?;
    let window = self.window_for(shard, epoch, now_ms)?;
    if !window.roster_ready() {
      return Err(window.transient("unconfirmed read roster"));
    }
    let roster_borrow = window.active_roster.borrow();
    let Some(roster) = roster_borrow.as_ref() else {
      return Err(window.transient("missing coverage roster"));
    };
    let mut report_map = window.member_reports.borrow_mut();
    report_map.retain(|member, report| {
      roster.contains(member)
        && report
          .validate_and_floor(shard, epoch, roster.coverage_ver, now_ms)
          .is_ok()
    });
    let mut out = Vec::with_capacity(roster.member_li.len());
    for member in &roster.member_li {
      if let Some(report) = report_map.get(member) {
        out.push(*report);
      }
    }
    Ok(out)
  }

  /// Registers a bounded-TTL historical reader serialized with floor advancement on `epoch`.
  /// Readers are admitted only under an installed coverage roster.
  pub async fn register_reader(&self, req: &ReaderRegReq) -> ShardResult<ReaderLease> {
    if req.reader_id == 0 || req.ttl_ms == 0 || req.read_ts == LATEST {
      return Err(invalid_read_protection(
        req.shard,
        "invalid reader registration parameters",
      ));
    }
    let now_ms = self.try_current_fresh_now_ms()?;
    let window = self.window_for(req.shard, req.epoch, now_ms)?;
    let _op = window.op_lock.lock().await;
    let cur_ms = self.try_current_fresh_now_ms()?;
    self.check_window_active(&window, cur_ms)?;
    if let Some(err) = window.roster_blocked_err("read roster") {
      return Err(err);
    }
    if window.floor_uncertain.get() {
      return Err(window.transient("unconfirmed read floor"));
    }
    let coverage_ver = {
      let roster_borrow = window.active_roster.borrow();
      let Some(roster) = roster_borrow.as_ref() else {
        return Err(window.transient("missing coverage roster"));
      };
      if !roster.contains(&req.member) {
        return Err(window.transient("unregistered coverage member"));
      }
      roster.coverage_ver
    };
    if window.retired_reader_set.borrow().contains(&req.reader_id) {
      return Err(window.terminal_lease("reader identity already retired"));
    }
    let mut retired_existing = false;
    {
      let mut map = window.reader_map.borrow_mut();
      if let Some(existing) = map.get(&req.reader_id).copied() {
        if existing.in_flight == 0 && (existing.released || cur_ms >= existing.expire_ms) {
          map.remove(&req.reader_id);
          retired_existing = true;
        } else {
          return Err(window.terminal_lease("reader identity already active or retired"));
        }
      }
    }
    if retired_existing {
      window.retire_reader_id(req.reader_id);
      return Err(window.terminal_lease("reader identity already retired"));
    }
    let floor = window.effective_floor();
    if req.read_ts < floor {
      return Err(ShardErr::SnapshotTooOld {
        shard: req.shard,
        read_ts: req.read_ts,
        floor,
      });
    }
    let token = window.alloc_id();
    let expire_ms = cur_ms.saturating_add(req.ttl_ms);
    window.reader_map.borrow_mut().insert(
      req.reader_id,
      RegisteredReader {
        token,
        member: req.member,
        read_ts: req.read_ts,
        expire_ms,
        in_flight: 0,
        released: false,
      },
    );
    // Re-verify floor and ownership after registration under the same epoch lock.
    let post_ms = self.try_current_fresh_now_ms()?;
    let post_floor = window.effective_floor();
    if let Err(err) = self.check_window_active(&window, post_ms) {
      window.reader_map.borrow_mut().remove(&req.reader_id);
      return Err(err);
    }
    if window.floor_uncertain.get() || req.read_ts < post_floor || post_ms >= expire_ms {
      window.reader_map.borrow_mut().remove(&req.reader_id);
      return Err(if req.read_ts < post_floor {
        ShardErr::SnapshotTooOld {
          shard: req.shard,
          read_ts: req.read_ts,
          floor: post_floor,
        }
      } else if post_ms >= expire_ms {
        ShardErr::LeaseExpired(req.shard)
      } else {
        window.transient("unconfirmed read floor")
      });
    }
    Ok(ReaderLease {
      shard: req.shard,
      epoch: req.epoch,
      coverage_ver,
      reader_id: req.reader_id,
      token,
      member: req.member,
      read_ts: req.read_ts,
      expire_ms,
    })
  }

  /// Renews a live [`ReaderLease`] while serialized with floor advancement on the same epoch.
  pub async fn renew_reader(&self, lease: &ReaderLease, ttl_ms: u64) -> ShardResult<ReaderLease> {
    if ttl_ms == 0 {
      return Err(invalid_read_protection(
        lease.shard,
        "reader ttl_ms must be > 0",
      ));
    }
    let now_ms = self.try_current_fresh_now_ms()?;
    let window = self.window_for(lease.shard, lease.epoch, now_ms)?;
    let _op = window.op_lock.lock().await;
    let cur_ms = self.try_current_fresh_now_ms()?;
    self.check_window_active(&window, cur_ms)?;
    if let Some(err) = window.roster_blocked_err("read roster") {
      return Err(err);
    }
    if window.floor_uncertain.get() {
      return Err(window.transient("unconfirmed read floor"));
    }
    if window.active_roster.borrow().is_none() {
      return Err(window.transient("missing coverage roster"));
    }
    if cur_ms >= lease.expire_ms {
      window.retire_expired_idle_readers(cur_ms);
      return Err(ShardErr::LeaseExpired(lease.shard));
    }
    let floor = window.effective_floor();
    if lease.read_ts < floor {
      return Err(ShardErr::SnapshotTooOld {
        shard: lease.shard,
        read_ts: lease.read_ts,
        floor,
      });
    }
    let mut retire_id = None;
    let mut map = window.reader_map.borrow_mut();
    let Some(entry) = map.get_mut(&lease.reader_id) else {
      return Err(window.terminal_lease("reader lease is not active"));
    };
    if entry.token != lease.token || entry.released || entry.member != lease.member {
      return Err(window.terminal_lease("reader lease superseded, released, or mismatched"));
    }
    let roster_ver = {
      let roster_borrow = window.active_roster.borrow();
      let Some(roster) = roster_borrow.as_ref() else {
        return Err(window.transient("missing coverage roster"));
      };
      if !roster.contains(&entry.member) {
        return Err(window.terminal_lease("coverage member removed from roster"));
      }
      roster.coverage_ver
    };
    if cur_ms >= entry.expire_ms {
      if entry.in_flight == 0 {
        retire_id = Some(lease.reader_id);
      }
      if let Some(id) = retire_id {
        map.remove(&id);
        drop(map);
        window.retire_reader_id(id);
      }
      return Err(ShardErr::LeaseExpired(lease.shard));
    }
    let next_expire = cur_ms.saturating_add(ttl_ms);
    entry.expire_ms = next_expire;
    Ok(ReaderLease {
      coverage_ver: roster_ver,
      expire_ms: next_expire,
      ..*lease
    })
  }

  /// Explicitly releases an active [`ReaderLease`], retiring it once all in-flight reads drop.
  pub async fn release_reader(&self, lease: &ReaderLease) -> ShardResult<()> {
    let now_ms = self.try_current_fresh_now_ms()?;
    let window = self.window_for(lease.shard, lease.epoch, now_ms)?;
    let _op = window.op_lock.lock().await;
    self.check_window_active(&window, self.try_current_fresh_now_ms()?)?;
    let mut retire_now = false;
    {
      let mut map = window.reader_map.borrow_mut();
      let Some(entry) = map.get_mut(&lease.reader_id) else {
        return Err(window.terminal_lease("unknown or already released reader"));
      };
      if entry.token != lease.token || entry.released || entry.member != lease.member {
        return Err(window.terminal_lease("unknown, mismatched, or already released reader"));
      }
      if entry.in_flight == 0 {
        map.remove(&lease.reader_id);
        retire_now = true;
      } else {
        entry.released = true;
      }
    }
    if retire_now {
      window.retire_reader_id(lease.reader_id);
    }
    Ok(())
  }

  /// Advances and durably persists the shard's monotonic rejection floor under full roster proof.
  pub async fn advance_read_floor(
    &self,
    shard: ShardId,
    epoch: Epoch,
    expected_coverage_ver: u64,
    report_li: &[MemberSafeReport],
  ) -> ShardResult<GcFloorProof> {
    if expected_coverage_ver == 0 {
      return Err(invalid_read_protection(
        shard,
        "expected_coverage_ver must be > 0",
      ));
    }
    let now_ms = self.try_current_fresh_now_ms()?;
    let window = self.window_for(shard, epoch, now_ms)?;
    let _op = window.op_lock.lock().await;
    let _guard_write = window.guard_write_lock.lock().await;
    let cur_ms = self.try_current_fresh_now_ms()?;
    self.check_window_active(&window, cur_ms)?;
    if let Some(err) = window.guard_blocked_err("read guard") {
      return Err(err);
    }
    if let Some(err) = window.roster_blocked_err("read roster") {
      return Err(err);
    }
    if window.floor_uncertain.get() {
      return Err(window.transient("unconfirmed read guard"));
    }
    let (roster_member_cnt, roster_digest, expected_len) = {
      let roster_borrow = window.active_roster.borrow();
      let Some(roster) = roster_borrow.as_ref() else {
        return Err(window.transient("missing coverage roster"));
      };
      if roster.coverage_ver != expected_coverage_ver {
        return Err(window.transient("coverage version changed"));
      }
      let member_cnt = u32::try_from(roster.member_li.len())
        .map_err(|_| window.invalid("invalid roster member count"))?;
      let mut seen = HashMap::with_capacity(roster.member_li.len());
      for report in report_li {
        if !roster.contains(&report.member) {
          return Err(window.invalid("unexpected member report not in roster"));
        }
        let (bound, expire_ms) =
          report.validate_and_floor(shard, epoch, expected_coverage_ver, cur_ms)?;
        if bound == LATEST {
          return Err(window.invalid("invalid latest timestamp in member report"));
        }
        if seen.insert(report.member, (bound, expire_ms)).is_some() {
          return Err(window.invalid("duplicate member safe-point report"));
        }
      }
      if seen.len() != roster.member_li.len() {
        return Err(window.invalid("missing member safe-point report"));
      }
      let mut member_floor: Option<HlcTs> = None;
      let mut min_expire = u64::MAX;
      for &(bound, expire_ms) in seen.values() {
        member_floor = Some(member_floor.map_or(bound, |cur| cur.min(bound)));
        min_expire = min_expire.min(expire_ms);
      }
      (member_cnt, roster.digest, (member_floor, min_expire))
    };
    let (Some(mut candidate), min_report_expire_ms) = expected_len else {
      return Err(window.invalid("empty coverage proof"));
    };

    window.retire_expired_idle_readers(cur_ms);
    if let Some(pin_min) = window.min_pinned_ts() {
      candidate = candidate.min(pin_min);
    }

    let prev_floor = window.floor.get();
    let next_floor = prev_floor.max(candidate);
    if next_floor == HlcTs::ZERO {
      return Ok(GcFloorProof {
        shard,
        epoch,
        coverage_ver: expected_coverage_ver,
        floor: HlcTs::ZERO,
      });
    }

    let needs_persist = next_floor > prev_floor
      || window.published_coverage_ver.get() != expected_coverage_ver
      || window.published_roster_member_cnt.get() != roster_member_cnt
      || window.published_roster_digest.get() != roster_digest
      || window.proof_epoch.get() != epoch.0;

    if needs_persist {
      let previous = window.begin_guard_publish(GuardWritePhase::PublishFloor, "read guard")?;
      window.floor_uncertain.set(true);
      window.proof_expire_ms.set(0);
      window
        .uncertain_floor_ceiling
        .set(window.uncertain_floor_ceiling.get().max(next_floor));
      window.in_flight_floor_target.set(Some(next_floor));
      let _in_flight_guard = InFlightFloorGuard(&window);

      let next_state = GuardRecord {
        floor: next_floor,
        reserved: window.reserved.get(),
        coverage_ver: expected_coverage_ver,
        roster_member_cnt,
        roster_digest,
        proof_epoch: epoch.0,
      };
      let publish = PublishGuard::new(&window, GuardWritePhase::PublishFloor);
      let current = match publish_guard_record(
        &self.obj,
        &window.key,
        (&window.scope, shard, epoch),
        previous,
        &next_state,
      )
      .await
      {
        Ok(current) => current,
        Err(err) => {
          publish.fail(err.to_string().into());
          return Err(err);
        }
      };
      publish.confirm(current);
      window.floor.set(next_floor);
      window.served.set(window.served.get().max(next_floor));
      window.published_coverage_ver.set(expected_coverage_ver);
      window.published_roster_member_cnt.set(roster_member_cnt);
      window.published_roster_digest.set(roster_digest);
      window.proof_epoch.set(epoch.0);
      window.floor_uncertain.set(false);
      window.uncertain_floor_ceiling.set(HlcTs::ZERO);
      drop(_in_flight_guard);

      let post_ms = self.try_current_fresh_now_ms()?;
      self.check_window_active(&window, post_ms)?;
      let still_same_cov = window
        .active_roster
        .borrow()
        .as_ref()
        .is_some_and(|r| r.coverage_ver == expected_coverage_ver && r.digest == roster_digest);
      if !still_same_cov {
        return Err(window.transient("coverage version changed"));
      }
      if post_ms >= min_report_expire_ms {
        return Err(window.transient("member report expired before commit"));
      }
    }

    window.proof_expire_ms.set(min_report_expire_ms);
    Ok(GcFloorProof {
      shard,
      epoch,
      coverage_ver: expected_coverage_ver,
      floor: next_floor,
    })
  }
}

//! Per-core hard quota reservation ledger, epoch-bound leases, and cold-bucket seeding fence.

use core::{cell::RefCell, pin::pin};
use std::rc::Rc;

use anydb_spi_kv::KeyVersion;
use hio::sync::Notify;
use ihash::HashMap;

mod lease;
mod reservation;

pub use reservation::{QuotaReservation, ReconcileGuard};
pub(crate) use reservation::{
  Settlement, apply_signed, release_two_epochs, release_two_epochs_committed_free,
};

pub use crate::usage_acc::{
  DEFAULT_USAGE_FLUSH_THRESHOLD, DEFAULT_USAGE_HARD_CAP, KvQuotaLease, NoopQuotaLease,
  NoopUsageSink, OBJ_QUOTA_LEASE, QUOTA_LEASE_TTL_MS, QuotaLeaseGrant, QuotaScopeKey,
  S3BucketQuotaCfg, S3QuotaLeaseSpi, S3UsageAccumulator, S3UsageBucketKey, S3UsageCounters,
  S3UsageFlushEntry, S3UsageKvRow, S3UsageSink, SeedGuard, USAGE_HOUR_MS, encode_s3_usage_kv_rows,
  usage_lease::accumulate_s3_usage_kv_rows, write_s3_usage_kv_rows,
};
use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  usage_acc::usage_lease::SeedInflight,
};

#[derive(Debug, Clone, Copy)]
pub(crate) struct QuotaEntry {
  generation: u64,
  committed_bytes: u64,
  committed_objs: u64,
  pending_mp_bytes: u64,
  reserved_bytes: u64,
  reserved_objs: u64,
  leased_bytes_avail: u64,
  leased_objs_avail: u64,
  bytes_lease_epoch: u64,
  bytes_lease_expires_at_ms: u64,
  objs_lease_epoch: u64,
  objs_lease_expires_at_ms: u64,
  seed_snapshot_ts: KeyVersion,
  cfg_version: Option<KeyVersion>,
  // Admission can use an upper bound. Usage reports must read the actual rows.
  uncertain: bool,
}

impl S3BucketQuotaCfg {
  // Unlimited dimensions still count towards logical usage, but never spend
  // or refund lease credit.
  const fn credit(self, bytes: u64, objs: u64) -> (u64, u64) {
    (
      if self.max_logical_bytes > 0 { bytes } else { 0 },
      if self.max_object_count > 0 { objs } else { 0 },
    )
  }
}

impl QuotaEntry {
  fn check_capacity_with_mp(
    &self,
    cfg: S3BucketQuotaCfg,
    bytes: u64,
    objs: u64,
    pending_mp_credit: u64,
  ) -> S3Result<()> {
    let effective_pending = self
      .pending_mp_bytes
      .saturating_add(self.reserved_bytes)
      .saturating_sub(pending_mp_credit);
    if cfg.max_logical_bytes != 0
      && u128::from(self.committed_bytes) + u128::from(effective_pending) + u128::from(bytes)
        > u128::from(cfg.max_logical_bytes)
    {
      return Err(S3Error::new(
        S3ErrCode::QuotaExceeded,
        "bucket logical byte quota exceeded",
      ));
    }
    if cfg.max_object_count != 0
      && u128::from(self.committed_objs) + u128::from(self.reserved_objs) + u128::from(objs)
        > u128::from(cfg.max_object_count)
    {
      return Err(S3Error::new(
        S3ErrCode::QuotaExceeded,
        "bucket object count quota exceeded",
      ));
    }
    Ok(())
  }

  fn check_part_capacity(
    &self,
    cfg: S3BucketQuotaCfg,
    delta_part: u64,
    overwrite_prev_size: u64,
  ) -> S3Result<()> {
    let pending_after = self
      .pending_mp_bytes
      .saturating_add(self.reserved_bytes)
      .saturating_add(delta_part)
      .saturating_sub(overwrite_prev_size);
    if cfg.max_logical_bytes != 0
      && u128::from(self.committed_bytes) + u128::from(pending_after)
        > u128::from(cfg.max_logical_bytes)
    {
      return Err(S3Error::new(
        S3ErrCode::QuotaExceeded,
        "bucket logical byte quota exceeded",
      ));
    }
    Ok(())
  }

  #[inline]
  fn reset_expired_lease(&mut self, now_ms: u64) {
    if self.bytes_lease_expires_at_ms > 0 && now_ms >= self.bytes_lease_expires_at_ms {
      self.leased_bytes_avail = 0;
    }
    if self.objs_lease_expires_at_ms > 0 && now_ms >= self.objs_lease_expires_at_ms {
      self.leased_objs_avail = 0;
    }
  }

  #[inline]
  const fn active_bytes_lease_epoch(&self, now_ms: u64) -> Option<u64> {
    if self.bytes_lease_epoch > 0
      && (self.bytes_lease_expires_at_ms == 0 || now_ms < self.bytes_lease_expires_at_ms)
    {
      Some(self.bytes_lease_epoch)
    } else {
      None
    }
  }

  #[inline]
  const fn active_objs_lease_epoch(&self, now_ms: u64) -> Option<u64> {
    if self.objs_lease_epoch > 0
      && (self.objs_lease_expires_at_ms == 0 || now_ms < self.objs_lease_expires_at_ms)
    {
      Some(self.objs_lease_epoch)
    } else {
      None
    }
  }
}

#[derive(Default)]
struct ReconcileInflight {
  invalidated: bool,
  bound_dirty: bool,
  bound_bytes: u64,
  bound_objs: u64,
  bound_pending_mp_bytes: u64,
  commits: Vec<(Option<KeyVersion>, i64, i64)>,
  pending_mp_commits: Vec<(Option<KeyVersion>, i64)>,
  notify: Rc<Notify>,
}

#[derive(Default)]
pub(crate) struct LedgerState {
  pub(crate) entries: HashMap<QuotaScopeKey, QuotaEntry>,
  pub(crate) seeding: HashMap<QuotaScopeKey, SeedInflight>,
  reconciling: HashMap<QuotaScopeKey, ReconcileInflight>,
  leasing: HashMap<QuotaScopeKey, Rc<Notify>>,
  pub(crate) last_generation: u64,
}

impl LedgerState {
  pub(crate) fn install_with_mp(
    &mut self,
    key: QuotaScopeKey,
    committed_bytes: u64,
    committed_objs: u64,
    pending_mp_bytes: u64,
    seed_snapshot_ts: KeyVersion,
  ) {
    self.last_generation += 1;
    let generation = self.last_generation;
    self.entries.insert(
      key,
      QuotaEntry {
        generation,
        committed_bytes,
        committed_objs,
        pending_mp_bytes,
        reserved_bytes: 0,
        reserved_objs: 0,
        leased_bytes_avail: 0,
        leased_objs_avail: 0,
        bytes_lease_epoch: 0,
        bytes_lease_expires_at_ms: 0,
        objs_lease_epoch: 0,
        objs_lease_expires_at_ms: 0,
        seed_snapshot_ts,
        cfg_version: None,
        uncertain: false,
      },
    );
  }
}

/// Single-shard zero-IO quota ledger with static-dispatched async credit lease delegation.
pub struct S3QuotaLedger<L = NoopQuotaLease> {
  pub(crate) state: RefCell<LedgerState>,
  lease_spi: L,
}

impl Default for S3QuotaLedger<NoopQuotaLease> {
  fn default() -> Self {
    Self::new(NoopQuotaLease)
  }
}

impl<L: S3QuotaLeaseSpi + 'static> S3QuotaLedger<L> {
  /// Builds an empty ledger (zero RAM for cold or unconfigured buckets).
  #[must_use]
  pub fn new(lease_spi: L) -> Self {
    Self {
      state: RefCell::new(LedgerState::default()),
      lease_spi,
    }
  }

  /// Borrows the underlying static lease coordinator.
  #[must_use]
  pub const fn lease_spi(&self) -> &L {
    &self.lease_spi
  }

  /// Returns `true` if `key` is already seeded in memory.
  #[must_use]
  pub fn is_seeded(&self, key: QuotaScopeKey) -> bool {
    self.state.borrow().entries.contains_key(&key)
  }

  /// Returns `true` if `key` currently holds an undetermined usage bound.
  #[must_use]
  pub fn is_uncertain(&self, key: QuotaScopeKey) -> bool {
    self
      .state
      .borrow()
      .entries
      .get(&key)
      .is_some_and(|e| e.uncertain)
  }

  /// Returns `true` if a reconciliation scan is currently in flight for `key`.
  #[must_use]
  pub fn is_reconciling(&self, key: QuotaScopeKey) -> bool {
    self.state.borrow().reconciling.contains_key(&key)
  }

  /// Waits asynchronously until the active reconciliation scan for `key` finishes.
  pub async fn wait_reconcile(&self, key: QuotaScopeKey) {
    loop {
      let Some(notify) = ({
        let st = self.state.borrow();
        st.reconciling
          .get(&key)
          .map(|inflight| Rc::clone(&inflight.notify))
      }) else {
        return;
      };
      let mut wait = pin!(notify.notified());
      let ready = {
        let st = self.state.borrow();
        let Some(inflight) = st.reconciling.get(&key) else {
          return;
        };
        if !Rc::ptr_eq(&inflight.notify, &notify) {
          true
        } else {
          wait.as_mut().enable()
        }
      };
      if ready {
        continue;
      }
      wait.await;
    }
  }

  /// Starts the single reconciliation scan for an uncertain `key`.
  pub fn begin_reconcile(self: &Rc<Self>, key: QuotaScopeKey) -> ReconcileGuard<L> {
    self
      .state
      .borrow_mut()
      .reconciling
      .insert(key, ReconcileInflight::default());
    ReconcileGuard {
      ledger: Rc::clone(self),
      key,
      done: false,
    }
  }

  /// Applies a live scan to an uncertain entry, preserving reservations and lease state.
  pub fn complete_reconcile(
    &self,
    guard: ReconcileGuard<L>,
    snapshot_ts: KeyVersion,
    scanned_bytes: u64,
    scanned_objs: u64,
  ) {
    self.reconcile_from_scan(guard, snapshot_ts, scanned_bytes, scanned_objs, 0);
  }

  pub(crate) fn complete_reconcile_with_mp(
    &self,
    guard: ReconcileGuard<L>,
    snapshot_ts: KeyVersion,
    scanned_bytes: u64,
    scanned_objs: u64,
    scanned_pending_mp: u64,
  ) {
    self.reconcile_from_scan(
      guard,
      snapshot_ts,
      scanned_bytes,
      scanned_objs,
      scanned_pending_mp,
    );
  }

  fn reconcile_from_scan(
    &self,
    mut guard: ReconcileGuard<L>,
    snapshot_ts: KeyVersion,
    scanned_bytes: u64,
    scanned_objs: u64,
    scanned_pending_mp: u64,
  ) {
    guard.done = true;
    let notify = {
      let mut st = self.state.borrow_mut();
      let Some(inflight) = st.reconciling.remove(&guard.key) else {
        return;
      };
      if !inflight.invalidated
        && let Some(entry) = st.entries.get_mut(&guard.key)
      {
        let (db, dobj) = inflight
          .commits
          .iter()
          .filter(|(ts, ..)| ts.is_none_or(|ts| ts > snapshot_ts))
          .fold((0i64, 0i64), |(acc_b, acc_o), &(_, b, o)| {
            (acc_b.saturating_add(b), acc_o.saturating_add(o))
          });
        let dpending = inflight
          .pending_mp_commits
          .iter()
          .filter(|(ts, _)| ts.is_none_or(|ts| ts > snapshot_ts))
          .fold(0i64, |acc, &(_, d)| acc.saturating_add(d));
        entry.committed_bytes =
          apply_signed(scanned_bytes, db).saturating_add(inflight.bound_bytes);
        entry.committed_objs = apply_signed(scanned_objs, dobj).saturating_add(inflight.bound_objs);
        entry.pending_mp_bytes = apply_signed(scanned_pending_mp, dpending)
          .saturating_add(inflight.bound_pending_mp_bytes);
        entry.seed_snapshot_ts = snapshot_ts;
        entry.uncertain = inflight.bound_dirty;
      }
      inflight.notify
    };
    notify.notify_waiter_li();
  }

  fn abort_reconcile(&self, key: QuotaScopeKey) {
    let notify = self
      .state
      .borrow_mut()
      .reconciling
      .remove(&key)
      .map(|inflight| inflight.notify);
    if let Some(notify) = notify {
      notify.notify_waiter_li();
    }
  }

  /// Charges an undetermined write to a newer superseding entry conservatively.
  pub fn note_stale_undetermined(&self, key: QuotaScopeKey, upper_bytes: u64, upper_objs: u64) {
    let mut st = self.state.borrow_mut();
    if let Some(inflight) = st.reconciling.get_mut(&key) {
      inflight.bound_dirty = true;
      inflight.bound_bytes = inflight.bound_bytes.saturating_add(upper_bytes);
      inflight.bound_objs = inflight.bound_objs.saturating_add(upper_objs);
    }
    if let Some(entry) = st.entries.get_mut(&key) {
      entry.committed_bytes = entry.committed_bytes.saturating_add(upper_bytes);
      entry.committed_objs = entry.committed_objs.saturating_add(upper_objs);
      entry.uncertain = true;
    }
  }

  /// Charges an undetermined multipart part commit to a newer superseding entry conservatively.
  pub(crate) fn note_stale_part_undetermined(&self, key: QuotaScopeKey, upper_bytes: u64) {
    let mut st = self.state.borrow_mut();
    if let Some(inflight) = st.reconciling.get_mut(&key) {
      inflight.bound_dirty = true;
      inflight.bound_pending_mp_bytes = inflight.bound_pending_mp_bytes.saturating_add(upper_bytes);
    }
    if let Some(entry) = st.entries.get_mut(&key) {
      entry.pending_mp_bytes = entry.pending_mp_bytes.saturating_add(upper_bytes);
      entry.uncertain = true;
    }
  }

  /// Returns live in-memory `(committed_bytes, committed_objs)` if tracked.
  #[must_use]
  pub fn committed_usage(&self, key: QuotaScopeKey) -> Option<(u64, u64)> {
    self
      .state
      .borrow()
      .entries
      .get(&key)
      .filter(|e| !e.uncertain)
      .map(|e| (e.committed_bytes, e.committed_objs))
  }

  /// Returns active lease `(leased_bytes_avail, leased_objs_avail, lease_epoch)` if tracked.
  #[must_use]
  pub fn leased_headroom(&self, key: QuotaScopeKey) -> Option<(u64, u64, u64)> {
    self.state.borrow().entries.get(&key).map(|e| {
      (
        e.leased_bytes_avail,
        e.leased_objs_avail,
        e.bytes_lease_epoch.max(e.objs_lease_epoch),
      )
    })
  }

  /// Tracks the quota configuration key version and evicts a live entry whose version changed.
  ///
  /// Returns `true` when a previously recorded version differed and the entry was evicted.
  pub fn sync_cfg_version(&self, key: QuotaScopeKey, version: KeyVersion) -> bool {
    let evict = {
      let mut st = self.state.borrow_mut();
      let Some(entry) = st.entries.get_mut(&key) else {
        return false;
      };
      if let Some(prev) = entry.cfg_version {
        prev != version
      } else {
        entry.cfg_version = Some(version);
        false
      }
    };
    if evict {
      self.evict_bucket(key);
    }
    evict
  }

  /// Removes a deleted or quota-cleared bucket entry, invalidates active seeds, and releases credit.
  pub fn evict_bucket(&self, key: QuotaScopeKey) {
    let removed = {
      let mut st = self.state.borrow_mut();
      if let Some(scan) = st.seeding.get_mut(&key) {
        scan.invalidated = true;
      }
      if let Some(scan) = st.reconciling.get_mut(&key) {
        scan.invalidated = true;
      }
      st.entries.remove(&key)
    };
    if let Some(entry) = removed {
      release_two_epochs(
        &self.lease_spi,
        key,
        entry.leased_bytes_avail,
        (entry.bytes_lease_epoch > 0).then_some(entry.bytes_lease_epoch),
        entry.leased_objs_avail,
        (entry.objs_lease_epoch > 0).then_some(entry.objs_lease_epoch),
      );
    }
  }

  /// Applies an uncommitted-path committed delta (e.g. a pre-quota write finishing during/after seed).
  pub fn apply_untracked_commit(
    &self,
    key: QuotaScopeKey,
    commit_ts: KeyVersion,
    delta_bytes: i64,
    delta_objs: i64,
  ) {
    let mut st = self.state.borrow_mut();
    if let Some(inflight) = st.seeding.get_mut(&key) {
      inflight.commits.push((commit_ts, delta_bytes, delta_objs));
      return;
    }
    if let Some(inflight) = st.reconciling.get_mut(&key) {
      inflight
        .commits
        .push((Some(commit_ts), delta_bytes, delta_objs));
    }
    if let Some(entry) = st.entries.get_mut(&key)
      && commit_ts > entry.seed_snapshot_ts
    {
      entry.committed_bytes = apply_signed(entry.committed_bytes, delta_bytes);
      entry.committed_objs = apply_signed(entry.committed_objs, delta_objs);
    }
  }

  /// Applies a committed pending multipart byte delta (`UploadPart` / `Complete` / `Abort` / `GC`).
  pub(crate) fn apply_mp_pending_commit(
    &self,
    key: QuotaScopeKey,
    commit_ts: Option<KeyVersion>,
    delta_bytes: i64,
    now_ms: u64,
    release_lease: bool,
  ) {
    if delta_bytes == 0 {
      return;
    }
    let mut release_info = None;
    {
      let mut st = self.state.borrow_mut();
      if let Some(inflight) = st.seeding.get_mut(&key) {
        if let Some(ts) = commit_ts {
          inflight.pending_mp_commits.push((ts, delta_bytes));
        }
        return;
      }
      if let Some(inflight) = st.reconciling.get_mut(&key) {
        inflight.pending_mp_commits.push((commit_ts, delta_bytes));
      }
      let Some(entry) = st.entries.get_mut(&key) else {
        return;
      };
      if commit_ts.is_some_and(|ts| ts <= entry.seed_snapshot_ts) {
        return;
      }
      entry.pending_mp_bytes = apply_signed(entry.pending_mp_bytes, delta_bytes);
      let freed_b = if release_lease && delta_bytes < 0 {
        delta_bytes.unsigned_abs()
      } else {
        0
      };
      let active_bytes_epoch = entry.active_bytes_lease_epoch(now_ms);
      if L::USE_LEASES && freed_b > 0 {
        release_info = Some((freed_b, active_bytes_epoch));
      }
    }
    if let Some((fb, ep_b)) = release_info {
      release_two_epochs_committed_free(&self.lease_spi, key, fb, ep_b, 0, None);
    }
  }
}

//! Quota credit lease acquisition, reservation execution, settlement, and delete releases.

use core::pin::pin;
use std::rc::Rc;

use anydb_spi_kv::KeyVersion;
use hio::sync::Notify;

use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  meta::clamp_u64_to_neg_i64,
  usage_acc::{QuotaScopeKey, S3BucketQuotaCfg, S3QuotaLeaseSpi},
  usage_quota::{
    LedgerState, QuotaReservation, S3QuotaLedger, Settlement, apply_signed, release_two_epochs,
    release_two_epochs_committed_free,
  },
};

struct ReserveWriteSpec {
  key: QuotaScopeKey,
  cfg: S3BucketQuotaCfg,
  add_bytes: u64,
  add_objs: u64,
  pending_mp_drop: u64,
  part_overwrite_prev: Option<u64>,
  now_ms: u64,
}

struct LeaseAcqGuard<'a, L: S3QuotaLeaseSpi + 'static> {
  ledger: &'a S3QuotaLedger<L>,
  key: QuotaScopeKey,
}

impl<L: S3QuotaLeaseSpi + 'static> Drop for LeaseAcqGuard<'_, L> {
  fn drop(&mut self) {
    let notify = self.ledger.state.borrow_mut().leasing.remove(&self.key);
    if let Some(notify) = notify {
      notify.notify_one();
    }
  }
}

impl<L: S3QuotaLeaseSpi + 'static> S3QuotaLedger<L> {
  /// Waits for the single in-flight lease acquisition on `key` to finish.
  ///
  /// Each wake hands the baton to the next queued waiter, so concurrent
  /// writers retry in turn instead of all waking at once.
  async fn wait_lease(&self, key: QuotaScopeKey) {
    let Some(notify) = ({
      let st = self.state.borrow();
      st.leasing.get(&key).map(Rc::clone)
    }) else {
      return;
    };
    let mut wait = pin!(notify.notified());
    {
      let st = self.state.borrow();
      let Some(current) = st.leasing.get(&key) else {
        return;
      };
      if !Rc::ptr_eq(current, &notify) {
        return;
      }
      if wait.as_mut().enable() {
        notify.notify_one();
        return;
      }
    }
    wait.await;
    notify.notify_one();
  }

  /// Atomically reserves `(add_bytes, add_objs)` asynchronously before starting I/O or KV commit.
  pub async fn reserve_write(
    self: &Rc<Self>,
    key: QuotaScopeKey,
    cfg: S3BucketQuotaCfg,
    add_bytes: u64,
    add_objs: u64,
    now_ms: u64,
  ) -> S3Result<QuotaReservation<L>> {
    self
      .reserve_write_inner(ReserveWriteSpec {
        key,
        cfg,
        add_bytes,
        add_objs,
        pending_mp_drop: 0,
        part_overwrite_prev: None,
        now_ms,
      })
      .await
  }

  /// Reserves capacity for `CompleteMultipartUpload`, crediting `pending_mp_drop`
  /// bytes already accounted for in `pending_mp_bytes`.
  pub(crate) async fn reserve_write_with_mp_credit(
    self: &Rc<Self>,
    key: QuotaScopeKey,
    cfg: S3BucketQuotaCfg,
    add_bytes: u64,
    add_objs: u64,
    pending_mp_drop: u64,
    now_ms: u64,
  ) -> S3Result<QuotaReservation<L>> {
    self
      .reserve_write_inner(ReserveWriteSpec {
        key,
        cfg,
        add_bytes,
        add_objs,
        pending_mp_drop,
        part_overwrite_prev: None,
        now_ms,
      })
      .await
  }

  /// Reserves capacity for an in-flight multipart part write (`UploadPart` / `UploadPartCopy`).
  pub(crate) async fn reserve_part_write(
    self: &Rc<Self>,
    key: QuotaScopeKey,
    cfg: S3BucketQuotaCfg,
    delta_part: u64,
    overwrite_prev_size: u64,
    now_ms: u64,
  ) -> S3Result<QuotaReservation<L>> {
    self
      .reserve_write_inner(ReserveWriteSpec {
        key,
        cfg,
        add_bytes: delta_part,
        add_objs: 0,
        pending_mp_drop: 0,
        part_overwrite_prev: Some(overwrite_prev_size),
        now_ms,
      })
      .await
  }

  async fn reserve_write_inner(
    self: &Rc<Self>,
    spec: ReserveWriteSpec,
  ) -> S3Result<QuotaReservation<L>> {
    let ReserveWriteSpec {
      key,
      cfg,
      add_bytes,
      add_objs,
      pending_mp_drop,
      part_overwrite_prev,
      now_ms,
    } = spec;
    if L::USE_LEASES {
      loop {
        if self.state.borrow().leasing.contains_key(&key) {
          self.wait_lease(key).await;
          continue;
        }
        let (need_b, need_o, generation) = {
          let mut st = self.state.borrow_mut();
          let entry = st.entries.get_mut(&key).ok_or_else(|| {
            S3Error::new(
              S3ErrCode::ServiceUnavailable,
              "quota changed before reservation",
            )
          })?;
          entry.reset_expired_lease(now_ms);
          let charge_bytes = if let Some(prev_size) = part_overwrite_prev {
            let rem_credit =
              prev_size.saturating_sub(entry.pending_mp_bytes.saturating_add(entry.reserved_bytes));
            add_bytes.saturating_sub(rem_credit)
          } else {
            add_bytes
          };
          let (bytes, objs) = cfg.credit(charge_bytes, add_objs);
          (
            bytes.saturating_sub(entry.leased_bytes_avail),
            objs.saturating_sub(entry.leased_objs_avail),
            entry.generation,
          )
        };

        if need_b == 0 && need_o == 0 {
          break;
        }
        self
          .state
          .borrow_mut()
          .leasing
          .insert(key, Rc::new(Notify::new()));
        let _lease_guard = LeaseAcqGuard { ledger: self, key };
        let grant = self
          .lease_spi
          .acquire_lease(key, need_b, need_o, now_ms)
          .await?
          .ok_or_else(|| {
            S3Error::new(
              S3ErrCode::QuotaExceeded,
              "bucket distributed quota lease exhausted",
            )
          })?;
        let mut old_bytes_release: Option<(u64, u64)> = None;
        let mut old_objs_release: Option<(u64, u64)> = None;
        let mut unwanted_grant = (0u64, 0u64);
        let mut stale_reject = false;
        {
          let mut st = self.state.borrow_mut();
          if let Some(entry) = st
            .entries
            .get_mut(&key)
            .filter(|e| e.generation == generation)
          {
            entry.reset_expired_lease(now_ms);
            let max_epoch = entry.bytes_lease_epoch.max(entry.objs_lease_epoch);
            if grant.lease_epoch < max_epoch {
              unwanted_grant = (grant.granted_bytes, grant.granted_objs);
              stale_reject = true;
            } else {
              // Renew each dimension independently so a single-dimension renew
              // never discards valid unexpired local credit on the other dimension.
              if grant.lease_epoch > entry.bytes_lease_epoch {
                let replace_bytes = need_b > 0
                  || grant.granted_bytes > entry.leased_bytes_avail
                  || entry.active_bytes_lease_epoch(now_ms).is_none();
                if replace_bytes {
                  if let Some(old_ep) = entry.active_bytes_lease_epoch(now_ms)
                    && entry.leased_bytes_avail > 0
                  {
                    old_bytes_release = Some((entry.leased_bytes_avail, old_ep));
                  }
                  entry.leased_bytes_avail = grant.granted_bytes;
                  entry.bytes_lease_epoch = grant.lease_epoch;
                  entry.bytes_lease_expires_at_ms = grant.expires_at_ms;
                } else {
                  unwanted_grant.0 = grant.granted_bytes;
                }
              } else if grant.granted_bytes > 0 || need_b > 0 {
                entry.leased_bytes_avail =
                  entry.leased_bytes_avail.saturating_add(grant.granted_bytes);
                entry.bytes_lease_expires_at_ms =
                  entry.bytes_lease_expires_at_ms.max(grant.expires_at_ms);
              }

              if grant.lease_epoch > entry.objs_lease_epoch {
                let replace_objs = need_o > 0
                  || grant.granted_objs > entry.leased_objs_avail
                  || entry.active_objs_lease_epoch(now_ms).is_none();
                if replace_objs {
                  if let Some(old_ep) = entry.active_objs_lease_epoch(now_ms)
                    && entry.leased_objs_avail > 0
                  {
                    old_objs_release = Some((entry.leased_objs_avail, old_ep));
                  }
                  entry.leased_objs_avail = grant.granted_objs;
                  entry.objs_lease_epoch = grant.lease_epoch;
                  entry.objs_lease_expires_at_ms = grant.expires_at_ms;
                } else {
                  unwanted_grant.1 = grant.granted_objs;
                }
              } else if grant.granted_objs > 0 || need_o > 0 {
                entry.leased_objs_avail =
                  entry.leased_objs_avail.saturating_add(grant.granted_objs);
                entry.objs_lease_expires_at_ms =
                  entry.objs_lease_expires_at_ms.max(grant.expires_at_ms);
              }
            }
          } else {
            unwanted_grant = (grant.granted_bytes, grant.granted_objs);
            stale_reject = true;
          }
        }
        let (ob, oep_b) = old_bytes_release.map_or((0, None), |(b, ep)| (b, Some(ep)));
        let (oo, oep_o) = old_objs_release.map_or((0, None), |(o, ep)| (o, Some(ep)));
        release_two_epochs(&self.lease_spi, key, ob, oep_b, oo, oep_o);
        if unwanted_grant.0 > 0 || unwanted_grant.1 > 0 {
          self
            .lease_spi
            .release_lease(key, unwanted_grant.0, unwanted_grant.1, grant.lease_epoch);
        }
        if stale_reject {
          return Err(S3Error::new(
            S3ErrCode::QuotaExceeded,
            "quota entry evicted or superseded during lease acquire",
          ));
        }
        break;
      }
    }
    let mut st = self.state.borrow_mut();
    let entry = st.entries.get_mut(&key).ok_or_else(|| {
      S3Error::new(
        S3ErrCode::ServiceUnavailable,
        "quota changed before reservation",
      )
    })?;
    if !L::USE_LEASES {
      if let Some(prev_size) = part_overwrite_prev {
        entry.check_part_capacity(cfg, add_bytes, prev_size)?;
      } else {
        entry.check_capacity_with_mp(cfg, add_bytes, add_objs, pending_mp_drop)?;
      }
    }
    let leased_bytes_spent = if L::USE_LEASES {
      entry.reset_expired_lease(now_ms);
      let charge_bytes = if let Some(prev_size) = part_overwrite_prev {
        let rem_credit =
          prev_size.saturating_sub(entry.pending_mp_bytes.saturating_add(entry.reserved_bytes));
        add_bytes.saturating_sub(rem_credit)
      } else {
        add_bytes
      };
      let (bytes, objs) = cfg.credit(charge_bytes, add_objs);
      if entry.leased_bytes_avail < bytes || entry.leased_objs_avail < objs {
        return Err(S3Error::new(
          S3ErrCode::QuotaExceeded,
          "insufficient bucket quota lease",
        ));
      }
      entry.leased_bytes_avail -= bytes;
      entry.leased_objs_avail -= objs;
      bytes
    } else {
      0
    };
    entry.reserved_bytes = entry.reserved_bytes.saturating_add(add_bytes);
    entry.reserved_objs = entry.reserved_objs.saturating_add(add_objs);
    Ok(QuotaReservation {
      ledger: Rc::clone(self),
      key,
      generation: entry.generation,
      cfg,
      cfg_version: entry.cfg_version,
      reserved_bytes: add_bytes,
      reserved_objs: add_objs,
      leased_bytes_spent,
      pending_mp_drop,
      bytes_lease_epoch: entry.bytes_lease_epoch,
      bytes_lease_expires_at_ms: entry.bytes_lease_expires_at_ms,
      objs_lease_epoch: entry.objs_lease_epoch,
      objs_lease_expires_at_ms: entry.objs_lease_expires_at_ms,
      settlement: Settlement::Refund,
    })
  }

  pub(super) fn finish_reservation(&self, spec: &QuotaReservation<L>) {
    enum FinishKind {
      Refund,
      Object {
        delta: (i64, i64),
        commit_ts: Option<KeyVersion>,
        uncertain_bound: Option<(i64, i64)>,
      },
      Part {
        delta_bytes: i64,
        commit_ts: Option<KeyVersion>,
        uncertain_bound: Option<i64>,
      },
    }
    let (kind, now) = match spec.settlement {
      Settlement::Refund => (FinishKind::Refund, self.lease_spi.now_ms()),
      Settlement::Committed(bytes, objs, now, commit_ts) => (
        FinishKind::Object {
          delta: (bytes, objs),
          commit_ts,
          uncertain_bound: None,
        },
        now,
      ),
      Settlement::Publishing(bytes, objs) => {
        // Cancellation or an unknown decision: do not free credit for a
        // possible overwrite, or refund credit a durable PUT may have spent.
        let bound = (bytes.max(0), objs.max(0));
        (
          FinishKind::Object {
            delta: bound,
            commit_ts: None,
            uncertain_bound: Some(bound),
          },
          self.lease_spi.now_ms(),
        )
      }
      Settlement::PartCommitted(bytes, now, commit_ts) => (
        FinishKind::Part {
          delta_bytes: bytes,
          commit_ts,
          uncertain_bound: None,
        },
        now,
      ),
      Settlement::PartPublishing(bytes) => {
        let bound = bytes.max(0);
        (
          FinishKind::Part {
            delta_bytes: bound,
            commit_ts: None,
            uncertain_bound: Some(bound),
          },
          self.lease_spi.now_ms(),
        )
      }
    };
    let mut release_pool = None;
    {
      let mut st = self.state.borrow_mut();
      let LedgerState {
        entries,
        reconciling,
        ..
      } = &mut *st;
      match &kind {
        FinishKind::Object {
          uncertain_bound: Some((upper_b, upper_o)),
          ..
        } => {
          if let Some(inflight) = reconciling.get_mut(&spec.key) {
            inflight.bound_dirty = true;
            inflight.bound_bytes = inflight.bound_bytes.saturating_add(*upper_b as u64);
            inflight.bound_objs = inflight.bound_objs.saturating_add(*upper_o as u64);
          }
        }
        FinishKind::Part {
          uncertain_bound: Some(upper_b),
          ..
        } => {
          if let Some(inflight) = reconciling.get_mut(&spec.key) {
            inflight.bound_dirty = true;
            inflight.bound_pending_mp_bytes = inflight
              .bound_pending_mp_bytes
              .saturating_add(*upper_b as u64);
          }
        }
        _ => {}
      }
      let Some(entry) = entries
        .get_mut(&spec.key)
        .filter(|e| e.generation == spec.generation)
      else {
        return;
      };
      entry.reserved_bytes = entry.reserved_bytes.saturating_sub(spec.reserved_bytes);
      entry.reserved_objs = entry.reserved_objs.saturating_sub(spec.reserved_objs);

      entry.reset_expired_lease(now);
      let active_bytes_epoch = entry.active_bytes_lease_epoch(now);
      let active_objs_epoch = entry.active_objs_lease_epoch(now);
      let same_valid_bytes = L::USE_LEASES
        && spec.bytes_lease_epoch > 0
        && active_bytes_epoch == Some(spec.bytes_lease_epoch)
        && (spec.bytes_lease_expires_at_ms == 0 || now < spec.bytes_lease_expires_at_ms);
      let same_valid_objs = L::USE_LEASES
        && spec.objs_lease_epoch > 0
        && active_objs_epoch == Some(spec.objs_lease_epoch)
        && (spec.objs_lease_expires_at_ms == 0 || now < spec.objs_lease_expires_at_ms);

      match kind {
        FinishKind::Refund => {
          let (unused_b, unused_o) = spec.cfg.credit(spec.leased_bytes_spent, spec.reserved_objs);
          if same_valid_bytes {
            entry.leased_bytes_avail = entry.leased_bytes_avail.saturating_add(unused_b);
          }
          if same_valid_objs {
            entry.leased_objs_avail = entry.leased_objs_avail.saturating_add(unused_o);
          }
        }
        FinishKind::Object {
          delta: (delta_bytes, delta_objs),
          commit_ts,
          uncertain_bound,
        } => {
          if uncertain_bound.is_some() {
            entry.uncertain = true;
          }
          let covered = commit_ts.is_some_and(|ts| ts <= entry.seed_snapshot_ts);
          if let Some(ts) = commit_ts
            && let Some(inflight) = reconciling.get_mut(&spec.key)
          {
            inflight.commits.push((Some(ts), delta_bytes, delta_objs));
            if spec.pending_mp_drop > 0 {
              let drop_delta = clamp_u64_to_neg_i64(spec.pending_mp_drop);
              inflight.pending_mp_commits.push((Some(ts), drop_delta));
            }
          }
          let spent_bytes = (delta_bytes.max(0) as u64).saturating_sub(spec.pending_mp_drop);
          let (unused_b, unused_o) = spec.cfg.credit(
            spec.leased_bytes_spent.saturating_sub(spent_bytes),
            spec.reserved_objs.saturating_sub(delta_objs.max(0) as u64),
          );
          if same_valid_bytes {
            entry.leased_bytes_avail = entry.leased_bytes_avail.saturating_add(unused_b);
          }
          if same_valid_objs {
            entry.leased_objs_avail = entry.leased_objs_avail.saturating_add(unused_o);
          }
          if !covered {
            entry.committed_bytes = apply_signed(entry.committed_bytes, delta_bytes);
            entry.committed_objs = apply_signed(entry.committed_objs, delta_objs);
            if uncertain_bound.is_none() {
              entry.pending_mp_bytes = entry.pending_mp_bytes.saturating_sub(spec.pending_mp_drop);
            }
            let net_bytes = if uncertain_bound.is_none() {
              i128::from(delta_bytes) - i128::from(spec.pending_mp_drop)
            } else {
              i128::from(delta_bytes)
            };
            let freed_raw_b = if net_bytes < 0 {
              if let Ok(v) = u64::try_from(-net_bytes) {
                v
              } else {
                u64::MAX
              }
            } else {
              0
            };
            let (freed_b, freed_o) = spec
              .cfg
              .credit(freed_raw_b, delta_objs.min(0).unsigned_abs());
            if L::USE_LEASES && (freed_b > 0 || freed_o > 0) {
              release_pool = Some((freed_b, active_bytes_epoch, freed_o, active_objs_epoch));
            }
          }
        }
        FinishKind::Part {
          delta_bytes,
          commit_ts,
          uncertain_bound,
        } => {
          if uncertain_bound.is_some() {
            entry.uncertain = true;
          }
          let covered = commit_ts.is_some_and(|ts| ts <= entry.seed_snapshot_ts);
          if let Some(ts) = commit_ts
            && let Some(inflight) = reconciling.get_mut(&spec.key)
          {
            inflight.pending_mp_commits.push((Some(ts), delta_bytes));
          }
          let (unused_b, _) = spec.cfg.credit(
            spec
              .leased_bytes_spent
              .saturating_sub(delta_bytes.max(0) as u64),
            0,
          );
          if same_valid_bytes {
            entry.leased_bytes_avail = entry.leased_bytes_avail.saturating_add(unused_b);
          }
          if !covered {
            entry.pending_mp_bytes = apply_signed(entry.pending_mp_bytes, delta_bytes);
            let (freed_b, _) = spec.cfg.credit(delta_bytes.min(0).unsigned_abs(), 0);
            if L::USE_LEASES && freed_b > 0 {
              release_pool = Some((freed_b, active_bytes_epoch, 0, active_objs_epoch));
            }
          }
        }
      }
    }
    if let Some((fb, ep_b, fo, ep_o)) = release_pool {
      release_two_epochs_committed_free(&self.lease_spi, spec.key, fb, ep_b, fo, ep_o);
    }
  }

  /// Applies committed delete deltas (`delta_bytes <= 0`, `delta_objs <= 0`) to a tracked bucket.
  pub fn apply_delete_commit(
    &self,
    key: QuotaScopeKey,
    commit_ts: Option<KeyVersion>,
    delta_bytes: i64,
    delta_objs: i64,
    now_ms: u64,
  ) {
    let mut release_info = None;
    {
      let mut st = self.state.borrow_mut();
      if let Some(inflight) = st.seeding.get_mut(&key) {
        if let Some(ts) = commit_ts {
          inflight.commits.push((ts, delta_bytes, delta_objs));
        }
        return;
      }
      if let Some(inflight) = st.reconciling.get_mut(&key) {
        inflight.commits.push((commit_ts, delta_bytes, delta_objs));
      }
      let Some(entry) = st.entries.get_mut(&key) else {
        return;
      };
      if commit_ts.is_some_and(|ts| ts <= entry.seed_snapshot_ts) {
        return;
      }
      entry.committed_bytes = apply_signed(entry.committed_bytes, delta_bytes);
      entry.committed_objs = apply_signed(entry.committed_objs, delta_objs);
      let freed_b = if delta_bytes < 0 {
        delta_bytes.unsigned_abs()
      } else {
        0
      };
      let freed_o = if delta_objs < 0 {
        delta_objs.unsigned_abs()
      } else {
        0
      };
      let active_bytes_epoch = entry.active_bytes_lease_epoch(now_ms);
      let active_objs_epoch = entry.active_objs_lease_epoch(now_ms);
      if L::USE_LEASES && (freed_b > 0 || freed_o > 0) {
        release_info = Some((freed_b, active_bytes_epoch, freed_o, active_objs_epoch));
      }
    }
    if let Some((fb, ep_b, fo, ep_o)) = release_info {
      release_two_epochs_committed_free(&self.lease_spi, key, fb, ep_b, fo, ep_o);
    }
  }
}

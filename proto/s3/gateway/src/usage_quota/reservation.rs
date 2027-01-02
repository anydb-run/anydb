//! Quota reservation RAII guards, publication settlement, and per-dimension lease helpers.

use std::rc::Rc;

use anydb_spi_kv::{CommitRes, KeyVersion, KvErr, KvResult, KvTxn, ShardFence};

use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  usage_acc::{QuotaScopeKey, S3BucketQuotaCfg, S3QuotaLeaseSpi},
  usage_ops::UsageDeltaSummary,
  usage_quota::{NoopQuotaLease, S3QuotaLedger},
};

#[derive(Clone, Copy)]
pub(crate) enum Settlement {
  Refund,
  Publishing(i64, i64),
  Committed(i64, i64, u64, Option<KeyVersion>),
  PartPublishing(i64),
  PartCommitted(i64, u64, Option<KeyVersion>),
}

/// RAII guard waking waiting tasks if an uncertain-usage reconciliation aborts or drops.
pub struct ReconcileGuard<L: S3QuotaLeaseSpi + 'static> {
  pub(super) ledger: Rc<S3QuotaLedger<L>>,
  pub(super) key: QuotaScopeKey,
  pub(super) done: bool,
}

impl<L: S3QuotaLeaseSpi + 'static> Drop for ReconcileGuard<L> {
  fn drop(&mut self) {
    if !self.done {
      self.ledger.abort_reconcile(self.key);
    }
  }
}

/// RAII reservation guard bound to its originating per-dimension lease epochs and deadlines.
pub struct QuotaReservation<L: S3QuotaLeaseSpi + 'static = NoopQuotaLease> {
  pub(super) ledger: Rc<S3QuotaLedger<L>>,
  pub(super) key: QuotaScopeKey,
  pub(super) generation: u64,
  pub(super) cfg: S3BucketQuotaCfg,
  pub(super) cfg_version: Option<KeyVersion>,
  pub(super) reserved_bytes: u64,
  pub(super) reserved_objs: u64,
  pub(super) leased_bytes_spent: u64,
  pub(super) pending_mp_drop: u64,
  pub(super) bytes_lease_epoch: u64,
  pub(super) bytes_lease_expires_at_ms: u64,
  pub(super) objs_lease_epoch: u64,
  pub(super) objs_lease_expires_at_ms: u64,
  pub(super) settlement: Settlement,
}

impl<L: S3QuotaLeaseSpi + 'static> QuotaReservation<L> {
  fn current(&self) -> bool {
    self
      .ledger
      .state
      .borrow()
      .entries
      .get(&self.key)
      .is_some_and(|e| e.generation == self.generation)
  }

  // A policy can be raised and restored while a body is in flight. Intervening
  // writes consumed capacity even though the policy itself compares equal.
  fn check_publication(&self) -> S3Result<()> {
    let state = self.ledger.state.borrow();
    let entry = state
      .entries
      .get(&self.key)
      .filter(|e| e.generation == self.generation)
      .ok_or_else(|| {
        S3Error::new(
          S3ErrCode::ServiceUnavailable,
          "bucket quota changed during write",
        )
      })?;
    if !L::USE_LEASES {
      entry.check_capacity_with_mp(self.cfg, 0, 0, self.pending_mp_drop)
    } else {
      Ok(())
    }
  }

  pub(crate) fn policy(&self) -> S3BucketQuotaCfg {
    self.cfg
  }

  pub(crate) const fn cfg_version(&self) -> Option<KeyVersion> {
    self.cfg_version
  }

  /// Keep the reservation armed while the metadata decision is in flight.
  /// Only a definite rejection permits a refund or another attempt.
  /// An admission failure ends the request. The inner KV result lets callers
  /// distinguish retryable conflicts from a lost reply.
  pub(crate) async fn publish<T: KvTxn>(
    guard: &mut Option<Self>,
    txn: T,
    fences: &[ShardFence],
    delta: UsageDeltaSummary,
  ) -> S3Result<KvResult<CommitRes>> {
    if let Some(token) = guard.as_ref()
      && let Err(err) = token.check_publication()
    {
      txn.rollback().await?;
      return Err(err);
    }
    // A retried overwrite can become an insert if a concurrent delete won.
    // Replace the estimate rather than combining credits from two epochs.
    let bytes = delta.logical_bytes.max(0) as u64;
    let objs = delta.obj_cnt.max(0) as u64;
    let net_bytes = guard
      .as_ref()
      .map_or(bytes, |prev| bytes.saturating_sub(prev.pending_mp_drop));
    if let Some(prev) = guard.as_ref()
      && (net_bytes > prev.reserved_bytes || objs > prev.reserved_objs)
    {
      let ledger = Rc::clone(&prev.ledger);
      let key = prev.key;
      let policy = prev.cfg;
      let pending_mp_drop = prev.pending_mp_drop;
      drop(guard.take());
      *guard = Some(
        match ledger
          .reserve_write_with_mp_credit(
            key,
            policy,
            net_bytes,
            objs,
            pending_mp_drop,
            ledger.lease_spi.now_ms(),
          )
          .await
        {
          Ok(token) => token,
          Err(err) => {
            txn.rollback().await?;
            return Err(err);
          }
        },
      );
    }
    let Some(token) = guard.as_mut() else {
      return Ok(txn.commit(fences, None).await);
    };
    token.settlement = Settlement::Publishing(delta.logical_bytes, delta.obj_cnt);
    let result = txn.commit(fences, None).await;
    match &result {
      // A new seed may already include the committed row. Leave the timestamp
      // check to the same path as a write that started without a reservation.
      Ok(_) if !token.current() => {
        token.settlement = Settlement::Refund;
        *guard = None;
      }
      Ok(commit) => {
        token.settlement = Settlement::Committed(
          delta.logical_bytes,
          delta.obj_cnt,
          token.ledger.lease_spi.now_ms(),
          Some(KeyVersion::new(commit.commit_ts)),
        );
      }
      Err(KvErr::Undetermined) if !token.current() => {
        let ledger = Rc::clone(&token.ledger);
        let key = token.key;
        ledger.note_stale_undetermined(key, net_bytes, objs);
        token.settlement = Settlement::Refund;
        *guard = None;
      }
      Err(KvErr::Undetermined) => {}
      Err(_) => token.settlement = Settlement::Refund,
    }
    Ok(result)
  }

  /// Marks a multipart part reservation as undetermined after an ambiguous KV commit.
  pub(crate) fn mark_part_publishing(guard: &mut Option<Self>, delta_bytes: i64) {
    let Some(token) = guard.as_mut() else {
      return;
    };
    if !token.current() {
      let ledger = Rc::clone(&token.ledger);
      let key = token.key;
      let upper = delta_bytes.max(0) as u64;
      ledger.note_stale_part_undetermined(key, upper);
      token.settlement = Settlement::Refund;
      *guard = None;
      return;
    }
    token.settlement = Settlement::PartPublishing(delta_bytes);
  }

  /// Finalizes a multipart part reservation after confirmed KV commit.
  pub(crate) fn commit_part(mut self, delta_bytes: i64, commit_ts: KeyVersion, now_ms: u64) {
    if !self.current() {
      self.settlement = Settlement::Refund;
      return;
    }
    self.settlement = Settlement::PartCommitted(delta_bytes, now_ms, Some(commit_ts));
  }

  /// Finalizes a directly held reservation after confirmed commit.
  pub fn commit(mut self, actual_delta_bytes: i64, actual_delta_objs: i64, now_ms: u64) {
    self.settlement = Settlement::Committed(actual_delta_bytes, actual_delta_objs, now_ms, None);
  }
}

impl<L: S3QuotaLeaseSpi + 'static> Drop for QuotaReservation<L> {
  fn drop(&mut self) {
    self.ledger.finish_reservation(self);
  }
}

struct EpochReleaseSpec {
  key: QuotaScopeKey,
  bytes: u64,
  bytes_epoch: Option<u64>,
  objs: u64,
  objs_epoch: Option<u64>,
  committed_free: bool,
}

pub(crate) fn release_two_epochs<L: S3QuotaLeaseSpi + 'static>(
  lease_spi: &L,
  key: QuotaScopeKey,
  bytes: u64,
  bytes_epoch: Option<u64>,
  objs: u64,
  objs_epoch: Option<u64>,
) {
  release_epochs(
    lease_spi,
    EpochReleaseSpec {
      key,
      bytes,
      bytes_epoch,
      objs,
      objs_epoch,
      committed_free: false,
    },
  );
}

pub(crate) fn release_two_epochs_committed_free<L: S3QuotaLeaseSpi + 'static>(
  lease_spi: &L,
  key: QuotaScopeKey,
  bytes: u64,
  bytes_epoch: Option<u64>,
  objs: u64,
  objs_epoch: Option<u64>,
) {
  release_epochs(
    lease_spi,
    EpochReleaseSpec {
      key,
      bytes,
      bytes_epoch,
      objs,
      objs_epoch,
      committed_free: true,
    },
  );
}

fn release_epochs<L: S3QuotaLeaseSpi + 'static>(lease_spi: &L, spec: EpochReleaseSpec) {
  let EpochReleaseSpec {
    key,
    bytes,
    bytes_epoch,
    objs,
    objs_epoch,
    committed_free,
  } = spec;
  let release = |bytes: u64, objs: u64, epoch: u64| {
    if committed_free {
      lease_spi.release_committed_free(key, bytes, objs, epoch);
    } else {
      lease_spi.release_lease(key, bytes, objs, epoch);
    }
  };
  let b = bytes_epoch.filter(|&ep| ep > 0 && bytes > 0);
  let o = objs_epoch.filter(|&ep| ep > 0 && objs > 0);
  match (b, o) {
    (Some(ep_b), Some(ep_o)) if ep_b == ep_o => {
      release(bytes, objs, ep_b);
    }
    (Some(ep_b), Some(ep_o)) => {
      release(bytes, 0, ep_b);
      release(0, objs, ep_o);
    }
    (Some(ep_b), None) => release(bytes, 0, ep_b),
    (None, Some(ep_o)) => release(0, objs, ep_o),
    (None, None) => {}
  }
}

#[inline]
pub(crate) fn apply_signed(cur: u64, delta: i64) -> u64 {
  if delta >= 0 {
    cur.saturating_add(delta as u64)
  } else {
    cur.saturating_sub(delta.unsigned_abs())
  }
}

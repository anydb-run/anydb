//! Sharded mail outbox scheduler with single-transaction CAS fencing,
//! `RelIndex` dispatch scan, provider MX rollup shaping, and jittered backoff.

use core::net::IpAddr;

use anydb_mail_core::{
  ClaimOutboxReq, CompleteOutboxReq, DeadLetterOutboxReq, Error as CoreErr, MailPlane,
  OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING, OutboxRecord, TransferOutboxReq,
  is_outbox_claimable,
};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;

use crate::{
  bounce::{BounceAction, BounceVerdict, classify_bounce},
  error::{Error, Result},
  shaping::{ProviderShaper, jittered_backoff_ms},
};

const OUTBOX_CLAIM_BATCH: usize = 64;
const OUTBOX_INDEX_SCAN_LIMIT: usize = 256;
const OUTBOX_WAKE_PROBE_LIMIT: usize = 32;

/// Scheduler configuration bound to one host and shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedulerCfg {
  /// Shard bucket to scan.
  pub shard_bucket: u16,
  /// Current host identifier used for leases.
  pub host_id: u64,
  /// Lease duration in milliseconds.
  pub lease_ms: u64,
  /// Maximum delivery attempts before permanent failure.
  pub max_retry: u16,
  /// First retry backoff delay.
  pub base_backoff_ms: u64,
  /// Maximum retry backoff delay.
  pub max_backoff_ms: u64,
}

/// Terminal or retry outcome reported by one delivery attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptOutcome {
  /// Remote server accepted the message.
  Delivered,
  /// Transient failure that may be retried.
  Retryable,
  /// Permanent failure that must not be retried.
  Permanent,
}

/// One delivery attempt report authenticated by `(host_id, fence_token)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptReport {
  /// Outbox identifier.
  pub outbox_id: u64,
  /// Outcome classification.
  pub outcome: AttemptOutcome,
  /// Host that performed the attempt.
  pub host_id: u64,
  /// Monotonic fence token returned when the lease was claimed.
  pub fence_token: u64,
  /// Last SMTP reply code.
  pub smtp_code: Option<u16>,
  /// Last internal error code.
  pub err_code: u16,
  /// Current timestamp.
  pub now_ms: u64,
  /// Last MX hostname attempted, when resolved.
  pub mx_host: Option<String>,
  /// Local source IP bound or observed for the attempt, when known.
  pub src_ip: Option<IpAddr>,
}

impl AttemptReport {
  /// Attaches the dialed MX hostname to this attempt report.
  #[must_use]
  pub fn with_mx_host(mut self, mx_host: impl Into<String>) -> Self {
    self.mx_host = Some(mx_host.into());
    self
  }

  /// Attaches the source IP address used for this attempt report.
  #[must_use]
  pub fn with_src_ip(mut self, src_ip: IpAddr) -> Self {
    self.src_ip = Some(src_ip);
    self
  }
}

/// One leased outbox task paired with its authoritative CAS fence token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedOutbox {
  /// Persisted outbox row snapshot at lease claim time.
  pub record: OutboxRecord,
  /// Monotonic fence token required when completing this lease.
  pub fence_token: u64,
}

/// Result of completing one delivery attempt along with optional bounce verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteOutcome {
  /// Updated outbox record after fencing and state transition.
  pub record: OutboxRecord,
  /// Structured bounce classification when failure diagnostics were supplied.
  pub bounce: Option<BounceVerdict>,
}

/// Result of one fenced scheduler tick containing newly leased records and dead-lettered rows.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TickBatch {
  /// Outbox tasks claimed with fresh CAS fence tokens.
  pub claimed: Vec<LeasedOutbox>,
  /// Exhausted tasks transitioned to `OUTBOX_FAILED` during this tick.
  pub dead_lettered: Vec<OutboxRecord>,
}

/// Event-driven sharded outbox scheduler with single-txn CAS fencing and MX traffic shaping.
#[derive(Debug, Clone)]
pub struct MailOutboxScheduler {
  cfg: SchedulerCfg,
  claim_limit: usize,
  next_wake_ms: Option<u64>,
  initialized: bool,
  shaper: ProviderShaper,
}

#[inline]
const fn is_cas_race(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::Conflict | KvErr::VersionMismatch | KvErr::AlreadyExists | KvErr::KeyLocked
  )
}

#[inline]
const fn is_cas_miss_or_race(err: &CoreErr) -> bool {
  match err {
    CoreErr::Conflict | CoreErr::NotFound => true,
    CoreErr::Kv(kv) => is_cas_race(kv),
    _ => false,
  }
}

fn map_cas_err(err: CoreErr) -> Error {
  match err {
    CoreErr::NotFound => Error::NotFound,
    CoreErr::Conflict => Error::StaleLease,
    CoreErr::Kv(ref kv) if is_cas_race(kv) => Error::StaleLease,
    other => Error::Mail(other),
  }
}

fn shaping_target(record: &OutboxRecord) -> &str {
  if !record.last_mx_host.is_empty() {
    record.last_mx_host.as_str()
  } else {
    record.rcpt_domain.as_str()
  }
}

impl MailOutboxScheduler {
  /// Creates a scheduler that sleeps until the next notified due time.
  #[must_use]
  pub fn new(cfg: SchedulerCfg) -> Self {
    Self {
      cfg,
      claim_limit: OUTBOX_CLAIM_BATCH,
      next_wake_ms: None,
      initialized: false,
      shaper: ProviderShaper::new(),
    }
  }

  /// Sets the maximum number of outbox tasks claimed per tick, clamped to `OUTBOX_CLAIM_BATCH`.
  pub fn set_claim_limit(&mut self, limit: usize) {
    self.claim_limit = limit.min(OUTBOX_CLAIM_BATCH);
  }

  /// Borrows the per-core provider MX traffic shaper.
  #[inline]
  #[must_use]
  pub fn shaper(&self) -> &ProviderShaper {
    &self.shaper
  }

  /// Mutably borrows the per-core provider MX traffic shaper for custom rules.
  #[inline]
  pub fn shaper_mut(&mut self) -> &mut ProviderShaper {
    &mut self.shaper
  }

  /// Returns the current wake deadline.
  #[must_use]
  pub fn next_wake_ms(&self) -> Option<u64> {
    self.next_wake_ms
  }

  /// Notifies the scheduler that one task is due at `at_ms`.
  pub fn notify_due(&mut self, at_ms: u64) {
    self.next_wake_ms = Some(match self.next_wake_ms {
      Some(current) => current.min(at_ms),
      None => at_ms,
    });
  }

  async fn scan_due_candidates<S: KvStore + Clone, O: ObjStore>(
    &self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    now_ms: u64,
  ) -> Result<Vec<OutboxRecord>> {
    let id_li = plane
      .scan_due_outbox_ids(
        tenant,
        self.cfg.shard_bucket,
        now_ms,
        OUTBOX_INDEX_SCAN_LIMIT,
      )
      .await?;
    let mut out = Vec::with_capacity(id_li.len());
    for outbox_id in id_li {
      let Some(record) = plane.get_outbox(tenant, outbox_id).await? else {
        continue;
      };
      if record.shard_bucket != self.cfg.shard_bucket {
        continue;
      }
      if is_outbox_claimable(&record, self.cfg.host_id, now_ms) {
        out.push(record);
      }
    }
    out.sort_by_key(|record| (record.next_attempt_ms, record.outbox_id));
    Ok(out)
  }

  async fn compute_next_wake<S: KvStore + Clone, O: ObjStore>(
    &self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    now_ms: u64,
    hold_wake: Option<u64>,
  ) -> Result<Option<u64>> {
    let mut wake = hold_wake;
    let id_li = plane
      .scan_future_outbox_ids(
        tenant,
        self.cfg.shard_bucket,
        now_ms,
        OUTBOX_WAKE_PROBE_LIMIT,
      )
      .await?;
    for outbox_id in id_li {
      let Some(record) = plane.get_outbox(tenant, outbox_id).await? else {
        continue;
      };
      if record.shard_bucket != self.cfg.shard_bucket {
        continue;
      }
      let candidate = match record.state {
        OUTBOX_PENDING if record.next_attempt_ms > now_ms && record.next_attempt_ms < u64::MAX => {
          Some(record.next_attempt_ms)
        }
        OUTBOX_LEASED if record.lease_until_ms > now_ms => Some(record.lease_until_ms),
        _ => None,
      };
      if let Some(ts) = candidate {
        wake = Some(wake.map_or(ts, |cur| cur.min(ts)));
        break;
      }
    }
    Ok(wake)
  }

  /// Claims due tasks for this shard with single-transaction CAS fencing and returns both
  /// leased tasks and any exhausted records moved to `OUTBOX_FAILED`.
  pub async fn tick_fenced_batch<S: KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    now_ms: u64,
  ) -> Result<TickBatch> {
    let claim_limit = self.claim_limit.min(OUTBOX_CLAIM_BATCH);
    if claim_limit == 0 {
      return Ok(TickBatch::default());
    }
    if let Some(wake) = self.next_wake_ms {
      if now_ms < wake {
        return Ok(TickBatch::default());
      }
    } else if self.initialized {
      return Ok(TickBatch::default());
    }
    self.initialized = true;

    let due_li = self.scan_due_candidates(plane, tenant, now_ms).await?;
    let mut claimed = Vec::with_capacity(due_li.len().min(claim_limit));
    let mut dead_lettered = Vec::new();
    let mut hold_wake: Option<u64> = None;

    for candidate in due_li {
      if claimed.len() >= claim_limit {
        hold_wake = Some(hold_wake.map_or(now_ms, |w| w.min(now_ms)));
        break;
      }
      // Release local shaper slot if this host itself held the expired lease.
      if candidate.state == OUTBOX_LEASED && candidate.lease_owner_host_id == self.cfg.host_id {
        self.shaper.release(shaping_target(&candidate));
      }

      // Dead-letter expired or re-queued rows once they hit the hard attempt ceiling.
      if self.cfg.max_retry == 0 || candidate.attempt_cnt >= self.cfg.max_retry {
        match plane
          .dead_letter_outbox_in_txn(&DeadLetterOutboxReq {
            tenant_id: tenant,
            outbox_id: candidate.outbox_id,
            shard_bucket: self.cfg.shard_bucket,
            host_id: self.cfg.host_id,
            max_retry: self.cfg.max_retry,
            now_ms,
          })
          .await
        {
          Ok(dead_row) => dead_lettered.push(dead_row),
          Err(err) if is_cas_miss_or_race(&err) => {}
          Err(err) => return Err(Error::Mail(err)),
        }
        continue;
      }

      let target = shaping_target(&candidate).to_owned();
      if let Err(hold) = self.shaper.try_acquire(&target, now_ms) {
        hold_wake = Some(hold_wake.map_or(hold.ready_at_ms, |cur| cur.min(hold.ready_at_ms)));
        continue;
      }

      match plane
        .claim_outbox_in_txn(&ClaimOutboxReq {
          tenant_id: tenant,
          outbox_id: candidate.outbox_id,
          shard_bucket: self.cfg.shard_bucket,
          host_id: self.cfg.host_id,
          lease_ms: self.cfg.lease_ms,
          max_retry: self.cfg.max_retry,
          now_ms,
        })
        .await
      {
        Ok(claimed_row) => {
          let fence_token = claimed_row.fence_token;
          hold_wake = Some(hold_wake.map_or(claimed_row.lease_until_ms, |cur| {
            cur.min(claimed_row.lease_until_ms)
          }));
          claimed.push(LeasedOutbox {
            record: claimed_row,
            fence_token,
          });
        }
        Err(err) if is_cas_miss_or_race(&err) => {
          self.shaper.release(&target);
        }
        Err(err) => {
          self.shaper.release(&target);
          return Err(Error::Mail(err));
        }
      }
    }

    self.next_wake_ms = self
      .compute_next_wake(plane, tenant, now_ms, hold_wake)
      .await?;
    Ok(TickBatch {
      claimed,
      dead_lettered,
    })
  }

  /// Claims due tasks for this shard with single-transaction CAS fencing and returns claimed records
  /// paired with their authoritative fence tokens.
  pub async fn tick_fenced<S: KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    now_ms: u64,
  ) -> Result<Vec<LeasedOutbox>> {
    Ok(self.tick_fenced_batch(plane, tenant, now_ms).await?.claimed)
  }

  /// Claims due tasks for this shard when the wake deadline has arrived.
  pub async fn tick<S: KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    now_ms: u64,
  ) -> Result<Vec<OutboxRecord>> {
    let leased = self.tick_fenced(plane, tenant, now_ms).await?;
    Ok(leased.into_iter().map(|entry| entry.record).collect())
  }

  fn compute_retry_delay(
    &self,
    attempt_cnt: u16,
    outbox_id: u64,
    target: &str,
    throttled: bool,
    now_ms: u64,
  ) -> u64 {
    let seed = outbox_id
      ^ self.cfg.host_id.rotate_left(17)
      ^ u64::from(self.cfg.shard_bucket).rotate_left(7);
    let jittered = jittered_backoff_ms(
      self.cfg.base_backoff_ms,
      self.cfg.max_backoff_ms,
      attempt_cnt,
      seed,
    );
    let suspended_until = self
      .shaper
      .prospective_suspended_until_ms(target, false, throttled, now_ms);
    if suspended_until > now_ms {
      jittered.max(suspended_until.saturating_sub(now_ms))
    } else {
      jittered
    }
  }

  /// Completes one fenced delivery attempt, updating MX shaper telemetry and backoff.
  pub async fn complete_attempt<S: KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    report: &AttemptReport,
  ) -> Result<OutboxRecord> {
    Ok(
      self
        .complete_attempt_with_diag(plane, tenant, report, "")
        .await?
        .record,
    )
  }

  /// Completes one fenced delivery attempt while classifying optional SMTP failure diagnostics.
  pub async fn complete_attempt_with_diag<S: KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    report: &AttemptReport,
    diagnostic: &str,
  ) -> Result<CompleteOutcome> {
    let Some(snapshot) = plane.get_outbox(tenant, report.outbox_id).await? else {
      return Err(Error::NotFound);
    };
    if snapshot.state != OUTBOX_LEASED
      || snapshot.lease_owner_host_id != report.host_id
      || report.fence_token == 0
      || snapshot.fence_token != report.fence_token
    {
      return Err(Error::StaleLease);
    }

    let bounce = if matches!(report.outcome, AttemptOutcome::Delivered) {
      None
    } else {
      Some(classify_bounce(report.smtp_code, None, diagnostic))
    };
    let effective_outcome = match bounce {
      Some(verdict)
        if report.outcome == AttemptOutcome::Permanent
          && matches!(
            verdict.action,
            BounceAction::SplitRecipients | BounceAction::SwitchSource
          ) =>
      {
        AttemptOutcome::Retryable
      }
      _ => report.outcome,
    };

    let target = shaping_target(&snapshot).to_owned();
    let throttled =
      bounce.is_some_and(|v| v.throttle) || matches!(report.smtp_code, Some(421 | 450 | 451));
    let next_state = match effective_outcome {
      AttemptOutcome::Delivered => OUTBOX_DELIVERED,
      AttemptOutcome::Permanent => OUTBOX_FAILED,
      AttemptOutcome::Retryable if snapshot.attempt_cnt >= self.cfg.max_retry => OUTBOX_FAILED,
      AttemptOutcome::Retryable => OUTBOX_PENDING,
    };
    let (last_err_code, next_attempt_ms) = match effective_outcome {
      AttemptOutcome::Delivered => (0, u64::MAX),
      AttemptOutcome::Permanent => (report.err_code, u64::MAX),
      AttemptOutcome::Retryable => {
        if next_state == OUTBOX_FAILED {
          (report.err_code, u64::MAX)
        } else {
          let delay = self.compute_retry_delay(
            snapshot.attempt_cnt,
            snapshot.outbox_id,
            &target,
            throttled,
            report.now_ms,
          );
          (report.err_code, report.now_ms.saturating_add(delay))
        }
      }
    };

    // Only apply shaper suspension after simulating prospective delay; roll back on CAS error by
    // committing first and applying shaper telemetry solely upon commit success.
    let updated = plane
      .complete_outbox_in_txn(&CompleteOutboxReq {
        tenant_id: tenant,
        outbox_id: report.outbox_id,
        host_id: report.host_id,
        fence_token: report.fence_token,
        next_state,
        next_attempt_ms,
        last_smtp_code: report.smtp_code,
        last_err_code,
        mx_host: report.mx_host.as_deref(),
        src_ip: report.src_ip,
        now_ms: report.now_ms,
      })
      .await
      .map_err(map_cas_err)?;

    self.shaper.record_outcome(
      &target,
      matches!(effective_outcome, AttemptOutcome::Delivered),
      throttled,
      report.now_ms,
    );
    if updated.state == OUTBOX_PENDING {
      self.notify_due(updated.next_attempt_ms);
    }
    Ok(CompleteOutcome {
      record: updated,
      bounce,
    })
  }

  /// Transfers one non-terminal outbox task exclusively to `new_host_id` for immediate retry,
  /// advancing `OutboxRecord.fence_token` atomically in a single transaction.
  pub async fn transfer_to_host<S: KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    outbox_id: u64,
    new_host_id: u64,
    now_ms: u64,
  ) -> Result<OutboxRecord> {
    if new_host_id == 0 {
      return Err(Error::InvalidArgument(
        "transfer target host must be non-zero",
      ));
    }
    let Some(prev) = plane.get_outbox(tenant, outbox_id).await? else {
      return Err(Error::NotFound);
    };
    let updated = plane
      .transfer_outbox_in_txn(&TransferOutboxReq {
        tenant_id: tenant,
        outbox_id,
        new_host_id,
        now_ms,
      })
      .await
      .map_err(map_cas_err)?;
    if prev.state == OUTBOX_LEASED && prev.lease_owner_host_id == self.cfg.host_id {
      self.shaper.release(shaping_target(&prev));
    }
    if self.cfg.host_id == new_host_id && updated.shard_bucket == self.cfg.shard_bucket {
      self.notify_due(now_ms);
    }
    Ok(updated)
  }
}

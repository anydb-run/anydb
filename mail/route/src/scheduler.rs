//! Sharded mail outbox scheduler with lease claiming and exponential backoff.

use anydb_mail_core::{
  MailPlane, OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING, OutboxRecord,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use anydb_spi_tenant::{SysRowCursor, SysScanReq, SysTableSpi, TableError, sys_table_id};

use crate::error::{Error, Result};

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

/// One delivery attempt report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttemptReport {
  /// Outbox identifier.
  pub outbox_id: u64,
  /// Outcome classification.
  pub outcome: AttemptOutcome,
  /// Host that performed the attempt.
  pub host_id: u64,
  /// Last SMTP reply code.
  pub smtp_code: Option<u16>,
  /// Last internal error code.
  pub err_code: u16,
  /// Current timestamp.
  pub now_ms: u64,
}

/// Event-driven sharded outbox scheduler.
#[derive(Debug, Clone)]
pub struct MailOutboxScheduler {
  cfg: SchedulerCfg,
  next_wake_ms: Option<u64>,
  initialized: bool,
}

fn map_scan_err(err: TableError) -> Error {
  Error::Table(err)
}

async fn scan_outbox<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tenant: TenantId,
) -> Result<Vec<OutboxRecord>> {
  let mut cursor = plane
    .scan_stream(SysScanReq::new(sys_table_id::MAIL_OUTBOX, tenant))
    .await
    .map_err(map_scan_err)?;
  let mut out = Vec::new();
  while let Some(row) = cursor.next().await.map_err(map_scan_err)? {
    let record = icode::decode::<OutboxRecord>(&row.value)
      .map_err(|_| Error::InvalidArgument("outbox row decode"))?;
    out.push(record);
  }
  Ok(out)
}

impl MailOutboxScheduler {
  /// Creates a scheduler that sleeps until the next notified due time.
  #[must_use]
  pub fn new(cfg: SchedulerCfg) -> Self {
    Self {
      cfg,
      next_wake_ms: None,
      initialized: false,
    }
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

  /// Claims due tasks for this shard when the wake deadline has arrived.
  pub async fn tick<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    now_ms: u64,
  ) -> Result<Vec<OutboxRecord>> {
    if let Some(wake) = self.next_wake_ms {
      if now_ms < wake {
        return Ok(Vec::new());
      }
    } else if self.initialized {
      return Ok(Vec::new());
    }
    self.initialized = true;
    let records = scan_outbox(plane, tenant).await?;
    let mut due_li: Vec<OutboxRecord> = records
      .iter()
      .filter(|record| {
        record.shard_bucket == self.cfg.shard_bucket
          && record.next_attempt_ms <= now_ms
          && (record.state == OUTBOX_PENDING
            || (record.state == OUTBOX_LEASED && record.lease_until_ms <= now_ms))
      })
      .cloned()
      .collect();
    due_li.sort_by_key(|record| (record.next_attempt_ms, record.outbox_id));
    due_li.truncate(64);
    let mut claimed = Vec::with_capacity(due_li.len());
    for mut record in due_li {
      record.state = OUTBOX_LEASED;
      record.attempt_cnt = record.attempt_cnt.saturating_add(1);
      record.lease_owner_host_id = self.cfg.host_id;
      record.lease_until_ms = now_ms.saturating_add(self.cfg.lease_ms);
      record.updated_ms = now_ms;
      plane.put_outbox(tenant, &record).await?;
      claimed.push(record);
    }
    self.next_wake_ms = records
      .iter()
      .filter(|record| {
        record.shard_bucket == self.cfg.shard_bucket
          && record.state == OUTBOX_PENDING
          && record.next_attempt_ms > now_ms
      })
      .map(|record| record.next_attempt_ms)
      .min();
    Ok(claimed)
  }

  fn retry_delay(&self, attempt_cnt: u16) -> u64 {
    let shift = attempt_cnt.saturating_sub(1).min(20);
    let mult = 1_u64 << shift;
    self
      .cfg
      .base_backoff_ms
      .saturating_mul(mult)
      .min(self.cfg.max_backoff_ms)
  }

  /// Applies one delivery attempt outcome and schedules backoff when retryable.
  pub async fn complete_attempt<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    report: &AttemptReport,
  ) -> Result<OutboxRecord> {
    let Some(mut record) = plane.get_outbox(tenant, report.outbox_id).await? else {
      return Err(Error::NotFound);
    };
    record.last_host_id = Some(report.host_id);
    record.last_smtp_code = report.smtp_code;
    record.lease_owner_host_id = 0;
    record.lease_until_ms = 0;
    record.updated_ms = report.now_ms;
    match report.outcome {
      AttemptOutcome::Delivered => {
        record.state = OUTBOX_DELIVERED;
        record.last_err_code = 0;
      }
      AttemptOutcome::Permanent => {
        record.state = OUTBOX_FAILED;
        record.last_err_code = report.err_code;
      }
      AttemptOutcome::Retryable => {
        record.last_err_code = report.err_code;
        if record.attempt_cnt >= self.cfg.max_retry {
          record.state = OUTBOX_FAILED;
        } else {
          record.state = OUTBOX_PENDING;
          record.next_attempt_ms = report
            .now_ms
            .saturating_add(self.retry_delay(record.attempt_cnt));
        }
      }
    }
    plane.put_outbox(tenant, &record).await?;
    if record.state == OUTBOX_PENDING {
      self.notify_due(record.next_attempt_ms);
    }
    Ok(record)
  }

  /// Transfers one outbox task to another host for immediate retry.
  pub async fn transfer_to_host<S: anydb_spi_kv::KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    outbox_id: u64,
    new_host_id: u64,
    now_ms: u64,
  ) -> Result<OutboxRecord> {
    let Some(mut record) = plane.get_outbox(tenant, outbox_id).await? else {
      return Err(Error::NotFound);
    };
    record.state = OUTBOX_PENDING;
    record.lease_owner_host_id = new_host_id;
    record.lease_until_ms = 0;
    record.next_attempt_ms = now_ms;
    record.updated_ms = now_ms;
    plane.put_outbox(tenant, &record).await?;
    self.notify_due(now_ms);
    Ok(record)
  }
}

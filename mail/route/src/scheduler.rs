//! Sharded mail outbox scheduler with CAS fencing, ordered index window scan,
//! provider MX rollup shaping, and deterministic jittered backoff.

use anydb_mail_core::{
  MailPlane, OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING, OutboxRecord,
};
use anydb_spi_kv::{KeyRange, KeyVersion, KvErr, KvStore, KvTxn, WriteCond};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;

use crate::{
  bounce::{BounceAction, BounceVerdict, classify_bounce},
  error::{Error, Result},
  shaping::{ProviderShaper, jittered_backoff_ms},
};

const MAIL_OUTBOX_TABLE_ID: u64 = 39;
const OUTBOX_DISPATCH_INDEX_ID: u64 = 1;
const KEY_TAG_UINT2: u8 = 5;
const KEY_TAG_UINT8: u8 = 9;
const KEY_TAG_NEXT_AFTER_UINT8: u8 = 10;
const OUTBOX_CLAIM_BATCH: usize = 64;
const OUTBOX_INDEX_SCAN_LIMIT: usize = 256;
const OUTBOX_WAKE_PROBE_LIMIT: usize = 32;
const FENCE_KEY_PREFIX: &[u8] = b"mr:outbox:fence:";
const FENCE_VAL_LEN: usize = 17;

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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

/// Event-driven sharded outbox scheduler with CAS fencing and MX traffic shaping.
#[derive(Debug, Clone)]
pub struct MailOutboxScheduler {
  cfg: SchedulerCfg,
  next_wake_ms: Option<u64>,
  initialized: bool,
  shaper: ProviderShaper,
  fence_li: Vec<(u64, u64)>,
}

fn outbox_dispatch_prefix(tenant: TenantId, shard_bucket: u16) -> Vec<u8> {
  let shard = tenant.get().to_be_bytes();
  let mut buf = Vec::with_capacity(44);
  buf.push(b's');
  buf.push(8);
  buf.extend_from_slice(&shard);
  buf.extend_from_slice(&MAIL_OUTBOX_TABLE_ID.to_be_bytes());
  buf.push(b'i');
  buf.extend_from_slice(&OUTBOX_DISPATCH_INDEX_ID.to_be_bytes());
  buf.push(b'n');
  buf.push(KEY_TAG_UINT8);
  buf.extend_from_slice(&shard);
  buf.push(KEY_TAG_UINT2);
  buf.extend_from_slice(&shard_bucket.to_be_bytes());
  buf
}

fn outbox_dispatch_due_range(tenant: TenantId, shard_bucket: u16, now_ms: u64) -> KeyRange {
  let prefix = outbox_dispatch_prefix(tenant, shard_bucket);
  let mut start = Vec::with_capacity(prefix.len() + 9);
  start.extend_from_slice(&prefix);
  start.push(KEY_TAG_UINT8);
  start.extend_from_slice(&0_u64.to_be_bytes());

  let mut end = Vec::with_capacity(prefix.len() + 9);
  end.extend_from_slice(&prefix);
  if let Some(upper) = now_ms.checked_add(1) {
    end.push(KEY_TAG_UINT8);
    end.extend_from_slice(&upper.to_be_bytes());
  } else {
    end.push(KEY_TAG_NEXT_AFTER_UINT8);
  }
  KeyRange::forward(start, end, OUTBOX_INDEX_SCAN_LIMIT)
}

fn outbox_dispatch_future_range(
  tenant: TenantId,
  shard_bucket: u16,
  now_ms: u64,
) -> Option<KeyRange> {
  let after = now_ms.checked_add(1)?;
  let prefix = outbox_dispatch_prefix(tenant, shard_bucket);
  let mut start = Vec::with_capacity(prefix.len() + 9);
  start.extend_from_slice(&prefix);
  start.push(KEY_TAG_UINT8);
  start.extend_from_slice(&after.to_be_bytes());

  let mut end = Vec::with_capacity(prefix.len() + 9);
  end.extend_from_slice(&prefix);
  // Exclude terminal rows parked at `u64::MAX`.
  end.push(KEY_TAG_UINT8);
  end.extend_from_slice(&u64::MAX.to_be_bytes());
  Some(KeyRange::forward(start, end, OUTBOX_WAKE_PROBE_LIMIT))
}

fn decode_dispatch_entry(prefix_len: usize, key: &[u8]) -> Option<(u64, u64)> {
  // Tail layout: KEY_TAG_UINT8 (1B) + next_attempt_ms (8B) + sep (1B) + handle (8B) + len (4B).
  if key.len() < prefix_len + 1 + 8 + 1 + 8 + 4 {
    return None;
  }
  let handle_len_pos = key.len() - 4;
  let handle_len = u32::from_be_bytes(key[handle_len_pos..].try_into().ok()?);
  if handle_len != 8 {
    return None;
  }
  let handle_pos = handle_len_pos - 8;
  let handle_raw: [u8; 8] = key[handle_pos..handle_len_pos].try_into().ok()?;
  let outbox_id = u64::from_be_bytes(handle_raw) ^ (1_u64 << 63);
  let ts_raw: [u8; 8] = key[prefix_len + 1..prefix_len + 9].try_into().ok()?;
  Some((u64::from_be_bytes(ts_raw), outbox_id))
}

fn lease_fence_key(tenant: TenantId, outbox_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(FENCE_KEY_PREFIX.len() + 16);
  key.extend_from_slice(FENCE_KEY_PREFIX);
  key.extend_from_slice(&tenant.get().to_be_bytes());
  key.extend_from_slice(&outbox_id.to_be_bytes());
  key
}

fn encode_fence_val(fence_token: u64, owner_host_id: u64, state: u8) -> Vec<u8> {
  let mut val = Vec::with_capacity(FENCE_VAL_LEN);
  val.extend_from_slice(&fence_token.to_be_bytes());
  val.extend_from_slice(&owner_host_id.to_be_bytes());
  val.push(state);
  val
}

fn decode_fence_val(raw: &[u8]) -> Option<(u64, u64, u8)> {
  if raw.len() != FENCE_VAL_LEN {
    return None;
  }
  let token = u64::from_be_bytes(raw[..8].try_into().ok()?);
  let owner = u64::from_be_bytes(raw[8..16].try_into().ok()?);
  Some((token, owner, raw[16]))
}

fn is_cas_race(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::Conflict | KvErr::VersionMismatch | KvErr::AlreadyExists | KvErr::KeyLocked
  )
}

#[derive(Debug, Clone, Copy)]
struct FenceSnapshot {
  token: u64,
  version: Option<KeyVersion>,
}

async fn read_fence<S: KvStore>(
  store: &S,
  tenant: TenantId,
  outbox_id: u64,
) -> Result<FenceSnapshot> {
  let key = lease_fence_key(tenant, outbox_id);
  let Some(ver_val) = store.get_versioned(&key, None, None).await? else {
    return Ok(FenceSnapshot {
      token: 0,
      version: None,
    });
  };
  let (token, ..) = decode_fence_val(&ver_val.val).ok_or(Error::StaleLease)?;
  Ok(FenceSnapshot {
    token,
    version: Some(ver_val.version),
  })
}

struct FenceCasOp {
  tenant: TenantId,
  outbox_id: u64,
  expected: FenceSnapshot,
  new_token: u64,
  owner_host_id: u64,
  state: u8,
}

async fn try_cas_fence<S: KvStore>(store: &S, op: FenceCasOp) -> Result<bool> {
  let key = lease_fence_key(op.tenant, op.outbox_id);
  let val = encode_fence_val(op.new_token, op.owner_host_id, op.state);
  let cond = match op.expected.version {
    Some(ver) => WriteCond::IfVersion(ver),
    None => WriteCond::IfAbsent,
  };
  let fence = store.shard_fence(&key)?;
  let mut txn = store.begin(None).await?;
  txn.put_cond(key, val, cond)?;
  match txn.commit(&[fence], None).await {
    Ok(_) => Ok(true),
    Err(err) if is_cas_race(&err) => Ok(false),
    Err(err) => Err(Error::Kv(err)),
  }
}

fn shaping_target(record: &OutboxRecord) -> &str {
  if !record.last_mx_host.is_empty() {
    record.last_mx_host.as_str()
  } else {
    record.rcpt_domain.as_str()
  }
}

fn is_claimable(record: &OutboxRecord, host_id: u64, now_ms: u64) -> bool {
  if record.next_attempt_ms > now_ms {
    return false;
  }
  match record.state {
    OUTBOX_PENDING => record.lease_owner_host_id == 0 || record.lease_owner_host_id == host_id,
    OUTBOX_LEASED => record.lease_until_ms <= now_ms,
    _ => false,
  }
}

impl MailOutboxScheduler {
  /// Creates a scheduler that sleeps until the next notified due time.
  #[must_use]
  pub fn new(cfg: SchedulerCfg) -> Self {
    Self {
      cfg,
      next_wake_ms: None,
      initialized: false,
      shaper: ProviderShaper::new(),
      fence_li: Vec::new(),
    }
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

  /// Returns the latest CAS fence token claimed by this scheduler for `outbox_id`.
  #[must_use]
  pub fn fence_of(&self, outbox_id: u64) -> Option<u64> {
    self
      .fence_li
      .iter()
      .rev()
      .find(|(id, _)| *id == outbox_id)
      .map(|(_, token)| *token)
  }

  fn record_fence(&mut self, outbox_id: u64, token: u64) {
    if let Some(slot) = self.fence_li.iter_mut().find(|(id, _)| *id == outbox_id) {
      slot.1 = token;
    } else {
      if self.fence_li.len() >= 1024 {
        self.fence_li.remove(0);
      }
      self.fence_li.push((outbox_id, token));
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

  async fn scan_due_candidates<S: KvStore + Clone, O: ObjStore>(
    &self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    now_ms: u64,
  ) -> Result<Vec<OutboxRecord>> {
    let prefix_len = outbox_dispatch_prefix(tenant, self.cfg.shard_bucket).len();
    let range = outbox_dispatch_due_range(tenant, self.cfg.shard_bucket, now_ms);
    let pair_li = plane.store().scan(&range, None, None).await?;
    let mut seen_id_li = Vec::with_capacity(pair_li.len());
    let mut out = Vec::new();
    for pair in pair_li {
      let Some((_, outbox_id)) = decode_dispatch_entry(prefix_len, &pair.key) else {
        continue;
      };
      if seen_id_li.contains(&outbox_id) {
        continue;
      }
      seen_id_li.push(outbox_id);
      let Some(record) = plane.get_outbox(tenant, outbox_id).await? else {
        continue;
      };
      if record.shard_bucket != self.cfg.shard_bucket {
        continue;
      }
      if is_claimable(&record, self.cfg.host_id, now_ms) {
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
    let Some(range) = outbox_dispatch_future_range(tenant, self.cfg.shard_bucket, now_ms) else {
      return Ok(wake);
    };
    let prefix_len = outbox_dispatch_prefix(tenant, self.cfg.shard_bucket).len();
    let pair_li = plane.store().scan(&range, None, None).await?;
    for pair in pair_li {
      let Some((_, outbox_id)) = decode_dispatch_entry(prefix_len, &pair.key) else {
        continue;
      };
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

  /// Claims due tasks for this shard with CAS lease fencing and returns claimed records
  /// paired with their monotonic fence tokens.
  pub async fn tick_fenced<S: KvStore + Clone, O: ObjStore>(
    &mut self,
    plane: &MailPlane<S, O>,
    tenant: TenantId,
    now_ms: u64,
  ) -> Result<Vec<LeasedOutbox>> {
    if let Some(wake) = self.next_wake_ms {
      if now_ms < wake {
        return Ok(Vec::new());
      }
    } else if self.initialized {
      return Ok(Vec::new());
    }
    self.initialized = true;

    let due_li = self.scan_due_candidates(plane, tenant, now_ms).await?;
    let mut claimed = Vec::with_capacity(due_li.len().min(OUTBOX_CLAIM_BATCH));
    let mut hold_wake: Option<u64> = None;

    for candidate in due_li {
      if claimed.len() >= OUTBOX_CLAIM_BATCH {
        hold_wake = Some(hold_wake.map_or(now_ms, |w| w.min(now_ms)));
        break;
      }
      let fence = read_fence(plane.store(), tenant, candidate.outbox_id).await?;
      let Some(mut fresh) = plane.get_outbox(tenant, candidate.outbox_id).await? else {
        continue;
      };
      if fresh.shard_bucket != self.cfg.shard_bucket
        || !is_claimable(&fresh, self.cfg.host_id, now_ms)
      {
        continue;
      }

      // Release local shaper slot if this host itself held the expired lease.
      if fresh.state == OUTBOX_LEASED && fresh.lease_owner_host_id == self.cfg.host_id {
        self.shaper.release(shaping_target(&fresh));
      }

      // Dead-letter expired or re-queued rows once they hit the hard attempt ceiling.
      if self.cfg.max_retry == 0 || fresh.attempt_cnt >= self.cfg.max_retry {
        let next_token = fence.token.saturating_add(1);
        if try_cas_fence(
          plane.store(),
          FenceCasOp {
            tenant,
            outbox_id: fresh.outbox_id,
            expected: fence,
            new_token: next_token,
            owner_host_id: 0,
            state: OUTBOX_FAILED,
          },
        )
        .await?
        {
          fresh.state = OUTBOX_FAILED;
          fresh.lease_owner_host_id = 0;
          fresh.lease_until_ms = 0;
          fresh.next_attempt_ms = u64::MAX;
          fresh.updated_ms = now_ms;
          plane.put_outbox(tenant, &fresh).await?;
        }
        continue;
      }

      let target = shaping_target(&fresh).to_owned();
      if let Err(hold) = self.shaper.try_acquire(&target, now_ms) {
        hold_wake = Some(hold_wake.map_or(hold.ready_at_ms, |cur| cur.min(hold.ready_at_ms)));
        continue;
      }

      let next_token = fence.token.saturating_add(1);
      let won = try_cas_fence(
        plane.store(),
        FenceCasOp {
          tenant,
          outbox_id: fresh.outbox_id,
          expected: fence,
          new_token: next_token,
          owner_host_id: self.cfg.host_id,
          state: OUTBOX_LEASED,
        },
      )
      .await?;
      if !won {
        self.shaper.release(&target);
        continue;
      }

      fresh.state = OUTBOX_LEASED;
      fresh.attempt_cnt = fresh.attempt_cnt.saturating_add(1);
      fresh.lease_owner_host_id = self.cfg.host_id;
      fresh.lease_until_ms = now_ms.saturating_add(self.cfg.lease_ms);
      fresh.updated_ms = now_ms;
      plane.put_outbox(tenant, &fresh).await?;
      self.record_fence(fresh.outbox_id, next_token);
      hold_wake = Some(hold_wake.map_or(fresh.lease_until_ms, |cur| cur.min(fresh.lease_until_ms)));
      claimed.push(LeasedOutbox {
        record: fresh,
        fence_token: next_token,
      });
    }

    self.next_wake_ms = self
      .compute_next_wake(plane, tenant, now_ms, hold_wake)
      .await?;
    Ok(claimed)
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
    let suspended_until = self.shaper.suspended_until_ms(target);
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
    let fence = read_fence(plane.store(), tenant, report.outbox_id).await?;
    let Some(mut record) = plane.get_outbox(tenant, report.outbox_id).await? else {
      return Err(Error::NotFound);
    };
    if record.state != OUTBOX_LEASED
      || record.lease_owner_host_id != report.host_id
      || fence.token == 0
      || fence.token != report.fence_token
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
          && verdict.action == BounceAction::SplitRecipients =>
      {
        AttemptOutcome::Retryable
      }
      _ => report.outcome,
    };

    let target = shaping_target(&record).to_owned();
    let throttled =
      bounce.is_some_and(|v| v.is_throttle) || matches!(report.smtp_code, Some(421 | 450 | 451));
    let next_state = match effective_outcome {
      AttemptOutcome::Delivered => OUTBOX_DELIVERED,
      AttemptOutcome::Permanent => OUTBOX_FAILED,
      AttemptOutcome::Retryable if record.attempt_cnt >= self.cfg.max_retry => OUTBOX_FAILED,
      AttemptOutcome::Retryable => OUTBOX_PENDING,
    };
    let next_token = fence.token.saturating_add(1);
    let won = try_cas_fence(
      plane.store(),
      FenceCasOp {
        tenant,
        outbox_id: report.outbox_id,
        expected: fence,
        new_token: next_token,
        owner_host_id: 0,
        state: next_state,
      },
    )
    .await?;
    if !won {
      return Err(Error::StaleLease);
    }

    self.shaper.record_outcome(
      &target,
      matches!(effective_outcome, AttemptOutcome::Delivered),
      throttled,
      report.now_ms,
    );

    record.last_host_id = Some(report.host_id);
    record.last_smtp_code = report.smtp_code;
    record.lease_owner_host_id = 0;
    record.lease_until_ms = 0;
    record.updated_ms = report.now_ms;
    record.state = next_state;
    match effective_outcome {
      AttemptOutcome::Delivered => {
        record.last_err_code = 0;
        record.next_attempt_ms = u64::MAX;
      }
      AttemptOutcome::Permanent => {
        record.last_err_code = report.err_code;
        record.next_attempt_ms = u64::MAX;
      }
      AttemptOutcome::Retryable => {
        record.last_err_code = report.err_code;
        if next_state == OUTBOX_FAILED {
          record.next_attempt_ms = u64::MAX;
        } else {
          let delay =
            self.compute_retry_delay(record.attempt_cnt, record.outbox_id, &target, report.now_ms);
          record.next_attempt_ms = report.now_ms.saturating_add(delay);
        }
      }
    }
    plane.put_outbox(tenant, &record).await?;
    if record.state == OUTBOX_PENDING {
      self.notify_due(record.next_attempt_ms);
    }
    Ok(CompleteOutcome { record, bounce })
  }

  /// Transfers one non-terminal outbox task exclusively to `new_host_id` for immediate retry,
  /// advancing the CAS fence so any prior lease holder cannot overwrite completion.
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
    let fence = read_fence(plane.store(), tenant, outbox_id).await?;
    let Some(mut record) = plane.get_outbox(tenant, outbox_id).await? else {
      return Err(Error::NotFound);
    };
    if matches!(record.state, OUTBOX_DELIVERED | OUTBOX_FAILED) {
      return Err(Error::StaleLease);
    }
    let next_token = fence.token.saturating_add(1);
    let won = try_cas_fence(
      plane.store(),
      FenceCasOp {
        tenant,
        outbox_id,
        expected: fence,
        new_token: next_token,
        owner_host_id: new_host_id,
        state: OUTBOX_PENDING,
      },
    )
    .await?;
    if !won {
      return Err(Error::StaleLease);
    }

    if record.state == OUTBOX_LEASED {
      self.shaper.release(shaping_target(&record));
    }
    record.state = OUTBOX_PENDING;
    record.lease_owner_host_id = new_host_id;
    record.lease_until_ms = 0;
    record.next_attempt_ms = now_ms;
    record.updated_ms = now_ms;
    plane.put_outbox(tenant, &record).await?;
    if self.cfg.host_id == new_host_id && record.shard_bucket == self.cfg.shard_bucket {
      self.notify_due(now_ms);
    }
    Ok(record)
  }
}

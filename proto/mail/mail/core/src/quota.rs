//! Atomic multi-level lazy daily quota enforcement (`account -> domain -> group -> tenant`)
//! and per-core sliding-window burst rate protection (`EM1_02`).

use std::{cell::RefCell, rc::Rc, time::Duration};

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::TenantId;
use anydb_store::KvRelTxn;
use hio_ctrl::{DEFAULT_MAX_KEYS, WindowRateLimiter};

use crate::{
  error::{Error, Result},
  model::{AccountRecord, AccountRecordKey, MailDomainRecord, MailDomainRecordKey},
  model_quota::{
    MailDailyQuotaRecord, MailDailyQuotaRecordKey, MailQuotaGroupRecord, MailQuotaGroupRecordKey,
    QUOTA_SCOPE_ACCOUNT, QUOTA_SCOPE_DOMAIN, QUOTA_SCOPE_FORWARD, QUOTA_SCOPE_GROUP,
    QUOTA_SCOPE_TENANT,
  },
  platform::MailPlane,
  quota_group::{group_day_bucket, resolve_effective_quota_group_in_txn},
};

/// Duration of one UTC day bucket in milliseconds (`86,400,000 ms`).
pub const MS_PER_UTC_DAY: u64 = 86_400_000;
/// Dedicated daily forward counter scope for domains without a quota group (`scope_kind = 7`).
pub const QUOTA_SCOPE_FORWARD_DOMAIN: u8 = 7;
/// Dedicated daily forward counter scope when neither group nor domain applies (`scope_kind = 8`).
pub const QUOTA_SCOPE_FORWARD_TENANT: u8 = 8;

const BURST_WINDOW_MS: u64 = 60_000;
const MAX_BURST_GROUPS_PER_TENANT: usize = 64;
/// Quota timestamps are milliseconds, so feed the limiter a 60,000-tick window
/// instead of converting epoch milliseconds to nanoseconds, which would overflow.
const BURST_WINDOW: Duration = Duration::from_nanos(BURST_WINDOW_MS);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct BurstKey {
  tenant_id: u64,
  group_id: u64,
}

/// Per-plane sliding-window burst limiter state shared by clones of one `MailPlane`.
pub(crate) struct BurstWindows {
  group: RefCell<WindowRateLimiter<BurstKey>>,
  tenant: RefCell<WindowRateLimiter<u64>>,
}

impl BurstWindows {
  pub(crate) fn new() -> Self {
    Self {
      group: RefCell::new(WindowRateLimiter::with_max_keys(
        u32::MAX,
        BURST_WINDOW,
        DEFAULT_MAX_KEYS,
      )),
      tenant: RefCell::new(WindowRateLimiter::with_max_keys(
        MAX_BURST_GROUPS_PER_TENANT as u32,
        BURST_WINDOW,
        DEFAULT_MAX_KEYS,
      )),
    }
  }

  fn rollback(&self, key: BurstKey, ts_ms: u64, delta: u32, tenant_slot: bool) {
    let _ = self.group.borrow_mut().revoke(&key, ts_ms, delta);
    if tenant_slot {
      let _ = self.tenant.borrow_mut().revoke(&key.tenant_id, ts_ms, 1);
    }
  }
}

/// Computes the monotonic UTC day bucket index for `now_ms`.
#[inline]
#[must_use]
pub const fn utc_day_bucket(now_ms: u64) -> u32 {
  (now_ms / MS_PER_UTC_DAY) as u32
}

/// Traffic category evaluated against hierarchical mail quotas.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaTrafficKind {
  /// Outbound SMTP or Worker send (`rcpt_cnt` recipients, `payload_byte` body size).
  Outbound {
    /// Recipient count in this send.
    rcpt_cnt: u32,
    /// Raw RFC 5322 payload byte size.
    payload_byte: u64,
  },
  /// Inbound-triggered forward (`rcpt_cnt` targets, `payload_byte` body size).
  Forward {
    /// Forward target count in this dispatch.
    rcpt_cnt: u32,
    /// Raw RFC 5322 payload byte size.
    payload_byte: u64,
  },
  /// Inbound local mailbox delivery (`payload_byte` body size, metering-only).
  Inbound {
    /// Raw RFC 5322 payload byte size.
    payload_byte: u64,
  },
}

/// RAII reservation guard for the per-core `burst_per_min` sliding window; reverts unless committed.
pub(crate) struct BurstPermit {
  windows: Option<Rc<BurstWindows>>,
  key: Option<BurstKey>,
  ts_ms: u64,
  delta: u32,
  tenant_slot: bool,
  committed: bool,
}

impl BurstPermit {
  const fn none() -> Self {
    Self {
      windows: None,
      key: None,
      ts_ms: 0,
      delta: 0,
      tenant_slot: false,
      committed: true,
    }
  }

  pub(crate) fn commit(mut self) {
    self.committed = true;
  }
}

impl Drop for BurstPermit {
  fn drop(&mut self) {
    if self.committed {
      return;
    }
    let (Some(windows), Some(key)) = (self.windows.as_ref(), self.key) else {
      return;
    };
    windows.rollback(key, self.ts_ms, self.delta, self.tenant_slot);
  }
}

struct BurstReq {
  tenant_id: TenantId,
  group_id: u64,
  burst_per_min: u32,
  delta: u32,
  now_ms: u64,
}

fn acquire_burst_permit(windows: &Rc<BurstWindows>, req: BurstReq) -> Result<BurstPermit> {
  if req.burst_per_min == 0 || req.delta == 0 {
    return Ok(BurstPermit::none());
  }
  if req.delta > req.burst_per_min {
    return Err(Error::QuotaExceeded);
  }
  let key = BurstKey {
    tenant_id: req.tenant_id.get(),
    group_id: req.group_id,
  };
  let mut group_windows = windows.group.borrow_mut();
  let active = group_windows.count(&key, req.now_ms);
  let next = active.checked_add(req.delta).ok_or(Error::QuotaExceeded)?;
  if next > req.burst_per_min {
    return Err(Error::QuotaExceeded);
  }
  let new_group = active == 0;
  if new_group {
    let reserved = windows
      .tenant
      .borrow_mut()
      .allow(req.tenant_id.get(), req.now_ms);
    if !reserved {
      return Err(Error::QuotaExceeded);
    }
  }
  group_windows.allow_n(key, req.now_ms, req.delta);
  Ok(BurstPermit {
    windows: Some(Rc::clone(windows)),
    key: Some(key),
    ts_ms: req.now_ms,
    delta: req.delta,
    tenant_slot: new_group,
    committed: false,
  })
}

/// Parameters for a single-scope UTC daily send quota check-and-increment.
pub(crate) struct QuotaBumpReq {
  pub tenant_id: TenantId,
  pub scope_kind: u8,
  pub scope_id: u64,
  pub limit: u32,
  pub delta: u32,
  pub now_ms: u64,
}

/// Checks `limit` (with `0` treated as unlimited) and atomically increments the UTC day counter
/// inside `txn`, resetting automatically when `day_bucket` advances.
pub(crate) async fn check_and_bump_quota_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  req: QuotaBumpReq,
) -> Result<()> {
  if req.limit == 0 {
    return Ok(());
  }
  let today = utc_day_bucket(req.now_ms);
  let key = MailDailyQuotaRecordKey {
    tenant_id: req.tenant_id.get(),
    scope_kind: req.scope_kind,
    scope_id: req.scope_id,
  };
  let prev = match MailDailyQuotaRecord::get(txn, &key).await? {
    Some(row) if row.day_bucket == today => Some(row),
    _ => None,
  };
  let used = prev.as_ref().map_or(0, |row| row.sent_cnt);
  let next = used.checked_add(req.delta).ok_or(Error::QuotaExceeded)?;
  if next > req.limit {
    return Err(Error::QuotaExceeded);
  }
  let updated = MailDailyQuotaRecord {
    tenant_id: req.tenant_id.get(),
    scope_kind: req.scope_kind,
    scope_id: req.scope_id,
    day_bucket: today,
    sent_cnt: next,
    sent_byte: prev.as_ref().map_or(0, |row| row.sent_byte),
    recv_cnt: prev.as_ref().map_or(0, |row| row.recv_cnt),
    recv_byte: prev.as_ref().map_or(0, |row| row.recv_byte),
    forward_cnt: prev.as_ref().map_or(0, |row| row.forward_cnt),
    updated_ms: req.now_ms,
  };
  MailDailyQuotaRecord::put(txn, &updated).await?;
  Ok(())
}

struct ScopeLimits {
  send_limit: u32,
  byte_limit: u64,
  forward_limit: u32,
}

impl ScopeLimits {
  const UNLIMITED: Self = Self {
    send_limit: 0,
    byte_limit: 0,
    forward_limit: 0,
  };
}

struct ScopeQuotaReq {
  tenant_id: TenantId,
  scope_kind: u8,
  scope_id: u64,
  day_bucket: u32,
  limits: ScopeLimits,
  traffic: QuotaTrafficKind,
  now_ms: u64,
}

async fn apply_scope_quota_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  req: ScopeQuotaReq,
) -> Result<()> {
  let key = MailDailyQuotaRecordKey {
    tenant_id: req.tenant_id.get(),
    scope_kind: req.scope_kind,
    scope_id: req.scope_id,
  };
  let mut row = match MailDailyQuotaRecord::get(txn, &key).await? {
    Some(prev) if prev.day_bucket == req.day_bucket => prev,
    _ => MailDailyQuotaRecord {
      tenant_id: req.tenant_id.get(),
      scope_kind: req.scope_kind,
      scope_id: req.scope_id,
      day_bucket: req.day_bucket,
      ..MailDailyQuotaRecord::default()
    },
  };

  match req.traffic {
    QuotaTrafficKind::Outbound {
      rcpt_cnt,
      payload_byte,
    } => {
      let next_cnt = row
        .sent_cnt
        .checked_add(rcpt_cnt)
        .ok_or(Error::QuotaExceeded)?;
      if req.limits.send_limit > 0 && next_cnt > req.limits.send_limit {
        return Err(Error::QuotaExceeded);
      }
      let next_byte = row
        .sent_byte
        .checked_add(payload_byte)
        .ok_or(Error::QuotaExceeded)?;
      if req.limits.byte_limit > 0 && next_byte > req.limits.byte_limit {
        return Err(Error::QuotaExceeded);
      }
      row.sent_cnt = next_cnt;
      row.sent_byte = next_byte;
    }
    QuotaTrafficKind::Forward {
      rcpt_cnt,
      payload_byte,
    } => {
      if req.limits.forward_limit > 0 {
        let next_fwd = row
          .forward_cnt
          .checked_add(rcpt_cnt)
          .ok_or(Error::QuotaExceeded)?;
        if next_fwd > req.limits.forward_limit {
          return Err(Error::QuotaExceeded);
        }
        row.forward_cnt = next_fwd;
      } else {
        row.forward_cnt = row.forward_cnt.saturating_add(rcpt_cnt);
      }
      if req.scope_kind == QUOTA_SCOPE_DOMAIN {
        let next_cnt = row
          .sent_cnt
          .checked_add(rcpt_cnt)
          .ok_or(Error::QuotaExceeded)?;
        if req.limits.send_limit > 0 && next_cnt > req.limits.send_limit {
          return Err(Error::QuotaExceeded);
        }
        row.sent_cnt = next_cnt;
      }
      let next_byte = row
        .sent_byte
        .checked_add(payload_byte)
        .ok_or(Error::QuotaExceeded)?;
      if req.limits.byte_limit > 0 && next_byte > req.limits.byte_limit {
        return Err(Error::QuotaExceeded);
      }
      row.sent_byte = next_byte;
    }
    QuotaTrafficKind::Inbound { payload_byte } => {
      row.recv_cnt = row.recv_cnt.saturating_add(1);
      row.recv_byte = row.recv_byte.saturating_add(payload_byte);
    }
  }
  row.updated_ms = req.now_ms;
  MailDailyQuotaRecord::put(txn, &row).await?;
  Ok(())
}

pub(crate) struct QuotaTreeReq<'a> {
  pub burst_windows: &'a Rc<BurstWindows>,
  pub tenant_id: TenantId,
  pub account: Option<&'a AccountRecord>,
  pub domain: Option<&'a MailDomainRecord>,
  pub traffic: QuotaTrafficKind,
  pub now_ms: u64,
}

/// Checks and increments `account -> domain -> group -> tenant` quotas inside one `KvRelTxn`,
/// plus per-core `burst_per_min` sliding-window enforcement with transactional rollback safety.
pub(crate) async fn check_and_bump_quota_tree_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  req: QuotaTreeReq<'_>,
) -> Result<BurstPermit> {
  let group = resolve_effective_quota_group_in_txn(
    txn,
    req.tenant_id,
    req.domain,
    req.account.map(|a| a.account_id),
  )
  .await?;
  let utc_today = utc_day_bucket(req.now_ms);
  let grp_today = group.as_ref().map_or(utc_today, |g| {
    group_day_bucket(req.now_ms, g.reset_tz_offset_min)
  });

  if let Some(acct) = req.account {
    apply_scope_quota_in_txn(
      txn,
      ScopeQuotaReq {
        tenant_id: req.tenant_id,
        scope_kind: QUOTA_SCOPE_ACCOUNT,
        scope_id: acct.account_id,
        day_bucket: utc_today,
        limits: ScopeLimits {
          send_limit: acct.daily_send_limit,
          byte_limit: 0,
          forward_limit: 0,
        },
        traffic: req.traffic,
        now_ms: req.now_ms,
      },
    )
    .await?;
  }

  if let Some(dom) = req.domain {
    apply_scope_quota_in_txn(
      txn,
      ScopeQuotaReq {
        tenant_id: req.tenant_id,
        scope_kind: QUOTA_SCOPE_DOMAIN,
        scope_id: dom.domain_id,
        day_bucket: utc_today,
        limits: ScopeLimits {
          send_limit: dom.daily_send_quota,
          byte_limit: 0,
          forward_limit: 0,
        },
        traffic: req.traffic,
        now_ms: req.now_ms,
      },
    )
    .await?;
  }

  if let Some(ref grp) = group {
    apply_scope_quota_in_txn(
      txn,
      ScopeQuotaReq {
        tenant_id: req.tenant_id,
        scope_kind: QUOTA_SCOPE_GROUP,
        scope_id: grp.group_id,
        day_bucket: grp_today,
        limits: ScopeLimits {
          send_limit: grp.daily_send_limit,
          byte_limit: grp.daily_send_byte_limit,
          forward_limit: grp.daily_forward_limit,
        },
        traffic: req.traffic,
        now_ms: req.now_ms,
      },
    )
    .await?;
  }

  apply_scope_quota_in_txn(
    txn,
    ScopeQuotaReq {
      tenant_id: req.tenant_id,
      scope_kind: QUOTA_SCOPE_TENANT,
      scope_id: req.tenant_id.get(),
      day_bucket: utc_today,
      limits: ScopeLimits::UNLIMITED,
      traffic: req.traffic,
      now_ms: req.now_ms,
    },
  )
  .await?;

  if matches!(req.traffic, QuotaTrafficKind::Forward { .. }) {
    let (fwd_scope_kind, fwd_scope_id, fwd_today) = if let Some(ref grp) = group {
      (QUOTA_SCOPE_FORWARD, grp.group_id, grp_today)
    } else if let Some(dom) = req.domain {
      (QUOTA_SCOPE_FORWARD_DOMAIN, dom.domain_id, utc_today)
    } else {
      (QUOTA_SCOPE_FORWARD_TENANT, req.tenant_id.get(), utc_today)
    };
    apply_scope_quota_in_txn(
      txn,
      ScopeQuotaReq {
        tenant_id: req.tenant_id,
        scope_kind: fwd_scope_kind,
        scope_id: fwd_scope_id,
        day_bucket: fwd_today,
        limits: ScopeLimits::UNLIMITED,
        traffic: req.traffic,
        now_ms: req.now_ms,
      },
    )
    .await?;
  }

  let burst_delta = match req.traffic {
    QuotaTrafficKind::Outbound { rcpt_cnt, .. } | QuotaTrafficKind::Forward { rcpt_cnt, .. } => {
      rcpt_cnt
    }
    QuotaTrafficKind::Inbound { .. } => 0,
  };
  if let Some(ref grp) = group
    && grp.burst_per_min > 0
    && burst_delta > 0
  {
    acquire_burst_permit(
      req.burst_windows,
      BurstReq {
        tenant_id: req.tenant_id,
        group_id: grp.group_id,
        burst_per_min: grp.burst_per_min,
        delta: burst_delta,
        now_ms: req.now_ms,
      },
    )
  } else {
    Ok(BurstPermit::none())
  }
}

/// Parameters for checking and bumping forward quotas inside an existing transaction.
pub(crate) struct ForwardQuotaReq {
  pub(crate) tenant_id: TenantId,
  pub(crate) domain_id: u64,
  pub(crate) rcpt_cnt: u32,
  pub(crate) payload_byte: u64,
  pub(crate) now_ms: u64,
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Checks and increments forward quotas inside an existing `KvRelTxn`,
  /// returning a [`BurstPermit`] that must only be committed after `txn.commit()`.
  pub(crate) async fn check_and_bump_forward_quota_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    req: ForwardQuotaReq,
  ) -> Result<BurstPermit> {
    let domain = if req.domain_id > 0 {
      MailDomainRecord::get(
        txn,
        &MailDomainRecordKey {
          tenant_id: req.tenant_id.get(),
          domain_id: req.domain_id,
        },
      )
      .await?
    } else {
      None
    };
    let traffic = QuotaTrafficKind::Forward {
      rcpt_cnt: req.rcpt_cnt,
      payload_byte: req.payload_byte,
    };
    let tree_req = QuotaTreeReq {
      burst_windows: &self.burst_windows,
      tenant_id: req.tenant_id,
      account: None,
      domain: domain.as_ref(),
      traffic,
      now_ms: req.now_ms,
    };
    check_and_bump_quota_tree_in_txn(txn, tree_req).await
  }

  /// Atomically checks and increments forward quotas across domain, group, tenant, and burst window.
  pub async fn check_and_bump_forward_quota(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    rcpt_cnt: u32,
    payload_byte: u64,
    now_ms: u64,
  ) -> Result<()> {
    let traffic = QuotaTrafficKind::Forward {
      rcpt_cnt,
      payload_byte,
    };
    self
      .check_and_bump_mail_quota(tenant_id, domain_id, None, traffic, now_ms)
      .await
  }

  /// Atomically checks and increments quota for any explicit `(domain_id, account_id, traffic)` event.
  pub async fn check_and_bump_mail_quota(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    account_id: Option<u64>,
    traffic: QuotaTrafficKind,
    now_ms: u64,
  ) -> Result<()> {
    let mut txn = self
      .begin_for(tenant_id, MailDailyQuotaRecord::TABLE)
      .await?;
    let res: Result<BurstPermit> = async {
      let account = if let Some(aid) = account_id {
        AccountRecord::get(
          &txn,
          &AccountRecordKey {
            tenant_id: tenant_id.get(),
            account_id: aid,
          },
        )
        .await?
      } else {
        None
      };
      let eff_dom_id = if domain_id > 0 {
        domain_id
      } else {
        account.as_ref().map_or(0, |a| a.domain_id)
      };
      let domain = if eff_dom_id > 0 {
        MailDomainRecord::get(
          &txn,
          &MailDomainRecordKey {
            tenant_id: tenant_id.get(),
            domain_id: eff_dom_id,
          },
        )
        .await?
      } else {
        None
      };
      check_and_bump_quota_tree_in_txn(
        &mut txn,
        QuotaTreeReq {
          burst_windows: &self.burst_windows,
          tenant_id,
          account: account.as_ref(),
          domain: domain.as_ref(),
          traffic,
          now_ms,
        },
      )
      .await
    }
    .await;
    match res {
      Ok(permit) => {
        txn.commit().await?;
        permit.commit();
        Ok(())
      }
      Err(err) => {
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Returns the current active `MailDailyQuotaRecord` for `(scope_kind, scope_id)` at `now_ms`.
  pub async fn daily_quota_record(
    &self,
    tenant_id: TenantId,
    scope_kind: u8,
    scope_id: u64,
    now_ms: u64,
  ) -> Result<MailDailyQuotaRecord> {
    let txn = self
      .begin_for(tenant_id, MailDailyQuotaRecord::TABLE)
      .await?;
    let res: Result<MailDailyQuotaRecord> = async {
      let today = match scope_kind {
        QUOTA_SCOPE_GROUP | QUOTA_SCOPE_FORWARD => {
          let tz = MailQuotaGroupRecord::get(
            &txn,
            &MailQuotaGroupRecordKey {
              tenant_id: tenant_id.get(),
              group_id: scope_id,
            },
          )
          .await?
          .map_or(0, |g| g.reset_tz_offset_min);
          group_day_bucket(now_ms, tz)
        }
        _ => utc_day_bucket(now_ms),
      };
      let key = MailDailyQuotaRecordKey {
        tenant_id: tenant_id.get(),
        scope_kind,
        scope_id,
      };
      Ok(match MailDailyQuotaRecord::get(&txn, &key).await? {
        Some(row) if row.day_bucket == today => row,
        _ => MailDailyQuotaRecord {
          tenant_id: tenant_id.get(),
          scope_kind,
          scope_id,
          day_bucket: today,
          ..MailDailyQuotaRecord::default()
        },
      })
    }
    .await;
    let _ = txn.rollback().await;
    res
  }

  /// Returns the current send count recorded for `(scope_kind, scope_id)` at `now_ms`.
  pub async fn daily_quota_usage(
    &self,
    tenant_id: TenantId,
    scope_kind: u8,
    scope_id: u64,
    now_ms: u64,
  ) -> Result<u32> {
    Ok(
      self
        .daily_quota_record(tenant_id, scope_kind, scope_id, now_ms)
        .await?
        .sent_cnt,
    )
  }
}

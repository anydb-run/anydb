//! Per-group mail quota policy CRUD, membership assignment, inheritance resolution,
//! and timezone-aware lazy day bucket rollover (`EM1_02`).

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{RelErr, RelIndex, RelKey, RelRow, RelStaticTable, RelTxn, ShardKey};
use anydb_spi_type::{Datum, IndexId, TenantId};
use anydb_store::KvRelTxn;

use crate::{
  error::{Error, Result},
  model::{AccountRecord, AccountRecordKey, MailDomainRecord, MailDomainRecordKey},
  model_infra::MailAllocCategory,
  model_quota::{
    MailDailyQuotaRecord, MailDailyQuotaRecordKey, MailQuotaGroupMemberRecord,
    MailQuotaGroupMemberRecordKey, MailQuotaGroupRecord, MailQuotaGroupRecordKey,
    QUOTA_MEMBER_ACCOUNT, QUOTA_MEMBER_DOMAIN, QUOTA_MEMBER_TENANT, QUOTA_SCOPE_GROUP,
  },
  platform::MailPlane,
  quota::MS_PER_UTC_DAY,
};

const QUOTA_GROUP_IDX_NAME: IndexId = IndexId::new(1);
const QUOTA_MEMBER_IDX_GROUP: IndexId = IndexId::new(1);

/// Minimum supported timezone offset west of UTC in minutes (`-12:00`).
pub const MIN_TZ_OFFSET_MIN: i16 = -720;
/// Maximum supported timezone offset east of UTC in minutes (`+14:00`).
pub const MAX_TZ_OFFSET_MIN: i16 = 840;

/// Computes the shifted day bucket index `(now_ms + tz_offset_min * 60_000) / 86_400_000`.
#[inline]
#[must_use]
pub fn group_day_bucket(now_ms: u64, tz_offset_min: i16) -> u32 {
  let offset_ms = i128::from(tz_offset_min) * 60_000;
  let shifted = (i128::from(now_ms) + offset_ms).max(0);
  let bucket = shifted / i128::from(MS_PER_UTC_DAY);
  u32::try_from(bucket).unwrap_or(u32::MAX)
}

/// Returns seconds remaining until the next daily rollover under `tz_offset_min`.
#[inline]
#[must_use]
pub fn seconds_until_next_reset(now_ms: u64, tz_offset_min: i16) -> u64 {
  let offset_ms = i128::from(tz_offset_min) * 60_000;
  let shifted = u64::try_from((i128::from(now_ms) + offset_ms).max(0)).unwrap_or(u64::MAX);
  let rem_ms = MS_PER_UTC_DAY - (shifted % MS_PER_UTC_DAY);
  rem_ms.div_ceil(1_000)
}

/// Request arguments for creating or updating one `mail_quota_group` policy.
#[derive(Debug, Clone, Copy)]
pub struct UpsertQuotaGroupReq<'a> {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Existing group identifier to update, or `None` / `Some(0)` to allocate a new group.
  pub group_id: Option<u64>,
  /// Unique human-readable group name within `tenant_id`.
  pub group_name: &'a str,
  /// Daily outbound recipient limit (`0` = unlimited).
  pub daily_send_limit: u32,
  /// Daily outbound payload byte limit (`0` = unlimited).
  pub daily_send_byte_limit: u64,
  /// Daily forward recipient limit (`0` = unlimited).
  pub daily_forward_limit: u32,
  /// Per-minute sliding burst rate limit (`0` = unlimited).
  pub burst_per_min: u32,
  /// Timezone offset east of UTC in minutes (`MIN_TZ_OFFSET_MIN..=MAX_TZ_OFFSET_MIN`).
  pub reset_tz_offset_min: i16,
  /// Whether this policy is active.
  pub enabled: bool,
  /// Mutation timestamp in milliseconds.
  pub now_ms: u64,
}

/// Today's lazy quota usage snapshot and countdown for one quota group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QuotaGroupUsageToday {
  /// Quota group identifier.
  pub group_id: u64,
  /// Active day bucket under the group's `reset_tz_offset_min`.
  pub day_bucket: u32,
  /// Outbound recipients sent in `day_bucket`.
  pub sent_cnt: u32,
  /// Outbound bytes sent in `day_bucket`.
  pub sent_byte: u64,
  /// Inbound messages received in `day_bucket`.
  pub recv_cnt: u32,
  /// Inbound bytes received in `day_bucket`.
  pub recv_byte: u64,
  /// Forwarded recipients dispatched in `day_bucket`.
  pub forward_cnt: u32,
  /// Configured daily outbound recipient limit (`0` = unlimited).
  pub daily_send_limit: u32,
  /// Configured daily outbound byte limit (`0` = unlimited).
  pub daily_send_byte_limit: u64,
  /// Configured daily forward recipient limit (`0` = unlimited).
  pub daily_forward_limit: u32,
  /// Configured per-minute burst rate limit (`0` = unlimited).
  pub burst_per_min: u32,
  /// Configured timezone offset east of UTC in minutes.
  pub reset_tz_offset_min: i16,
  /// Seconds remaining until the next local-timezone midnight reset.
  pub seconds_until_next_reset: u64,
}

fn normalize_group_name(raw: &str) -> Result<String> {
  let trimmed = raw.trim().to_ascii_lowercase();
  if trimmed.is_empty() || trimmed.len() > 128 {
    return Err(Error::InvalidArgument("quota group name"));
  }
  Ok(trimmed)
}

async fn finish_read<S: KvStore, T>(txn: KvRelTxn<S>, res: Result<T>) -> Result<T> {
  let _ = txn.rollback().await;
  res
}

async fn finish_write<S: KvStore, T>(txn: KvRelTxn<S>, res: Result<T>) -> Result<T> {
  match res {
    Ok(val) => {
      txn.commit().await?;
      Ok(val)
    }
    Err(err) => {
      let _ = txn.rollback().await;
      Err(err)
    }
  }
}

pub(crate) async fn resolve_effective_quota_group_in_txn<S: KvStore>(
  txn: &KvRelTxn<S>,
  tenant_id: TenantId,
  domain: Option<&MailDomainRecord>,
  account_id: Option<u64>,
) -> Result<Option<MailQuotaGroupRecord>> {
  let tid = tenant_id.get();
  if let Some(acct_id) = account_id
    && let Some(member) = MailQuotaGroupMemberRecord::get(
      txn,
      &MailQuotaGroupMemberRecordKey {
        tenant_id: tid,
        member_kind: QUOTA_MEMBER_ACCOUNT,
        member_id: acct_id,
      },
    )
    .await?
    && let Some(grp) = MailQuotaGroupRecord::get(
      txn,
      &MailQuotaGroupRecordKey {
        tenant_id: tid,
        group_id: member.group_id,
      },
    )
    .await?
    && grp.enabled
  {
    return Ok(Some(grp));
  }

  if let Some(dom) = domain {
    let dom_member = MailQuotaGroupMemberRecord::get(
      txn,
      &MailQuotaGroupMemberRecordKey {
        tenant_id: tid,
        member_kind: QUOTA_MEMBER_DOMAIN,
        member_id: dom.domain_id,
      },
    )
    .await?;
    let dom_group_id = dom_member.map(|m| m.group_id).unwrap_or(dom.quota_group_id);
    if dom_group_id > 0
      && let Some(grp) = MailQuotaGroupRecord::get(
        txn,
        &MailQuotaGroupRecordKey {
          tenant_id: tid,
          group_id: dom_group_id,
        },
      )
      .await?
      && grp.enabled
    {
      return Ok(Some(grp));
    }
  }

  if let Some(member) = MailQuotaGroupMemberRecord::get(
    txn,
    &MailQuotaGroupMemberRecordKey {
      tenant_id: tid,
      member_kind: QUOTA_MEMBER_TENANT,
      member_id: tid,
    },
  )
  .await?
    && let Some(grp) = MailQuotaGroupRecord::get(
      txn,
      &MailQuotaGroupRecordKey {
        tenant_id: tid,
        group_id: member.group_id,
      },
    )
    .await?
    && grp.enabled
  {
    return Ok(Some(grp));
  }

  Ok(None)
}

async fn lookup_quota_group_by_name_in_txn<S: KvStore>(
  txn: &KvRelTxn<S>,
  tenant_id: TenantId,
  group_name: &str,
) -> Result<Option<MailQuotaGroupRecord>> {
  let key_li = [Datum::Uint8(tenant_id.get()), Datum::Text(group_name)];
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle_li = txn
    .lookup(
      MailQuotaGroupRecord::TABLE,
      &shard,
      QUOTA_GROUP_IDX_NAME,
      &key_li,
    )
    .await?;
  for handle in handle_li {
    let decoded = MailQuotaGroupRecordKey::decode(handle.as_slice())?;
    let key = MailQuotaGroupRecordKey {
      tenant_id: tenant_id.get(),
      group_id: decoded.group_id,
    };
    if let Some(row) = MailQuotaGroupRecord::get(txn, &key).await?
      && row.group_name == group_name
    {
      return Ok(Some(row));
    }
  }
  Ok(None)
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Creates or updates one `mail_quota_group` policy row.
  pub async fn upsert_quota_group(
    &self,
    req: &UpsertQuotaGroupReq<'_>,
  ) -> Result<MailQuotaGroupRecord> {
    if !(MIN_TZ_OFFSET_MIN..=MAX_TZ_OFFSET_MIN).contains(&req.reset_tz_offset_min) {
      return Err(Error::InvalidArgument("reset_tz_offset_min out of range"));
    }
    let group_name = normalize_group_name(req.group_name)?;
    let requested_id = req.group_id.filter(|&id| id > 0);
    let group_id = match requested_id {
      Some(id) => id,
      None => self.alloc_id(MailAllocCategory::QuotaGroup).await?,
    };

    let mut txn = self
      .begin_for(req.tenant_id, MailQuotaGroupRecord::TABLE)
      .await?;
    let key = MailQuotaGroupRecordKey {
      tenant_id: req.tenant_id.get(),
      group_id,
    };
    let res: Result<MailQuotaGroupRecord> = async {
      // Enforce group_name uniqueness inside the write transaction to prevent TOCTOU races.
      if let Some(conflict) =
        lookup_quota_group_by_name_in_txn(&txn, req.tenant_id, &group_name).await?
        && conflict.group_id != group_id
      {
        return Err(Error::Conflict);
      }
      let created_ms = if requested_id.is_some() {
        let Some(prev) = MailQuotaGroupRecord::get(&txn, &key).await? else {
          return Err(Error::NotFound);
        };
        prev.created_ms
      } else {
        req.now_ms
      };
      let row = MailQuotaGroupRecord {
        tenant_id: req.tenant_id.get(),
        group_id,
        group_name,
        daily_send_limit: req.daily_send_limit,
        daily_send_byte_limit: req.daily_send_byte_limit,
        daily_forward_limit: req.daily_forward_limit,
        burst_per_min: req.burst_per_min,
        reset_tz_offset_min: req.reset_tz_offset_min,
        enabled: req.enabled,
        created_ms,
        updated_ms: req.now_ms,
      };
      if let Err(err) = MailQuotaGroupRecord::put(&mut txn, &row).await {
        return Err(match err {
          RelErr::AlreadyExists(_) | RelErr::UniqueViolation { .. } => Error::Conflict,
          other => Error::Rel(other),
        });
      }
      Ok(row)
    }
    .await;
    finish_write(txn, res).await
  }

  /// Lists all quota groups configured for `tenant_id`.
  pub async fn list_quota_groups(&self, tenant_id: TenantId) -> Result<Vec<MailQuotaGroupRecord>> {
    let txn = self
      .begin_for(tenant_id, MailQuotaGroupRecord::TABLE)
      .await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let res = self
      .scan_shard_rows::<MailQuotaGroupRecord>(&txn, &shard)
      .await;
    finish_read(txn, res).await
  }

  /// Assigns (or unassigns when `group_id == 0`) a tenant, domain, or account to a quota group.
  ///
  /// Enforces ownership inside `tenant_id` (`domain`/`account` must exist under `tenant_id`,
  /// and `QUOTA_MEMBER_TENANT` requires `member_id == tenant_id.get()`).
  pub async fn assign_quota_group(
    &self,
    tenant_id: TenantId,
    member_kind: u8,
    member_id: u64,
    group_id: u64,
    now_ms: u64,
  ) -> Result<Option<MailQuotaGroupMemberRecord>> {
    if !matches!(
      member_kind,
      QUOTA_MEMBER_TENANT | QUOTA_MEMBER_DOMAIN | QUOTA_MEMBER_ACCOUNT
    ) || member_id == 0
    {
      return Err(Error::InvalidArgument("quota group member"));
    }
    if member_kind == QUOTA_MEMBER_TENANT && member_id != tenant_id.get() {
      return Err(Error::PermissionDenied);
    }

    let mut txn = self
      .begin_for(tenant_id, MailQuotaGroupMemberRecord::TABLE)
      .await?;
    let mkey = MailQuotaGroupMemberRecordKey {
      tenant_id: tenant_id.get(),
      member_kind,
      member_id,
    };
    let res: Result<Option<MailQuotaGroupMemberRecord>> = async {
      if group_id > 0
        && MailQuotaGroupRecord::get(
          &txn,
          &MailQuotaGroupRecordKey {
            tenant_id: tenant_id.get(),
            group_id,
          },
        )
        .await?
        .is_none()
      {
        return Err(Error::NotFound);
      }

      match member_kind {
        QUOTA_MEMBER_DOMAIN => {
          let Some(mut dom) = MailDomainRecord::get(
            &txn,
            &MailDomainRecordKey {
              tenant_id: tenant_id.get(),
              domain_id: member_id,
            },
          )
          .await?
          else {
            return Err(Error::NotFound);
          };
          dom.quota_group_id = group_id;
          dom.updated_ms = now_ms;
          MailDomainRecord::put(&mut txn, &dom).await?;
        }
        QUOTA_MEMBER_ACCOUNT => {
          if AccountRecord::get(
            &txn,
            &AccountRecordKey {
              tenant_id: tenant_id.get(),
              account_id: member_id,
            },
          )
          .await?
          .is_none()
          {
            return Err(Error::NotFound);
          }
        }
        _ => {}
      }

      if group_id == 0 {
        if MailQuotaGroupMemberRecord::get(&txn, &mkey)
          .await?
          .is_some()
        {
          MailQuotaGroupMemberRecord::remove(&mut txn, &mkey).await?;
        }
        return Ok(None);
      }

      let row = MailQuotaGroupMemberRecord {
        tenant_id: tenant_id.get(),
        member_kind,
        member_id,
        group_id,
        created_ms: now_ms,
      };
      MailQuotaGroupMemberRecord::put(&mut txn, &row).await?;
      Ok(Some(row))
    }
    .await;
    finish_write(txn, res).await
  }

  /// Deletes a quota group; rejects when members still reference it unless `cascade == true`.
  pub async fn delete_quota_group(
    &self,
    tenant_id: TenantId,
    group_id: u64,
    cascade: bool,
    now_ms: u64,
  ) -> Result<bool> {
    let mut txn = self
      .begin_for(tenant_id, MailQuotaGroupRecord::TABLE)
      .await?;
    let gkey = MailQuotaGroupRecordKey {
      tenant_id: tenant_id.get(),
      group_id,
    };
    let res: Result<bool> = async {
      if MailQuotaGroupRecord::get(&txn, &gkey).await?.is_none() {
        return Ok(false);
      }
      let key_li = [Datum::Uint8(tenant_id.get()), Datum::Uint8(group_id)];
      let shard = ShardKey::from_u64(tenant_id.get());
      let handle_li = txn
        .lookup(
          MailQuotaGroupMemberRecord::TABLE,
          &shard,
          QUOTA_MEMBER_IDX_GROUP,
          &key_li,
        )
        .await?;
      let mut members = Vec::new();
      for handle in handle_li {
        let decoded = MailQuotaGroupMemberRecordKey::decode(handle.as_slice())?;
        let mkey = MailQuotaGroupMemberRecordKey {
          tenant_id: tenant_id.get(),
          member_kind: decoded.member_kind,
          member_id: decoded.member_id,
        };
        if let Some(m) = MailQuotaGroupMemberRecord::get(&txn, &mkey).await?
          && m.group_id == group_id
        {
          members.push(m);
        }
      }
      if !members.is_empty() && !cascade {
        return Err(Error::Conflict);
      }
      for m in members {
        if m.member_kind == QUOTA_MEMBER_DOMAIN
          && let Some(mut dom) = MailDomainRecord::get(
            &txn,
            &MailDomainRecordKey {
              tenant_id: tenant_id.get(),
              domain_id: m.member_id,
            },
          )
          .await?
        {
          dom.quota_group_id = 0;
          dom.updated_ms = now_ms;
          MailDomainRecord::put(&mut txn, &dom).await?;
        }
        MailQuotaGroupMemberRecord::remove(
          &mut txn,
          &MailQuotaGroupMemberRecordKey {
            tenant_id: tenant_id.get(),
            member_kind: m.member_kind,
            member_id: m.member_id,
          },
        )
        .await?;
      }
      MailQuotaGroupRecord::remove(&mut txn, &gkey).await?;
      Ok(true)
    }
    .await;
    finish_write(txn, res).await
  }

  /// Resolves the inherited active quota group (`account > domain > tenant`) for `(domain_id, account_id)`.
  pub async fn resolve_effective_quota_group(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    account_id: Option<u64>,
  ) -> Result<Option<MailQuotaGroupRecord>> {
    let txn = self
      .begin_for(tenant_id, MailQuotaGroupMemberRecord::TABLE)
      .await?;
    let res: Result<Option<MailQuotaGroupRecord>> = async {
      let domain = if domain_id > 0 {
        MailDomainRecord::get(
          &txn,
          &MailDomainRecordKey {
            tenant_id: tenant_id.get(),
            domain_id,
          },
        )
        .await?
      } else {
        None
      };
      resolve_effective_quota_group_in_txn(&txn, tenant_id, domain.as_ref(), account_id).await
    }
    .await;
    finish_read(txn, res).await
  }

  /// Returns today's quota usage and seconds until next reset for `group_id` under its timezone.
  pub async fn quota_group_usage_today(
    &self,
    tenant_id: TenantId,
    group_id: u64,
    now_ms: u64,
  ) -> Result<QuotaGroupUsageToday> {
    let txn = self
      .begin_for(tenant_id, MailQuotaGroupRecord::TABLE)
      .await?;
    let res: Result<QuotaGroupUsageToday> = async {
      let Some(grp) = MailQuotaGroupRecord::get(
        &txn,
        &MailQuotaGroupRecordKey {
          tenant_id: tenant_id.get(),
          group_id,
        },
      )
      .await?
      else {
        return Err(Error::NotFound);
      };
      let day_bucket = group_day_bucket(now_ms, grp.reset_tz_offset_min);
      let row = MailDailyQuotaRecord::get(
        &txn,
        &MailDailyQuotaRecordKey {
          tenant_id: tenant_id.get(),
          scope_kind: QUOTA_SCOPE_GROUP,
          scope_id: group_id,
        },
      )
      .await?;
      let active = row.filter(|r| r.day_bucket == day_bucket);
      Ok(QuotaGroupUsageToday {
        group_id,
        day_bucket,
        sent_cnt: active.as_ref().map_or(0, |r| r.sent_cnt),
        sent_byte: active.as_ref().map_or(0, |r| r.sent_byte),
        recv_cnt: active.as_ref().map_or(0, |r| r.recv_cnt),
        recv_byte: active.as_ref().map_or(0, |r| r.recv_byte),
        forward_cnt: active.as_ref().map_or(0, |r| r.forward_cnt),
        daily_send_limit: grp.daily_send_limit,
        daily_send_byte_limit: grp.daily_send_byte_limit,
        daily_forward_limit: grp.daily_forward_limit,
        burst_per_min: grp.burst_per_min,
        reset_tz_offset_min: grp.reset_tz_offset_min,
        seconds_until_next_reset: seconds_until_next_reset(now_ms, grp.reset_tz_offset_min),
      })
    }
    .await;
    finish_read(txn, res).await
  }
}

//! Verified external forwarding destination lifecycle, anti-abuse rate limits,
//! and automatic bounce/opt-out circuit breaking (`EM1_10`).

mod token;

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, ShardKey};
use anydb_spi_type::TenantId;
use anydb_store::KvRelTxn;
use smtp_codec::split_mailbox_norm;
use token::{
  bind_outbox_dest_in_txn, check_forward_rate_scan_in_txn, find_dest_by_outbox_in_txn,
  invalidate_dest_tokens_in_txn, issue_forward_tokens_in_txn, put_dest_row_in_txn,
  random_token_pair, scan_shard_until,
};

use super::{ForwardDestBounceReq, finish_read, finish_write};
use crate::{
  error::{Error, Result},
  model::{
    ACTION_FORWARD, MailDailyQuotaRecord, MailDailyQuotaRecordKey, RouteRuleRecord,
    SUPPRESS_COMPLAINT, SUPPRESS_HARD_BOUNCE,
  },
  model_forward::{
    FWD_DEST_BOUNCED, FWD_DEST_EXPIRED, FWD_DEST_PENDING, FWD_DEST_REVOKED, FWD_DEST_VERIFIED,
    FWD_MAX_TENANT_ADDS_PER_DAY, FWD_RESEND_WINDOW_MS, FWD_REVOKE_COMPLAINT,
    FWD_REVOKE_HARD_BOUNCE, FWD_REVOKE_NONE, FWD_REVOKE_TENANT, MailForwardDestRecord,
    MailForwardDestRecordKey,
  },
  model_infra::MailAllocCategory,
  platform::MailPlane,
  quota::utc_day_bucket,
  suppression::{SuppressRecipientReq, is_suppressed_in_txn, suppress_recipient_in_txn},
};

/// Internal `mail_daily_quota.scope_kind` for the per-tenant 24-hour forwarding add cap.
const QUOTA_SCOPE_FORWARD_ADD: u8 = 6;

/// Normalizes an external forwarding destination address (`local@domain`, preserving `+tag`)
/// and validates strict mailbox syntax.
pub fn normalize_forward_dest(raw: &str) -> Result<String> {
  let Some((local_norm, domain_norm)) = split_mailbox_norm(raw) else {
    return Err(Error::InvalidArgument("forward destination syntax"));
  };
  if local_norm.is_empty()
    || local_norm.len() > 64
    || local_norm
      .bytes()
      .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
  {
    return Err(Error::InvalidArgument("forward destination local part"));
  }
  if !domain_norm.contains('.')
    || domain_norm.starts_with('.')
    || domain_norm.ends_with('.')
    || domain_norm.contains("..")
    || domain_norm
      .bytes()
      .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
  {
    return Err(Error::InvalidArgument("forward destination domain"));
  }
  Ok(format!("{local_norm}@{domain_norm}"))
}

/// Normalizes a forwarding destination into its anti-harassment base address by stripping `+tag`.
pub fn normalize_forward_rate_key(raw: &str) -> Result<String> {
  let dest_norm = normalize_forward_dest(raw)?;
  let Some((local_norm, domain_norm)) = split_mailbox_norm(&dest_norm) else {
    return Err(Error::InvalidArgument("forward destination syntax"));
  };
  let base_local = local_norm.split('+').next().unwrap_or("");
  if base_local.is_empty() {
    return Err(Error::InvalidArgument("forward destination local part"));
  }
  Ok(format!("{base_local}@{domain_norm}"))
}

/// Formalized rolling 24-hour forwarding-add rate-limit state (`updated_ms` = window start, `sent_byte` = 0).
fn forward_add_window(row: &MailDailyQuotaRecord) -> (u64, u32) {
  let win_start = if row.sent_byte > 0 {
    row.sent_byte
  } else {
    row.updated_ms
  };
  (win_start, row.sent_cnt)
}

async fn check_and_bump_tenant_add_quota<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  tenant_id: TenantId,
  now_ms: u64,
) -> Result<()> {
  let key = MailDailyQuotaRecordKey {
    tenant_id: tenant_id.get(),
    scope_kind: QUOTA_SCOPE_FORWARD_ADD,
    scope_id: 0,
  };
  let existing = MailDailyQuotaRecord::get(txn, &key).await?;
  let (window_start_ms, count) = match existing.as_ref().map(forward_add_window) {
    Some((win_start, cnt))
      if cnt > 0 && now_ms < win_start.saturating_add(FWD_RESEND_WINDOW_MS) =>
    {
      if cnt >= FWD_MAX_TENANT_ADDS_PER_DAY {
        return Err(Error::QuotaExceeded);
      }
      (win_start, cnt.saturating_add(1))
    }
    _ => (now_ms, 1),
  };
  let updated = MailDailyQuotaRecord {
    tenant_id: tenant_id.get(),
    scope_kind: QUOTA_SCOPE_FORWARD_ADD,
    scope_id: 0,
    day_bucket: utc_day_bucket(window_start_ms),
    sent_cnt: count,
    sent_byte: 0,
    recv_cnt: 0,
    recv_byte: 0,
    forward_cnt: 0,
    updated_ms: window_start_ms,
  };
  MailDailyQuotaRecord::put(txn, &updated).await?;
  Ok(())
}

fn rule_matches_dest(action_target: &str, dest_norm: &str) -> bool {
  normalize_forward_dest(action_target)
    .map(|norm| norm == dest_norm)
    .unwrap_or_else(|_| action_target.trim().eq_ignore_ascii_case(dest_norm))
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  async fn reject_self_loop_domain(&self, tenant_id: TenantId, dest_norm: &str) -> Result<()> {
    let Some((_, domain_norm)) = split_mailbox_norm(dest_norm) else {
      return Err(Error::InvalidArgument("forward destination syntax"));
    };
    if self
      .domain_by_name(tenant_id, &domain_norm)
      .await?
      .is_some()
    {
      return Err(Error::InvalidArgument(
        "self-loop forward destination domain",
      ));
    }
    if self.find_domain_global(&domain_norm).await?.is_some() {
      return Err(Error::InvalidArgument(
        "self-loop forward destination domain",
      ));
    }
    Ok(())
  }

  async fn check_rate_limits_in_txn(
    &self,
    txn: &KvRelTxn<S>,
    tenant_id: TenantId,
    dest_norm: &str,
    base_key: &str,
    now_ms: u64,
  ) -> Result<()> {
    if is_suppressed_in_txn(txn, tenant_id, 0, dest_norm).await?
      || is_suppressed_in_txn(txn, tenant_id, 0, base_key).await?
    {
      return Err(Error::Suppressed);
    }
    check_forward_rate_scan_in_txn(txn, tenant_id, base_key, now_ms).await
  }

  async fn has_enabled_forward_rule_in_txn(
    &self,
    txn: &KvRelTxn<S>,
    tenant_id: TenantId,
    dest_norm: &str,
  ) -> Result<bool> {
    let shard = ShardKey::from_u64(tenant_id.get());
    scan_shard_until::<_, RouteRuleRecord, _>(txn, &shard, |rule| {
      Ok(
        rule.enabled
          && rule.action == ACTION_FORWARD
          && rule_matches_dest(&rule.action_target, dest_norm),
      )
    })
    .await
  }

  pub(super) async fn disable_forward_rules_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    tenant_id: TenantId,
    dest_norm: &str,
  ) -> Result<()> {
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut to_disable = Vec::new();
    scan_shard_until::<_, RouteRuleRecord, _>(txn, &shard, |rule| {
      if rule.enabled
        && rule.action == ACTION_FORWARD
        && rule_matches_dest(&rule.action_target, dest_norm)
      {
        to_disable.push(rule);
      }
      Ok(false)
    })
    .await?;
    for mut rule in to_disable {
      rule.enabled = false;
      RouteRuleRecord::put(txn, &rule).await?;
    }
    Ok(())
  }

  /// Registers a pending forwarding destination with syntax, self-loop, suppression, and limits.
  pub async fn add_forward_dest(
    &self,
    tenant_id: TenantId,
    raw_dest: &str,
    now_ms: u64,
  ) -> Result<(MailForwardDestRecord, Vec<u8>, Vec<u8>)> {
    let dest_norm = normalize_forward_dest(raw_dest)?;
    let base_key = normalize_forward_rate_key(&dest_norm)?;
    self.reject_self_loop_domain(tenant_id, &dest_norm).await?;

    let (confirm_raw, confirm_hash, optout_raw, optout_hash) = random_token_pair()?;
    let mut txn = self
      .begin_for(tenant_id, MailForwardDestRecord::TABLE)
      .await?;
    let key = MailForwardDestRecordKey {
      tenant_id: tenant_id.get(),
      dest_norm: dest_norm.clone(),
    };
    let existing = match MailForwardDestRecord::get(&txn, &key).await {
      Ok(row) => row,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let alloc_dest_id = match existing.as_ref() {
      Some(prev) if prev.dest_id > 0 => prev.dest_id,
      _ => match self.alloc_id(MailAllocCategory::ForwardDest).await {
        Ok(id) => id,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      },
    };

    let res: Result<MailForwardDestRecord> = async {
      if let Some(prev) = existing.as_ref()
        && prev.verify_state == FWD_DEST_VERIFIED
      {
        return Err(Error::Conflict);
      }
      self
        .check_rate_limits_in_txn(&txn, tenant_id, &dest_norm, &base_key, now_ms)
        .await?;
      check_and_bump_tenant_add_quota(&mut txn, tenant_id, now_ms).await?;

      if let Some(prev) = existing.as_ref() {
        bind_outbox_dest_in_txn(&mut txn, tenant_id, prev.verify_outbox_id, 0, &dest_norm).await?;
        invalidate_dest_tokens_in_txn(
          &mut txn,
          tenant_id,
          &dest_norm,
          &prev.verify_token_hash,
          now_ms,
        )
        .await?;
      }
      let token_expires_ms = issue_forward_tokens_in_txn(
        &mut txn,
        tenant_id,
        &dest_norm,
        confirm_hash.clone(),
        optout_hash,
        now_ms,
      )
      .await?;

      let (resend_window_start_ms, resend_cnt) = match existing.as_ref() {
        Some(prev)
          if prev.resend_cnt > 0
            && now_ms
              < prev
                .resend_window_start_ms
                .saturating_add(FWD_RESEND_WINDOW_MS) =>
        {
          (
            prev.resend_window_start_ms,
            prev.resend_cnt.saturating_add(1),
          )
        }
        _ => (now_ms, 1),
      };
      let row = MailForwardDestRecord {
        tenant_id: tenant_id.get(),
        dest_norm,
        dest_id: alloc_dest_id,
        verify_token_hash: confirm_hash,
        verify_state: FWD_DEST_PENDING,
        token_expires_ms,
        verify_outbox_id: 0,
        resend_window_start_ms,
        resend_cnt,
        last_sent_ms: now_ms,
        verified_ms: 0,
        verified_ip: String::new(),
        revoked_reason: FWD_REVOKE_NONE,
        optout_cooldown_until_ms: existing.as_ref().map_or(0, |p| p.optout_cooldown_until_ms),
        admin_bypass: false,
        created_ms: existing.as_ref().map_or(now_ms, |p| p.created_ms),
        updated_ms: now_ms,
      };
      put_dest_row_in_txn(&mut txn, tenant_id, &row).await?;
      Ok(row)
    }
    .await;
    let row = finish_write(txn, res).await?;
    Ok((row, confirm_raw, optout_raw))
  }

  /// Issues a fresh verification token enforcing 120s/24h anti-harassment limits.
  pub async fn resend_forward_verify(
    &self,
    tenant_id: TenantId,
    raw_dest: &str,
    now_ms: u64,
  ) -> Result<(MailForwardDestRecord, Vec<u8>, Vec<u8>)> {
    let dest_norm = normalize_forward_dest(raw_dest)?;
    let base_key = normalize_forward_rate_key(&dest_norm)?;
    self.reject_self_loop_domain(tenant_id, &dest_norm).await?;

    let (confirm_raw, confirm_hash, optout_raw, optout_hash) = random_token_pair()?;
    let mut txn = self
      .begin_for(tenant_id, MailForwardDestRecord::TABLE)
      .await?;
    let key = MailForwardDestRecordKey {
      tenant_id: tenant_id.get(),
      dest_norm: dest_norm.clone(),
    };
    let res: Result<MailForwardDestRecord> = async {
      let Some(mut row) = MailForwardDestRecord::get(&txn, &key).await? else {
        return Err(Error::NotFound);
      };
      if row.verify_state == FWD_DEST_VERIFIED {
        return Err(Error::Conflict);
      }
      if !matches!(row.verify_state, FWD_DEST_PENDING | FWD_DEST_EXPIRED) {
        return Err(Error::PermissionDenied);
      }
      self
        .check_rate_limits_in_txn(&txn, tenant_id, &dest_norm, &base_key, now_ms)
        .await?;

      bind_outbox_dest_in_txn(&mut txn, tenant_id, row.verify_outbox_id, 0, &dest_norm).await?;
      invalidate_dest_tokens_in_txn(
        &mut txn,
        tenant_id,
        &dest_norm,
        &row.verify_token_hash,
        now_ms,
      )
      .await?;
      let token_expires_ms = issue_forward_tokens_in_txn(
        &mut txn,
        tenant_id,
        &dest_norm,
        confirm_hash.clone(),
        optout_hash,
        now_ms,
      )
      .await?;

      let (resend_window_start_ms, resend_cnt) = if row.resend_cnt > 0
        && now_ms
          < row
            .resend_window_start_ms
            .saturating_add(FWD_RESEND_WINDOW_MS)
      {
        (row.resend_window_start_ms, row.resend_cnt.saturating_add(1))
      } else {
        (now_ms, 1)
      };
      row.verify_token_hash = confirm_hash;
      row.verify_state = FWD_DEST_PENDING;
      row.token_expires_ms = token_expires_ms;
      row.verify_outbox_id = 0;
      row.resend_window_start_ms = resend_window_start_ms;
      row.resend_cnt = resend_cnt;
      row.last_sent_ms = now_ms;
      row.updated_ms = now_ms;
      put_dest_row_in_txn(&mut txn, tenant_id, &row).await?;
      Ok(row)
    }
    .await;
    let row = finish_write(txn, res).await?;
    Ok((row, confirm_raw, optout_raw))
  }

  /// Links a verification email's `mail_outbox.outbox_id` to `raw_dest` for bounce/ARF correlation.
  pub async fn attach_forward_verify_outbox(
    &self,
    tenant_id: TenantId,
    raw_dest: &str,
    outbox_id: u64,
    now_ms: u64,
  ) -> Result<MailForwardDestRecord> {
    if outbox_id == 0 {
      return Err(Error::InvalidArgument("zero verify outbox_id"));
    }
    let dest_norm = normalize_forward_dest(raw_dest)?;
    let mut txn = self
      .begin_for(tenant_id, MailForwardDestRecord::TABLE)
      .await?;
    let key = MailForwardDestRecordKey {
      tenant_id: tenant_id.get(),
      dest_norm,
    };
    let res: Result<MailForwardDestRecord> = async {
      let Some(mut row) = MailForwardDestRecord::get(&txn, &key).await? else {
        return Err(Error::NotFound);
      };
      bind_outbox_dest_in_txn(
        &mut txn,
        tenant_id,
        row.verify_outbox_id,
        outbox_id,
        &row.dest_norm,
      )
      .await?;
      row.verify_outbox_id = outbox_id;
      row.updated_ms = now_ms;
      put_dest_row_in_txn(&mut txn, tenant_id, &row).await?;
      Ok(row)
    }
    .await;
    finish_write(txn, res).await
  }

  /// Finds the forwarding destination associated with `verify_outbox_id`.
  pub async fn find_forward_dest_by_verify_outbox(
    &self,
    tenant_id: TenantId,
    outbox_id: u64,
  ) -> Result<Option<MailForwardDestRecord>> {
    if outbox_id == 0 {
      return Ok(None);
    }
    let txn = self
      .begin_for(tenant_id, MailForwardDestRecord::TABLE)
      .await?;
    let res: Result<Option<MailForwardDestRecord>> =
      find_dest_by_outbox_in_txn(&txn, tenant_id, outbox_id).await;
    finish_read(txn, res).await
  }

  /// Grants operator `admin_bypass` verification, restricted to ROOT or platform-admin.
  pub async fn allow_forward_dest_by_operator(
    &self,
    caller_tenant: TenantId,
    has_platform_admin: bool,
    target_tenant_id: TenantId,
    raw_dest: &str,
    now_ms: u64,
  ) -> Result<MailForwardDestRecord> {
    if caller_tenant != TenantId::ROOT && !has_platform_admin {
      return Err(Error::PermissionDenied);
    }
    let dest_norm = normalize_forward_dest(raw_dest)?;
    self
      .reject_self_loop_domain(target_tenant_id, &dest_norm)
      .await?;
    let audit_marker = format!("admin-bypass:tenant={}", caller_tenant.get());
    self
      .allow_forward_dest_internal(target_tenant_id, &dest_norm, true, &audit_marker, now_ms)
      .await
  }

  /// Marks a forwarding destination verified; `admin_bypass = true` requires `TenantId::ROOT`.
  /// Cross-tenant operators must use [`Self::allow_forward_dest_by_operator`].
  pub async fn allow_forward_dest(
    &self,
    tenant_id: TenantId,
    raw_dest: &str,
    admin_bypass: bool,
    now_ms: u64,
  ) -> Result<MailForwardDestRecord> {
    if admin_bypass && tenant_id != TenantId::ROOT {
      return Err(Error::PermissionDenied);
    }
    let dest_norm = normalize_forward_dest(raw_dest)?;
    let audit_marker = if admin_bypass {
      self.reject_self_loop_domain(tenant_id, &dest_norm).await?;
      "admin-bypass:direct"
    } else {
      ""
    };
    self
      .allow_forward_dest_internal(tenant_id, &dest_norm, admin_bypass, audit_marker, now_ms)
      .await
  }

  async fn allow_forward_dest_internal(
    &self,
    tenant_id: TenantId,
    dest_norm: &str,
    admin_bypass: bool,
    verified_ip: &str,
    now_ms: u64,
  ) -> Result<MailForwardDestRecord> {
    let mut txn = self
      .begin_for(tenant_id, MailForwardDestRecord::TABLE)
      .await?;
    let key = MailForwardDestRecordKey {
      tenant_id: tenant_id.get(),
      dest_norm: dest_norm.to_owned(),
    };
    let existing = match MailForwardDestRecord::get(&txn, &key).await {
      Ok(row) => row,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let alloc_dest_id = match existing.as_ref() {
      Some(prev) if prev.dest_id > 0 => prev.dest_id,
      _ => match self.alloc_id(MailAllocCategory::ForwardDest).await {
        Ok(id) => id,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      },
    };
    let res: Result<MailForwardDestRecord> = async {
      if let Some(prev) = existing.as_ref() {
        invalidate_dest_tokens_in_txn(
          &mut txn,
          tenant_id,
          dest_norm,
          &prev.verify_token_hash,
          now_ms,
        )
        .await?;
      }
      let row = MailForwardDestRecord {
        tenant_id: tenant_id.get(),
        dest_norm: dest_norm.to_owned(),
        dest_id: alloc_dest_id,
        verify_token_hash: Vec::new(),
        verify_state: FWD_DEST_VERIFIED,
        token_expires_ms: 0,
        verify_outbox_id: existing.as_ref().map_or(0, |p| p.verify_outbox_id),
        resend_window_start_ms: existing.as_ref().map_or(0, |p| p.resend_window_start_ms),
        resend_cnt: existing.as_ref().map_or(0, |p| p.resend_cnt),
        last_sent_ms: existing.as_ref().map_or(0, |p| p.last_sent_ms),
        verified_ms: now_ms,
        verified_ip: verified_ip.to_owned(),
        revoked_reason: FWD_REVOKE_NONE,
        optout_cooldown_until_ms: existing.as_ref().map_or(0, |p| p.optout_cooldown_until_ms),
        admin_bypass,
        created_ms: existing.as_ref().map_or(now_ms, |p| p.created_ms),
        updated_ms: now_ms,
      };
      put_dest_row_in_txn(&mut txn, tenant_id, &row).await?;
      Ok(row)
    }
    .await;
    finish_write(txn, res).await
  }

  /// Removes/revokes a forwarding destination; enabled rules referencing it return
  /// [`Error::Conflict`] unless `cascade` is `true`, which atomically disables them.
  pub async fn remove_forward_dest(
    &self,
    tenant_id: TenantId,
    raw_dest: &str,
    cascade: bool,
    now_ms: u64,
  ) -> Result<MailForwardDestRecord> {
    let dest_norm = normalize_forward_dest(raw_dest)?;
    let mut txn = self
      .begin_for(tenant_id, MailForwardDestRecord::TABLE)
      .await?;
    let key = MailForwardDestRecordKey {
      tenant_id: tenant_id.get(),
      dest_norm: dest_norm.clone(),
    };
    let res: Result<MailForwardDestRecord> = async {
      let Some(mut row) = MailForwardDestRecord::get(&txn, &key).await? else {
        return Err(Error::NotFound);
      };
      if !cascade
        && self
          .has_enabled_forward_rule_in_txn(&txn, tenant_id, &dest_norm)
          .await?
      {
        return Err(Error::Conflict);
      }
      if cascade {
        self
          .disable_forward_rules_in_txn(&mut txn, tenant_id, &dest_norm)
          .await?;
      }
      invalidate_dest_tokens_in_txn(
        &mut txn,
        tenant_id,
        &dest_norm,
        &row.verify_token_hash,
        now_ms,
      )
      .await?;
      row.verify_token_hash.clear();
      row.verify_state = FWD_DEST_REVOKED;
      row.revoked_reason = FWD_REVOKE_TENANT;
      row.admin_bypass = false;
      row.updated_ms = now_ms;
      put_dest_row_in_txn(&mut txn, tenant_id, &row).await?;
      Ok(row)
    }
    .await;
    finish_write(txn, res).await
  }

  /// Circuit-breaks a forwarding destination on 5xx hard bounce or ARF complaint.
  pub async fn mark_forward_dest_bounced(
    &self,
    tenant_id: TenantId,
    raw_dest: &str,
    is_complaint: bool,
    detail: &str,
    now_ms: u64,
  ) -> Result<MailForwardDestRecord> {
    self
      .mark_forward_dest_bounced_with_suppress(&ForwardDestBounceReq {
        tenant_id,
        raw_dest,
        is_complaint,
        suppress_recipient: true,
        detail,
        now_ms,
      })
      .await
  }

  /// Circuit-breaks a forwarding destination, optionally writing global suppression.
  pub async fn mark_forward_dest_bounced_with_suppress(
    &self,
    req: &ForwardDestBounceReq<'_>,
  ) -> Result<MailForwardDestRecord> {
    let dest_norm = normalize_forward_dest(req.raw_dest)?;
    let mut txn = self
      .begin_for(req.tenant_id, MailForwardDestRecord::TABLE)
      .await?;
    let key = MailForwardDestRecordKey {
      tenant_id: req.tenant_id.get(),
      dest_norm: dest_norm.clone(),
    };
    let res: Result<MailForwardDestRecord> = async {
      let Some(mut row) = MailForwardDestRecord::get(&txn, &key).await? else {
        return Err(Error::NotFound);
      };
      invalidate_dest_tokens_in_txn(
        &mut txn,
        req.tenant_id,
        &row.dest_norm,
        &row.verify_token_hash,
        req.now_ms,
      )
      .await?;
      row.verify_token_hash.clear();
      row.verify_state = FWD_DEST_BOUNCED;
      row.revoked_reason = if req.is_complaint {
        FWD_REVOKE_COMPLAINT
      } else {
        FWD_REVOKE_HARD_BOUNCE
      };
      row.admin_bypass = false;
      row.updated_ms = req.now_ms;
      put_dest_row_in_txn(&mut txn, req.tenant_id, &row).await?;
      let sup_req = SuppressRecipientReq {
        tenant_id: req.tenant_id,
        account_id: 0,
        rcpt: &dest_norm,
        reason: if req.is_complaint {
          SUPPRESS_COMPLAINT
        } else {
          SUPPRESS_HARD_BOUNCE
        },
        detail: req.detail,
        now_ms: req.now_ms,
      };
      if req.suppress_recipient {
        suppress_recipient_in_txn(&mut txn, &sup_req).await?;
      }
      self
        .disable_forward_rules_in_txn(&mut txn, req.tenant_id, &dest_norm)
        .await?;
      Ok(row)
    }
    .await;
    finish_write(txn, res).await
  }

  /// Revokes an external forwarding destination while leaving route rules intact.
  pub async fn revoke_forward_dest(
    &self,
    tenant_id: TenantId,
    raw_dest: &str,
    now_ms: u64,
  ) -> Result<MailForwardDestRecord> {
    let dest_norm = normalize_forward_dest(raw_dest)?;
    let mut txn = self
      .begin_for(tenant_id, MailForwardDestRecord::TABLE)
      .await?;
    let key = MailForwardDestRecordKey {
      tenant_id: tenant_id.get(),
      dest_norm,
    };
    let res: Result<MailForwardDestRecord> = async {
      let Some(mut row) = MailForwardDestRecord::get(&txn, &key).await? else {
        return Err(Error::NotFound);
      };
      invalidate_dest_tokens_in_txn(
        &mut txn,
        tenant_id,
        &row.dest_norm,
        &row.verify_token_hash,
        now_ms,
      )
      .await?;
      row.verify_token_hash.clear();
      row.verify_state = FWD_DEST_REVOKED;
      row.revoked_reason = FWD_REVOKE_TENANT;
      row.admin_bypass = false;
      row.updated_ms = now_ms;
      put_dest_row_in_txn(&mut txn, tenant_id, &row).await?;
      Ok(row)
    }
    .await;
    finish_write(txn, res).await
  }

  /// Loads one forwarding destination row.
  pub async fn get_forward_dest(
    &self,
    tenant_id: TenantId,
    raw_dest: &str,
  ) -> Result<Option<MailForwardDestRecord>> {
    let dest_norm = normalize_forward_dest(raw_dest)?;
    let txn = self
      .begin_for(tenant_id, MailForwardDestRecord::TABLE)
      .await?;
    let key = MailForwardDestRecordKey {
      tenant_id: tenant_id.get(),
      dest_norm,
    };
    let res = MailForwardDestRecord::get(&txn, &key)
      .await
      .map_err(Error::from);
    finish_read(txn, res).await
  }

  /// Returns `true` when `raw_dest` is verified or exempted and still active.
  pub async fn is_forward_dest_allowed(&self, tenant_id: TenantId, raw_dest: &str) -> Result<bool> {
    Ok(
      self
        .get_forward_dest(tenant_id, raw_dest)
        .await?
        .is_some_and(|row| {
          !matches!(
            row.verify_state,
            FWD_DEST_REVOKED | FWD_DEST_EXPIRED | FWD_DEST_BOUNCED
          ) && (row.verify_state == FWD_DEST_VERIFIED || row.admin_bypass)
        }),
    )
  }
}

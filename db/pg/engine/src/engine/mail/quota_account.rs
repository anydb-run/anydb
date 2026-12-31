//! Quota group management and SMTP account provisioning (`mail.*`).

use anydb_base::now_ms;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{Handle, PutMode, RowBytes, ShardKey};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::Datum;
use hio_exec::try_spawn_blocking;

const MAX_ACCOUNT_PASSWORD_BYTES: usize = 4096;

use super::{
  MailResult, MailSqlErr, QuotaGroupArg,
  json::JsonObjWriter,
  service::{
    ALLOC_ACCOUNT, ALLOC_QUOTA_GROUP, AccountUpsert, IDX_MAIL_ACCOUNT_LOCAL, QuotaGroupUpsert,
    QuotaMemberBind, SqlTxnMailService, map_rel, normalize_domain, unique_index_handle,
  },
};
use crate::static_rel::{
  mail_schema::{MailAccountRow, MailDomainRow, MailQuotaGroupRow, get_by_handle, schema_required},
  mail_views::{QUOTA_MEMBER_ACCOUNT, QUOTA_MEMBER_DOMAIN, QUOTA_MEMBER_TENANT},
};

impl<B: KvStore + Clone + 'static> SqlTxnMailService<B> {
  pub(crate) async fn upsert_quota_group(&self, req: &QuotaGroupUpsert<'_>) -> MailResult<String> {
    let mut guard = self.open_admin_txn().await?;
    let clean_name = req.group_name.trim().to_ascii_lowercase();
    if clean_name.is_empty() {
      return Err(MailSqlErr::new("22023", "group_name cannot be empty"));
    }
    if req.daily_send_limit < 0 || req.daily_forward_limit < 0 || req.burst_per_min < 0 {
      return Err(MailSqlErr::new(
        "22023",
        "quota limits must be non-negative",
      ));
    }
    if let Some(bytes) = req.daily_send_byte_limit
      && bytes < 0
    {
      return Err(MailSqlErr::new(
        "22023",
        "daily_send_byte_limit must be non-negative",
      ));
    }
    let tz = i16::try_from(req.reset_tz_offset_min)
      .ok()
      .filter(|&v| (-720..=840).contains(&v))
      .ok_or_else(|| MailSqlErr::new("22023", "reset_tz_offset_min must be in -720..=840"))?;

    let tid = self.auth.tenant_id;
    let ts_ms = now_ms();

    let grp_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_QUOTA_GROUP).map_err(map_rel)?;
    let mut grp_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_QUOTA_GROUP)
      .map_err(map_rel)?;

    let prev = self
      .find_group_by_name(&mut guard, tid, &clean_name)
      .await?;
    let grp = if let Some(mut existing) = prev {
      existing.daily_send_limit = req.daily_send_limit as u32;
      if let Some(bytes) = req.daily_send_byte_limit {
        existing.daily_send_byte_limit = bytes as u64;
      }
      existing.daily_forward_limit = req.daily_forward_limit as u32;
      existing.burst_per_min = req.burst_per_min as u32;
      existing.reset_tz_offset_min = tz;
      existing.enabled = true;
      existing.updated_ms = ts_ms;
      existing
    } else {
      let group_id = self.alloc_mail_id(&mut guard, ALLOC_QUOTA_GROUP).await?;
      MailQuotaGroupRow {
        tenant_id: tid.get(),
        group_id,
        group_name: clean_name.to_owned(),
        daily_send_limit: req.daily_send_limit as u32,
        daily_send_byte_limit: req.daily_send_byte_limit.map_or(104_857_600, |b| b as u64),
        daily_forward_limit: req.daily_forward_limit as u32,
        burst_per_min: req.burst_per_min as u32,
        reset_tz_offset_min: tz,
        enabled: true,
        created_ms: ts_ms,
        updated_ms: ts_ms,
      }
    };

    let shard = ShardKey::from_u64(tid.get());
    let handle = Handle::from_i64(grp.group_id as i64);
    let encoded = grp
      .encode(grp_schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    grp_tbl
      .put_sql(
        &mut guard,
        &shard,
        RowBytes::new(handle.as_slice(), &encoded),
        PutMode::Upsert,
      )
      .await
      .map_err(map_rel)?;

    let mut out = JsonObjWriter::new();
    out
      .field_num("group_id", grp.group_id)
      .field_str("group_name", &grp.group_name)
      .field_num("daily_send_limit", grp.daily_send_limit)
      .field_num("daily_send_byte_limit", grp.daily_send_byte_limit)
      .field_num("daily_forward_limit", grp.daily_forward_limit)
      .field_num("burst_per_min", grp.burst_per_min)
      .field_num("reset_tz_offset_min", grp.reset_tz_offset_min);
    Ok(out.finish())
  }

  pub(crate) async fn assign_quota_group(
    &self,
    member_kind_opt: Option<i32>,
    member_id_opt: Option<i64>,
    domain_or_target: Option<&str>,
    quota_group: QuotaGroupArg,
  ) -> MailResult<String> {
    let mut guard = self.open_admin_txn().await?;
    let tid = self.auth.tenant_id;
    let ts_ms = now_ms();

    let group_id = self
      .ensure_group_for_arg(&mut guard, tid, &quota_group, false, ts_ms)
      .await?;

    let (member_kind, member_id) = if let Some(target) = domain_or_target {
      let trimmed = target.trim();
      if trimmed.is_empty() || trimmed == "*" || trimmed.eq_ignore_ascii_case("tenant") {
        (QUOTA_MEMBER_TENANT, tid.get())
      } else {
        let dom_norm = normalize_domain(trimmed)?;
        let Some(dom) = self
          .resolve_domain_by_name(&mut guard, tid, &dom_norm)
          .await?
        else {
          return Err(MailSqlErr::new(
            "22023",
            format!("mail domain \"{dom_norm}\" not found"),
          ));
        };
        (QUOTA_MEMBER_DOMAIN, dom.domain_id)
      }
    } else {
      let kind_raw =
        member_kind_opt.ok_or_else(|| MailSqlErr::new("22023", "missing member_kind"))?;
      let id_raw = member_id_opt.ok_or_else(|| MailSqlErr::new("22023", "missing member_id"))?;
      let kind =
        u8::try_from(kind_raw).map_err(|_| MailSqlErr::new("22023", "invalid member_kind"))?;
      if !matches!(
        kind,
        QUOTA_MEMBER_TENANT | QUOTA_MEMBER_DOMAIN | QUOTA_MEMBER_ACCOUNT
      ) || id_raw <= 0
      {
        return Err(MailSqlErr::new("22023", "invalid quota group member"));
      }
      (kind, id_raw as u64)
    };

    if member_kind == QUOTA_MEMBER_TENANT && member_id != tid.get() {
      return Err(MailSqlErr::new(
        "42501",
        "permission denied: cross-tenant quota group assignment is not allowed",
      ));
    } else if member_kind == QUOTA_MEMBER_DOMAIN {
      let dom_schema =
        schema_required(&self.rel_catalog, sys_table_id::MAIL_DOMAIN).map_err(map_rel)?;
      let mut dom_tbl = self
        .rel_catalog
        .table_handle(sys_table_id::MAIL_DOMAIN)
        .map_err(map_rel)?;
      let shard = ShardKey::from_u64(tid.get());
      let handle = Handle::from_i64(member_id as i64);
      let Some(raw) = get_by_handle(&dom_tbl, &mut guard, &shard, &handle)
        .await
        .map_err(map_rel)?
      else {
        return Err(MailSqlErr::new(
          "22023",
          "target domain not found in tenant",
        ));
      };
      let mut dom = MailDomainRow::decode(dom_schema, &shard, &handle, &raw).map_err(map_rel)?;
      dom.quota_group_id = group_id;
      dom.updated_ms = ts_ms;
      let enc = dom
        .encode(dom_schema, shard.as_slice(), handle.as_slice())
        .map_err(map_rel)?;
      dom_tbl
        .put_sql(
          &mut guard,
          &shard,
          RowBytes::new(handle.as_slice(), &enc),
          PutMode::Update,
        )
        .await
        .map_err(map_rel)?;
    } else if member_kind == QUOTA_MEMBER_ACCOUNT {
      let acct_tbl = self
        .rel_catalog
        .table_handle(sys_table_id::MAIL_ACCOUNT)
        .map_err(map_rel)?;
      let shard = ShardKey::from_u64(tid.get());
      let handle = Handle::from_i64(member_id as i64);
      if get_by_handle(&acct_tbl, &mut guard, &shard, &handle)
        .await
        .map_err(map_rel)?
        .is_none()
      {
        return Err(MailSqlErr::new(
          "22023",
          "target account not found in tenant",
        ));
      }
    }

    self
      .put_quota_member(
        &mut guard,
        &QuotaMemberBind {
          tenant_id: tid,
          member_kind,
          member_id,
          group_id,
          now_ms: ts_ms,
        },
      )
      .await?;

    Ok(format!(
      "{{\"ok\":true,\"member_kind\":{member_kind},\"member_id\":{member_id},\"group_id\":{group_id}}}"
    ))
  }

  pub(crate) async fn upsert_account(&self, req: &AccountUpsert<'_>) -> MailResult<String> {
    let domain_norm = normalize_domain(req.domain)?;
    let local_norm = req.local_part.trim().to_ascii_lowercase();
    if local_norm.is_empty()
      || local_norm.len() > 64
      || local_norm
        .bytes()
        .any(|b| b == b'@' || b.is_ascii_whitespace() || b.is_ascii_control())
    {
      return Err(MailSqlErr::new("22023", "invalid mail local_part"));
    }
    if req.password.is_empty() {
      return Err(MailSqlErr::new("22023", "account password cannot be empty"));
    }
    if req.password.len() > MAX_ACCOUNT_PASSWORD_BYTES {
      return Err(MailSqlErr::new(
        "22023",
        "account password exceeds maximum length",
      ));
    }

    let tid = self.auth.tenant_id;
    {
      let mut guard = self.open_admin_txn().await?;
      if self
        .resolve_domain_by_name(&mut guard, tid, &domain_norm)
        .await?
        .is_none()
      {
        return Err(MailSqlErr::new(
          "22023",
          format!("mail domain \"{domain_norm}\" not found"),
        ));
      }
    }

    let password_bytes = req.password.as_bytes().to_vec();
    let handle = try_spawn_blocking(move || drs_kdf::hash(&password_bytes))
      .map_err(|err| MailSqlErr::new("XX000", format!("password hash offload failed: {err}")))?;
    let pw_hash = handle
      .await
      .map_err(|err| MailSqlErr::new("XX000", format!("password hash task failed: {err}")))?
      .map_err(|err| MailSqlErr::new("XX000", format!("password hash failed: {err}")))?;

    let mut guard = self.open_admin_txn().await?;
    let ts_ms = now_ms();

    let Some(dom) = self
      .resolve_domain_by_name(&mut guard, tid, &domain_norm)
      .await?
    else {
      return Err(MailSqlErr::new(
        "22023",
        format!("mail domain \"{domain_norm}\" not found"),
      ));
    };

    let acct_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_ACCOUNT).map_err(map_rel)?;
    let mut acct_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_ACCOUNT)
      .map_err(map_rel)?;
    let shard = ShardKey::from_u64(tid.get());

    let key_li = [
      Datum::Uint8(tid.get()),
      Datum::Uint8(dom.domain_id),
      Datum::Text(&local_norm),
    ];
    let existing_opt = match unique_index_handle(
      &mut guard,
      &acct_tbl,
      &shard,
      IDX_MAIL_ACCOUNT_LOCAL,
      &key_li,
    )
    .await?
    {
      Some(handle) => match get_by_handle(&acct_tbl, &mut guard, &shard, &handle)
        .await
        .map_err(map_rel)?
      {
        Some(val) => {
          let acct =
            MailAccountRow::decode(acct_schema, &shard, &handle, &val, false).map_err(map_rel)?;
          (acct.domain_id == dom.domain_id && acct.local_part_norm == local_norm).then_some(acct)
        }
        None => None,
      },
      None => None,
    };

    let acct = if let Some(mut prev) = existing_opt {
      prev.pw_hash = pw_hash.to_vec();
      prev.send_enabled = req.send_enabled;
      prev.recv_enabled = req.recv_enabled;
      prev.enabled = req.enabled;
      prev.updated_ms = ts_ms;
      prev
    } else {
      let account_id = self.alloc_mail_id(&mut guard, ALLOC_ACCOUNT).await?;
      MailAccountRow {
        account_id,
        tenant_id: tid.get(),
        domain_id: dom.domain_id,
        local_part_norm: local_norm,
        principal_id: None,
        pw_hash: pw_hash.to_vec(),
        storage_quota_byte: 1_073_741_824,
        storage_used_byte: 0,
        daily_send_limit: dom.daily_send_quota,
        send_enabled: req.send_enabled,
        recv_enabled: req.recv_enabled,
        enabled: req.enabled,
        created_ms: ts_ms,
        updated_ms: ts_ms,
      }
    };

    let handle = Handle::from_i64(acct.account_id as i64);
    let encoded = acct
      .encode(acct_schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    acct_tbl
      .put_sql(
        &mut guard,
        &shard,
        RowBytes::new(handle.as_slice(), &encoded),
        PutMode::Upsert,
      )
      .await
      .map_err(map_rel)?;

    let email = format!("{}@{}", acct.local_part_norm, dom.domain_norm);
    let mut out = JsonObjWriter::new();
    out
      .field_num("account_id", acct.account_id)
      .field_num("domain_id", acct.domain_id)
      .field_str("email", &email)
      .field_bool("send_enabled", acct.send_enabled)
      .field_bool("recv_enabled", acct.recv_enabled)
      .field_bool("enabled", acct.enabled);
    Ok(out.finish())
  }
}

//! Forwarding destination confirmation, resend, and revocation (`mail.*`).

use anydb_base::{
  crypto::{ct_eq, sha256},
  now_ms,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{Handle, PutMode, RelCatalog, RelTxn, RowBytes, ShardKey, TableSchema};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use byte_hex::decode_hex_array;

use super::{
  MailResult, MailSqlErr,
  forward_dest::{
    normalize_forward_dest, normalize_forward_rate_key, random_token_pair, reject_optout_cooldown,
  },
  json::JsonObjWriter,
  service::{SqlTxnMailService, map_rel},
};
use crate::static_rel::{
  mail_scan::target_matches_dest,
  mail_schema::{
    MailForwardDestRow, MailRouteRuleRow, forward_dest_handle, get_by_handle, route_rule_handle,
    scan_all_in_shard, schema_required,
  },
  mail_views::{
    ACTION_FORWARD, FWD_DEST_BOUNCED, FWD_DEST_EXPIRED, FWD_DEST_PENDING, FWD_DEST_REVOKED,
    FWD_DEST_VERIFIED, FWD_MAX_RESEND_PER_WINDOW, FWD_OPTOUT_TOKEN_TTL_MS, FWD_RESEND_WINDOW_MS,
    FWD_REVOKE_NONE, FWD_REVOKE_TENANT, FWD_TOKEN_CONFIRM, FWD_TOKEN_OPTOUT, FWD_TOKEN_TTL_MS,
  },
};

impl<B: KvStore + Clone + 'static> SqlTxnMailService<B> {
  async fn persist_expired_forward_dest(
    &self,
    tenant_id: TenantId,
    shard: &ShardKey,
    handle: &Handle,
    row: &MailForwardDestRow,
    schema: &TableSchema,
  ) -> MailResult<()> {
    let mut txn = self
      .rel_catalog
      .begin(
        tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::MAIL_FORWARD_DEST,
      )
      .await
      .map_err(map_rel)?;
    let enc = row
      .encode(schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    txn
      .put(
        sys_table_id::MAIL_FORWARD_DEST,
        shard,
        RowBytes::new(handle.as_slice(), &enc),
        PutMode::Update,
      )
      .await
      .map_err(map_rel)?;
    txn.commit().await.map_err(map_rel)?;
    Ok(())
  }

  pub(crate) async fn verify_forward_dest(
    &self,
    raw_email: &str,
    raw_token: &str,
  ) -> MailResult<String> {
    let mut guard = self.open_admin_txn().await?;
    let dest_norm = normalize_forward_dest(raw_email)?;
    let trimmed_tok = raw_token.trim();
    if trimmed_tok.is_empty() {
      return Err(MailSqlErr::new(
        "22023",
        "verification token cannot be empty",
      ));
    }

    let tid = self.auth.tenant_id;
    let ts_ms = now_ms();

    let dest_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_FORWARD_DEST).map_err(map_rel)?;
    let mut dest_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_FORWARD_DEST)
      .map_err(map_rel)?;
    let shard = ShardKey::from_u64(tid.get());
    let handle = forward_dest_handle(&dest_norm);
    let Some(raw) = get_by_handle(&dest_tbl, &mut guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    else {
      return Err(MailSqlErr::new(
        "22023",
        format!("forward destination \"{dest_norm}\" not found"),
      ));
    };
    let mut row =
      MailForwardDestRow::decode(dest_schema, &shard, &handle, &raw).map_err(map_rel)?;

    if matches!(row.verify_state, FWD_DEST_REVOKED | FWD_DEST_BOUNCED) {
      return Err(MailSqlErr::new(
        "42501",
        "forward destination has been revoked or bounced",
      ));
    }

    let is_root_bypass =
      self.auth.is_superuser && self.auth.tenant_id.is_root() && trimmed_tok == "admin_bypass";
    if !is_root_bypass {
      if row.verify_state != FWD_DEST_PENDING || row.verify_token_hash.is_empty() {
        return Err(MailSqlErr::new(
          "22023",
          "forward destination is not awaiting token verification",
        ));
      }
      if row.token_expires_ms > 0 && ts_ms > row.token_expires_ms {
        row.verify_state = FWD_DEST_EXPIRED;
        row.verify_token_hash.clear();
        row.updated_ms = ts_ms;
        self
          .persist_expired_forward_dest(tid, &shard, &handle, &row, dest_schema)
          .await?;
        return Err(MailSqlErr::new("22023", "verification token expired"));
      }
      let tok_bytes = decode_hex_array::<32>(trimmed_tok.as_bytes())
        .map_or_else(|| trimmed_tok.as_bytes().to_vec(), |b| b.to_vec());
      let supplied_hash = sha256(&tok_bytes);
      if !ct_eq(&row.verify_token_hash, &supplied_hash) {
        return Err(MailSqlErr::new(
          "42501",
          "invalid forward verification token",
        ));
      }
      self
        .invalidate_token_hash(&mut guard, &row.verify_token_hash, ts_ms)
        .await?;
    } else {
      row.admin_bypass = true;
    }

    row.verify_token_hash.clear();
    row.verify_state = FWD_DEST_VERIFIED;
    row.verified_ms = ts_ms;
    row.revoked_reason = FWD_REVOKE_NONE;
    row.updated_ms = ts_ms;
    let enc = row
      .encode(dest_schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    dest_tbl
      .put_sql(
        &mut guard,
        &shard,
        RowBytes::new(handle.as_slice(), &enc),
        PutMode::Update,
      )
      .await
      .map_err(map_rel)?;
    self.put_forward_rate_idx(&mut guard, tid, &row).await?;

    let mut out = JsonObjWriter::new();
    out
      .field_num("dest_id", row.dest_id)
      .field_str("dest", &row.dest_norm)
      .field_num("verify_state", 1_u8)
      .field_bool("verified", true);
    Ok(out.finish())
  }

  pub(crate) async fn resend_forward_verify(&self, raw_email: &str) -> MailResult<String> {
    let mut guard = self.open_admin_txn().await?;
    let dest_norm = normalize_forward_dest(raw_email)?;
    let base_key = normalize_forward_rate_key(&dest_norm)?;

    let tid = self.auth.tenant_id;
    let ts_ms = now_ms();
    self.reject_self_loop(&mut guard, tid, &dest_norm).await?;

    let dest_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_FORWARD_DEST).map_err(map_rel)?;
    let mut dest_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_FORWARD_DEST)
      .map_err(map_rel)?;
    let shard = ShardKey::from_u64(tid.get());
    let handle = forward_dest_handle(&dest_norm);
    let Some(raw) = get_by_handle(&dest_tbl, &mut guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    else {
      return Err(MailSqlErr::new(
        "22023",
        format!("forward destination \"{dest_norm}\" not found"),
      ));
    };
    let mut row =
      MailForwardDestRow::decode(dest_schema, &shard, &handle, &raw).map_err(map_rel)?;
    if row.verify_state == FWD_DEST_VERIFIED {
      return Err(MailSqlErr::new(
        "23505",
        "forward destination is already verified",
      ));
    }
    if !matches!(row.verify_state, FWD_DEST_PENDING | FWD_DEST_EXPIRED) {
      return Err(MailSqlErr::new(
        "42501",
        "forward destination cannot be resent in current state",
      ));
    }
    reject_optout_cooldown(&row, ts_ms)?;

    self
      .check_forward_rate_limits(&mut guard, tid, &dest_norm, &base_key, ts_ms)
      .await?;
    self
      .invalidate_token_hash(&mut guard, &row.verify_token_hash, ts_ms)
      .await?;

    let (confirm_hash, optout_hash) = random_token_pair()?;
    let token_expires_ms = ts_ms.saturating_add(FWD_TOKEN_TTL_MS);
    let optout_expires_ms = ts_ms.saturating_add(FWD_OPTOUT_TOKEN_TTL_MS);
    self
      .put_token_idx(
        &mut guard,
        &confirm_hash,
        &dest_norm,
        FWD_TOKEN_CONFIRM,
        token_expires_ms,
      )
      .await?;
    self
      .put_token_idx(
        &mut guard,
        &optout_hash,
        &dest_norm,
        FWD_TOKEN_OPTOUT,
        optout_expires_ms,
      )
      .await?;

    let (win_start, resend_cnt) = if row.resend_cnt > 0
      && ts_ms
        < row
          .resend_window_start_ms
          .saturating_add(FWD_RESEND_WINDOW_MS)
    {
      (row.resend_window_start_ms, row.resend_cnt.saturating_add(1))
    } else {
      (ts_ms, 1)
    };
    row.verify_token_hash = confirm_hash;
    row.verify_state = FWD_DEST_PENDING;
    row.token_expires_ms = token_expires_ms;
    row.verify_outbox_id = 0;
    row.resend_window_start_ms = win_start;
    row.resend_cnt = resend_cnt;
    row.last_sent_ms = ts_ms;
    row.updated_ms = ts_ms;

    let enc = row
      .encode(dest_schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    dest_tbl
      .put_sql(
        &mut guard,
        &shard,
        RowBytes::new(handle.as_slice(), &enc),
        PutMode::Update,
      )
      .await
      .map_err(map_rel)?;
    self.put_forward_rate_idx(&mut guard, tid, &row).await?;

    let rem = FWD_MAX_RESEND_PER_WINDOW.saturating_sub(row.resend_cnt);
    let mut out = JsonObjWriter::new();
    out
      .field_num("dest_id", row.dest_id)
      .field_str("dest", &row.dest_norm)
      .field_num("token_expires_ms", row.token_expires_ms)
      .field_num("resend_remaining", rem);
    Ok(out.finish())
  }

  pub(crate) async fn remove_forward_dest(
    &self,
    raw_email: &str,
    cascade: bool,
  ) -> MailResult<String> {
    let mut guard = self.open_admin_txn().await?;
    let dest_norm = normalize_forward_dest(raw_email)?;
    let tid = self.auth.tenant_id;
    let ts_ms = now_ms();

    let dest_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_FORWARD_DEST).map_err(map_rel)?;
    let mut dest_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_FORWARD_DEST)
      .map_err(map_rel)?;
    let shard = ShardKey::from_u64(tid.get());
    let handle = forward_dest_handle(&dest_norm);
    let Some(raw) = get_by_handle(&dest_tbl, &mut guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    else {
      return Err(MailSqlErr::new(
        "22023",
        format!("forward destination \"{dest_norm}\" not found"),
      ));
    };
    let mut row =
      MailForwardDestRow::decode(dest_schema, &shard, &handle, &raw).map_err(map_rel)?;

    let mut disabled_cnt = 0_u32;
    if let Some(rule_schema) = self
      .rel_catalog
      .static_schema(sys_table_id::MAIL_ROUTE_RULE)
    {
      let mut rule_tbl = self
        .rel_catalog
        .table_handle(sys_table_id::MAIL_ROUTE_RULE)
        .map_err(map_rel)?;
      let mut referencing = Vec::new();
      for (rhandle, rval) in scan_all_in_shard(&rule_tbl, &mut guard, &shard, false)
        .await
        .map_err(map_rel)?
      {
        let rule =
          MailRouteRuleRow::decode(rule_schema, &shard, &rhandle, &rval).map_err(map_rel)?;
        if rule.enabled
          && rule.action == ACTION_FORWARD
          && target_matches_dest(&rule.action_target, &dest_norm)
        {
          referencing.push(rule);
        }
      }
      if !referencing.is_empty() {
        if !cascade {
          return Err(MailSqlErr::new(
            "23503",
            "forward destination is referenced by active mail routes; pass cascade => true to disable them",
          ));
        }
        for mut rule in referencing {
          rule.enabled = false;
          let rhandle = route_rule_handle(rule.domain_id, rule.priority, rule.rule_id);
          let renc = rule
            .encode(rule_schema, shard.as_slice(), rhandle.as_slice())
            .map_err(map_rel)?;
          rule_tbl
            .put_sql(
              &mut guard,
              &shard,
              RowBytes::new(rhandle.as_slice(), &renc),
              PutMode::Update,
            )
            .await
            .map_err(map_rel)?;
          disabled_cnt = disabled_cnt.saturating_add(1);
        }
      }
    }

    self
      .invalidate_token_hash(&mut guard, &row.verify_token_hash, ts_ms)
      .await?;
    row.verify_token_hash.clear();
    row.verify_state = FWD_DEST_REVOKED;
    row.revoked_reason = FWD_REVOKE_TENANT;
    row.admin_bypass = false;
    row.updated_ms = ts_ms;
    let enc = row
      .encode(dest_schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    dest_tbl
      .put_sql(
        &mut guard,
        &shard,
        RowBytes::new(handle.as_slice(), &enc),
        PutMode::Update,
      )
      .await
      .map_err(map_rel)?;
    self.put_forward_rate_idx(&mut guard, tid, &row).await?;

    let mut out = JsonObjWriter::new();
    out
      .field_str("dest", &row.dest_norm)
      .field_bool("removed", true)
      .field_num("disabled_rules", disabled_cnt);
    Ok(out.finish())
  }
}

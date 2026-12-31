//! Forwarding destination verification and routing rule control operations.

use anydb_base::{crypto::sha256, now_ms, random_fill};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{PutMode, RelCatalog, RowBytes, ShardKey, ordkey::encode_bytes_prefix};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::TenantId;
use anydb_store::SqlTxn;
use smtp_codec::{MAX_LOCAL_BYTE, split_mailbox_norm};

use super::{
  MailResult, MailSqlErr,
  json::JsonObjWriter,
  service::{ALLOC_FORWARD_DEST, SqlTxnMailService, map_rel},
};
use crate::static_rel::{
  mail_schema::{
    ForwardTokenIdxEntry, MailDailyQuotaRow, MailForwardDestRow, daily_quota_handle,
    decode_forward_token_idx, encode_forward_token_idx, forward_dest_handle, forward_token_handle,
    get_by_handle, schema_required, suppression_handle,
  },
  mail_views::{
    FWD_DEST_PENDING, FWD_DEST_VERIFIED, FWD_MAX_RESEND_PER_WINDOW, FWD_MAX_TENANT_ADDS_PER_DAY,
    FWD_OPTOUT_TOKEN_TTL_MS, FWD_RESEND_COOLDOWN_MS, FWD_RESEND_WINDOW_MS, FWD_REVOKE_NONE,
    FWD_TOKEN_CONFIRM, FWD_TOKEN_OPTOUT, FWD_TOKEN_TTL_MS, QUOTA_SCOPE_FORWARD_ADD,
  },
};

pub(super) fn normalize_forward_dest(raw: &str) -> MailResult<String> {
  let Some((local_norm, domain_norm)) = split_mailbox_norm(raw) else {
    return Err(MailSqlErr::new(
      "22023",
      "invalid forward destination email",
    ));
  };
  if local_norm.len() > MAX_LOCAL_BYTE {
    return Err(MailSqlErr::new(
      "22023",
      "invalid forward destination local part",
    ));
  }
  if domain_norm.len() > 253 || !domain_norm.contains('.') {
    return Err(MailSqlErr::new(
      "22023",
      "invalid forward destination domain",
    ));
  }
  Ok(format!("{local_norm}@{domain_norm}"))
}

pub(super) fn normalize_forward_rate_key(dest_norm: &str) -> MailResult<String> {
  let Some((local, domain)) = dest_norm.split_once('@') else {
    return Err(MailSqlErr::new(
      "22023",
      "invalid forward destination email",
    ));
  };
  let base_local = local.split('+').next().unwrap_or("");
  if base_local.is_empty() {
    return Err(MailSqlErr::new(
      "22023",
      "invalid forward destination local part",
    ));
  }
  Ok(format!("{base_local}@{domain}"))
}

pub(super) type TokenPair = (Vec<u8>, Vec<u8>);

const FORWARD_RATE_IDX_PREFIX: &[u8] = b"mail_fwd_rate\x00";

fn forward_rate_idx_prefix(tid: TenantId, base_key: &str) -> Vec<u8> {
  let mut prefix = Vec::with_capacity(FORWARD_RATE_IDX_PREFIX.len() + 8 + base_key.len() + 1);
  prefix.extend_from_slice(FORWARD_RATE_IDX_PREFIX);
  prefix.extend_from_slice(&tid.get().to_be_bytes());
  prefix.extend_from_slice(base_key.as_bytes());
  prefix.push(0);
  prefix
}

pub(super) fn random_token_pair() -> MailResult<TokenPair> {
  let mut raw = [0_u8; 64];
  random_fill(&mut raw).map_err(|_| MailSqlErr::new("XX000", "csprng failed"))?;
  Ok((sha256(&raw[..32]).to_vec(), sha256(&raw[32..]).to_vec()))
}

pub(super) fn reject_optout_cooldown(row: &MailForwardDestRow, ts_ms: u64) -> MailResult<()> {
  if row.optout_cooldown_until_ms > ts_ms {
    return Err(MailSqlErr::new(
      "42501",
      "forward destination is in recipient 30-day opt-out cooldown",
    ));
  }
  Ok(())
}

impl<B: KvStore + Clone + 'static> SqlTxnMailService<B> {
  pub(super) async fn put_forward_rate_idx(
    &self,
    guard: &mut SqlTxn<B>,
    tid: TenantId,
    row: &MailForwardDestRow,
  ) -> MailResult<()> {
    let idx_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_FORWARD_TOKEN_IDX).map_err(map_rel)?;
    let mut idx_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_FORWARD_TOKEN_IDX)
      .map_err(map_rel)?;
    let base_key = normalize_forward_rate_key(&row.dest_norm)?;
    let mut token_hash = forward_rate_idx_prefix(tid, &base_key);
    token_hash.extend_from_slice(row.dest_norm.as_bytes());
    let payload = format!("{}\t{}", row.dest_norm, row.optout_cooldown_until_ms);
    let token_kind = u8::try_from(row.resend_cnt).unwrap_or(u8::MAX);
    let shard = ShardKey::empty();
    let handle = forward_token_handle(&token_hash);
    let enc = encode_forward_token_idx(
      idx_schema,
      shard.as_slice(),
      handle.as_slice(),
      &ForwardTokenIdxEntry {
        token_hash: &token_hash,
        tenant_id: tid.get(),
        dest_norm: &payload,
        token_kind,
        expires_ms: row.resend_window_start_ms,
        used_ms: row.last_sent_ms,
      },
    )
    .map_err(map_rel)?;
    idx_tbl
      .put_sql(
        guard,
        &shard,
        RowBytes::new(handle.as_slice(), &enc),
        PutMode::Upsert,
      )
      .await
      .map_err(map_rel)?;
    Ok(())
  }

  pub(super) async fn invalidate_token_hash(
    &self,
    guard: &mut SqlTxn<B>,
    token_hash: &[u8],
    ts_ms: u64,
  ) -> MailResult<()> {
    if token_hash.is_empty() {
      return Ok(());
    }
    let Some(idx_schema) = self
      .rel_catalog
      .static_schema(sys_table_id::MAIL_FORWARD_TOKEN_IDX)
    else {
      return Ok(());
    };
    let mut idx_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_FORWARD_TOKEN_IDX)
      .map_err(map_rel)?;
    let shard = ShardKey::empty();
    let handle = forward_token_handle(token_hash);
    if let Some(raw) = get_by_handle(&idx_tbl, guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    {
      let (tid, dest_norm, kind, exp, used) =
        decode_forward_token_idx(idx_schema, &shard, &handle, &raw).map_err(map_rel)?;
      if used == 0 {
        let enc = encode_forward_token_idx(
          idx_schema,
          shard.as_slice(),
          handle.as_slice(),
          &ForwardTokenIdxEntry {
            token_hash,
            tenant_id: tid,
            dest_norm: &dest_norm,
            token_kind: kind,
            expires_ms: exp,
            used_ms: ts_ms.max(1),
          },
        )
        .map_err(map_rel)?;
        idx_tbl
          .put_sql(
            guard,
            &shard,
            RowBytes::new(handle.as_slice(), &enc),
            PutMode::Update,
          )
          .await
          .map_err(map_rel)?;
      }
    }
    Ok(())
  }

  pub(super) async fn put_token_idx(
    &self,
    guard: &mut SqlTxn<B>,
    token_hash: &[u8],
    dest_norm: &str,
    token_kind: u8,
    expires_ms: u64,
  ) -> MailResult<()> {
    let Some(idx_schema) = self
      .rel_catalog
      .static_schema(sys_table_id::MAIL_FORWARD_TOKEN_IDX)
    else {
      return Ok(());
    };
    let mut idx_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_FORWARD_TOKEN_IDX)
      .map_err(map_rel)?;
    let shard = ShardKey::empty();
    let handle = forward_token_handle(token_hash);
    let enc = encode_forward_token_idx(
      idx_schema,
      shard.as_slice(),
      handle.as_slice(),
      &ForwardTokenIdxEntry {
        token_hash,
        tenant_id: self.auth.tenant_id.get(),
        dest_norm,
        token_kind,
        expires_ms,
        used_ms: 0,
      },
    )
    .map_err(map_rel)?;
    idx_tbl
      .put_sql(
        guard,
        &shard,
        RowBytes::new(handle.as_slice(), &enc),
        PutMode::Upsert,
      )
      .await
      .map_err(map_rel)?;
    Ok(())
  }

  pub(super) async fn reject_self_loop(
    &self,
    guard: &mut SqlTxn<B>,
    tid: TenantId,
    dest_norm: &str,
  ) -> MailResult<()> {
    let Some((_, domain)) = dest_norm.split_once('@') else {
      return Err(MailSqlErr::new(
        "22023",
        "invalid forward destination email",
      ));
    };
    if self
      .resolve_domain_by_name(guard, tid, domain)
      .await?
      .is_some()
    {
      return Err(MailSqlErr::new(
        "22023",
        format!("cannot forward to own tenant mail domain \"{domain}\""),
      ));
    }
    Ok(())
  }

  pub(super) async fn check_forward_rate_limits(
    &self,
    guard: &mut SqlTxn<B>,
    tid: TenantId,
    dest_norm: &str,
    base_key: &str,
    ts_ms: u64,
  ) -> MailResult<()> {
    let supp_id = sys_table_id::MAIL_SUPPRESSION;
    if self.rel_catalog.static_schema(supp_id).is_some()
      && let Ok(supp_tbl) = self.rel_catalog.table_handle(supp_id)
    {
      let shard = ShardKey::from_u64(tid.get());
      let handle = suppression_handle(0, dest_norm);
      if get_by_handle(&supp_tbl, guard, &shard, &handle)
        .await
        .map_err(map_rel)?
        .is_some()
      {
        return Err(MailSqlErr::new(
          "55000",
          "forward destination is suppressed due to prior bounce or complaint",
        ));
      }
    }

    let idx_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_FORWARD_TOKEN_IDX).map_err(map_rel)?;
    let idx_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_FORWARD_TOKEN_IDX)
      .map_err(map_rel)?;
    let shard = ShardKey::empty();
    let prefix = forward_rate_idx_prefix(tid, base_key);
    let mut encoded_prefix = Vec::new();
    encode_bytes_prefix(&prefix, &mut encoded_prefix);
    let mut start = encoded_prefix.clone();
    let mut base_cnt = 0_u32;
    let mut latest_sent = 0_u64;
    loop {
      let rows = idx_tbl
        .scan_sql(guard, &shard, &mut start, 1)
        .await
        .map_err(map_rel)?;
      let Some((handle, raw)) = rows.into_iter().next() else {
        break;
      };
      if !handle.starts_with(&encoded_prefix) {
        break;
      }
      let (entry_tid, payload, token_kind, window_start, last_sent) =
        decode_forward_token_idx(idx_schema, &shard, &handle, &raw).map_err(map_rel)?;
      if entry_tid != tid.get() {
        continue;
      }
      let Some((_, cooldown_raw)) = payload.rsplit_once('\t') else {
        return Err(MailSqlErr::new("XX000", "corrupt forward rate index entry"));
      };
      let cooldown_until_ms = cooldown_raw
        .parse::<u64>()
        .map_err(|_| MailSqlErr::new("XX000", "corrupt forward rate index entry"))?;
      if cooldown_until_ms > ts_ms {
        return Err(MailSqlErr::new(
          "42501",
          "forward destination is in recipient 30-day opt-out cooldown",
        ));
      }
      latest_sent = latest_sent.max(last_sent);
      let resend_cnt = u32::from(token_kind);
      if resend_cnt > 0 && ts_ms < window_start.saturating_add(FWD_RESEND_WINDOW_MS) {
        base_cnt = base_cnt.saturating_add(resend_cnt);
      }
    }
    if latest_sent > 0 && ts_ms < latest_sent.saturating_add(FWD_RESEND_COOLDOWN_MS) {
      return Err(MailSqlErr::new(
        "54000",
        "forward verification send cooldown active (120s)",
      ));
    }
    if base_cnt >= FWD_MAX_RESEND_PER_WINDOW {
      return Err(MailSqlErr::new(
        "54000",
        "forward verification 24h per-address resend limit exceeded",
      ));
    }
    Ok(())
  }

  async fn bump_tenant_forward_add_quota(
    &self,
    guard: &mut SqlTxn<B>,
    tid: TenantId,
    ts_ms: u64,
  ) -> MailResult<()> {
    let Some(dq_schema) = self
      .rel_catalog
      .static_schema(sys_table_id::MAIL_DAILY_QUOTA)
    else {
      return Ok(());
    };
    let mut dq_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_DAILY_QUOTA)
      .map_err(map_rel)?;
    let shard = ShardKey::from_u64(tid.get());
    let handle = daily_quota_handle(QUOTA_SCOPE_FORWARD_ADD, 0);
    let (win_start, next_cnt) = match get_by_handle(&dq_tbl, guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    {
      Some(val) => {
        let row = MailDailyQuotaRow::decode(dq_schema, &shard, &handle, &val).map_err(map_rel)?;
        let prev_win_start = if row.sent_byte > 0 {
          row.sent_byte
        } else {
          row.updated_ms
        };
        if row.sent_cnt > 0 && ts_ms < prev_win_start.saturating_add(FWD_RESEND_WINDOW_MS) {
          if row.sent_cnt >= FWD_MAX_TENANT_ADDS_PER_DAY {
            return Err(MailSqlErr::new(
              "54000",
              "tenant 24h forward destination add limit exceeded",
            ));
          }
          (prev_win_start, row.sent_cnt.saturating_add(1))
        } else {
          (ts_ms, 1)
        }
      }
      None => (ts_ms, 1),
    };
    let updated = MailDailyQuotaRow {
      tenant_id: tid.get(),
      scope_kind: QUOTA_SCOPE_FORWARD_ADD,
      scope_id: 0,
      day_bucket: (win_start / 86_400_000) as u32,
      sent_cnt: next_cnt,
      sent_byte: 0,
      recv_cnt: 0,
      recv_byte: 0,
      forward_cnt: 0,
      updated_ms: win_start,
    };
    let enc = updated
      .encode(dq_schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    dq_tbl
      .put_sql(
        guard,
        &shard,
        RowBytes::new(handle.as_slice(), &enc),
        PutMode::Upsert,
      )
      .await
      .map_err(map_rel)?;
    Ok(())
  }

  pub(crate) async fn add_forward_dest(
    &self,
    raw_email: &str,
    pre_verified: bool,
  ) -> MailResult<String> {
    let mut guard = self.open_admin_txn().await?;
    if pre_verified
      && !((self.auth.is_superuser && self.auth.tenant_id.is_root()) || self.auth.is_system)
    {
      return Err(MailSqlErr::new(
        "42501",
        "permission denied: pre_verified requires root superuser or system identity",
      ));
    }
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
    let existing = match get_by_handle(&dest_tbl, &mut guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    {
      Some(val) => {
        Some(MailForwardDestRow::decode(dest_schema, &shard, &handle, &val).map_err(map_rel)?)
      }
      None => None,
    };
    let dest_id = match existing.as_ref() {
      Some(prev) if prev.dest_id > 0 => prev.dest_id,
      _ => self.alloc_mail_id(&mut guard, ALLOC_FORWARD_DEST).await?,
    };

    let row = if pre_verified {
      if let Some(prev) = existing.as_ref() {
        self
          .invalidate_token_hash(&mut guard, &prev.verify_token_hash, ts_ms)
          .await?;
      }
      MailForwardDestRow {
        tenant_id: tid.get(),
        dest_norm: dest_norm.clone(),
        dest_id,
        verify_token_hash: Vec::new(),
        verify_state: FWD_DEST_VERIFIED,
        token_expires_ms: 0,
        verify_outbox_id: 0,
        resend_window_start_ms: existing.as_ref().map_or(0, |p| p.resend_window_start_ms),
        resend_cnt: existing.as_ref().map_or(0, |p| p.resend_cnt),
        last_sent_ms: existing.as_ref().map_or(0, |p| p.last_sent_ms),
        verified_ms: ts_ms,
        verified_ip: String::new(),
        revoked_reason: FWD_REVOKE_NONE,
        optout_cooldown_until_ms: existing.as_ref().map_or(0, |p| p.optout_cooldown_until_ms),
        admin_bypass: true,
        created_ms: existing.as_ref().map_or(ts_ms, |p| p.created_ms),
        updated_ms: ts_ms,
      }
    } else {
      if let Some(prev) = existing.as_ref()
        && prev.verify_state == FWD_DEST_VERIFIED
      {
        return Err(MailSqlErr::new(
          "23505",
          format!("forward destination \"{dest_norm}\" is already verified"),
        ));
      }
      if let Some(prev) = existing.as_ref() {
        reject_optout_cooldown(prev, ts_ms)?;
      }
      self
        .check_forward_rate_limits(&mut guard, tid, &dest_norm, &base_key, ts_ms)
        .await?;
      self
        .bump_tenant_forward_add_quota(&mut guard, tid, ts_ms)
        .await?;
      if let Some(prev) = existing.as_ref() {
        self
          .invalidate_token_hash(&mut guard, &prev.verify_token_hash, ts_ms)
          .await?;
      }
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
      let (win_start, resend_cnt) = match existing.as_ref() {
        Some(prev)
          if prev.resend_cnt > 0
            && ts_ms
              < prev
                .resend_window_start_ms
                .saturating_add(FWD_RESEND_WINDOW_MS) =>
        {
          (
            prev.resend_window_start_ms,
            prev.resend_cnt.saturating_add(1),
          )
        }
        _ => (ts_ms, 1),
      };
      MailForwardDestRow {
        tenant_id: tid.get(),
        dest_norm: dest_norm.clone(),
        dest_id,
        verify_token_hash: confirm_hash,
        verify_state: FWD_DEST_PENDING,
        token_expires_ms,
        verify_outbox_id: 0,
        resend_window_start_ms: win_start,
        resend_cnt,
        last_sent_ms: ts_ms,
        verified_ms: 0,
        verified_ip: String::new(),
        revoked_reason: FWD_REVOKE_NONE,
        optout_cooldown_until_ms: existing.as_ref().map_or(0, |p| p.optout_cooldown_until_ms),
        admin_bypass: false,
        created_ms: existing.as_ref().map_or(ts_ms, |p| p.created_ms),
        updated_ms: ts_ms,
      }
    };

    let enc = row
      .encode(dest_schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    dest_tbl
      .put_sql(
        &mut guard,
        &shard,
        RowBytes::new(handle.as_slice(), &enc),
        PutMode::Upsert,
      )
      .await
      .map_err(map_rel)?;
    self.put_forward_rate_idx(&mut guard, tid, &row).await?;

    let rem = FWD_MAX_RESEND_PER_WINDOW.saturating_sub(row.resend_cnt);
    let mut out = JsonObjWriter::new();
    out
      .field_num("dest_id", row.dest_id)
      .field_str("dest", &row.dest_norm)
      .field_num("verify_state", row.verify_state)
      .field_bool("pre_verified", pre_verified)
      .field_num("token_expires_ms", row.token_expires_ms)
      .field_num("resend_remaining", rem);
    Ok(out.finish())
  }
}

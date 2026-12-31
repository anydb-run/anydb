//! Domain binding, manual verification, and bind-mode transitions (`mail.*`).

use anydb_base::{now_ms, random_fill};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{Handle, PutMode, RowBytes, ShardKey};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::TenantId;
use anydb_store::SqlTxn;

use super::{
  BindModeArg, MailResult, MailSqlErr, QuotaGroupArg,
  json::JsonObjWriter,
  service::{
    ALLOC_DOMAIN, QuotaMemberBind, SqlTxnMailService, map_rel, normalize_domain, parse_bind_mode,
  },
};
use crate::static_rel::{
  mail_schema::{
    MailDomainCheckRow, MailDomainRow, get_by_handle, scan_all_in_shard, schema_required,
    sync_verify_queue_in_txn,
  },
  mail_views::{
    BIND_MODE_BOTH, BIND_MODE_RECV_ONLY, BIND_MODE_SEND_ONLY, DNS_MANAGE_MANUAL, DnsChecklistInput,
    FOLLOWUP_STEPS, MANUAL_COOLDOWN_MS, MANUAL_HOURLY_QUOTA, MANUAL_WINDOW_MS, QUOTA_MEMBER_DOMAIN,
    TENANT_MANUAL_HOURLY_QUOTA, TRIGGER_KIND_BINDING, TRIGGER_KIND_MANUAL, VERIFY_EXPIRED,
    VERIFY_PENDING, VERIFY_VERIFIED, format_required_dns_records_json,
  },
};

struct BindModeTransitionArg {
  bind_mode: u8,
  quota_group_override: Option<u64>,
  ts_ms: u64,
}

impl<B: KvStore + Clone + 'static> SqlTxnMailService<B> {
  async fn apply_bind_mode_transition(
    &self,
    guard: &mut SqlTxn<B>,
    tid: TenantId,
    dom: &mut MailDomainRow,
    arg: BindModeTransitionArg,
  ) -> MailResult<MailDomainCheckRow> {
    let bind_mode = arg.bind_mode;
    let quota_group_override = arg.quota_group_override;
    let ts_ms = arg.ts_ms;
    let old_bind_mode = dom.bind_mode;
    let was_recv = matches!(old_bind_mode, BIND_MODE_RECV_ONLY | BIND_MODE_BOTH);
    let was_send = matches!(old_bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH);
    let need_recv = matches!(bind_mode, BIND_MODE_RECV_ONLY | BIND_MODE_BOTH);
    let need_send = matches!(bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH);

    dom.bind_mode = bind_mode;
    dom.user_send_enabled = need_send;
    dom.user_recv_enabled = need_recv;
    if let Some(group_id) = quota_group_override {
      dom.quota_group_id = group_id;
    }
    dom.updated_ms = ts_ms;

    let dom_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_DOMAIN).map_err(map_rel)?;
    let chk_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_DOMAIN_CHECK).map_err(map_rel)?;
    let mut dom_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_DOMAIN)
      .map_err(map_rel)?;
    let mut chk_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_DOMAIN_CHECK)
      .map_err(map_rel)?;

    let shard = ShardKey::from_u64(tid.get());
    let handle = Handle::from_i64(dom.domain_id as i64);
    let dom_enc = dom
      .encode(dom_schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    dom_tbl
      .put_sql(
        guard,
        &shard,
        RowBytes::new(handle.as_slice(), &dom_enc),
        PutMode::Update,
      )
      .await
      .map_err(map_rel)?;

    let (mut chk, old_next_check_ms) = match get_by_handle(&chk_tbl, guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    {
      Some(raw) => {
        let row = MailDomainCheckRow::decode(chk_schema, &shard, &handle, &raw).map_err(map_rel)?;
        let prev_due = row.next_check_ms;
        (row, prev_due)
      }
      None => (
        MailDomainCheckRow {
          domain_id: dom.domain_id,
          tenant_id: tid.get(),
          pending_since_ms: ts_ms,
          last_trigger_kind: TRIGGER_KIND_BINDING,
          ..MailDomainCheckRow::default()
        },
        0,
      ),
    };

    chk.recv_gate_ok =
      need_recv && chk.recv_verify_state == VERIFY_VERIFIED && chk.ownership_ok && chk.mx_ok;
    chk.send_gate_ok = need_send
      && chk.send_verify_state == VERIFY_VERIFIED
      && chk.ownership_ok
      && chk.spf_ok
      && chk.dmarc_ok
      && chk.dkim_s1_ok;

    let added_unverified_recv = need_recv && !was_recv && !chk.recv_gate_ok;
    let added_unverified_send = need_send && !was_send && !chk.send_gate_ok;
    if added_unverified_recv && chk.recv_verify_state == VERIFY_EXPIRED {
      chk.recv_verify_state = VERIFY_PENDING;
      chk.pending_since_ms = ts_ms;
    }
    if added_unverified_send && chk.send_verify_state == VERIFY_EXPIRED {
      chk.send_verify_state = VERIFY_PENDING;
      chk.pending_since_ms = ts_ms;
    }
    if added_unverified_recv || added_unverified_send || chk.next_check_ms == 0 {
      let soon_ms = ts_ms.saturating_add(60_000);
      if chk.next_check_ms == 0 || chk.next_check_ms > soon_ms {
        chk.next_check_ms = soon_ms;
        chk.last_trigger_kind = TRIGGER_KIND_BINDING;
      }
    }

    let chk_enc = chk
      .encode(chk_schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    chk_tbl
      .put_sql(
        guard,
        &shard,
        RowBytes::new(handle.as_slice(), &chk_enc),
        PutMode::Upsert,
      )
      .await
      .map_err(map_rel)?;
    sync_verify_queue_in_txn(
      &self.rel_catalog,
      guard,
      tid.get(),
      dom.domain_id,
      old_next_check_ms,
      chk.next_check_ms,
    )
    .await
    .map_err(map_rel)?;
    Ok(chk)
  }

  pub(crate) async fn bind_domain(
    &self,
    raw_domain: &str,
    mode_arg: BindModeArg,
    quota_group: QuotaGroupArg,
  ) -> MailResult<String> {
    let mut guard = self.open_admin_txn().await?;
    let domain_norm = normalize_domain(raw_domain)?;
    let bind_mode = parse_bind_mode(&mode_arg)?;
    let tid = self.auth.tenant_id;
    let ts_ms = now_ms();

    let existing = self
      .resolve_domain_by_name(&mut guard, tid, &domain_norm)
      .await?;
    self
      .check_global_name_available(
        &mut guard,
        tid,
        &domain_norm,
        existing.as_ref().map(|d| d.domain_id),
      )
      .await?;

    let quota_group_id = self
      .ensure_group_for_arg(&mut guard, tid, &quota_group, true, ts_ms)
      .await?;

    let (dom, chk) = if let Some(mut dom) = existing {
      let group_override = (!matches!(quota_group, QuotaGroupArg::None)).then_some(quota_group_id);
      let chk = self
        .apply_bind_mode_transition(
          &mut guard,
          tid,
          &mut dom,
          BindModeTransitionArg {
            bind_mode,
            quota_group_override: group_override,
            ts_ms,
          },
        )
        .await?;
      (dom, chk)
    } else {
      let dom_schema =
        schema_required(&self.rel_catalog, sys_table_id::MAIL_DOMAIN).map_err(map_rel)?;
      let chk_schema =
        schema_required(&self.rel_catalog, sys_table_id::MAIL_DOMAIN_CHECK).map_err(map_rel)?;
      let mut dom_tbl = self
        .rel_catalog
        .table_handle(sys_table_id::MAIL_DOMAIN)
        .map_err(map_rel)?;
      let mut chk_tbl = self
        .rel_catalog
        .table_handle(sys_table_id::MAIL_DOMAIN_CHECK)
        .map_err(map_rel)?;
      let shard = ShardKey::from_u64(tid.get());
      let domain_id = self.alloc_mail_id(&mut guard, ALLOC_DOMAIN).await?;
      let mut verify_token = [0_u8; 16];
      random_fill(&mut verify_token).map_err(|_| MailSqlErr::new("XX000", "csprng failed"))?;
      let next_check_ms = ts_ms.saturating_add(60_000);
      let dom = MailDomainRow {
        domain_id,
        tenant_id: tid.get(),
        domain_norm: domain_norm.clone(),
        cname_base_id: 0,
        verify_token: verify_token.to_vec(),
        ipv4_pool_id: 0,
        preferred_host_id: None,
        user_send_enabled: matches!(bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH),
        user_recv_enabled: matches!(bind_mode, BIND_MODE_RECV_ONLY | BIND_MODE_BOTH),
        bind_mode,
        dns_manage_mode: DNS_MANAGE_MANUAL,
        default_forward_base_id: 0,
        quota_group_id,
        daily_send_quota: 1000,
        created_ms: ts_ms,
        updated_ms: ts_ms,
      };
      let chk = MailDomainCheckRow {
        domain_id,
        tenant_id: tid.get(),
        recv_verify_state: VERIFY_PENDING,
        recv_gate_ok: false,
        send_verify_state: VERIFY_PENDING,
        send_gate_ok: false,
        next_check_ms,
        pending_since_ms: ts_ms,
        last_trigger_kind: TRIGGER_KIND_BINDING,
        ..MailDomainCheckRow::default()
      };
      let handle = Handle::from_i64(domain_id as i64);
      let dom_enc = dom
        .encode(dom_schema, shard.as_slice(), handle.as_slice())
        .map_err(map_rel)?;
      let chk_enc = chk
        .encode(chk_schema, shard.as_slice(), handle.as_slice())
        .map_err(map_rel)?;
      dom_tbl
        .put_sql(
          &mut guard,
          &shard,
          RowBytes::new(handle.as_slice(), &dom_enc),
          PutMode::Insert,
        )
        .await
        .map_err(map_rel)?;
      chk_tbl
        .put_sql(
          &mut guard,
          &shard,
          RowBytes::new(handle.as_slice(), &chk_enc),
          PutMode::Insert,
        )
        .await
        .map_err(map_rel)?;
      sync_verify_queue_in_txn(
        &self.rel_catalog,
        &mut guard,
        tid.get(),
        domain_id,
        0,
        next_check_ms,
      )
      .await
      .map_err(map_rel)?;
      (dom, chk)
    };

    if quota_group_id > 0 {
      self
        .put_quota_member(
          &mut guard,
          &QuotaMemberBind {
            tenant_id: tid,
            member_kind: QUOTA_MEMBER_DOMAIN,
            member_id: dom.domain_id,
            group_id: quota_group_id,
            now_ms: ts_ms,
          },
        )
        .await?;
    }
    let base_domain = self
      .load_cname_base_domain(&mut guard, tid, dom.cname_base_id)
      .await?;
    let dns_json = format_required_dns_records_json(&DnsChecklistInput {
      domain_id: dom.domain_id,
      domain_norm: &dom.domain_norm,
      bind_mode: dom.bind_mode,
      base_domain: &base_domain,
      verify_token: &dom.verify_token,
      ownership_ok: chk.ownership_ok,
      mx_ok: chk.mx_ok,
      spf_ok: chk.spf_ok,
      dmarc_ok: chk.dmarc_ok,
      dkim_s1_ok: chk.dkim_s1_ok,
      dkim_s2_ok: chk.dkim_s2_ok,
      err_detail: &chk.last_err_detail,
    });
    let mut out = JsonObjWriter::new();
    out
      .field_num("domain_id", dom.domain_id)
      .field_num("tenant_id", dom.tenant_id)
      .field_str("domain", &dom.domain_norm)
      .field_num("bind_mode", dom.bind_mode)
      .field_num("quota_group_id", dom.quota_group_id)
      .field_num("recv_verify_state", chk.recv_verify_state)
      .field_num("send_verify_state", chk.send_verify_state)
      .field_raw("required_dns_records", &dns_json);
    Ok(out.finish())
  }

  pub(crate) async fn verify_domain(&self, raw_domain: &str) -> MailResult<String> {
    let mut guard = self.open_admin_txn().await?;
    let domain_norm = normalize_domain(raw_domain)?;
    let tid = self.auth.tenant_id;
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

    let chk_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_DOMAIN_CHECK).map_err(map_rel)?;
    let mut chk_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_DOMAIN_CHECK)
      .map_err(map_rel)?;
    let shard = ShardKey::from_u64(tid.get());

    // Enforce 60s cooldown, per-domain 3/h, and per-tenant 60/h rate limits.
    let mut tenant_used = 0_u32;
    let mut target_chk_opt = None;
    for (handle, val) in scan_all_in_shard(&chk_tbl, &mut guard, &shard, false)
      .await
      .map_err(map_rel)?
    {
      let row = MailDomainCheckRow::decode(chk_schema, &shard, &handle, &val).map_err(map_rel)?;
      if row.manual_window_start_ms > 0
        && ts_ms < row.manual_window_start_ms.saturating_add(MANUAL_WINDOW_MS)
      {
        tenant_used = tenant_used.saturating_add(u32::from(row.manual_refresh_cnt));
      }
      if row.domain_id == dom.domain_id {
        target_chk_opt = Some(row);
      }
    }

    let mut chk = target_chk_opt.unwrap_or_else(|| MailDomainCheckRow {
      domain_id: dom.domain_id,
      tenant_id: tid.get(),
      pending_since_ms: ts_ms,
      ..MailDomainCheckRow::default()
    });
    if chk.last_manual_refresh_ms > 0 {
      let cd_end = chk
        .last_manual_refresh_ms
        .saturating_add(MANUAL_COOLDOWN_MS);
      if ts_ms < cd_end {
        return Err(MailSqlErr::new(
          "54000",
          format!(
            "manual DNS refresh cooldown active ({}ms remaining)",
            cd_end - ts_ms
          ),
        ));
      }
    }
    let in_win = chk.manual_window_start_ms > 0
      && ts_ms < chk.manual_window_start_ms.saturating_add(MANUAL_WINDOW_MS);
    if in_win && chk.manual_refresh_cnt >= MANUAL_HOURLY_QUOTA {
      return Err(MailSqlErr::new(
        "54000",
        "per-domain hourly manual DNS refresh quota exceeded",
      ));
    }
    if tenant_used >= TENANT_MANUAL_HOURLY_QUOTA {
      return Err(MailSqlErr::new(
        "54000",
        "per-tenant hourly manual DNS refresh quota exceeded",
      ));
    }

    if chk.ownership_ok {
      self
        .claim_global_domain(&mut guard, tid, dom.domain_id, &dom.domain_norm)
        .await?;
    }

    let old_next_check_ms = chk.next_check_ms;
    if in_win {
      chk.manual_refresh_cnt = chk.manual_refresh_cnt.saturating_add(1);
    } else {
      chk.manual_window_start_ms = ts_ms;
      chk.manual_refresh_cnt = 1;
    }
    chk.last_manual_refresh_ms = ts_ms;
    chk.last_trigger_kind = TRIGGER_KIND_MANUAL;
    chk.lease_owner = 0;
    chk.lease_until_ms = 0;
    if chk.recv_verify_state == VERIFY_EXPIRED {
      chk.recv_verify_state = VERIFY_PENDING;
      chk.pending_since_ms = ts_ms;
    }
    if chk.send_verify_state == VERIFY_EXPIRED {
      chk.send_verify_state = VERIFY_PENDING;
      chk.pending_since_ms = ts_ms;
    }

    let need_recv = matches!(dom.bind_mode, BIND_MODE_RECV_ONLY | BIND_MODE_BOTH);
    let need_send = matches!(dom.bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH);
    let recv_ok = need_recv && chk.ownership_ok && chk.mx_ok;
    let send_ok = need_send && chk.ownership_ok && chk.spf_ok && chk.dmarc_ok && chk.dkim_s1_ok;

    if need_recv && recv_ok {
      chk.recv_verify_state = VERIFY_VERIFIED;
      chk.recv_gate_ok = true;
      chk.recv_fail_cnt = 0;
    } else if !need_recv {
      chk.recv_gate_ok = false;
    }
    if need_send && send_ok {
      chk.send_verify_state = VERIFY_VERIFIED;
      chk.send_gate_ok = true;
      chk.send_fail_cnt = 0;
    } else if !need_send {
      chk.send_gate_ok = false;
    }

    let all_ready = (!need_recv || recv_ok) && (!need_send || send_ok);
    // Schedule an immediate queue entry (`<= now_ms`) so the background DNS verifier claims
    // and executes external probes right away instead of deferring inside the SQL txn.
    chk.next_check_ms = ts_ms.max(1);
    if all_ready {
      chk.followup_remaining = 0;
      chk.last_err_detail.clear();
    } else {
      chk.followup_remaining = FOLLOWUP_STEPS;
      let mut missing = Vec::new();
      if !chk.ownership_ok {
        missing.push("ownership_txt");
      }
      if need_recv && !chk.mx_ok {
        missing.push("mx");
      }
      if need_send {
        if !chk.spf_ok {
          missing.push("spf");
        }
        if !chk.dkim_s1_ok {
          missing.push("dkim_s1");
        }
        if !chk.dmarc_ok {
          missing.push("dmarc");
        }
      }
      chk.last_err_detail = format!("pending DNS records: {}", missing.join(", "));
    }

    let handle = Handle::from_i64(dom.domain_id as i64);
    let chk_enc = chk
      .encode(chk_schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    chk_tbl
      .put_sql(
        &mut guard,
        &shard,
        RowBytes::new(handle.as_slice(), &chk_enc),
        PutMode::Upsert,
      )
      .await
      .map_err(map_rel)?;
    sync_verify_queue_in_txn(
      &self.rel_catalog,
      &mut guard,
      tid.get(),
      dom.domain_id,
      old_next_check_ms,
      chk.next_check_ms,
    )
    .await
    .map_err(map_rel)?;

    let base_domain = self
      .load_cname_base_domain(&mut guard, tid, dom.cname_base_id)
      .await?;
    let dns_json = format_required_dns_records_json(&DnsChecklistInput {
      domain_id: dom.domain_id,
      domain_norm: &dom.domain_norm,
      bind_mode: dom.bind_mode,
      base_domain: &base_domain,
      verify_token: &dom.verify_token,
      ownership_ok: chk.ownership_ok,
      mx_ok: chk.mx_ok,
      spf_ok: chk.spf_ok,
      dmarc_ok: chk.dmarc_ok,
      dkim_s1_ok: chk.dkim_s1_ok,
      dkim_s2_ok: chk.dkim_s2_ok,
      err_detail: &chk.last_err_detail,
    });
    let rem = MANUAL_HOURLY_QUOTA.saturating_sub(chk.manual_refresh_cnt);
    let mut out = JsonObjWriter::new();
    out
      .field_num("domain_id", dom.domain_id)
      .field_str("domain", &dom.domain_norm)
      .field_num("recv_verify_state", chk.recv_verify_state)
      .field_bool("recv_gate_ok", chk.recv_gate_ok)
      .field_num("send_verify_state", chk.send_verify_state)
      .field_bool("send_gate_ok", chk.send_gate_ok)
      .field_num("manual_refresh_remaining", rem)
      .field_num("followup_remaining", chk.followup_remaining)
      .field_num("next_check_ms", chk.next_check_ms)
      .field_str("last_err_detail", &chk.last_err_detail)
      .field_raw("required_dns_records", &dns_json);
    Ok(out.finish())
  }

  pub(crate) async fn set_domain_mode(
    &self,
    raw_domain: &str,
    mode_arg: BindModeArg,
  ) -> MailResult<String> {
    let mut guard = self.open_admin_txn().await?;
    let domain_norm = normalize_domain(raw_domain)?;
    let bind_mode = parse_bind_mode(&mode_arg)?;
    let tid = self.auth.tenant_id;
    let ts_ms = now_ms();

    let Some(mut dom) = self
      .resolve_domain_by_name(&mut guard, tid, &domain_norm)
      .await?
    else {
      return Err(MailSqlErr::new(
        "22023",
        format!("mail domain \"{domain_norm}\" not found"),
      ));
    };

    let chk = self
      .apply_bind_mode_transition(
        &mut guard,
        tid,
        &mut dom,
        BindModeTransitionArg {
          bind_mode,
          quota_group_override: None,
          ts_ms,
        },
      )
      .await?;

    let base_domain = self
      .load_cname_base_domain(&mut guard, tid, dom.cname_base_id)
      .await?;
    let dns_json = format_required_dns_records_json(&DnsChecklistInput {
      domain_id: dom.domain_id,
      domain_norm: &dom.domain_norm,
      bind_mode: dom.bind_mode,
      base_domain: &base_domain,
      verify_token: &dom.verify_token,
      ownership_ok: chk.ownership_ok,
      mx_ok: chk.mx_ok,
      spf_ok: chk.spf_ok,
      dmarc_ok: chk.dmarc_ok,
      dkim_s1_ok: chk.dkim_s1_ok,
      dkim_s2_ok: chk.dkim_s2_ok,
      err_detail: &chk.last_err_detail,
    });
    let mut out = JsonObjWriter::new();
    out
      .field_num("domain_id", dom.domain_id)
      .field_str("domain", &dom.domain_norm)
      .field_num("bind_mode", dom.bind_mode)
      .field_bool("recv_gate_ok", chk.recv_gate_ok)
      .field_bool("send_gate_ok", chk.send_gate_ok)
      .field_raw("required_dns_records", &dns_json);
    Ok(out.finish())
  }
}

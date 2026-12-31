//! `MailVerifyCols` static-schema slot resolution split from `mail_rel`.

use anydb_spi_rel::{RelCatalog, TableSchema};
use anydb_spi_tenant::sys_table_id;

use super::{
  MailCnameBaseCols, MailDkimKeyCols, MailDomainCheckCols, MailDomainCols, MailHostHealthCols,
  MailHostIpCols, MailVerifyCols, MailVerifyQueueCols,
};
use crate::error::{Error, Result};

fn require_schema<C: RelCatalog>(
  catalog: &C,
  table_id: anydb_spi_type::TableId,
) -> Result<&'static TableSchema> {
  catalog
    .static_schema(table_id)
    .ok_or(Error::Config("missing mail static schema in RelCatalog"))
}

impl MailVerifyCols {
  /// Resolves and caches all required mail column IDs from `catalog` at startup.
  pub fn from_catalog<C: RelCatalog>(catalog: &C) -> Result<Self> {
    let dom = require_schema(catalog, sys_table_id::MAIL_DOMAIN)?;
    let cb = require_schema(catalog, sys_table_id::MAIL_CNAME_BASE)?;
    let dkim = require_schema(catalog, sys_table_id::MAIL_DKIM_KEY)?;
    let chk = require_schema(catalog, sys_table_id::MAIL_DOMAIN_CHECK)?;
    let hip = require_schema(catalog, sys_table_id::MAIL_HOST_IP)?;
    let hh = require_schema(catalog, sys_table_id::MAIL_HOST_HEALTH)?;

    Ok(Self {
      domain: MailDomainCols {
        domain_id: dom.find_col("domain_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        tenant_id: dom.find_col("tenant_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        domain_norm: dom.find_col("domain_norm").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        cname_base_id: dom.find_col("cname_base_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        verify_token: dom.find_col("verify_token").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        bind_mode: dom.find_col("bind_mode").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
      },
      cname_base: MailCnameBaseCols {
        base_id: cb.find_col("base_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        tenant_id: cb.find_col("tenant_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        base_domain_norm: cb.find_col("base_domain_norm").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        scope: cb.find_col("scope").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        is_root_ptr_base: cb.find_col("is_root_ptr_base").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        ns_verified: cb.find_col("ns_verified").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
      },
      dkim_key: MailDkimKeyCols {
        domain_id: dkim.find_col("domain_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        slot: dkim.find_col("slot").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        generation: dkim.find_col("generation").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        state: dkim.find_col("state").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        enc_key_ver: dkim.find_col("enc_key_ver").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        enc_secret: dkim.find_col("enc_secret").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
      },
      domain_check: MailDomainCheckCols {
        domain_id: chk.find_col("domain_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        tenant_id: chk.find_col("tenant_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        recv_verify_state: chk.find_col("recv_verify_state").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        recv_gate_ok: chk.find_col("recv_gate_ok").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        recv_fail_cnt: chk.find_col("recv_fail_cnt").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        recv_grace_until_ms: chk.find_col("recv_grace_until_ms").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        send_verify_state: chk.find_col("send_verify_state").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        send_gate_ok: chk.find_col("send_gate_ok").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        send_fail_cnt: chk.find_col("send_fail_cnt").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        send_grace_until_ms: chk.find_col("send_grace_until_ms").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        ownership_ok: chk.find_col("ownership_ok").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        dkim_s1_ok: chk.find_col("dkim_s1_ok").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        dkim_s2_ok: chk.find_col("dkim_s2_ok").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        rp_ok: chk.find_col("rp_ok").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        spf_ok: chk.find_col("spf_ok").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        dmarc_ok: chk.find_col("dmarc_ok").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        mx_ok: chk.find_col("mx_ok").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        spf_lookup_cnt: chk.find_col("spf_lookup_cnt").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        next_check_ms: chk.find_col("next_check_ms").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        last_check_code: chk.find_col("last_check_code").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        last_check_ms: chk.find_col("last_check_ms").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        manual_window_start_ms: chk.find_col("manual_window_start_ms").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        manual_refresh_cnt: chk.find_col("manual_refresh_cnt").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        last_manual_refresh_ms: chk.find_col("last_manual_refresh_ms").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        followup_remaining: chk.find_col("followup_remaining").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        pending_since_ms: chk.find_col("pending_since_ms").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        last_trigger_kind: chk.find_col("last_trigger_kind").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        last_err_detail: chk.find_col("last_err_detail").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        lease_owner: chk.find_col("lease_owner").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        lease_until_ms: chk.find_col("lease_until_ms").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
      },
      host_ip: MailHostIpCols {
        host_id: hip.find_col("host_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        host_name: hip.find_col("host_name").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        v6_prefix: hip.find_col("v6_prefix").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
      },
      host_health: MailHostHealthCols {
        host_id: hh.find_col("host_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        tenant_id: hh.find_col("tenant_id").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        health_state: hh.find_col("health_state").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        v6_egress_ok: hh.find_col("v6_egress_ok").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        v6_ptr_ready: hh.find_col("v6_ptr_ready").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        last_heartbeat_ms: hh.find_col("last_heartbeat_ms").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        last_self_check_ms: hh.find_col("last_self_check_ms").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
        last_ptr_check_ms: hh.find_col("last_ptr_check_ms").ok_or(Error::Config(
          "missing expected mail column in static schema",
        ))?,
      },
      queue: catalog
        .static_schema(sys_table_id::MAIL_VERIFY_QUEUE)
        .map(MailVerifyQueueCols::from_schema)
        .transpose()?,
    })
  }
}

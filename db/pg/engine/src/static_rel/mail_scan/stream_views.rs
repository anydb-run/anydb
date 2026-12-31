//! Streaming cursor states for the row-per-record `mail.*` control-plane views.

use anydb_base::OwnedDatum;
use anydb_exec::{DataRow, Result as ExecResult};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{Handle, RelCatalog, ShardKey, TableSchema};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::TenantId;
use anydb_store::{KvRelEngine, KvRelTable, SqlTxn};
use ihash::HashMap;

use super::{
  super::{
    mail_schema::{MailDomainCheckRow, MailDomainRow, MailRouteRuleRow, get_by_handle},
    mail_views::{
      DnsChecklistInput, MAIL_ACCOUNT_VIEW_ID, MAIL_DOMAIN_VIEW_ID, MAIL_FORWARD_DEST_VIEW_ID,
      MAIL_QUOTA_GROUP_VIEW_ID, MAIL_QUOTA_USAGE_TODAY_VIEW_ID, MAIL_ROUTE_VIEW_ID,
      MAIL_TRAFFIC_DAILY_VIEW_ID, MAIL_TRAFFIC_HOURLY_VIEW_ID, MANUAL_COOLDOWN_MS,
      MANUAL_HOURLY_QUOTA, MANUAL_WINDOW_MS, format_required_dns_records_json, jsonb_from_str,
    },
  },
  DomainNameCache, MAIL_STREAM_BATCH, load_cname_base_map, mail_scan_err,
  quota_traffic::{QuotaUsageState, TrafficState, new_quota_usage, new_traffic},
  row_views::{
    AccountsState, ForwardDestState, QuotaGroupsState, build_accounts, build_forward_dest,
    build_quota_groups,
  },
};

/// Paged cursor state shared by every non-delivery-log `mail.*` view.
pub(super) enum StreamState {
  Domains(Box<DomainsState>),
  Routes(Box<RoutesState>),
  ForwardDest(Box<ForwardDestState>),
  QuotaGroups(Box<QuotaGroupsState>),
  Accounts(Box<AccountsState>),
  QuotaUsage(Box<QuotaUsageState>),
  Traffic(Box<TrafficState>),
}

impl StreamState {
  pub(super) fn reset(&mut self) {
    match self {
      Self::Domains(state) => state.reset(),
      Self::Routes(state) => state.reset(),
      Self::ForwardDest(state) => state.reset(),
      Self::QuotaGroups(state) => state.reset(),
      Self::Accounts(state) => state.reset(),
      Self::QuotaUsage(state) => state.reset(),
      Self::Traffic(state) => state.reset(),
    }
  }

  pub(super) async fn pull_page<B: KvStore + Clone + 'static>(
    &mut self,
    rel: &KvRelEngine<B>,
    txn: &mut SqlTxn<B>,
  ) -> ExecResult<Option<Vec<DataRow>>> {
    match self {
      Self::Domains(state) => state.pull_page(rel, txn).await,
      Self::Routes(state) => state.pull_page(rel, txn).await,
      Self::ForwardDest(state) => state.pull_page(rel, txn).await,
      Self::QuotaGroups(state) => state.pull_page(rel, txn).await,
      Self::Accounts(state) => state.pull_page(rel, txn).await,
      Self::QuotaUsage(state) => state.pull_page(rel, txn).await,
      Self::Traffic(state) => state.pull_page(rel, txn).await,
    }
  }
}

pub(super) fn build_stream_state<B: KvStore + Clone>(
  rel: &KvRelEngine<B>,
  view_id: u32,
  tenant_id: TenantId,
  now_ms: u64,
) -> ExecResult<Option<StreamState>> {
  let state = match view_id {
    MAIL_DOMAIN_VIEW_ID => build_domains(rel, tenant_id, now_ms)?
      .map(Box::new)
      .map(StreamState::Domains),
    MAIL_ROUTE_VIEW_ID => build_routes(rel, tenant_id)?
      .map(Box::new)
      .map(StreamState::Routes),
    MAIL_FORWARD_DEST_VIEW_ID => build_forward_dest(rel, tenant_id, now_ms)?
      .map(Box::new)
      .map(StreamState::ForwardDest),
    MAIL_QUOTA_GROUP_VIEW_ID => build_quota_groups(rel, tenant_id)?
      .map(Box::new)
      .map(StreamState::QuotaGroups),
    MAIL_ACCOUNT_VIEW_ID => build_accounts(rel, tenant_id)?
      .map(Box::new)
      .map(StreamState::Accounts),
    MAIL_QUOTA_USAGE_TODAY_VIEW_ID => Some(StreamState::QuotaUsage(Box::new(new_quota_usage(
      tenant_id, now_ms,
    )))),
    MAIL_TRAFFIC_HOURLY_VIEW_ID => {
      Some(StreamState::Traffic(Box::new(new_traffic(tenant_id, true))))
    }
    MAIL_TRAFFIC_DAILY_VIEW_ID => Some(StreamState::Traffic(Box::new(new_traffic(
      tenant_id, false,
    )))),
    _ => None,
  };
  Ok(state)
}

pub(super) struct DomainsState {
  dom_schema: &'static TableSchema,
  chk_schema: &'static TableSchema,
  dom_tbl: KvRelTable,
  chk_tbl: KvRelTable,
  shard: ShardKey,
  tenant_id: TenantId,
  now_ms: u64,
  base_map: HashMap<u64, String>,
  prepared: bool,
  start: Vec<u8>,
  exhausted: bool,
}

fn build_domains<B: KvStore + Clone>(
  rel: &KvRelEngine<B>,
  tenant_id: TenantId,
  now_ms: u64,
) -> ExecResult<Option<DomainsState>> {
  let (Some(dom_schema), Some(chk_schema)) = (
    rel.static_schema(sys_table_id::MAIL_DOMAIN),
    rel.static_schema(sys_table_id::MAIL_DOMAIN_CHECK),
  ) else {
    return Ok(None);
  };
  let dom_tbl = rel
    .table_handle(sys_table_id::MAIL_DOMAIN)
    .map_err(mail_scan_err)?;
  let chk_tbl = rel
    .table_handle(sys_table_id::MAIL_DOMAIN_CHECK)
    .map_err(mail_scan_err)?;
  Ok(Some(DomainsState {
    dom_schema,
    chk_schema,
    dom_tbl,
    chk_tbl,
    shard: ShardKey::from_u64(tenant_id.get()),
    tenant_id,
    now_ms,
    base_map: HashMap::default(),
    prepared: false,
    start: Vec::new(),
    exhausted: false,
  }))
}

impl DomainsState {
  fn reset(&mut self) {
    self.base_map.clear();
    self.prepared = false;
    self.start.clear();
    self.exhausted = false;
  }

  async fn pull_page<B: KvStore + Clone>(
    &mut self,
    rel: &KvRelEngine<B>,
    txn: &mut SqlTxn<B>,
  ) -> ExecResult<Option<Vec<DataRow>>> {
    if self.exhausted {
      return Ok(None);
    }
    if !self.prepared {
      self.base_map = load_cname_base_map(rel, txn, self.tenant_id).await?;
      self.prepared = true;
    }
    let raw_li = self
      .dom_tbl
      .scan_sql(txn, &self.shard, &mut self.start, MAIL_STREAM_BATCH)
      .await
      .map_err(mail_scan_err)?;
    if self.start.is_empty() {
      self.exhausted = true;
    }
    if raw_li.is_empty() {
      return Ok(None);
    }
    let mut out = Vec::with_capacity(raw_li.len());
    for (handle, val) in raw_li {
      let dom = MailDomainRow::decode(self.dom_schema, &self.shard, &handle, &val)
        .map_err(mail_scan_err)?;
      let chk = self.load_check(txn, dom.domain_id).await?;
      out.push(domain_row(dom, chk, &self.base_map, self.now_ms)?);
    }
    Ok(Some(out))
  }

  async fn load_check<B: KvStore>(
    &self,
    txn: &mut SqlTxn<B>,
    domain_id: u64,
  ) -> ExecResult<MailDomainCheckRow> {
    let handle = Handle::from_i64(domain_id as i64);
    match get_by_handle(&self.chk_tbl, txn, &self.shard, &handle)
      .await
      .map_err(mail_scan_err)?
    {
      Some(val) => MailDomainCheckRow::decode(self.chk_schema, &self.shard, &handle, &val)
        .map_err(mail_scan_err),
      None => Ok(MailDomainCheckRow::default()),
    }
  }
}

fn domain_row(
  dom: MailDomainRow,
  chk: MailDomainCheckRow,
  base_map: &HashMap<u64, String>,
  now_ms: u64,
) -> ExecResult<DataRow> {
  let base_domain = base_map
    .get(&dom.cname_base_id)
    .map(String::as_str)
    .unwrap_or("anydb.run");
  let in_win = chk.manual_window_start_ms > 0
    && now_ms < chk.manual_window_start_ms.saturating_add(MANUAL_WINDOW_MS);
  let used_in_win = if in_win { chk.manual_refresh_cnt } else { 0 };
  let manual_remaining = i32::from(MANUAL_HOURLY_QUOTA.saturating_sub(used_in_win));
  let cd_end = chk
    .last_manual_refresh_ms
    .saturating_add(MANUAL_COOLDOWN_MS);
  let win_end = if in_win && chk.manual_refresh_cnt >= MANUAL_HOURLY_QUOTA {
    chk.manual_window_start_ms.saturating_add(MANUAL_WINDOW_MS)
  } else {
    0
  };
  let next_manual_raw = cd_end.max(win_end);
  let next_manual_refresh_ms = if chk.last_manual_refresh_ms > 0 && next_manual_raw > now_ms {
    next_manual_raw as i64
  } else {
    0
  };
  let json = format_required_dns_records_json(&DnsChecklistInput {
    domain_id: dom.domain_id,
    domain_norm: &dom.domain_norm,
    bind_mode: dom.bind_mode,
    base_domain,
    verify_token: &dom.verify_token,
    ownership_ok: chk.ownership_ok,
    mx_ok: chk.mx_ok,
    spf_ok: chk.spf_ok,
    dmarc_ok: chk.dmarc_ok,
    dkim_s1_ok: chk.dkim_s1_ok,
    dkim_s2_ok: chk.dkim_s2_ok,
    err_detail: &chk.last_err_detail,
  });
  let doc = jsonb_from_str(&json).map_err(mail_scan_err)?;
  Ok(vec![
    OwnedDatum::Int8(dom.domain_id as i64),
    OwnedDatum::Int8(dom.tenant_id as i64),
    OwnedDatum::Text(dom.domain_norm.into()),
    OwnedDatum::Int2(i16::from(dom.bind_mode)),
    OwnedDatum::Int2(i16::from(dom.dns_manage_mode)),
    OwnedDatum::Int8(dom.quota_group_id as i64),
    OwnedDatum::Int8(dom.default_forward_base_id as i64),
    OwnedDatum::Int2(i16::from(chk.recv_verify_state)),
    OwnedDatum::Bool(chk.recv_gate_ok),
    OwnedDatum::Int2(i16::from(chk.send_verify_state)),
    OwnedDatum::Bool(chk.send_gate_ok),
    OwnedDatum::Bool(chk.ownership_ok),
    OwnedDatum::Bool(chk.mx_ok),
    OwnedDatum::Bool(chk.spf_ok),
    OwnedDatum::Bool(chk.dmarc_ok),
    OwnedDatum::Bool(chk.dkim_s1_ok),
    OwnedDatum::Bool(chk.dkim_s2_ok),
    OwnedDatum::Bool(chk.rp_ok),
    OwnedDatum::Int2(i16::from(chk.last_trigger_kind)),
    OwnedDatum::Int8(chk.next_check_ms as i64),
    OwnedDatum::Int8(chk.last_check_ms as i64),
    OwnedDatum::Text(chk.last_err_detail.into()),
    OwnedDatum::Int4(manual_remaining),
    OwnedDatum::Int8(next_manual_refresh_ms),
    OwnedDatum::Int2(i16::from(chk.followup_remaining)),
    OwnedDatum::Jsonb(doc),
  ])
}

pub(super) struct RoutesState {
  rule_schema: &'static TableSchema,
  rule_tbl: KvRelTable,
  domains: DomainNameCache,
  shard: ShardKey,
  start: Vec<u8>,
  exhausted: bool,
}

fn build_routes<B: KvStore + Clone>(
  rel: &KvRelEngine<B>,
  tenant_id: TenantId,
) -> ExecResult<Option<RoutesState>> {
  let Some(rule_schema) = rel.static_schema(sys_table_id::MAIL_ROUTE_RULE) else {
    return Ok(None);
  };
  let rule_tbl = rel
    .table_handle(sys_table_id::MAIL_ROUTE_RULE)
    .map_err(mail_scan_err)?;
  let shard = ShardKey::from_u64(tenant_id.get());
  let domains = DomainNameCache::new(rel, shard.clone())?;
  Ok(Some(RoutesState {
    rule_schema,
    rule_tbl,
    domains,
    shard,
    start: Vec::new(),
    exhausted: false,
  }))
}

impl RoutesState {
  fn reset(&mut self) {
    self.domains.clear();
    self.start.clear();
    self.exhausted = false;
  }

  async fn pull_page<B: KvStore + Clone>(
    &mut self,
    _rel: &KvRelEngine<B>,
    txn: &mut SqlTxn<B>,
  ) -> ExecResult<Option<Vec<DataRow>>> {
    if self.exhausted {
      return Ok(None);
    }
    let raw_li = self
      .rule_tbl
      .scan_sql(txn, &self.shard, &mut self.start, MAIL_STREAM_BATCH)
      .await
      .map_err(mail_scan_err)?;
    if self.start.is_empty() {
      self.exhausted = true;
    }
    if raw_li.is_empty() {
      return Ok(None);
    }
    let mut out = Vec::with_capacity(raw_li.len());
    for (handle, val) in raw_li {
      let rule = MailRouteRuleRow::decode(self.rule_schema, &self.shard, &handle, &val)
        .map_err(mail_scan_err)?;
      let dom_name = self.domains.get(txn, rule.domain_id).await?;
      out.push(route_row(rule, &dom_name));
    }
    Ok(Some(out))
  }
}

fn route_row(rule: MailRouteRuleRow, dom_name: &str) -> DataRow {
  vec![
    OwnedDatum::Int8(rule.rule_id as i64),
    OwnedDatum::Int8(rule.tenant_id as i64),
    OwnedDatum::Int8(rule.domain_id as i64),
    OwnedDatum::Text(dom_name.to_owned().into()),
    OwnedDatum::Int4(rule.priority as i32),
    OwnedDatum::Int2(i16::from(rule.match_kind)),
    OwnedDatum::Text(rule.match_pattern.into()),
    OwnedDatum::Int2(i16::from(rule.action)),
    OwnedDatum::Text(rule.action_target.into()),
    OwnedDatum::Bool(rule.stop_on_match),
    OwnedDatum::Bool(rule.enabled),
  ]
}

//! Streaming cursor states for forward destinations, quota groups, and accounts.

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
    mail_schema::{
      MailAccountRow, MailForwardDestRow, MailOutboxViewRow, MailQuotaGroupRow, MailRouteRuleRow,
      decode_quota_member, get_by_handle, scan_all_in_shard,
    },
    mail_views::{
      ACTION_FORWARD, FWD_MAX_RESEND_PER_WINDOW, FWD_RESEND_COOLDOWN_MS, FWD_RESEND_WINDOW_MS,
    },
  },
  DomainNameCache, MAIL_STREAM_BATCH, mail_scan_err, normalize_action_target,
};

pub(super) struct ForwardDestState {
  dest_schema: &'static TableSchema,
  dest_tbl: KvRelTable,
  ob: Option<(&'static TableSchema, KvRelTable)>,
  shard: ShardKey,
  now_ms: u64,
  rule_counts: HashMap<String, i32>,
  prepared: bool,
  outbox_cache: HashMap<u64, Option<u8>>,
  start: Vec<u8>,
  exhausted: bool,
}

pub(super) fn build_forward_dest<B: KvStore + Clone>(
  rel: &KvRelEngine<B>,
  tenant_id: TenantId,
  now_ms: u64,
) -> ExecResult<Option<ForwardDestState>> {
  let Some(dest_schema) = rel.static_schema(sys_table_id::MAIL_FORWARD_DEST) else {
    return Ok(None);
  };
  let dest_tbl = rel
    .table_handle(sys_table_id::MAIL_FORWARD_DEST)
    .map_err(mail_scan_err)?;
  let ob = match rel.static_schema(sys_table_id::MAIL_OUTBOX) {
    Some(schema) => Some((
      schema,
      rel
        .table_handle(sys_table_id::MAIL_OUTBOX)
        .map_err(mail_scan_err)?,
    )),
    None => None,
  };
  Ok(Some(ForwardDestState {
    dest_schema,
    dest_tbl,
    ob,
    shard: ShardKey::from_u64(tenant_id.get()),
    now_ms,
    rule_counts: HashMap::default(),
    prepared: false,
    outbox_cache: HashMap::default(),
    start: Vec::new(),
    exhausted: false,
  }))
}

impl ForwardDestState {
  pub(super) fn reset(&mut self) {
    self.rule_counts.clear();
    self.outbox_cache.clear();
    self.prepared = false;
    self.start.clear();
    self.exhausted = false;
  }

  pub(super) async fn pull_page<B: KvStore + Clone>(
    &mut self,
    rel: &KvRelEngine<B>,
    txn: &mut SqlTxn<B>,
  ) -> ExecResult<Option<Vec<DataRow>>> {
    if self.exhausted {
      return Ok(None);
    }
    if !self.prepared {
      self.prepare_rules(rel, txn).await?;
      self.prepared = true;
    }
    let raw_li = self
      .dest_tbl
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
      let dest = MailForwardDestRow::decode(self.dest_schema, &self.shard, &handle, &val)
        .map_err(mail_scan_err)?;
      let dest_key = dest.dest_norm.to_ascii_lowercase();
      let ref_cnt = self.rule_counts.get(&dest_key).copied().unwrap_or(0);
      let delivery_status = self.delivery_status(txn, dest.verify_outbox_id).await?;
      out.push(forward_dest_row(
        dest,
        ref_cnt,
        delivery_status,
        self.now_ms,
      ));
    }
    Ok(Some(out))
  }

  async fn prepare_rules<B: KvStore + Clone>(
    &mut self,
    rel: &KvRelEngine<B>,
    txn: &mut SqlTxn<B>,
  ) -> ExecResult<()> {
    let Some(rule_schema) = rel.static_schema(sys_table_id::MAIL_ROUTE_RULE) else {
      return Ok(());
    };
    let rule_tbl = rel
      .table_handle(sys_table_id::MAIL_ROUTE_RULE)
      .map_err(mail_scan_err)?;
    for (handle, val) in scan_all_in_shard(&rule_tbl, txn, &self.shard, false)
      .await
      .map_err(mail_scan_err)?
    {
      let rule =
        MailRouteRuleRow::decode(rule_schema, &self.shard, &handle, &val).map_err(mail_scan_err)?;
      if rule.enabled && rule.action == ACTION_FORWARD {
        let key = normalize_action_target(&rule.action_target);
        *self.rule_counts.entry(key).or_insert(0) += 1;
      }
    }
    Ok(())
  }

  // Point lookup the outbox row only for destinations with a verification outbox id.
  async fn delivery_status<B: KvStore>(
    &mut self,
    txn: &mut SqlTxn<B>,
    outbox_id: u64,
  ) -> ExecResult<OwnedDatum> {
    if outbox_id == 0 {
      return Ok(OwnedDatum::Null);
    }
    if let Some(cached) = self.outbox_cache.get(&outbox_id) {
      return Ok(cached.map_or(OwnedDatum::Null, |st| OwnedDatum::Int2(i16::from(st))));
    }
    let mut state = None;
    if let Some((schema, tbl)) = &self.ob {
      let handle = Handle::from_i64(outbox_id as i64);
      if let Some(val) = get_by_handle(tbl, txn, &self.shard, &handle)
        .await
        .map_err(mail_scan_err)?
      {
        state = Some(
          MailOutboxViewRow::decode(schema, &self.shard, &handle, &val)
            .map_err(mail_scan_err)?
            .state,
        );
      }
    }
    self.outbox_cache.insert(outbox_id, state);
    Ok(state.map_or(OwnedDatum::Null, |st| OwnedDatum::Int2(i16::from(st))))
  }
}

fn forward_dest_row(
  dest: MailForwardDestRow,
  ref_cnt: i32,
  delivery_status: OwnedDatum,
  now_ms: u64,
) -> DataRow {
  let in_win = dest.resend_cnt > 0
    && now_ms
      < dest
        .resend_window_start_ms
        .saturating_add(FWD_RESEND_WINDOW_MS);
  let used = if in_win { dest.resend_cnt } else { 0 };
  let resend_remaining =
    i32::try_from(FWD_MAX_RESEND_PER_WINDOW.saturating_sub(used)).unwrap_or(i32::MAX);
  let cd_end = dest.last_sent_ms.saturating_add(FWD_RESEND_COOLDOWN_MS);
  let win_end = if in_win && dest.resend_cnt >= FWD_MAX_RESEND_PER_WINDOW {
    dest
      .resend_window_start_ms
      .saturating_add(FWD_RESEND_WINDOW_MS)
  } else {
    0
  };
  let next_raw = cd_end.max(win_end);
  let next_resend_ms = if dest.last_sent_ms > 0 && next_raw > now_ms {
    next_raw as i64
  } else {
    0
  };
  vec![
    OwnedDatum::Int8(dest.dest_id as i64),
    OwnedDatum::Int8(dest.tenant_id as i64),
    OwnedDatum::Text(dest.dest_norm.into()),
    OwnedDatum::Int2(i16::from(dest.verify_state)),
    OwnedDatum::Int8(dest.token_expires_ms as i64),
    OwnedDatum::Int4(resend_remaining),
    OwnedDatum::Int8(next_resend_ms),
    delivery_status,
    OwnedDatum::Int4(ref_cnt),
    OwnedDatum::Int2(i16::from(dest.revoked_reason)),
    OwnedDatum::Int8(dest.verified_ms as i64),
    OwnedDatum::Bool(dest.admin_bypass),
    OwnedDatum::Int8(dest.updated_ms as i64),
  ]
}

pub(super) struct QuotaGroupsState {
  grp_schema: &'static TableSchema,
  grp_tbl: KvRelTable,
  mem: Option<(&'static TableSchema, KvRelTable)>,
  shard: ShardKey,
  member_counts: HashMap<u64, i32>,
  prepared: bool,
  start: Vec<u8>,
  exhausted: bool,
}

pub(super) fn build_quota_groups<B: KvStore + Clone>(
  rel: &KvRelEngine<B>,
  tenant_id: TenantId,
) -> ExecResult<Option<QuotaGroupsState>> {
  let Some(grp_schema) = rel.static_schema(sys_table_id::MAIL_QUOTA_GROUP) else {
    return Ok(None);
  };
  let grp_tbl = rel
    .table_handle(sys_table_id::MAIL_QUOTA_GROUP)
    .map_err(mail_scan_err)?;
  let mem = match rel.static_schema(sys_table_id::MAIL_QUOTA_GROUP_MEMBER) {
    Some(schema) => Some((
      schema,
      rel
        .table_handle(sys_table_id::MAIL_QUOTA_GROUP_MEMBER)
        .map_err(mail_scan_err)?,
    )),
    None => None,
  };
  Ok(Some(QuotaGroupsState {
    grp_schema,
    grp_tbl,
    mem,
    shard: ShardKey::from_u64(tenant_id.get()),
    member_counts: HashMap::default(),
    prepared: false,
    start: Vec::new(),
    exhausted: false,
  }))
}

impl QuotaGroupsState {
  pub(super) fn reset(&mut self) {
    self.member_counts.clear();
    self.prepared = false;
    self.start.clear();
    self.exhausted = false;
  }

  pub(super) async fn pull_page<B: KvStore + Clone>(
    &mut self,
    _rel: &KvRelEngine<B>,
    txn: &mut SqlTxn<B>,
  ) -> ExecResult<Option<Vec<DataRow>>> {
    if self.exhausted {
      return Ok(None);
    }
    if !self.prepared {
      if let Some((schema, tbl)) = &self.mem {
        for (handle, val) in scan_all_in_shard(tbl, txn, &self.shard, false)
          .await
          .map_err(mail_scan_err)?
        {
          let (_, _, gid) =
            decode_quota_member(schema, &self.shard, &handle, &val).map_err(mail_scan_err)?;
          *self.member_counts.entry(gid).or_insert(0) += 1;
        }
      }
      self.prepared = true;
    }
    let raw_li = self
      .grp_tbl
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
      let grp = MailQuotaGroupRow::decode(self.grp_schema, &self.shard, &handle, &val)
        .map_err(mail_scan_err)?;
      let cnt = self.member_counts.get(&grp.group_id).copied().unwrap_or(0);
      out.push(quota_group_row(grp, cnt));
    }
    Ok(Some(out))
  }
}

fn quota_group_row(grp: MailQuotaGroupRow, cnt: i32) -> DataRow {
  vec![
    OwnedDatum::Int8(grp.group_id as i64),
    OwnedDatum::Int8(grp.tenant_id as i64),
    OwnedDatum::Text(grp.group_name.into()),
    OwnedDatum::Int4(grp.daily_send_limit as i32),
    OwnedDatum::Int8(grp.daily_send_byte_limit as i64),
    OwnedDatum::Int4(grp.daily_forward_limit as i32),
    OwnedDatum::Int4(grp.burst_per_min as i32),
    OwnedDatum::Int2(grp.reset_tz_offset_min),
    OwnedDatum::Bool(grp.enabled),
    OwnedDatum::Int4(cnt),
    OwnedDatum::Int8(grp.created_ms as i64),
    OwnedDatum::Int8(grp.updated_ms as i64),
  ]
}

pub(super) struct AccountsState {
  acct_schema: &'static TableSchema,
  acct_tbl: KvRelTable,
  domains: DomainNameCache,
  shard: ShardKey,
  start: Vec<u8>,
  exhausted: bool,
}

pub(super) fn build_accounts<B: KvStore + Clone>(
  rel: &KvRelEngine<B>,
  tenant_id: TenantId,
) -> ExecResult<Option<AccountsState>> {
  let Some(acct_schema) = rel.static_schema(sys_table_id::MAIL_ACCOUNT) else {
    return Ok(None);
  };
  let acct_tbl = rel
    .table_handle(sys_table_id::MAIL_ACCOUNT)
    .map_err(mail_scan_err)?;
  let shard = ShardKey::from_u64(tenant_id.get());
  let domains = DomainNameCache::new(rel, shard.clone())?;
  Ok(Some(AccountsState {
    acct_schema,
    acct_tbl,
    domains,
    shard,
    start: Vec::new(),
    exhausted: false,
  }))
}

impl AccountsState {
  pub(super) fn reset(&mut self) {
    self.domains.clear();
    self.start.clear();
    self.exhausted = false;
  }

  pub(super) async fn pull_page<B: KvStore + Clone>(
    &mut self,
    _rel: &KvRelEngine<B>,
    txn: &mut SqlTxn<B>,
  ) -> ExecResult<Option<Vec<DataRow>>> {
    if self.exhausted {
      return Ok(None);
    }
    let raw_li = self
      .acct_tbl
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
      let acct = MailAccountRow::decode(self.acct_schema, &self.shard, &handle, &val, false)
        .map_err(mail_scan_err)?;
      let dom_name = self.domains.get(txn, acct.domain_id).await?;
      out.push(account_row(acct, &dom_name));
    }
    Ok(Some(out))
  }
}

fn account_row(acct: MailAccountRow, dom_name: &str) -> DataRow {
  vec![
    OwnedDatum::Int8(acct.account_id as i64),
    OwnedDatum::Int8(acct.tenant_id as i64),
    OwnedDatum::Int8(acct.domain_id as i64),
    OwnedDatum::Text(dom_name.to_owned().into()),
    OwnedDatum::Text(acct.local_part_norm.into()),
    acct
      .principal_id
      .map_or(OwnedDatum::Null, |id| OwnedDatum::Int8(id as i64)),
    OwnedDatum::Int8(acct.storage_quota_byte as i64),
    OwnedDatum::Int8(acct.storage_used_byte as i64),
    OwnedDatum::Int4(acct.daily_send_limit as i32),
    OwnedDatum::Bool(acct.send_enabled),
    OwnedDatum::Bool(acct.recv_enabled),
    OwnedDatum::Bool(acct.enabled),
    OwnedDatum::Int8(acct.created_ms as i64),
    OwnedDatum::Int8(acct.updated_ms as i64),
  ]
}

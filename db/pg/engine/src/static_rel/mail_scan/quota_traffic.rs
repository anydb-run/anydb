//! Quota usage, cross-database traffic subtree aggregation, and paged view states.

use std::collections::BTreeMap;

use anydb_base::OwnedDatum;
use anydb_exec::{DataRow, Result as ExecResult};
use anydb_rel_sys::collect_tenant_subtree_in_txn;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelCatalog, ShardKey};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, TenantId};
use anydb_store::{KvRelEngine, SqlTxn};
use anydb_usage::GRANULARITY_LIFETIME;
use ihash::HashMap;

use super::{
  super::{
    mail_schema::{
      MailDailyQuotaRow, MailDomainRow, MailQuotaGroupRow, UsageViewRow, decode_quota_member,
      scan_all_in_shard,
    },
    mail_views::{
      QUOTA_MEMBER_ACCOUNT, QUOTA_MEMBER_DOMAIN, QUOTA_MEMBER_TENANT, QUOTA_SCOPE_ACCOUNT,
      QUOTA_SCOPE_DOMAIN, QUOTA_SCOPE_FORWARD_ADD, QUOTA_SCOPE_GROUP, QUOTA_SCOPE_TENANT,
    },
  },
  MAIL_STREAM_BATCH, SqlTenantChildReader, mail_scan_err,
};

fn day_bucket_and_reset(now_ms: u64, tz_offset_min: i16) -> (u32, i64) {
  let offset_ms = i64::from(tz_offset_min) * 60_000;
  let shifted = (now_ms as i64).saturating_add(offset_ms).max(0) as u64;
  let bucket = (shifted / 86_400_000) as u32;
  let rem_ms = 86_400_000_u64.saturating_sub(shifted % 86_400_000);
  (bucket, (rem_ms / 1000) as i64)
}

fn calc_remaining_u32(limit: u32, used: u32) -> i64 {
  if limit == 0 {
    -1
  } else {
    i64::from(limit.saturating_sub(used))
  }
}

fn calc_remaining_u64(limit: u64, used: u64) -> i64 {
  if limit == 0 {
    -1
  } else {
    limit.saturating_sub(used).min(i64::MAX as u64) as i64
  }
}

/// One scoped daily quota entry used by `anydb.mail_quota_usage_today`.
type QuotaTrafficEntry = ((u8, u64), MailDailyQuotaRow);

/// Paged state for `anydb.mail_quota_usage_today`.
pub(super) struct QuotaUsageState {
  tenant_id: TenantId,
  now_ms: u64,
  groups: HashMap<u64, MailQuotaGroupRow>,
  member_groups: HashMap<(u8, u64), u64>,
  dom_groups: HashMap<u64, u64>,
  tenant_group_id: u64,
  entries: Vec<QuotaTrafficEntry>,
  prepared: bool,
  offset: usize,
}

pub(super) fn new_quota_usage(tenant_id: TenantId, now_ms: u64) -> QuotaUsageState {
  QuotaUsageState {
    tenant_id,
    now_ms,
    groups: HashMap::default(),
    member_groups: HashMap::default(),
    dom_groups: HashMap::default(),
    tenant_group_id: 0,
    entries: Vec::new(),
    prepared: false,
    offset: 0,
  }
}

impl QuotaUsageState {
  pub(super) fn reset(&mut self) {
    self.groups.clear();
    self.member_groups.clear();
    self.dom_groups.clear();
    self.tenant_group_id = 0;
    self.entries.clear();
    self.prepared = false;
    self.offset = 0;
  }

  pub(super) async fn pull_page<B: KvStore + Clone>(
    &mut self,
    rel: &KvRelEngine<B>,
    txn: &mut SqlTxn<B>,
  ) -> ExecResult<Option<Vec<DataRow>>> {
    if !self.prepared {
      self.prepare(rel, txn).await?;
      self.prepared = true;
    }
    if self.offset >= self.entries.len() {
      return Ok(None);
    }
    let end = self
      .offset
      .saturating_add(MAIL_STREAM_BATCH)
      .min(self.entries.len());
    let mut out = Vec::with_capacity(end - self.offset);
    for idx in self.offset..end {
      let ((scope_kind, scope_id), row) = &self.entries[idx];
      out.push(self.build_row(*scope_kind, *scope_id, row)?);
    }
    self.offset = end;
    Ok(Some(out))
  }

  async fn prepare<B: KvStore + Clone>(
    &mut self,
    rel: &KvRelEngine<B>,
    txn: &mut SqlTxn<B>,
  ) -> ExecResult<()> {
    let Some(dq_schema) = rel.static_schema(sys_table_id::MAIL_DAILY_QUOTA) else {
      return Ok(());
    };
    let dq_tbl = rel
      .table_handle(sys_table_id::MAIL_DAILY_QUOTA)
      .map_err(mail_scan_err)?;
    let shard = ShardKey::from_u64(self.tenant_id.get());

    if let Some(grp_schema) = rel.static_schema(sys_table_id::MAIL_QUOTA_GROUP) {
      let grp_tbl = rel
        .table_handle(sys_table_id::MAIL_QUOTA_GROUP)
        .map_err(mail_scan_err)?;
      for (handle, val) in scan_all_in_shard(&grp_tbl, txn, &shard, false)
        .await
        .map_err(mail_scan_err)?
      {
        let grp =
          MailQuotaGroupRow::decode(grp_schema, &shard, &handle, &val).map_err(mail_scan_err)?;
        self.groups.insert(grp.group_id, grp);
      }
    }

    if let Some(mem_schema) = rel.static_schema(sys_table_id::MAIL_QUOTA_GROUP_MEMBER) {
      let mem_tbl = rel
        .table_handle(sys_table_id::MAIL_QUOTA_GROUP_MEMBER)
        .map_err(mail_scan_err)?;
      for (handle, val) in scan_all_in_shard(&mem_tbl, txn, &shard, false)
        .await
        .map_err(mail_scan_err)?
      {
        let (mk, mid, gid) =
          decode_quota_member(mem_schema, &shard, &handle, &val).map_err(mail_scan_err)?;
        self.member_groups.insert((mk, mid), gid);
      }
    }

    if let Some(dom_schema) = rel.static_schema(sys_table_id::MAIL_DOMAIN) {
      let dom_tbl = rel
        .table_handle(sys_table_id::MAIL_DOMAIN)
        .map_err(mail_scan_err)?;
      for (handle, val) in scan_all_in_shard(&dom_tbl, txn, &shard, false)
        .await
        .map_err(mail_scan_err)?
      {
        let dom =
          MailDomainRow::decode(dom_schema, &shard, &handle, &val).map_err(mail_scan_err)?;
        if dom.quota_group_id > 0 {
          self.dom_groups.insert(dom.domain_id, dom.quota_group_id);
        }
      }
    }

    self.tenant_group_id = self
      .member_groups
      .get(&(QUOTA_MEMBER_TENANT, self.tenant_id.get()))
      .copied()
      .unwrap_or(0);

    let mut dq_map: BTreeMap<(u8, u64), MailDailyQuotaRow> = BTreeMap::new();
    for (handle, val) in scan_all_in_shard(&dq_tbl, txn, &shard, false)
      .await
      .map_err(mail_scan_err)?
    {
      let row =
        MailDailyQuotaRow::decode(dq_schema, &shard, &handle, &val).map_err(mail_scan_err)?;
      if row.scope_kind != QUOTA_SCOPE_FORWARD_ADD {
        dq_map.insert((row.scope_kind, row.scope_id), row);
      }
    }

    let tenant_raw = self.tenant_id.get();
    // Ensure assigned quota-group scopes show up with zero usage today even before first send.
    if self.tenant_group_id > 0 {
      dq_map
        .entry((QUOTA_SCOPE_GROUP, self.tenant_group_id))
        .or_insert_with(|| MailDailyQuotaRow {
          tenant_id: tenant_raw,
          scope_kind: QUOTA_SCOPE_GROUP,
          scope_id: self.tenant_group_id,
          day_bucket: 0,
          sent_cnt: 0,
          sent_byte: 0,
          recv_cnt: 0,
          recv_byte: 0,
          forward_cnt: 0,
          updated_ms: 0,
        });
    }
    for (&(mk, mid), &gid) in &self.member_groups {
      if gid > 0 {
        dq_map
          .entry((QUOTA_SCOPE_GROUP, gid))
          .or_insert_with(|| MailDailyQuotaRow {
            tenant_id: tenant_raw,
            scope_kind: QUOTA_SCOPE_GROUP,
            scope_id: gid,
            day_bucket: 0,
            sent_cnt: 0,
            sent_byte: 0,
            recv_cnt: 0,
            recv_byte: 0,
            forward_cnt: 0,
            updated_ms: 0,
          });
      }
      if mk == QUOTA_MEMBER_DOMAIN {
        dq_map
          .entry((QUOTA_SCOPE_DOMAIN, mid))
          .or_insert_with(|| MailDailyQuotaRow {
            tenant_id: tenant_raw,
            scope_kind: QUOTA_SCOPE_DOMAIN,
            scope_id: mid,
            day_bucket: 0,
            sent_cnt: 0,
            sent_byte: 0,
            recv_cnt: 0,
            recv_byte: 0,
            forward_cnt: 0,
            updated_ms: 0,
          });
      }
    }

    self.entries = dq_map.into_iter().collect();
    Ok(())
  }

  fn build_row(
    &self,
    scope_kind: u8,
    scope_id: u64,
    row: &MailDailyQuotaRow,
  ) -> ExecResult<DataRow> {
    let is_group_scope = matches!(scope_kind, QUOTA_SCOPE_GROUP | 5);
    let gid = match scope_kind {
      QUOTA_SCOPE_GROUP | 5 => scope_id,
      QUOTA_SCOPE_DOMAIN => self
        .member_groups
        .get(&(QUOTA_MEMBER_DOMAIN, scope_id))
        .copied()
        .or_else(|| self.dom_groups.get(&scope_id).copied())
        .unwrap_or(self.tenant_group_id),
      QUOTA_SCOPE_ACCOUNT => self
        .member_groups
        .get(&(QUOTA_MEMBER_ACCOUNT, scope_id))
        .copied()
        .unwrap_or(self.tenant_group_id),
      QUOTA_SCOPE_TENANT => self.tenant_group_id,
      _ => self.tenant_group_id,
    };
    let grp = self.groups.get(&gid);
    let tz = if is_group_scope {
      grp.map_or(0, |g| g.reset_tz_offset_min)
    } else {
      0
    };
    let (cur_bucket, reset_in_secs) = day_bucket_and_reset(self.now_ms, tz);
    let fresh = row.day_bucket == cur_bucket;
    let sent_cnt = if fresh { row.sent_cnt } else { 0 };
    let sent_byte = if fresh { row.sent_byte } else { 0 };
    let recv_cnt = if fresh { row.recv_cnt } else { 0 };
    let recv_byte = if fresh { row.recv_byte } else { 0 };
    let forward_cnt = if fresh { row.forward_cnt } else { 0 };

    let (send_limit, byte_limit, fwd_limit, grp_name) = match grp {
      Some(g) if g.enabled => (
        g.daily_send_limit,
        g.daily_send_byte_limit,
        g.daily_forward_limit,
        g.group_name.clone(),
      ),
      _ => (0, 0, 0, String::new()),
    };
    Ok(vec![
      OwnedDatum::Int8(row.tenant_id as i64),
      OwnedDatum::Int2(i16::from(scope_kind)),
      OwnedDatum::Int8(scope_id as i64),
      OwnedDatum::Int8(gid as i64),
      OwnedDatum::Text(grp_name.into()),
      OwnedDatum::Int4(cur_bucket as i32),
      OwnedDatum::Int4(sent_cnt as i32),
      OwnedDatum::Int8(sent_byte as i64),
      OwnedDatum::Int4(recv_cnt as i32),
      OwnedDatum::Int8(recv_byte as i64),
      OwnedDatum::Int4(forward_cnt as i32),
      OwnedDatum::Int4(send_limit as i32),
      OwnedDatum::Int8(byte_limit as i64),
      OwnedDatum::Int4(fwd_limit as i32),
      OwnedDatum::Int8(calc_remaining_u32(send_limit, sent_cnt)),
      OwnedDatum::Int8(calc_remaining_u64(byte_limit, sent_byte)),
      OwnedDatum::Int8(calc_remaining_u32(fwd_limit, forward_cnt)),
      OwnedDatum::Int8(reset_in_secs),
      OwnedDatum::Int8(row.updated_ms as i64),
    ])
  }
}

#[derive(Default, Clone, Copy)]
struct TrafficBucketAcc {
  req_cnt: u64,
  in_byte: u64,
  out_byte: u64,
  obj_cnt: i64,
  byte_cnt: i64,
}

impl TrafficBucketAcc {
  fn add(&mut self, row: &UsageViewRow) {
    self.req_cnt = self.req_cnt.saturating_add(row.req_cnt);
    self.in_byte = self.in_byte.saturating_add(row.in_byte);
    self.out_byte = self.out_byte.saturating_add(row.out_byte);
    self.obj_cnt = self.obj_cnt.saturating_add(row.obj_cnt);
    self.byte_cnt = self.byte_cnt.saturating_add(row.byte_cnt);
  }
}

type TrafficKey = (u64, u8, u64, u64);

/// Rollup granularity for hourly traffic buckets.
const GRANULARITY_HOUR: u8 = 1;
/// Rollup granularity for daily traffic buckets.
const GRANULARITY_DAY: u8 = 3;

/// Paged state for `anydb.mail_traffic_hourly` and `anydb.mail_traffic_daily`.
pub(super) struct TrafficState {
  root_tenant: TenantId,
  hourly: bool,
  entries: Vec<(TrafficKey, TrafficBucketAcc)>,
  prepared: bool,
  offset: usize,
}

pub(super) fn new_traffic(root_tenant: TenantId, hourly: bool) -> TrafficState {
  TrafficState {
    root_tenant,
    hourly,
    entries: Vec::new(),
    prepared: false,
    offset: 0,
  }
}

impl TrafficState {
  pub(super) fn reset(&mut self) {
    self.entries.clear();
    self.prepared = false;
    self.offset = 0;
  }

  pub(super) async fn pull_page<B: KvStore + Clone + 'static>(
    &mut self,
    rel: &KvRelEngine<B>,
    txn: &mut SqlTxn<B>,
  ) -> ExecResult<Option<Vec<DataRow>>> {
    if !self.prepared {
      self.prepare(rel, txn).await?;
      self.prepared = true;
    }
    if self.offset >= self.entries.len() {
      return Ok(None);
    }
    let end = self
      .offset
      .saturating_add(MAIL_STREAM_BATCH)
      .min(self.entries.len());
    let mut out = Vec::with_capacity(end - self.offset);
    for (key, sums) in &self.entries[self.offset..end] {
      out.push(traffic_row(*key, sums));
    }
    self.offset = end;
    Ok(Some(out))
  }

  async fn prepare<B: KvStore + Clone + 'static>(
    &mut self,
    rel: &KvRelEngine<B>,
    txn: &mut SqlTxn<B>,
  ) -> ExecResult<()> {
    let (Some(delta_schema), Some(rollup_schema)) = (
      rel.static_schema(sys_table_id::USAGE_DELTA),
      rel.static_schema(sys_table_id::USAGE_ROLLUP),
    ) else {
      return Ok(());
    };
    let delta_tbl = rel
      .table_handle(sys_table_id::USAGE_DELTA)
      .map_err(mail_scan_err)?;
    let rollup_tbl = rel
      .table_handle(sys_table_id::USAGE_ROLLUP)
      .map_err(mail_scan_err)?;
    let subtree = {
      let mut reader = SqlTenantChildReader::new(rel, txn).map_err(mail_scan_err)?;
      collect_tenant_subtree_in_txn(&mut reader, self.root_tenant)
        .await
        .map_err(mail_scan_err)?
    };
    let mut acc: BTreeMap<TrafficKey, TrafficBucketAcc> = BTreeMap::new();
    let hourly = self.hourly;

    for tid in subtree {
      let shard = ShardKey::from_u64(tid.get());
      for (handle, val) in scan_all_in_shard(&delta_tbl, txn, &shard, false)
        .await
        .map_err(mail_scan_err)?
      {
        let row =
          UsageViewRow::decode_delta(delta_schema, &shard, &handle, &val).map_err(mail_scan_err)?;
        if row.engine_id == EngineId::MAIL.get() && !row.sealed {
          let bucket_ts = if hourly {
            row.period_or_hour_ts
          } else {
            row.period_or_hour_ts / 24
          };
          acc
            .entry((row.tenant_id, row.subject_kind, row.subject_id, bucket_ts))
            .or_default()
            .add(&row);
        }
      }
      for (handle, val) in scan_all_in_shard(&rollup_tbl, txn, &shard, false)
        .await
        .map_err(mail_scan_err)?
      {
        let row = UsageViewRow::decode_rollup(rollup_schema, &shard, &handle, &val)
          .map_err(mail_scan_err)?;
        if row.engine_id != EngineId::MAIL.get() || row.granularity == GRANULARITY_LIFETIME {
          continue;
        }
        let bucket_ts_opt = if hourly {
          match row.granularity {
            GRANULARITY_HOUR => Some(row.period_or_hour_ts),
            _ => None,
          }
        } else {
          match row.granularity {
            GRANULARITY_DAY => Some(row.period_or_hour_ts),
            _ => None,
          }
        };
        if let Some(bucket_ts) = bucket_ts_opt {
          acc
            .entry((row.tenant_id, row.subject_kind, row.subject_id, bucket_ts))
            .or_default()
            .add(&row);
        }
      }
    }

    self.entries = acc.into_iter().collect();
    Ok(())
  }
}

fn traffic_row((tid, sk, sid, ts): TrafficKey, sums: &TrafficBucketAcc) -> DataRow {
  vec![
    OwnedDatum::Int8(tid as i64),
    OwnedDatum::Int2(i16::from(sk)),
    OwnedDatum::Int8(sid as i64),
    OwnedDatum::Int8(ts as i64),
    OwnedDatum::Int8(sums.req_cnt as i64),
    OwnedDatum::Int8(sums.in_byte as i64),
    OwnedDatum::Int8(sums.out_byte as i64),
    OwnedDatum::Int8(sums.obj_cnt),
    OwnedDatum::Int8(sums.byte_cnt),
  ]
}

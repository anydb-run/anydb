//! Core transactional mail control-plane operations backed by `SqlTxn`.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::now_ms;
use anydb_exec::Error as ExecError;
use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey, collect_tenant_subtree_in_txn};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{
  Handle, PutMode, RelCatalog, RelErr, RelKey, RelRow, RelTable, RelTxn, RowBuilder, RowBytes,
  RowKeyAad, ShardKey, StaticTable, TenantRow, TenantRowKey, get_u64, static_row_aad_key,
  try_encode_spi_key_col, unique_index_key,
};
use anydb_spi_tenant::{SessionIdentity, sys_table_id};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, EngineId, EngineMask, IndexId, KeyspaceId, RowScratch, SchemaId,
  TenantId,
};
use anydb_store::{KvRelEngine, KvRelTable, SqlTxn, SqlTxnHandle, SqlTxnLease};
use hio_ctrl::ExpBackoff;
use hio_exec::sleep;
use smtp_codec::normalize_domain as smtp_normalize_domain;

use super::{
  BindModeArg, MailResult, MailSqlErr, MatchKindArg, QuotaGroupArg, RouteActionArg,
  require_mail_tenant_admin,
};
use crate::static_rel::{
  decode_projected_row_at,
  mail_scan::SqlTenantChildReader,
  mail_schema::{
    MailDomainRow, MailQuotaGroupRow, QuotaMemberRowSpec, alloc_handle, decode_cname_base_domain,
    decode_row_ref_at, encode_quota_member, get_by_handle, quota_member_handle, schema_required,
  },
  mail_views::{
    BIND_MODE_BOTH, BIND_MODE_RECV_ONLY, BIND_MODE_SEND_ONLY, GLOBAL_NAME_KIND_MAIL_DOMAIN,
    QUOTA_MEMBER_TENANT,
  },
};

pub(crate) const ALLOC_DOMAIN: u8 = 1;
pub(crate) const ALLOC_ACCOUNT: u8 = 2;
pub(crate) const ALLOC_ROUTE_RULE: u8 = 3;
pub(crate) const ALLOC_QUOTA_GROUP: u8 = 8;
pub(crate) const ALLOC_FORWARD_DEST: u8 = 9;

pub(super) const IDX_MAIL_DOMAIN_NAME: IndexId = IndexId::new(1);
pub(super) const IDX_MAIL_QUOTA_GROUP_NAME: IndexId = IndexId::new(1);
pub(super) const IDX_MAIL_ACCOUNT_LOCAL: IndexId = IndexId::new(1);

const MAIL_ALLOC_BATCH: u64 = 64;
const MAIL_ALLOC_MAX_RETRY: usize = 8;

pub(crate) type MailAllocCache = Rc<RefCell<[Option<(u64, u64)>; 256]>>;

#[derive(Clone)]
pub(crate) struct QuotaGroupUpsert<'a> {
  pub(crate) group_name: &'a str,
  pub(crate) daily_send_limit: i32,
  pub(crate) daily_send_byte_limit: Option<i64>,
  pub(crate) daily_forward_limit: i32,
  pub(crate) burst_per_min: i32,
  pub(crate) reset_tz_offset_min: i32,
}

#[derive(Clone)]
pub(crate) struct AccountUpsert<'a> {
  pub(crate) domain: &'a str,
  pub(crate) local_part: &'a str,
  pub(crate) password: &'a str,
  pub(crate) send_enabled: bool,
  pub(crate) recv_enabled: bool,
  pub(crate) enabled: bool,
}

pub(crate) struct QuotaMemberBind {
  pub(crate) tenant_id: TenantId,
  pub(crate) member_kind: u8,
  pub(crate) member_id: u64,
  pub(crate) group_id: u64,
  pub(crate) now_ms: u64,
}

#[derive(Clone)]
pub(crate) struct SetRouteInput<'a> {
  pub(crate) domain: &'a str,
  pub(crate) priority: i32,
  pub(crate) match_kind: MatchKindArg,
  pub(crate) pattern: &'a str,
  pub(crate) action: RouteActionArg,
  pub(crate) target: &'a str,
}

#[derive(Clone)]
pub(crate) struct SqlTxnMailService<B: KvStore + Clone + 'static> {
  pub(super) txn: SqlTxnHandle<B>,
  pub(super) auth: SessionIdentity,
  pub(super) rel_catalog: KvRelEngine<B>,
  pub(super) sys_backend: B,
  pub(super) split_system: bool,
  pub(super) alloc_cache: MailAllocCache,
}

/// Maps one relational error into its mail diagnostic SQLSTATE.
pub fn map_rel(err: RelErr) -> MailSqlErr {
  match err {
    RelErr::AlreadyExists(msg) => MailSqlErr::new("23505", msg.to_string()),
    err @ RelErr::UniqueViolation { .. } => MailSqlErr::new("23505", err.to_string()),
    RelErr::NotFound(msg) => MailSqlErr::new("22023", msg.to_string()),
    err @ RelErr::Serialization(_) => MailSqlErr::new("40001", err.to_string()),
    other => MailSqlErr::new("XX000", other.to_string()),
  }
}

pub(super) async fn unique_index_handle<B: KvStore>(
  guard: &mut SqlTxn<B>,
  table: &KvRelTable,
  shard: &ShardKey,
  index: IndexId,
  col_li: &[Datum<'_>],
) -> MailResult<Option<Handle>> {
  let mut key_bytes = Vec::new();
  try_encode_spi_key_col(col_li, &mut key_bytes).map_err(map_rel)?;
  let meta = table.meta();
  let key = unique_index_key(
    meta.is_colocated(),
    shard.as_slice(),
    meta.table_id,
    index,
    &key_bytes,
  )
  .map_err(map_rel)?;
  let raw = guard
    .get_system_raw(key.as_slice())
    .await
    .map_err(|err| MailSqlErr::new(err.sqlstate(), err.to_string()))?;
  Ok(raw.map(Handle::new))
}

pub(super) fn normalize_domain(raw: &str) -> MailResult<String> {
  let trimmed = raw.trim();
  let domain_norm = smtp_normalize_domain(trimmed)
    .ok_or_else(|| MailSqlErr::new("22023", "invalid mail domain name"))?;
  if domain_norm.len() > 253 || !domain_norm.contains('.') {
    return Err(MailSqlErr::new("22023", "invalid mail domain name"));
  }
  Ok(domain_norm)
}

pub(super) fn parse_bind_mode(arg: &BindModeArg) -> MailResult<u8> {
  match arg {
    BindModeArg::Code(code)
      if matches!(
        *code,
        BIND_MODE_RECV_ONLY | BIND_MODE_SEND_ONLY | BIND_MODE_BOTH
      ) =>
    {
      Ok(*code)
    }
    BindModeArg::Text(raw) => match raw.trim().to_ascii_lowercase().as_str() {
      "recv_only" | "recv" | "inbound" | "1" => Ok(BIND_MODE_RECV_ONLY),
      "send_only" | "send" | "outbound" | "2" => Ok(BIND_MODE_SEND_ONLY),
      "both" | "3" => Ok(BIND_MODE_BOTH),
      _ => Err(MailSqlErr::new("22023", "invalid mail domain bind_mode")),
    },
    _ => Err(MailSqlErr::new("22023", "invalid mail domain bind_mode")),
  }
}

fn find_schema_col(schema: &anydb_spi_rel::TableSchema, name: &str) -> MailResult<ColId> {
  schema
    .col_li
    .iter()
    .find(|c| c.name == name)
    .map(|c| c.col_id)
    .ok_or_else(|| MailSqlErr::new("XX000", format!("missing column {}.{}", schema.name, name)))
}

impl<B: KvStore + Clone + 'static> SqlTxnMailService<B> {
  pub(crate) fn new(
    txn: SqlTxnHandle<B>,
    auth: SessionIdentity,
    rel_catalog: KvRelEngine<B>,
    sys_backend: B,
    split_system: bool,
    alloc_cache: MailAllocCache,
  ) -> Self {
    Self {
      txn,
      auth,
      rel_catalog,
      sys_backend,
      split_system,
      alloc_cache,
    }
  }

  pub(super) async fn require_tenant_admin(&self, _guard: &mut SqlTxn<B>) -> MailResult<()> {
    require_mail_tenant_admin(&self.rel_catalog, &self.auth)
      .await
      .map_err(|err| match err {
        ExecError::SysView(sv) => MailSqlErr::new(sv.sqlstate, sv.message),
        other => MailSqlErr::new("XX000", other.to_string()),
      })
  }

  pub(super) async fn ensure_snapshot(&self, guard: &mut SqlTxn<B>) -> MailResult<()> {
    if self.split_system {
      guard
        .open_system_snapshot(&self.sys_backend)
        .await
        .map_err(|err| MailSqlErr::new(err.sqlstate(), err.to_string()))?;
    }
    Ok(())
  }

  pub(super) async fn open_admin_txn(&self) -> MailResult<SqlTxnLease<'_, B>> {
    let mut guard = self
      .txn
      .lease()
      .map_err(|err| MailSqlErr::new(err.sqlstate(), err.to_string()))?;
    self.ensure_snapshot(&mut guard).await?;
    self.require_tenant_admin(&mut guard).await?;
    Ok(guard)
  }

  pub(super) async fn alloc_mail_id(
    &self,
    _guard: &mut SqlTxn<B>,
    category: u8,
  ) -> MailResult<u64> {
    let slot = usize::from(category);
    let cached = {
      let mut arr = self.alloc_cache.borrow_mut();
      if let Some((next, end)) = arr[slot]
        && next < end
      {
        arr[slot] = Some((next.saturating_add(1), end));
        Some(next)
      } else {
        arr[slot] = None;
        None
      }
    };
    if let Some(id) = cached {
      return Ok(id);
    }

    let (base, end) = self.reserve_alloc_batch(category).await?;
    let next_cached = base.saturating_add(1);
    let mut arr = self.alloc_cache.borrow_mut();
    if next_cached < end {
      arr[slot] = Some((next_cached, end));
    } else {
      arr[slot] = None;
    }
    Ok(base)
  }

  async fn reserve_alloc_batch(&self, category: u8) -> MailResult<(u64, u64)> {
    let schema = schema_required(&self.rel_catalog, sys_table_id::MAIL_ALLOC).map_err(map_rel)?;
    let c_cat = find_schema_col(schema, "category")?;
    let c_next = find_schema_col(schema, "next_id")?;
    let shard = ShardKey::empty();
    let handle = alloc_handle(category);
    let backoff = ExpBackoff::cas();

    for attempt in 0..MAIL_ALLOC_MAX_RETRY {
      let mut alloc_txn = self
        .rel_catalog
        .begin(
          TenantId::ROOT,
          DatabaseId::new(1),
          SchemaId::new(1),
          sys_table_id::MAIL_ALLOC,
        )
        .await
        .map_err(map_rel)?;
      let next = match alloc_txn
        .get(sys_table_id::MAIL_ALLOC, &shard, &handle, &[])
        .await
        .map_err(map_rel)?
      {
        Some(row_buf) => {
          let mut s = RowScratch::new();
          decode_row_ref_at(schema, &shard, &handle, row_buf.val(), &mut s, |r| {
            get_u64(r, c_next)
          })
          .map_err(map_rel)?
          .max(1)
        }
        None => 1,
      };
      let end = next.saturating_add(MAIL_ALLOC_BATCH);
      let mut buf = Vec::new();
      let aad_key = static_row_aad_key(schema.table_id, shard.as_slice(), handle.as_slice())
        .map_err(map_rel)?;
      let mut b =
        RowBuilder::new_with_aad(&mut buf, RowKeyAad::new(KeyspaceId::default(), &aad_key));
      b.start_row(2);
      b.push_col(c_cat, Datum::Uint1(category)).map_err(map_rel)?;
      b.push_col(c_next, Datum::Uint8(end)).map_err(map_rel)?;
      match alloc_txn
        .put(
          sys_table_id::MAIL_ALLOC,
          &shard,
          RowBytes::new(handle.as_slice(), &buf),
          PutMode::Upsert,
        )
        .await
      {
        Ok(()) => match alloc_txn.commit().await {
          Ok(_) => return Ok((next, end)),
          Err(RelErr::Kv(kv))
            if attempt + 1 < MAIL_ALLOC_MAX_RETRY
              && matches!(kv.as_ref(), KvErr::Conflict | KvErr::KeyLocked) =>
          {
            sleep(backoff.delay(attempt as u32)).await;
            continue;
          }
          Err(err) => return Err(map_rel(err)),
        },
        Err(RelErr::Kv(kv))
          if attempt + 1 < MAIL_ALLOC_MAX_RETRY
            && matches!(kv.as_ref(), KvErr::Conflict | KvErr::KeyLocked) =>
        {
          let _ = alloc_txn.rollback().await;
          sleep(backoff.delay(attempt as u32)).await;
          continue;
        }
        Err(err) => return Err(map_rel(err)),
      }
    }
    Err(MailSqlErr::new(
      "40001",
      "mail_alloc batch allocation conflicted after retries",
    ))
  }

  pub(super) async fn load_cname_base_domain(
    &self,
    guard: &mut SqlTxn<B>,
    tenant_id: TenantId,
    base_id: u64,
  ) -> MailResult<String> {
    if base_id == 0 {
      return Ok(String::from("anydb.run"));
    }
    let Some(schema) = self
      .rel_catalog
      .static_schema(sys_table_id::MAIL_CNAME_BASE)
    else {
      return Ok(String::from("anydb.run"));
    };
    let table = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_CNAME_BASE)
      .map_err(map_rel)?;
    let handle = Handle::from_i64(base_id as i64);
    for tid in [tenant_id, TenantId::ROOT] {
      let shard = ShardKey::from_u64(tid.get());
      if let Some(val) = get_by_handle(&table, guard, &shard, &handle)
        .await
        .map_err(map_rel)?
        && let Ok((_, domain)) = decode_cname_base_domain(schema, &shard, &handle, &val)
      {
        return Ok(domain);
      }
    }
    Ok(String::from("anydb.run"))
  }

  pub(super) async fn resolve_domain_by_name(
    &self,
    guard: &mut SqlTxn<B>,
    tenant_id: TenantId,
    domain_norm: &str,
  ) -> MailResult<Option<MailDomainRow>> {
    let schema = schema_required(&self.rel_catalog, sys_table_id::MAIL_DOMAIN).map_err(map_rel)?;
    let table = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_DOMAIN)
      .map_err(map_rel)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let key_li = [Datum::Uint8(tenant_id.get()), Datum::Text(domain_norm)];
    let Some(handle) =
      unique_index_handle(guard, &table, &shard, IDX_MAIL_DOMAIN_NAME, &key_li).await?
    else {
      return Ok(None);
    };
    let Some(val) = get_by_handle(&table, guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    else {
      return Ok(None);
    };
    let dom = MailDomainRow::decode(schema, &shard, &handle, &val).map_err(map_rel)?;
    if dom.domain_norm != domain_norm {
      return Ok(None);
    }
    Ok(Some(dom))
  }

  pub(super) async fn check_global_name_available(
    &self,
    guard: &mut SqlTxn<B>,
    tenant_id: TenantId,
    domain_norm: &str,
    domain_id_opt: Option<u64>,
  ) -> MailResult<()> {
    let schema = schema_required(&self.rel_catalog, GlobalNameRow::TABLE).map_err(map_rel)?;
    let table = self
      .rel_catalog
      .table_handle(GlobalNameRow::TABLE)
      .map_err(map_rel)?;
    let key = GlobalNameRowKey {
      kind: GLOBAL_NAME_KIND_MAIL_DOMAIN,
      engine_id: EngineId::MAIL.get(),
      name: domain_norm.to_owned(),
    };
    let shard = key.shard_key();
    let handle = key.to_handle();
    if let Some(val) = get_by_handle(&table, guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    {
      let mut scratch = RowScratch::new();
      let decoded = decode_projected_row_at(
        schema,
        shard.as_slice(),
        handle.as_slice(),
        &val,
        &[],
        &mut scratch,
      )
      .map_err(|err| MailSqlErr::new("XX000", err))?;
      let row = GlobalNameRow::decode(&decoded).map_err(map_rel)?;
      let same_owner = row.tenant_id == tenant_id.get()
        && domain_id_opt.is_none_or(|did| did == row.subject_id || row.subject_id == 0);
      if !same_owner {
        return Err(MailSqlErr::new(
          "42501",
          format!("domain \"{domain_norm}\" is already claimed by another tenant"),
        ));
      }
    }
    Ok(())
  }

  pub(super) async fn claim_global_domain(
    &self,
    guard: &mut SqlTxn<B>,
    tenant_id: TenantId,
    domain_id: u64,
    domain_norm: &str,
  ) -> MailResult<()> {
    let schema = schema_required(&self.rel_catalog, GlobalNameRow::TABLE).map_err(map_rel)?;
    let mut table = self
      .rel_catalog
      .table_handle(GlobalNameRow::TABLE)
      .map_err(map_rel)?;
    let key = GlobalNameRowKey {
      kind: GLOBAL_NAME_KIND_MAIL_DOMAIN,
      engine_id: EngineId::MAIL.get(),
      name: domain_norm.to_owned(),
    };
    let shard = key.shard_key();
    let handle = key.to_handle();
    if let Some(val) = get_by_handle(&table, guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    {
      let mut scratch = RowScratch::new();
      let decoded = decode_projected_row_at(
        schema,
        shard.as_slice(),
        handle.as_slice(),
        &val,
        &[],
        &mut scratch,
      )
      .map_err(|err| MailSqlErr::new("XX000", err))?;
      let existing = GlobalNameRow::decode(&decoded).map_err(map_rel)?;
      if existing.tenant_id == tenant_id.get() && existing.subject_id == domain_id {
        return Ok(());
      }
      return Err(MailSqlErr::new(
        "42501",
        format!("domain \"{domain_norm}\" is claimed by another tenant"),
      ));
    }
    let row = GlobalNameRow {
      kind: GLOBAL_NAME_KIND_MAIL_DOMAIN,
      engine_id: EngineId::MAIL.get(),
      name: domain_norm.to_owned(),
      tenant_id: tenant_id.get(),
      subject_id: domain_id,
    };
    let mut buf = Vec::new();
    let aad_key =
      static_row_aad_key(schema.table_id, shard.as_slice(), handle.as_slice()).map_err(map_rel)?;
    let mut b = RowBuilder::new_with_aad(&mut buf, RowKeyAad::new(KeyspaceId::default(), &aad_key));
    row.encode(&mut b).map_err(map_rel)?;
    table
      .put_sql(
        guard,
        &shard,
        RowBytes::new(handle.as_slice(), &buf),
        PutMode::Insert,
      )
      .await
      .map_err(map_rel)?;
    Ok(())
  }

  pub(super) async fn find_group_by_name(
    &self,
    guard: &mut SqlTxn<B>,
    tenant_id: TenantId,
    name: &str,
  ) -> MailResult<Option<MailQuotaGroupRow>> {
    let schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_QUOTA_GROUP).map_err(map_rel)?;
    let table = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_QUOTA_GROUP)
      .map_err(map_rel)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let lookup_name = name.trim().to_ascii_lowercase();
    let key_li = [Datum::Uint8(tenant_id.get()), Datum::Text(&lookup_name)];
    let Some(handle) =
      unique_index_handle(guard, &table, &shard, IDX_MAIL_QUOTA_GROUP_NAME, &key_li).await?
    else {
      return Ok(None);
    };
    let Some(val) = get_by_handle(&table, guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    else {
      return Ok(None);
    };
    let grp = MailQuotaGroupRow::decode(schema, &shard, &handle, &val).map_err(map_rel)?;
    if !grp.group_name.eq_ignore_ascii_case(name.trim()) {
      return Ok(None);
    }
    Ok(Some(grp))
  }

  pub(super) async fn ensure_group_for_arg(
    &self,
    guard: &mut SqlTxn<B>,
    tenant_id: TenantId,
    arg: &QuotaGroupArg,
    auto_create_named: bool,
    now_ms: u64,
  ) -> MailResult<u64> {
    let grp_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_QUOTA_GROUP).map_err(map_rel)?;
    let mut grp_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_QUOTA_GROUP)
      .map_err(map_rel)?;
    match arg {
      QuotaGroupArg::None => Ok(0),
      QuotaGroupArg::ById(id) => {
        let shard = ShardKey::from_u64(tenant_id.get());
        let handle = Handle::from_i64(*id as i64);
        let Some(val) = get_by_handle(&grp_tbl, guard, &shard, &handle)
          .await
          .map_err(map_rel)?
        else {
          return Err(MailSqlErr::new(
            "22023",
            format!("quota_group_id {id} not found"),
          ));
        };
        let grp = MailQuotaGroupRow::decode(grp_schema, &shard, &handle, &val).map_err(map_rel)?;
        if !grp.enabled {
          return Err(MailSqlErr::new("22023", "quota group is disabled"));
        }
        Ok(grp.group_id)
      }
      QuotaGroupArg::ByName(name) => {
        let clean = name.trim();
        if clean.is_empty() {
          return Ok(0);
        }
        let clean_norm = clean.to_ascii_lowercase();
        if let Some(grp) = self
          .find_group_by_name(guard, tenant_id, &clean_norm)
          .await?
        {
          if !grp.enabled {
            return Err(MailSqlErr::new("22023", "quota group is disabled"));
          }
          return Ok(grp.group_id);
        }
        if !auto_create_named {
          return Err(MailSqlErr::new(
            "22023",
            format!("quota group \"{clean}\" not found"),
          ));
        }
        let group_id = self.alloc_mail_id(guard, ALLOC_QUOTA_GROUP).await?;
        let grp = MailQuotaGroupRow {
          tenant_id: tenant_id.get(),
          group_id,
          group_name: clean_norm,
          daily_send_limit: 1000,
          daily_send_byte_limit: 104_857_600,
          daily_forward_limit: 1000,
          burst_per_min: 60,
          reset_tz_offset_min: 0,
          enabled: true,
          created_ms: now_ms,
          updated_ms: now_ms,
        };
        let shard = ShardKey::from_u64(tenant_id.get());
        let handle = Handle::from_i64(group_id as i64);
        let encoded = grp
          .encode(grp_schema, shard.as_slice(), handle.as_slice())
          .map_err(map_rel)?;
        grp_tbl
          .put_sql(
            guard,
            &shard,
            RowBytes::new(handle.as_slice(), &encoded),
            PutMode::Insert,
          )
          .await
          .map_err(map_rel)?;
        Ok(group_id)
      }
    }
  }

  pub(super) async fn put_quota_member(
    &self,
    guard: &mut SqlTxn<B>,
    bind: &QuotaMemberBind,
  ) -> MailResult<()> {
    let mem_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_QUOTA_GROUP_MEMBER).map_err(map_rel)?;
    let mut mem_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_QUOTA_GROUP_MEMBER)
      .map_err(map_rel)?;
    let shard = ShardKey::from_u64(bind.tenant_id.get());
    let handle = quota_member_handle(bind.member_kind, bind.member_id);
    if bind.group_id == 0 {
      match mem_tbl.delete_sql(guard, &shard, handle.as_slice()).await {
        Ok(()) | Err(RelErr::NotFound(_)) => return Ok(()),
        Err(err) => return Err(map_rel(err)),
      }
    }
    let spec = QuotaMemberRowSpec {
      tenant_id: bind.tenant_id.get(),
      member_kind: bind.member_kind,
      member_id: bind.member_id,
      group_id: bind.group_id,
      created_ms: bind.now_ms,
    };
    let val = encode_quota_member(mem_schema, shard.as_slice(), handle.as_slice(), &spec)
      .map_err(map_rel)?;
    mem_tbl
      .put_sql(
        guard,
        &shard,
        RowBytes::new(handle.as_slice(), &val),
        PutMode::Upsert,
      )
      .await
      .map_err(map_rel)?;
    Ok(())
  }

  pub(crate) async fn enable_service(
    &self,
    target_tenant_id: Option<u64>,
    default_quota_group: Option<&str>,
  ) -> MailResult<String> {
    let mut guard = self.open_admin_txn().await?;
    let ts_ms = now_ms();

    let tid_u64 = target_tenant_id.unwrap_or_else(|| self.auth.tenant_id.get());
    let Some(tid) = TenantId::new(tid_u64) else {
      return Err(MailSqlErr::new("22023", "invalid tenant_id"));
    };
    if tid != self.auth.tenant_id && !(self.auth.is_superuser && self.auth.tenant_id.is_root()) {
      let mut reader = SqlTenantChildReader::new(&self.rel_catalog, &mut guard)
        .map_err(|err| MailSqlErr::new("XX000", err.to_string()))?;
      let in_subtree = collect_tenant_subtree_in_txn(&mut reader, self.auth.tenant_id)
        .await
        .map_err(|err| MailSqlErr::new("XX000", err.to_string()))?
        .contains(&tid);
      if !in_subtree {
        return Err(MailSqlErr::new(
          "42501",
          "permission denied: target tenant is outside caller subtree",
        ));
      }
    }

    let mut t_tbl = self
      .rel_catalog
      .table_handle(TenantRow::TABLE)
      .map_err(map_rel)?;
    let key = TenantRowKey {
      tenant_id: tid.get(),
    };
    let shard = key.shard_key();
    let handle = key.to_handle();
    let Some(val) = get_by_handle(&t_tbl, &mut guard, &shard, &handle)
      .await
      .map_err(map_rel)?
    else {
      return Err(MailSqlErr::new(
        "22023",
        format!("tenant {tid_u64} not found"),
      ));
    };
    let mut scratch = RowScratch::new();
    let decoded = decode_projected_row_at(
      &TenantRow::SCHEMA,
      shard.as_slice(),
      handle.as_slice(),
      &val,
      &[],
      &mut scratch,
    )
    .map_err(|err| MailSqlErr::new("XX000", err))?;
    let mut tenant = TenantRow::decode(&decoded).map_err(map_rel)?;
    let mut mask = EngineMask::from_raw(tenant.engine_mask);
    let _ = mask.insert(EngineId::MAIL);
    tenant.engine_mask = mask.raw();
    tenant.epoch = tenant.epoch.saturating_add(1);
    tenant.updated_ms = ts_ms;
    let mut enc = Vec::new();
    let aad_key =
      static_row_aad_key(TenantRow::TABLE, shard.as_slice(), handle.as_slice()).map_err(map_rel)?;
    let mut b = RowBuilder::new_with_aad(&mut enc, RowKeyAad::new(KeyspaceId::default(), &aad_key));
    tenant.encode(&mut b).map_err(map_rel)?;
    t_tbl
      .put_sql(
        &mut guard,
        &shard,
        RowBytes::new(handle.as_slice(), &enc),
        PutMode::Update,
      )
      .await
      .map_err(map_rel)?;

    let mut quota_group_id = 0_u64;
    if let Some(name) = default_quota_group.map(str::trim).filter(|s| !s.is_empty())
      && self
        .rel_catalog
        .static_schema(sys_table_id::MAIL_QUOTA_GROUP)
        .is_some()
    {
      quota_group_id = self
        .ensure_group_for_arg(
          &mut guard,
          tid,
          &QuotaGroupArg::ByName(name.to_owned()),
          true,
          ts_ms,
        )
        .await?;
      self
        .put_quota_member(
          &mut guard,
          &QuotaMemberBind {
            tenant_id: tid,
            member_kind: QUOTA_MEMBER_TENANT,
            member_id: tid.get(),
            group_id: quota_group_id,
            now_ms: ts_ms,
          },
        )
        .await?;
    }

    Ok(format!(
      "{{\"ok\":true,\"tenant_id\":{},\"engine_mail_enabled\":true,\"quota_group_id\":{}}}",
      tid.get(),
      quota_group_id
    ))
  }
}

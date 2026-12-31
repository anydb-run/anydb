//! Async streaming cursors for the read-only `mail.*` PostgreSQL control-plane views.

mod quota_traffic;
mod row_views;
mod stream_views;

use std::rc::Rc;

use anydb_base::{OwnedDatum, now_ms};
use anydb_exec::{
  ChunkRowsExec, DEFAULT_CHUNK_ROW_CNT, DataRow, Error as ExecError, Result as ExecResult,
  SysViewError,
};
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_rel_sys::{TenantChildReader, TenantChildRow};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{Handle, RelCatalog, RelResult, RelRow, RelTable, ShardKey, TableSchema};
use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi, sys_table_id};
use anydb_spi_type::{SqlType, TenantId};
use anydb_store::{KvRelEngine, KvRelTable, SqlTxn, SqlTxnHandle};
use ihash::HashMap;
use stream_views::{StreamState, build_stream_state};

use super::{
  mail_schema::{
    MailDomainRow, MailOutboxViewRow, decode_cname_base_domain, get_by_handle, scan_all_in_shard,
  },
  mail_views::MAIL_DELIVERY_LOG_VIEW_ID,
};
use crate::engine::{EngineCtx, mail::require_mail_tenant_admin};

/// Per-scan, transaction-explicit cache mapping `domain_id` to normalized domain name.
pub(super) struct DomainNameCache {
  dom: Option<(&'static TableSchema, KvRelTable)>,
  shard: ShardKey,
  names: HashMap<u64, String>,
}

impl DomainNameCache {
  pub(super) fn new<B: KvStore + Clone>(rel: &KvRelEngine<B>, shard: ShardKey) -> ExecResult<Self> {
    let dom = match rel.static_schema(sys_table_id::MAIL_DOMAIN) {
      Some(schema) => Some((
        schema,
        rel
          .table_handle(sys_table_id::MAIL_DOMAIN)
          .map_err(mail_scan_err)?,
      )),
      None => None,
    };
    Ok(Self {
      dom,
      shard,
      names: HashMap::default(),
    })
  }

  pub(super) fn clear(&mut self) {
    self.names.clear();
  }

  pub(super) async fn get<B: KvStore>(
    &mut self,
    txn: &mut SqlTxn<B>,
    domain_id: u64,
  ) -> ExecResult<String> {
    if let Some(name) = self.names.get(&domain_id) {
      return Ok(name.clone());
    }
    let mut name = String::new();
    if let Some((schema, tbl)) = &self.dom {
      let handle = Handle::from_i64(domain_id as i64);
      if let Some(val) = get_by_handle(tbl, txn, &self.shard, &handle)
        .await
        .map_err(mail_scan_err)?
      {
        name = MailDomainRow::decode(schema, &self.shard, &handle, &val)
          .map_err(mail_scan_err)?
          .domain_norm;
      }
    }
    self.names.insert(domain_id, name.clone());
    Ok(name)
  }
}

pub(super) fn mail_scan_err(err: impl ToString) -> ExecError {
  ExecError::SysView(Box::new(SysViewError {
    sqlstate: SQLSTATE_INTERNAL_ERROR,
    message: err.to_string().into_boxed_str(),
  }))
}

const MAIL_STREAM_BATCH: usize = if DEFAULT_CHUNK_ROW_CNT <= 256 {
  DEFAULT_CHUNK_ROW_CNT
} else {
  256
};

/// Snapshot reader adapting one `SqlTxn` to `tenant_child` page scans.
pub(crate) struct SqlTenantChildReader<'a, B: KvStore + Clone + 'static> {
  dir: KvRelTable,
  txn: &'a mut SqlTxn<B>,
}

impl<'a, B: KvStore + Clone + 'static> SqlTenantChildReader<'a, B> {
  /// Binds a `tenant_child` table handle to `txn`.
  pub(crate) fn new(rel: &KvRelEngine<B>, txn: &'a mut SqlTxn<B>) -> ExecResult<Self> {
    let dir = rel
      .table_handle(TenantChildRow::TABLE)
      .map_err(mail_scan_err)?;
    Ok(Self { dir, txn })
  }
}

impl<B: KvStore + Clone + 'static> TenantChildReader for SqlTenantChildReader<'_, B> {
  async fn scan_tenant_child_page(
    &mut self,
    parent: TenantId,
    cursor: &mut Vec<u8>,
    limit: usize,
  ) -> RelResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let shard = ShardKey::from_u64(parent.get());
    let rows = self.dir.scan_sql(self.txn, &shard, cursor, limit).await?;
    let mut out = Vec::with_capacity(rows.len());
    for (handle, val) in rows {
      out.push((
        self.dir.row_key(&shard, &Handle::new(handle))?.into_vec(),
        val,
      ));
    }
    Ok(out)
  }
}

pub(crate) fn build_mail_view_exec<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: Rc<EngineCtx<B, P>>,
  txn: SqlTxnHandle<B>,
  auth: &SessionIdentity,
  view_id: u32,
  out_ty: Vec<SqlType>,
) -> ExecResult<ChunkRowsExec> {
  let cursor = MailViewCursor {
    engine,
    txn,
    auth: auth.clone(),
    view_id,
    mode: MailCursorMode::Uninit,
  };
  Ok(ChunkRowsExec::new_async(
    out_ty,
    cursor,
    MailViewCursor::pull,
    MailViewCursor::reset,
  ))
}

enum MailCursorMode {
  Uninit,
  Done,
  DeliveryLog(Box<MailDeliveryLogState>),
  Stream(Box<StreamState>),
}

// Heap state for the streaming delivery log cursor, boxed to keep the enum small.
struct MailDeliveryLogState {
  schema: &'static TableSchema,
  table: KvRelTable,
  shard: ShardKey,
  start: Vec<u8>,
  exhausted: bool,
}

struct MailViewCursor<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  engine: Rc<EngineCtx<B, P>>,
  txn: SqlTxnHandle<B>,
  auth: SessionIdentity,
  view_id: u32,
  mode: MailCursorMode,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> MailViewCursor<B, P> {
  fn reset(&mut self) {
    match &mut self.mode {
      MailCursorMode::Uninit | MailCursorMode::Done => {}
      MailCursorMode::DeliveryLog(state) => {
        state.start.clear();
        state.exhausted = false;
      }
      MailCursorMode::Stream(state) => state.reset(),
    }
  }

  async fn pull(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    if matches!(self.mode, MailCursorMode::Uninit) {
      self.init_mode().await?;
    }
    match &mut self.mode {
      MailCursorMode::Uninit | MailCursorMode::Done => Ok(None),
      MailCursorMode::DeliveryLog(state) => {
        if state.exhausted {
          return Ok(None);
        }
        let mut txn = self.txn.lease().map_err(mail_scan_err)?;
        if self.engine.store.split_system {
          txn
            .open_system_snapshot(&self.engine.store.sys_backend)
            .await
            .map_err(mail_scan_err)?;
        }
        let raw_li = state
          .table
          .scan_sql(&mut txn, &state.shard, &mut state.start, MAIL_STREAM_BATCH)
          .await
          .map_err(mail_scan_err)?;
        if state.start.is_empty() {
          state.exhausted = true;
        }
        if raw_li.is_empty() {
          return Ok(None);
        }
        let mut out = Vec::with_capacity(raw_li.len());
        for (handle, val) in raw_li {
          let row = MailOutboxViewRow::decode(state.schema, &state.shard, &handle, &val)
            .map_err(mail_scan_err)?;
          out.push(delivery_log_data_row(row));
        }
        Ok(Some(out))
      }
      MailCursorMode::Stream(state) => {
        let mut txn = self.txn.lease().map_err(mail_scan_err)?;
        if self.engine.store.split_system {
          txn
            .open_system_snapshot(&self.engine.store.sys_backend)
            .await
            .map_err(mail_scan_err)?;
        }
        let rel = self.engine.rel_catalog().clone();
        state.pull_page(&rel, &mut txn).await
      }
    }
  }

  async fn init_mode(&mut self) -> ExecResult<()> {
    let rel = self.engine.rel_catalog().clone();
    // Enforce authorization before touching any `mail_*` control-plane table.
    require_mail_tenant_admin(&rel, &self.auth).await?;
    let tenant_id = self.auth.tenant_id;
    if self.view_id == MAIL_DELIVERY_LOG_VIEW_ID {
      let Some(ob_schema) = rel.static_schema(sys_table_id::MAIL_OUTBOX) else {
        self.mode = MailCursorMode::Done;
        return Ok(());
      };
      let ob_tbl = rel
        .table_handle(sys_table_id::MAIL_OUTBOX)
        .map_err(mail_scan_err)?;
      self.mode = MailCursorMode::DeliveryLog(Box::new(MailDeliveryLogState {
        schema: ob_schema,
        table: ob_tbl,
        shard: ShardKey::from_u64(tenant_id.get()),
        start: Vec::new(),
        exhausted: false,
      }));
      return Ok(());
    }
    let state = build_stream_state(&rel, self.view_id, tenant_id, now_ms())?;
    self.mode = match state {
      Some(state) => MailCursorMode::Stream(Box::new(state)),
      None => MailCursorMode::Done,
    };
    Ok(())
  }
}

fn delivery_log_data_row(row: MailOutboxViewRow) -> DataRow {
  vec![
    OwnedDatum::Int8(row.outbox_id as i64),
    OwnedDatum::Int8(row.tenant_id as i64),
    OwnedDatum::Int8(row.domain_id as i64),
    row
      .account_id
      .map_or(OwnedDatum::Null, |id| OwnedDatum::Int8(id as i64)),
    OwnedDatum::Int8(row.message_id as i64),
    OwnedDatum::Text(row.envelope_from.into()),
    OwnedDatum::Text(row.rcpt_domain.into()),
    OwnedDatum::Int2(i16::from(row.state)),
    OwnedDatum::Int4(i32::from(row.attempt_cnt)),
    OwnedDatum::Int8(row.next_attempt_ms as i64),
    row
      .last_host_id
      .map_or(OwnedDatum::Null, |id| OwnedDatum::Int8(id as i64)),
    OwnedDatum::Text(row.last_mx_host.into()),
    row
      .last_smtp_code
      .map_or(OwnedDatum::Null, |c| OwnedDatum::Int4(i32::from(c))),
    OwnedDatum::Int2(row.last_err_code as i16),
    OwnedDatum::Int2(i16::from(row.hop_depth)),
    OwnedDatum::Int8(row.created_ms as i64),
    OwnedDatum::Int8(row.updated_ms as i64),
  ]
}

pub(super) async fn load_cname_base_map<B: KvStore + Clone>(
  rel: &KvRelEngine<B>,
  txn: &mut SqlTxn<B>,
  tenant_id: TenantId,
) -> ExecResult<HashMap<u64, String>> {
  let mut map = HashMap::default();
  let Some(schema) = rel.static_schema(sys_table_id::MAIL_CNAME_BASE) else {
    return Ok(map);
  };
  let table = rel
    .table_handle(sys_table_id::MAIL_CNAME_BASE)
    .map_err(mail_scan_err)?;
  for tid in [TenantId::ROOT, tenant_id] {
    let shard = ShardKey::from_u64(tid.get());
    for (handle, val) in scan_all_in_shard(&table, txn, &shard, false)
      .await
      .map_err(mail_scan_err)?
    {
      let (id, domain) =
        decode_cname_base_domain(schema, &shard, &handle, &val).map_err(mail_scan_err)?;
      map.insert(id, domain);
    }
  }
  Ok(map)
}

fn normalize_action_target(action_target: &str) -> String {
  action_target
    .trim()
    .trim_start_matches('<')
    .trim_end_matches('>')
    .to_ascii_lowercase()
}

pub(crate) fn target_matches_dest(action_target: &str, dest_norm: &str) -> bool {
  normalize_action_target(action_target).eq_ignore_ascii_case(dest_norm)
}

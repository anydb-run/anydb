//! Streaming control-plane table view over the tenant plane.

use std::collections::VecDeque;

use anydb_spi_kv::KvStore;
use anydb_sys_table::{SysCursor, decode_stored, tenant_main_prefix};
use anydb_spi_type::{TableId, TenantId};
use anydb_spi_tenant::{SysMutateReq, SysMutateRes, SysMutation, SysRow, SysRowCursor, SysScanReq, SysTableSpi, TableError, TableResult, sys_table_id};

use crate::{error::Error, plane::TenantPlane};

type CursorSlot<S> = (TenantId, TableId, SysCursor<S>);

/// Multi-tenant streaming cursor over one control-plane table.
pub struct TenantCursor<S: KvStore + Clone> {
  cursor_li: Vec<CursorSlot<S>>,
  pos: usize,
  remaining: usize,
}

impl<S: KvStore + Clone> TenantCursor<S> {
  /// Returns the next row from the current tenant cursor or advances to the next tenant.
  pub async fn next_row(&mut self) -> TableResult<Option<SysRow>> {
    loop {
      if self.remaining == 0 || self.pos >= self.cursor_li.len() {
        return Ok(None);
      }
      let (tenant_id, table_id, cursor) = &mut self.cursor_li[self.pos];
      match cursor.next_spi().await? {
        Some(row) => {
          self.remaining -= 1;
          let prefix_len = tenant_main_prefix(*tenant_id, *table_id).len();
          let key = row
            .key
            .get(prefix_len..)
            .map(<[u8]>::to_vec)
            .unwrap_or_else(|| row.key.clone());
          let value = decode_stored(&row.value)
            .map(|stored| stored.payload)
            .unwrap_or(row.value);
          return Ok(Some(SysRow { key, value }));
        }
        None => {
          self.pos += 1;
        }
      }
    }
  }
}

impl<S: KvStore + Clone> SysRowCursor for TenantCursor<S> {
  async fn next(&mut self) -> TableResult<Option<SysRow>> {
    self.next_row().await
  }
}

impl<S: KvStore + Clone> SysTableSpi for TenantPlane<S> {
  type Cursor = TenantCursor<S>;

  async fn scan_stream(&self, req: SysScanReq) -> TableResult<Self::Cursor> {
    let _ = self.table_of(req.table).ok_or(TableError::TableNotFound)?;
    let tenant_li = if req.include_subtree {
      self.descendant_li(req.tenant_id).await?
    } else {
      vec![req.tenant_id]
    };
    let limit = if req.limit == 0 {
      anydb_spi_tenant::DEFAULT_SCAN_LIMIT
    } else {
      req.limit
    };
    let mut cursor_li = Vec::with_capacity(tenant_li.len());
    for tenant_id in tenant_li {
      let table = self.table_of(req.table).ok_or(TableError::TableNotFound)?;
      let child_req = SysScanReq {
        table: req.table,
        tenant_id,
        include_subtree: false,
        start: req.start.clone(),
        end: req.end.clone(),
        limit,
        predicate_li: req.predicate_li.clone(),
      };
      let cursor = table
        .scan(self.store.clone(), child_req)
        .await
        .map_err(sys_to_table)?;
      cursor_li.push((tenant_id, req.table, cursor));
    }
    Ok(TenantCursor {
      cursor_li,
      pos: 0,
      remaining: limit,
    })
  }

  async fn mutate(&self, req: SysMutateReq) -> TableResult<SysMutateRes> {
    let table = self.table_of(req.table).ok_or(TableError::TableNotFound)?;
    let mut commit_ts = 0u64;
    let mut applied = 0usize;
    for mutation in req.mutation_li {
      match mutation {
        SysMutation::Put { key, value } => {
          commit_ts = table
            .put(
              &self.store,
              anydb_sys_table::PutReq {
                tenant_id: req.tenant_id,
                primary_key: key,
                payload: value,
                index_li: Vec::new(),
                policy: anydb_sys_table::WritePolicy::Upsert,
              },
            )
            .await
            .map_err(sys_to_table)?;
          applied += 1;
        }
        SysMutation::Delete { key } => {
          table
            .delete(&self.store, req.tenant_id, &key)
            .await
            .map_err(sys_to_table)?;
          applied += 1;
        }
      }
    }
    Ok(SysMutateRes { applied, commit_ts })
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  pub(crate) fn table_of(&self, table: TableId) -> Option<&anydb_sys_table::SysRecordTable> {
    match table.get() {
      v if v == sys_table_id::TENANT.get() => Some(&self.tenants),
      v if v == sys_table_id::PRINCIPAL.get() => Some(&self.principals),
      v if v == sys_table_id::CREDENTIAL.get() => Some(&self.credentials),
      v if v == sys_table_id::RESOURCE.get() => Some(&self.resources),
      v if v == sys_table_id::GRANT.get() => Some(&self.grants),
      v if v == sys_table_id::USAGE.get() => Some(&self.usage),
      v if v == sys_table_id::TRIGGER_RULE.get() => Some(&self.rules),
      v if v == sys_table_id::TRIGGER_ERROR.get() => Some(&self.errors),
      _ => None,
    }
  }

  async fn descendant_li(&self, root: TenantId) -> TableResult<Vec<TenantId>> {
    let mut out = Vec::new();
    let mut queue = VecDeque::new();
    queue.push_back(root);
    while let Some(current) = queue.pop_front() {
      out.push(current);
      let child_li = self.children_of(current).await.map_err(wrap_err)?;
      for child in child_li {
        queue.push_back(child);
      }
    }
    Ok(out)
  }
}

fn wrap_err(err: Error) -> TableError {
  match err {
    Error::Conflict => TableError::Contract(anydb_spi_tenant::Error::Conflict),
    Error::NotFound => TableError::Contract(anydb_spi_tenant::Error::NotFound),
    Error::PermissionDenied => TableError::Contract(anydb_spi_tenant::Error::PermissionDenied),
    Error::GateBlocked => TableError::Contract(anydb_spi_tenant::Error::GateBlocked),
    Error::Spi(err) => TableError::Contract(err),
    Error::Table(err) => sys_to_table(err),
    other => TableError::Backend(other.to_string()),
  }
}

fn sys_to_table(err: anydb_sys_table::Error) -> TableError {
  match err {
    anydb_sys_table::Error::Conflict => TableError::Contract(anydb_spi_tenant::Error::Conflict),
    anydb_sys_table::Error::NotFound => TableError::Contract(anydb_spi_tenant::Error::NotFound),
    anydb_sys_table::Error::Contract(err) => TableError::Contract(err),
    other => TableError::Backend(other.to_string()),
  }
}

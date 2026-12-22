//! Streaming `SysTableSpi` projection over the 13 mail system tables.

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_sys_table::{SysCursor, decode_stored, tenant_main_prefix};
use anydb_spi_type::TenantId;
use anydb_spi_tenant::{SysMutateReq, SysMutateRes, SysMutation, SysRow, SysRowCursor, SysScanReq, SysTableId, SysTableSpi, TableError, TableResult};

use crate::platform::MailPlane;

type MailCursorState<S> = (TenantId, SysTableId, SysCursor<S>);

/// Bounded streaming cursor over one mail system table.
pub struct MailCursor<S: KvStore + Clone> {
  state: MailCursorState<S>,
  remaining: usize,
}

impl<S: KvStore + Clone> MailCursor<S> {
  /// Returns the next decoded row with its tenant prefix stripped.
  pub async fn next_row(&mut self) -> TableResult<Option<SysRow>> {
    if self.remaining == 0 {
      return Ok(None);
    }
    let (tenant_id, table_id, cursor) = &mut self.state;
    let Some(row) = cursor.next_spi().await? else {
      return Ok(None);
    };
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
    Ok(Some(SysRow { key, value }))
  }
}

impl<S: KvStore + Clone> SysRowCursor for MailCursor<S> {
  async fn next(&mut self) -> TableResult<Option<SysRow>> {
    self.next_row().await
  }
}

impl<S: KvStore + Clone, O: ObjStore> SysTableSpi for MailPlane<S, O> {
  type Cursor = MailCursor<S>;

  async fn scan_stream(&self, req: SysScanReq) -> TableResult<Self::Cursor> {
    if req.include_subtree {
      return Err(TableError::Contract(
        anydb_spi_tenant::Error::InvalidArgument("mail plane scan is single-tenant"),
      ));
    }
    let table = self.table_of(req.table).ok_or(TableError::TableNotFound)?;
    let limit = if req.limit == 0 {
      anydb_spi_tenant::DEFAULT_SCAN_LIMIT
    } else {
      req.limit
    };
    let child_req = SysScanReq {
      table: req.table,
      tenant_id: req.tenant_id,
      include_subtree: false,
      start: req.start,
      end: req.end,
      limit,
      predicate_li: req.predicate_li,
    };
    let cursor = table
      .scan(self.store.clone(), child_req)
      .await
      .map_err(sys_to_table_error)?;
    Ok(MailCursor {
      state: (req.tenant_id, req.table, cursor),
      remaining: limit,
    })
  }

  async fn mutate(&self, req: SysMutateReq) -> TableResult<SysMutateRes> {
    let table = self.table_of(req.table).ok_or(TableError::TableNotFound)?;
    let mut applied = 0usize;
    let mut commit_ts = 0u64;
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
            .map_err(sys_to_table_error)?;
          applied += 1;
        }
        SysMutation::Delete { key } => {
          table
            .delete(&self.store, req.tenant_id, &key)
            .await
            .map_err(sys_to_table_error)?;
          applied += 1;
        }
      }
    }
    Ok(SysMutateRes { applied, commit_ts })
  }
}

fn sys_to_table_error(err: anydb_sys_table::Error) -> TableError {
  match err {
    anydb_sys_table::Error::Conflict => TableError::Contract(anydb_spi_tenant::Error::Conflict),
    anydb_sys_table::Error::NotFound => TableError::Contract(anydb_spi_tenant::Error::NotFound),
    anydb_sys_table::Error::Contract(err) => TableError::Contract(err),
    other => TableError::Backend(other.to_string()),
  }
}

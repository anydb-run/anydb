//! Paged storage-accounting work carried by `SYS_GC_TASK`.

use std::borrow::Cow;

use anydb_base::{KeyRange as BaseKeyRange, TimeoutBudget};
use anydb_catalog::{CatalogMutation, gc_task_done_key, is_cas_conflict};
use anydb_rel_sys::{USAGE_DELTA_SCHEMA, UsageDeltaRow, UsageDeltaRowKey};
use anydb_spi_kv::{KeyRange, KvStore, WriteCond};
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelKey, RelRow, RelTable, RowBuilder, SpiRowCodec, TableMeta, TableSchema,
};
use anydb_spi_type::{DatabaseId, EngineId, OrgId, RowCodec, RowRef, RowScratch, SchemaId, SchemaVer};
use anydb_store::KvRelTable;
use hio_sync::AbortToken;

use super::{GcPrefix, GcTask};
use crate::error::{Error, Result, budget_deadline, commit_ddl_mutations, tso_to_hlc_u64};

/// Subject discriminant for per-database `usage_delta` rows (R03 schema).
const USAGE_SUBJECT_DB: u8 = 2;
/// Fixed rows read by one asynchronous accounting page.
pub(super) const USAGE_SCAN_PAGE: u32 = 1_024;

/// One raw key/value pair emitted for a completed usage page.
type RawPair = (Vec<u8>, Vec<u8>);

/// Builds the `TableMeta` corresponding to a static R03 `TableSchema`.
fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DatabaseId::new(0),
    schema_id: SchemaId::new(0),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

/// Builds the R03 `usage_delta` (table 6) physical row key for `row_key`.
fn usage_delta_kv_key(row_key: &UsageDeltaRowKey) -> Vec<u8> {
  let tbl = KvRelTable::new(schema_to_table_meta(&USAGE_DELTA_SCHEMA));
  tbl
    .row_key(&row_key.shard_key(), &row_key.to_handle())
    .into_vec()
}

/// Decodes an existing `SROW`-encoded `UsageDeltaRow`, returning `None` if absent.
async fn read_existing_usage_delta<B: KvStore>(
  backend: &B,
  key: &[u8],
  budget: TimeoutBudget,
) -> Result<Option<UsageDeltaRow>> {
  let deadline = budget_deadline(budget)?;
  let Some(raw) = backend.get(key, None, deadline).await? else {
    return Ok(None);
  };
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], &raw, &[], &mut scratch)
    .map_err(|_| Error::InvalidJob("malformed R03 usage_delta row"))?;
  let mut col_ids = Vec::with_capacity(decoded.len());
  let mut datums = Vec::with_capacity(decoded.len());
  for (cid, datum) in decoded.iter() {
    col_ids.push(cid);
    datums.push(datum);
  }
  let row = UsageDeltaRow::decode(&RowRef::new(&col_ids, &datums))
    .map_err(|_| Error::InvalidJob("corrupt R03 usage_delta columns"))?;
  Ok(Some(row))
}

/// Processes one bounded page of a SQL usage-accounting task.
///
/// Each page either advances the stored remaining range or retires the task
/// while atomically emitting its negative or positive `usage_delta` storage
/// delta. A CAS conflict leaves the task for the next drain pass without
/// writing a duplicate delta.
pub(super) async fn step_usage_task<B: KvStore>(
  backend: &B,
  task_key: &[u8],
  task: &GcTask,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<usize> {
  let GcPrefix::SqlUsage {
    db_id,
    at_hour,
    sign,
    ..
  } = task.prefix
  else {
    return Err(Error::InvalidJob("not a SQL usage GC task"));
  };
  if abort.is_aborted() {
    return Ok(0);
  }
  let Some((start, end)) = task.range_li.first().cloned() else {
    return finish_task(backend, task_key, task, None, budget).await;
  };
  let read_ts = if task.drop_start_ts > 0 {
    Some(tso_to_hlc_u64(task.drop_start_ts.saturating_sub(1)))
  } else {
    None
  };
  let deadline = budget_deadline(budget)?;
  let page = backend
    .scan(
      &KeyRange::forward(start.clone(), end.clone(), USAGE_SCAN_PAGE as usize),
      read_ts,
      deadline,
    )
    .await?;
  let mut page_byte = 0_u64;
  let next_key = if page.is_empty() {
    None
  } else {
    for pair in &page {
      page_byte = page_byte.saturating_add(
        u64::try_from(pair.key.len().saturating_add(pair.val.len())).unwrap_or(u64::MAX),
      );
    }
    let last_key = page
      .last()
      .map(|pair| pair.key.as_slice())
      .ok_or(Error::InvalidJob("usage GC scan lost its last key"))?;
    BaseKeyRange::new(&start, &end).next_page_cursor(&start, last_key)
  };
  let mut remaining = task.range_li.clone();
  if let Some(next_key) = next_key {
    remaining[0] = (next_key, end);
  } else {
    remaining.remove(0);
  }
  let raw = if page_byte == 0 {
    None
  } else {
    let row_key = UsageDeltaRowKey {
      tenant_id: task.org_id,
      subject_kind: USAGE_SUBJECT_DB,
      subject_id: db_id,
      engine_id: EngineId::PG.get(),
      hour_ts: at_hour,
    };
    let kv_key = usage_delta_kv_key(&row_key);
    let existing = read_existing_usage_delta(backend, &kv_key, budget).await?;
    Some(usage_raw_row(
      &row_key,
      kv_key,
      sign,
      page_byte,
      existing.as_ref(),
    ))
  };
  if remaining.is_empty() {
    finish_task(backend, task_key, task, raw, budget).await
  } else {
    let mut updated = task.clone();
    updated.range_li = remaining;
    let mut mutation_li =
      vec![CatalogMutation::put(task_key, &updated.encode()?).with_cond(WriteCond::IfPresent)];
    if let Some((key, value)) = raw {
      mutation_li.push(CatalogMutation::put(&key, &value));
    }
    match commit_ddl_mutations(backend, mutation_li, budget).await {
      Ok(_) => Ok(0),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(0),
      Err(err) => Err(err),
    }
  }
}

/// Retires one completed usage task and emits its accumulated delta atomically.
async fn finish_task<B: KvStore>(
  backend: &B,
  task_key: &[u8],
  task: &GcTask,
  raw: Option<RawPair>,
  budget: TimeoutBudget,
) -> Result<usize> {
  let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
  let mut mutation_li = vec![
    CatalogMutation::delete(task_key).with_cond(WriteCond::IfPresent),
    CatalogMutation::delete(&done_key),
  ];
  if let Some((key, value)) = raw {
    mutation_li.push(CatalogMutation::put(&key, &value));
  }
  match commit_ddl_mutations(backend, mutation_li, budget).await {
    Ok(_) => Ok(task.range_li.len().max(1)),
    Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(0),
    Err(err) => Err(err),
  }
}

/// Encodes one R03 `usage_delta` (table 6) row accumulating the completed page delta.
fn usage_raw_row(
  row_key: &UsageDeltaRowKey,
  kv_key: Vec<u8>,
  sign: i8,
  page_byte: u64,
  existing: Option<&UsageDeltaRow>,
) -> RawPair {
  let magnitude = i64::try_from(page_byte).unwrap_or(i64::MAX);
  let signed = if sign >= 0 {
    magnitude
  } else {
    magnitude.saturating_neg()
  };
  let mut row = existing.cloned().unwrap_or_else(|| UsageDeltaRow {
    tenant_id: row_key.tenant_id,
    subject_kind: row_key.subject_kind,
    subject_id: row_key.subject_id,
    engine_id: row_key.engine_id,
    hour_ts: row_key.hour_ts,
    ..UsageDeltaRow::default()
  });
  row.byte_cnt = row.byte_cnt.saturating_add(signed);
  let mut value = Vec::new();
  let mut builder = RowBuilder::new(&mut value);
  row.encode(&mut builder);
  (kv_key, value)
}

//! Paged storage-accounting work carried by `SYS_GC_TASK`.

use anydb_base::{KeyRange as BaseKeyRange, TimeoutBudget, tso_to_hlc_u64};
use anydb_catalog::{CatalogMutation, gc_task_done_key, is_cas_conflict};
use anydb_rel_sys::{USAGE_DELTA_SCHEMA, USAGE_SUBJECT_DB, UsageDeltaRow, UsageDeltaRowKey};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::{RelKey, RelRow, RelTable, RowBuilder, RowKeyAad, SpiRowCodec};
use anydb_spi_type::{EngineId, KeyspaceId, RowScratch};
use anydb_store::KvRelTable;
use hio_sync::AbortToken;

use super::{GcPrefix, GcTask};
use crate::error::{Error, Result, commit_ddl_txn_mutations};

/// Fixed rows read by one asynchronous accounting page.
pub(super) const USAGE_SCAN_PAGE: u32 = 1_024;

/// One raw key/value pair emitted for a completed usage page.
type RawPair = (Vec<u8>, Vec<u8>);

/// Pending signed storage delta accumulated from one scanned usage GC page.
struct UsageDeltaSpec {
  row_key: UsageDeltaRowKey,
  kv_key: Vec<u8>,
  sign: i8,
  page_byte: u64,
}

/// Builds the R03 `usage_delta` (table 6) physical row key for `row_key`.
fn usage_delta_kv_key(row_key: &UsageDeltaRowKey) -> Result<Vec<u8>> {
  let tbl = KvRelTable::new(USAGE_DELTA_SCHEMA.to_table_meta());
  Ok(
    tbl
      .row_key(&row_key.shard_key(), &row_key.to_handle())
      .map_err(|_| Error::InvalidJob("usage_delta row key overflow"))?
      .into_vec(),
  )
}

/// Decodes one `SpiRowCodec`-encoded `UsageDeltaRow` from raw KV value bytes.
fn decode_usage_delta_row(kv_key: &[u8], raw: &[u8]) -> Result<UsageDeltaRow> {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .map_err(|_| Error::InvalidJob("malformed R03 usage_delta row"))?;
  UsageDeltaRow::decode(&decoded).map_err(|_| Error::InvalidJob("corrupt R03 usage_delta columns"))
}

/// Processes one bounded page of a SQL usage-accounting task.
///
/// Each page either advances the stored remaining range or retires the task
/// while atomically reading, accumulating, and committing its `usage_delta`
/// storage delta inside the same KV transaction. A CAS conflict leaves the task
/// for the next drain pass without losing concurrent updates.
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
  let deadline = budget.effective_deadline_checked()?;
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
      let pair_byte = pair
        .key
        .len()
        .checked_add(pair.val.len())
        .and_then(|len| u64::try_from(len).ok())
        .ok_or(Error::InvalidJob("usage GC page pair byte size overflow"))?;
      page_byte = page_byte
        .checked_add(pair_byte)
        .ok_or(Error::InvalidJob("usage GC page total byte overflow"))?;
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
  let delta = if page_byte == 0 {
    None
  } else {
    let row_key = UsageDeltaRowKey {
      writer_epoch: 0,
      tenant_id: task.org_id,
      subject_kind: USAGE_SUBJECT_DB,
      subject_id: db_id,
      engine_id: EngineId::PG.get(),
      hour_ts: at_hour,
    };
    let kv_key = usage_delta_kv_key(&row_key)?;
    Some(UsageDeltaSpec {
      row_key,
      kv_key,
      sign,
      page_byte,
    })
  };
  if remaining.is_empty() {
    finish_task(backend, task_key, task, delta, budget).await
  } else {
    let mut updated = task.clone();
    updated.range_li = remaining;
    let task_mut =
      CatalogMutation::put(task_key, &updated.encode()?).with_cond(WriteCond::IfPresent);
    commit_usage_step(backend, task_mut, None, delta, budget).await?;
    Ok(0)
  }
}

/// Retires one completed usage task and commits its accumulated delta atomically.
async fn finish_task<B: KvStore>(
  backend: &B,
  task_key: &[u8],
  task: &GcTask,
  delta: Option<UsageDeltaSpec>,
  budget: TimeoutBudget,
) -> Result<usize> {
  let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
  let task_mut = CatalogMutation::delete(task_key).with_cond(WriteCond::IfPresent);
  if commit_usage_step(backend, task_mut, Some(&done_key), delta, budget).await? {
    Ok(task.range_li.len().max(1))
  } else {
    Ok(0)
  }
}

/// Reads any existing `usage_delta` bucket row inside `backend.begin(...)`, adds `delta`,
/// and commits together with `task_mut` (and optional `done_key` deletion).
async fn commit_usage_step<B: KvStore>(
  backend: &B,
  task_mut: CatalogMutation,
  done_key: Option<&[u8]>,
  delta: Option<UsageDeltaSpec>,
  budget: TimeoutBudget,
) -> Result<bool> {
  let deadline = budget.effective_deadline_checked()?;
  let txn = backend.begin(deadline).await?;
  let mut mutation_li = Vec::with_capacity(3);
  mutation_li.push(task_mut);
  if let Some(done_key) = done_key {
    mutation_li.push(CatalogMutation::delete(done_key));
  }
  if let Some(UsageDeltaSpec {
    row_key,
    kv_key,
    sign,
    page_byte,
  }) = delta
  {
    let existing_raw = match txn.get(&kv_key, deadline).await {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let existing = match existing_raw {
      Some(raw) => match decode_usage_delta_row(&kv_key, &raw) {
        Ok(row) => Some(row),
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      },
      None => None,
    };
    let cond = if existing.is_some() {
      WriteCond::IfPresent
    } else {
      WriteCond::IfAbsent
    };
    let (key, value) = match usage_raw_row(&row_key, kv_key, sign, page_byte, existing.as_ref()) {
      Ok(pair) => pair,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    mutation_li.push(CatalogMutation::put_owned(key, value).with_cond(cond));
  }
  match commit_ddl_txn_mutations(backend, txn, mutation_li, budget).await {
    Ok(_) => Ok(true),
    Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(false),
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
) -> Result<RawPair> {
  let magnitude =
    i64::try_from(page_byte).map_err(|_| Error::InvalidJob("usage_delta page bytes overflow"))?;
  let signed = if sign >= 0 {
    magnitude
  } else {
    magnitude
      .checked_neg()
      .ok_or(Error::InvalidJob("usage_delta signed delta overflow"))?
  };
  let mut row = existing.cloned().unwrap_or_else(|| UsageDeltaRow {
    tenant_id: row_key.tenant_id,
    subject_kind: row_key.subject_kind,
    subject_id: row_key.subject_id,
    engine_id: row_key.engine_id,
    hour_ts: row_key.hour_ts,
    ..UsageDeltaRow::default()
  });
  row.byte_cnt = row
    .byte_cnt
    .checked_add(signed)
    .ok_or(Error::InvalidJob("usage_delta byte_cnt overflow"))?;
  let mut value = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut builder = RowBuilder::new_with_aad(&mut value, aad);
  row
    .encode(&mut builder)
    .map_err(|_| Error::InvalidJob("failed to encode R03 usage_delta row"))?;
  Ok((kv_key, value))
}

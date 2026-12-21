//! Paged storage-accounting work carried by `SYS_GC_TASK`.

use std::time::Instant;

use anydb_base::{KeyRange, RawUsageDelta, TimeoutBudget};
use anydb_catalog::{commit_mutation_li, gc_task_done_key, is_cas_conflict};
use anydb_kv::{KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::push_record_prefix;
use hio_sync::AbortToken;

use super::{GcPrefix, GcTask};
use crate::error::{Error, Result};

/// One raw key/value pair emitted for a completed usage page.
type RawPair = (Vec<u8>, Vec<u8>);
/// Fixed rows read by one asynchronous accounting page.
pub(super) const USAGE_SCAN_PAGE: u32 = 1_024;
/// Reserved usage raw-hourly table id shared with the usage ledger layout.
const SYS_USAGE_RAW_HOURLY: i64 = 198;
/// Fixed encoded width of one raw usage value.
const RAW_VALUE_LEN: usize = 40;

/// Processes one bounded page of a SQL usage-accounting task.
///
/// Each page either advances the stored remaining range or retires the task
/// while atomically emitting its negative or positive raw storage delta. A
/// CAS conflict leaves the task for the next drain pass without writing a
/// duplicate delta.
pub(super) async fn step_usage_task<B: KvClient>(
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
  let ts = if task.drop_start_ts > 0 {
    task.drop_start_ts.saturating_sub(1)
  } else {
    backend.tso().await?
  };
  let page = backend
    .scan(ScanReq {
      begin: start.clone(),
      end: end.clone(),
      limit: USAGE_SCAN_PAGE,
      ts,
      mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: true,
      request_source: crate::INTERNAL_DDL_SOURCE,
      budget,
      now: Instant::now(),
    })
    .await?;
  let mut page_byte = 0_u64;
  let next_key = if page.is_empty() {
    None
  } else {
    for (key, value) in &page {
      page_byte = page_byte
        .saturating_add(u64::try_from(key.len().saturating_add(value.len())).unwrap_or(u64::MAX));
    }
    let last_key = page
      .last()
      .map(|(key, _)| key.as_slice())
      .ok_or(Error::InvalidJob("usage GC scan lost its last key"))?;
    KeyRange::new(&start, &end).next_page_cursor(&start, last_key)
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
    Some(usage_raw_row(task, db_id, at_hour, sign, page_byte, &start))
  };
  if remaining.is_empty() {
    finish_task(backend, task_key, task, raw, budget).await
  } else {
    let mut updated = task.clone();
    updated.range_li = remaining;
    let mut mutation_li = vec![
      MutationEntry::put(task_key, &updated.encode()?).with_assertion(Assertion::Exist),
    ];
    if let Some((key, value)) = raw {
      mutation_li.push(MutationEntry::put(&key, &value));
    }
    match commit_mutation_li(backend, mutation_li, task_key, budget, "internal_ddl").await {
      Ok(_) => Ok(0),
      Err(err) if is_cas_conflict(&err) => Ok(0),
      Err(err) => Err(Error::from(err)),
    }
  }
}

/// Retires one completed usage task and emits its last page delta atomically.
async fn finish_task<B: KvClient>(
  backend: &B,
  task_key: &[u8],
  task: &GcTask,
  raw: Option<RawPair>,
  budget: TimeoutBudget,
) -> Result<usize> {
  let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
  let mut mutation_li = vec![
    MutationEntry::delete(task_key).with_assertion(Assertion::Exist),
    MutationEntry::delete(&done_key),
  ];
  if let Some((key, value)) = raw {
    mutation_li.push(MutationEntry::put(&key, &value));
  }
  match commit_mutation_li(backend, mutation_li, task_key, budget, "internal_ddl").await {
    Ok(_) => Ok(task.range_li.len().max(1)),
    Err(err) if is_cas_conflict(&err) => Ok(0),
    Err(err) => Err(Error::from(err)),
  }
}

/// Encodes one node-exclusive raw usage row for a completed page.
fn usage_raw_row(
  task: &GcTask,
  db_id: u64,
  at_hour: u64,
  sign: i8,
  page_byte: u64,
  page_start: &[u8],
) -> RawPair {
  let mut key = Vec::with_capacity(64);
  push_record_prefix(&mut key, SYS_USAGE_RAW_HOURLY);
  key.extend_from_slice(&at_hour.to_be_bytes());
  key.extend_from_slice(&task.org_id.to_be_bytes());
  key.extend_from_slice(&db_id.to_be_bytes());
  key.extend_from_slice(&0_u64.to_be_bytes());
  key.extend_from_slice(&task.task_id.to_be_bytes());
  key.extend_from_slice(&fnv64(page_start).to_be_bytes());
  let magnitude = i64::try_from(page_byte).unwrap_or(i64::MAX);
  let signed = if sign >= 0 {
    magnitude
  } else {
    magnitude.saturating_neg()
  };
  let delta = RawUsageDelta::new(0, 0, signed);
  let mut value = Vec::with_capacity(RAW_VALUE_LEN);
  value.extend_from_slice(&delta.read_row_cnt.to_le_bytes());
  value.extend_from_slice(&delta.write_row_cnt.to_le_bytes());
  value.extend_from_slice(&delta.read_byte.to_le_bytes());
  value.extend_from_slice(&delta.write_byte.to_le_bytes());
  value.extend_from_slice(&delta.storage_byte_delta.to_le_bytes());
  (key, value)
}

/// FNV-1a hash distinguishing pages of one task in the raw row identity.
fn fnv64(bytes: &[u8]) -> u64 {
  let mut hash = 0xcbf2_9ce4_8422_2325_u64;
  for &byte in bytes {
    hash ^= u64::from(byte);
    hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
  }
  hash
}

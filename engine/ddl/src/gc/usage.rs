//! Paged storage-accounting work carried by `SYS_GC_TASK`.

use core::mem::size_of;
use std::time::Instant;

use anydb_base::{KeyRange, RawUsageDelta, TimeoutBudget};
use anydb_catalog::{
  SYS_GC_TASK, commit_mutation_li, gc_task_done_key, is_cas_conflict, table_prefix_with,
};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use hio_sync::AbortToken;

use super::{GcPrefix, GcTask};
use crate::error::{Error, Result};

#[path = "../../../usage/src/key.rs"]
mod usage_key;

use self::usage_key::{RawUsageKey, raw_hourly_key};

/// One raw key/value pair emitted for a completed usage page.
type RawPair = (Vec<u8>, Vec<u8>);
/// One raw usage row plus its page-sequence progress key and new sequence.
type PendingRaw = (RawPair, Vec<u8>, u64);
/// Fixed rows read by one asynchronous accounting page.
pub(super) const USAGE_SCAN_PAGE: u32 = 1_024;
/// Tag of the per-task monotonic page sequence progress row under `SYS_GC_TASK`.
const GC_USAGE_SEQ_TAG: u8 = b's';
/// Compile-time references keeping the shared usage key codec API reachable.
fn anchor_usage_key_api() {
  let _ = usage_key::raw_hourly_key;
  let _ = usage_key::decode_raw_hourly_key;
  let _ = usage_key::decode_raw_hour;
  let _ = usage_key::raw_hour_range;
  let _ = usage_key::raw_retention_range;
  let _ = usage_key::meta_ledger_key;
  let _ = usage_key::meta_hourly_key;
  let _ = usage_key::decode_meta_ledger_key;
  let _ = usage_key::decode_meta_hourly_key;
  let _ = usage_key::decode_meta_hour;
  let _ = usage_key::meta_hour_range;
  let _ = usage_key::meta_retention_range;
  let _ = usage_key::db_summary_key;
  let _ = usage_key::decode_db_summary_key;
  let _ = usage_key::user_summary_key;
  let _ = usage_key::decode_user_summary_key;
  let _ = usage_key::org_summary_key;
  let _ = usage_key::decode_org_summary_key;
  let _ = usage_key::table_range;
  let _ = usage_key::month_of_hour;
  let _ = usage_key::month_start_hour;
  let _ = usage_key::month_end_hour;
  let _ = usage_key::next_month;
  let _ = usage_key::prev_month;
}

const _: () = {
  let _ = anchor_usage_key_api;
};

/// Raw key of the monotonic page sequence progress row of one usage task.
fn usage_seq_key(task: &GcTask) -> Vec<u8> {
  let mut key = table_prefix_with(SYS_GC_TASK, 1 + 4 + 8 + 8);
  key.push(GC_USAGE_SEQ_TAG);
  key.extend_from_slice(&task.keyspace_id.to_be_bytes());
  key.extend_from_slice(&task.org_id.to_be_bytes());
  key.extend_from_slice(&task.task_id.to_be_bytes());
  key
}

/// Reads the last committed page sequence of one usage task.
async fn read_page_seq<B: KvClient>(
  backend: &B,
  seq_key: &[u8],
  budget: TimeoutBudget,
) -> Result<u64> {
  let ts = backend.tso().await?;
  let raw = backend
    .get(GetReq {
      key_li: vec![seq_key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(crate::INTERNAL_DDL_SOURCE),
    })
    .await?
    .into_iter()
    .next()
    .flatten();
  let Some(raw) = raw else {
    return Ok(0);
  };
  let bytes: [u8; 8] = raw
    .as_slice()
    .try_into()
    .map_err(|_| Error::InvalidJob("malformed GC usage page sequence"))?;
  Ok(u64::from_be_bytes(bytes))
}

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
    let seq_key = usage_seq_key(task);
    let page_seq = read_page_seq(backend, &seq_key, budget).await?.saturating_add(1);
    Some((
      usage_raw_row(task, db_id, at_hour, sign, page_byte, page_seq),
      seq_key,
      page_seq,
    ))
  };
  if remaining.is_empty() {
    finish_task(backend, task_key, task, raw, budget).await
  } else {
    let mut updated = task.clone();
    updated.range_li = remaining;
    let mut mutation_li = vec![
      MutationEntry::put(task_key, &updated.encode()?).with_assertion(Assertion::Exist),
    ];
    if let Some(((key, value), seq_key, page_seq)) = raw {
      mutation_li.push(MutationEntry::put(&key, &value));
      mutation_li.push(MutationEntry::put(&seq_key, &page_seq.to_be_bytes()));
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
  raw: Option<PendingRaw>,
  budget: TimeoutBudget,
) -> Result<usize> {
  let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
  let seq_key = usage_seq_key(task);
  let mut mutation_li = vec![
    MutationEntry::delete(task_key).with_assertion(Assertion::Exist),
    MutationEntry::delete(&done_key),
    MutationEntry::delete(&seq_key),
  ];
  if let Some(((key, value), _, _)) = raw {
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
  page_seq: u64,
) -> RawPair {
  let key = raw_hourly_key(&RawUsageKey {
    hour: at_hour,
    org_id: task.org_id,
    db_id,
    user_id: 0,
    node_id: task.task_id,
    boot_epoch: page_seq,
  });
  let magnitude = i64::try_from(page_byte).unwrap_or(i64::MAX);
  let signed = if sign >= 0 {
    magnitude
  } else {
    magnitude.saturating_neg()
  };
  let delta = RawUsageDelta::new(0, 0, signed);
  let mut value = Vec::with_capacity(size_of::<RawUsageDelta>());
  value.extend_from_slice(&delta.read_row_cnt.to_le_bytes());
  value.extend_from_slice(&delta.write_row_cnt.to_le_bytes());
  value.extend_from_slice(&delta.read_byte.to_le_bytes());
  value.extend_from_slice(&delta.write_byte.to_le_bytes());
  value.extend_from_slice(&delta.storage_byte_delta.to_le_bytes());
  (key.to_vec(), value)
}

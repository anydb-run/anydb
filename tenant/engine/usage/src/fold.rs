//! Single-pass streaming sealed-hour folder for R03 `usage_delta` (6) and
//! `usage_meta_delta` (23).

use std::{collections::BTreeMap, mem::take};

use anydb_base::{MetaUsageDelta, RawUsageDelta, TimeoutBudget};
use anydb_rel_sys::{UsageDeltaRow, UsageMetaDeltaRow};
use anydb_spi_kv::{KeyRange as SpiKeyRange, KvStore, KvTxn};
use anydb_spi_rel::RelRow;
use anydb_spi_type::EngineId;
use hio_exec::yield_now;
use hio_sync::AbortToken;
use ordkey::next_key;

use crate::{
  KvUsageStore, Result, UsageTarget,
  bucket::{meta_delta_from_row, raw_delta_from_row},
  cancel::ensure_live,
  key::{
    all_colocated_range, decode_usage_delta_row, decode_usage_meta_delta_row,
    parse_colocated_usage_key,
  },
  kv::{CasAttempt, cas_commit_result, commit_txn_mutations, map_kv_err, retry_cas, snapshot_ts},
  ops::read_many_txn,
  summary::MonthSummary,
};

const FOLD_SCAN_LIMIT: usize = 1_024;
const BATCH_KEY_MAX: usize = 1_024;
const BATCH_BYTE_MAX: usize = 1_024 * 1_024;
const CHUNK_DELTA_CAP: usize = BATCH_KEY_MAX / 4;
const CHUNK_HOUR_CAP: usize = 32;
const TOMBSTONE_RETENTION_HOURS: u64 = 90 * 24;

mod ancestors;
mod mutations;
use mutations::{fold_org_hours_mutations, mutation_usage};

#[derive(Debug, Clone, Copy, Default)]
struct Traffic {
  read_row_cnt: u64,
  write_row_cnt: u64,
  read_byte: u64,
  write_byte: u64,
  lua_cpu_ns: u64,
}

impl Traffic {
  fn add(&mut self, delta: RawUsageDelta) {
    self.read_row_cnt = self.read_row_cnt.saturating_add(delta.read_row_cnt);
    self.write_row_cnt = self.write_row_cnt.saturating_add(delta.write_row_cnt);
    self.read_byte = self.read_byte.saturating_add(delta.read_byte);
    self.write_byte = self.write_byte.saturating_add(delta.write_byte);
    self.lua_cpu_ns = self.lua_cpu_ns.saturating_add(delta.lua_cpu_ns);
  }

  fn is_zero(self) -> bool {
    self.read_row_cnt == 0
      && self.write_row_cnt == 0
      && self.read_byte == 0
      && self.write_byte == 0
      && self.lua_cpu_ns == 0
  }

  fn apply(self, summary: &mut MonthSummary) {
    summary.read_row_cnt = summary.read_row_cnt.saturating_add(self.read_row_cnt);
    summary.write_row_cnt = summary.write_row_cnt.saturating_add(self.write_row_cnt);
    summary.read_byte = summary.read_byte.saturating_add(self.read_byte);
    summary.write_byte = summary.write_byte.saturating_add(self.write_byte);
    summary.lua_cpu_ns = summary.lua_cpu_ns.saturating_add(self.lua_cpu_ns);
  }
}

#[derive(Debug, Clone, Copy, Default)]
struct SpaceDelta {
  data_byte: i64,
  meta_byte: i64,
  org_meta_byte: i64,
  db_cnt: i64,
  table_cnt: i64,
  obj_cnt: i64,
}

impl SpaceDelta {
  fn add(&mut self, other: Self) {
    self.data_byte = self.data_byte.saturating_add(other.data_byte);
    self.meta_byte = self.meta_byte.saturating_add(other.meta_byte);
    self.org_meta_byte = self.org_meta_byte.saturating_add(other.org_meta_byte);
    self.db_cnt = self.db_cnt.saturating_add(other.db_cnt);
    self.table_cnt = self.table_cnt.saturating_add(other.table_cnt);
    self.obj_cnt = self.obj_cnt.saturating_add(other.obj_cnt);
  }

  fn is_zero(self) -> bool {
    self.data_byte == 0
      && self.meta_byte == 0
      && self.org_meta_byte == 0
      && self.db_cnt == 0
      && self.table_cnt == 0
      && self.obj_cnt == 0
  }
}

#[derive(Clone)]
pub(super) struct RawRow {
  key: Vec<u8>,
  engine_id: u16,
  subject_kind: u8,
  subject_id: u64,
  hour: u64,
  delta: RawUsageDelta,
}

#[derive(Clone)]
pub(super) struct MetaRow {
  key: Vec<u8>,
  db_id: u64,
  delta: MetaUsageDelta,
}

#[derive(Clone)]
pub(super) struct HourBatch {
  hour: u64,
  raw_li: Vec<RawRow>,
  meta_li: Vec<MetaRow>,
}

impl HourBatch {
  fn row_cnt(&self) -> usize {
    self.raw_li.len().saturating_add(self.meta_li.len())
  }
}

impl<B: KvStore + 'static> KvUsageStore<B> {
  /// Folds every sealed hour in `[0, sealed_hour)` into materialized R03 `usage_rollup`
  /// and `usage_pub` tables in a single streaming pass, deleting folded delta rows atomically.
  pub async fn fold_sealed_hours<I: IntoIterator<Item = UsageTarget>>(
    &self,
    target_li: I,
    sealed_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    ensure_live(budget, abort)?;
    if sealed_hour == 0 {
      return Ok(0);
    }
    let mut removed = 0_usize;
    let mut groups = BTreeMap::<EngineId, BTreeMap<EngineId, Option<OrgHours>>>::new();
    for target in target_li {
      if let UsageTarget::Engine(engine) = target {
        groups
          .entry(self.backend_id(engine)?)
          .or_default()
          .insert(engine, None);
      }
    }
    for (owner, mut engines) in groups {
      let backend = self.client(UsageTarget::Engine(owner))?;
      let ctx = FoldCtx {
        store: self,
        backend,
        engine: owner,
        budget,
        abort,
      };
      removed =
        removed.saturating_add(fold_target_single_pass(ctx, &mut engines, sealed_hour).await?);
      for engine in engines.into_keys() {
        self.advance_folded_hour(UsageTarget::Engine(engine), sealed_hour);
      }
    }
    Ok(removed)
  }
}

type OrgHours = (u64, BTreeMap<u64, HourBatch>);

const DELTA_TABLE_ID: u64 = UsageDeltaRow::TABLE.get();
const META_TABLE_ID: u64 = UsageMetaDeltaRow::TABLE.get();
const COLOCATED_TAG: u8 = b's';
const ROW_TAG: u8 = b'r';
const TENANT_SHARD_LEN: u8 = 8;

enum JumpTarget {
  Seek(Vec<u8>),
  Done,
}

fn tenant_table_row_start(tenant_id: u64, table_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(19);
  key.push(COLOCATED_TAG);
  key.push(TENANT_SHARD_LEN);
  key.extend_from_slice(&tenant_id.to_be_bytes());
  key.extend_from_slice(&table_id.to_be_bytes());
  key.push(ROW_TAG);
  key
}

fn next_target_after_non_row(key: &[u8]) -> Option<JumpTarget> {
  if key.first().copied() != Some(COLOCATED_TAG) {
    return Some(JumpTarget::Done);
  }
  let Some(&shard_len) = key.get(1) else {
    return Some(JumpTarget::Seek(vec![COLOCATED_TAG, TENANT_SHARD_LEN]));
  };
  if shard_len < TENANT_SHARD_LEN {
    return Some(JumpTarget::Seek(vec![COLOCATED_TAG, TENANT_SHARD_LEN]));
  }
  if shard_len > TENANT_SHARD_LEN {
    return Some(JumpTarget::Done);
  }
  let (tenant_id, table_id, tag) = parse_colocated_usage_key(key)?;
  let tid = table_id.get();
  if tid < DELTA_TABLE_ID || (tid == DELTA_TABLE_ID && tag < ROW_TAG) {
    return Some(JumpTarget::Seek(tenant_table_row_start(
      tenant_id,
      DELTA_TABLE_ID,
    )));
  }
  if (tid == DELTA_TABLE_ID && tag > ROW_TAG)
    || (tid > DELTA_TABLE_ID && tid < META_TABLE_ID)
    || (tid == META_TABLE_ID && tag < ROW_TAG)
  {
    return Some(JumpTarget::Seek(tenant_table_row_start(
      tenant_id,
      META_TABLE_ID,
    )));
  }
  if let Some(next_tenant) = tenant_id.checked_add(1) {
    Some(JumpTarget::Seek(tenant_table_row_start(
      next_tenant,
      DELTA_TABLE_ID,
    )))
  } else {
    Some(JumpTarget::Done)
  }
}

struct FoldCtx<'a, B: KvStore + 'static> {
  store: &'a KvUsageStore<B>,
  backend: &'a B,
  engine: EngineId,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

async fn ensure_org_hour_batch<'a, B: KvStore + 'static>(
  cur_org: &'a mut Option<OrgHours>,
  tenant_id: u64,
  hour_ts: u64,
  ctx: &FoldCtx<'_, B>,
  removed: &mut usize,
) -> Result<&'a mut HourBatch> {
  let switching = matches!(cur_org, Some((cur_id, _)) if *cur_id != tenant_id);
  if switching && let Some((prev_id, prev_map)) = cur_org.take() {
    *removed = removed.saturating_add(flush_org_hours(ctx, prev_id, prev_map).await?);
  }
  let (_, org_map) = cur_org.get_or_insert_with(|| (tenant_id, BTreeMap::new()));
  Ok(org_map.entry(hour_ts).or_insert_with(|| HourBatch {
    hour: hour_ts,
    raw_li: Vec::new(),
    meta_li: Vec::new(),
  }))
}

/// Streams colocated `usage_delta` (6) and `usage_meta_delta` (23) rows in ascending
/// tenant/table order. Dispatch each row to the selected engine in its keyspace.
async fn fold_target_single_pass<B: KvStore + 'static>(
  ctx: FoldCtx<'_, B>,
  engines: &mut BTreeMap<EngineId, Option<OrgHours>>,
  sealed_hour: u64,
) -> Result<usize> {
  let FoldCtx {
    store,
    backend,
    engine: owner,
    budget,
    abort,
  } = ctx;
  let Some((mut cursor, end)) = all_colocated_range().try_to_kv_bounds() else {
    return Ok(0);
  };
  let discover_ts = snapshot_ts(backend, budget).await?;
  let mut removed = 0_usize;

  loop {
    if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
      break;
    }
    ensure_live(budget, abort)?;
    let deadline = budget.effective_deadline_checked()?;
    let pair_li = backend
      .scan(
        &SpiKeyRange::forward(cursor.clone(), end.clone(), FOLD_SCAN_LIMIT),
        Some(discover_ts),
        deadline,
      )
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    if pair_li.is_empty() {
      break;
    }
    let full_page = pair_li.len() == FOLD_SCAN_LIMIT;
    let last_key_opt = pair_li.last().filter(|_| full_page).map(|p| p.key.clone());
    let mut jump: Option<JumpTarget> = None;
    let mut mut_pair_li = pair_li;
    let mut idx = 0_usize;

    while idx < mut_pair_li.len() {
      let key_ref = mut_pair_li[idx].key.as_slice();
      if let Some((_, table_id, tag)) = parse_colocated_usage_key(key_ref) {
        if table_id == UsageDeltaRow::TABLE && tag == ROW_TAG {
          let row = decode_usage_delta_row(key_ref, &mut_pair_li[idx].val)?;
          let engine = EngineId::new(row.engine_id);
          if !row.sealed
            && row.hour_ts < sealed_hour
            && let Some(cur_org) = engines.get_mut(&engine)
          {
            let ctx = FoldCtx { engine, ..ctx };
            let batch =
              ensure_org_hour_batch(cur_org, row.tenant_id, row.hour_ts, &ctx, &mut removed)
                .await?;
            batch.raw_li.push(RawRow {
              key: take(&mut mut_pair_li[idx].key),
              engine_id: row.engine_id,
              subject_kind: row.subject_kind,
              subject_id: row.subject_id,
              hour: row.hour_ts,
              delta: raw_delta_from_row(&row),
            });
          }
          idx += 1;
          continue;
        }
        if table_id == UsageMetaDeltaRow::TABLE && tag == ROW_TAG {
          let row = decode_usage_meta_delta_row(key_ref, &mut_pair_li[idx].val)?;
          if !row.sealed
            && row.hour_ts < sealed_hour
            && let Some(cur_org) = engines.get_mut(&owner)
          {
            let batch =
              ensure_org_hour_batch(cur_org, row.tenant_id, row.hour_ts, &ctx, &mut removed)
                .await?;
            batch.meta_li.push(MetaRow {
              key: take(&mut mut_pair_li[idx].key),
              db_id: row.resource_id,
              delta: meta_delta_from_row(&row),
            });
          }
          idx += 1;
          continue;
        }
      }
      match next_target_after_non_row(key_ref) {
        Some(JumpTarget::Done) => {
          jump = Some(JumpTarget::Done);
          break;
        }
        Some(JumpTarget::Seek(seek_key)) => {
          if let Some(last_key) = last_key_opt.as_deref()
            && seek_key.as_slice() > last_key
          {
            jump = Some(JumpTarget::Seek(seek_key));
            break;
          }
          let skip = mut_pair_li[idx + 1..]
            .partition_point(|pair| pair.key.as_slice() < seek_key.as_slice());
          idx += 1 + skip;
        }
        None => {
          idx += 1;
        }
      }
    }

    match jump {
      Some(JumpTarget::Done) => break,
      Some(JumpTarget::Seek(target)) => cursor = target,
      None => {
        let Some(last_key) = last_key_opt else {
          break;
        };
        cursor = next_key(&last_key);
      }
    }
    yield_now().await;
  }

  for (&engine, cur_org) in engines {
    let Some((prev_id, prev_map)) = cur_org.take() else {
      continue;
    };
    let flush_ctx = FoldCtx {
      store,
      backend,
      engine,
      budget,
      abort,
    };
    removed = removed.saturating_add(flush_org_hours(&flush_ctx, prev_id, prev_map).await?);
  }
  Ok(removed)
}

fn chunk_org_hours(org_map: BTreeMap<u64, HourBatch>) -> Vec<Vec<HourBatch>> {
  let mut chunks: Vec<Vec<HourBatch>> = Vec::new();
  let mut cur_chunk: Vec<HourBatch> = Vec::new();
  let mut cur_rows = 0_usize;

  for (hour, mut batch) in org_map {
    while batch.row_cnt() > CHUNK_DELTA_CAP {
      if !cur_chunk.is_empty() {
        chunks.push(take(&mut cur_chunk));
        cur_rows = 0;
      }
      let take_raw = batch.raw_li.len().min(CHUNK_DELTA_CAP);
      let raw_part: Vec<RawRow> = batch.raw_li.drain(..take_raw).collect();
      let room_meta = CHUNK_DELTA_CAP.saturating_sub(raw_part.len());
      let take_meta = batch.meta_li.len().min(room_meta);
      let meta_part: Vec<MetaRow> = batch.meta_li.drain(..take_meta).collect();
      chunks.push(vec![HourBatch {
        hour,
        raw_li: raw_part,
        meta_li: meta_part,
      }]);
    }
    let cnt = batch.row_cnt();
    if cnt == 0 {
      continue;
    }
    if !cur_chunk.is_empty()
      && (cur_rows.saturating_add(cnt) > CHUNK_DELTA_CAP || cur_chunk.len() >= CHUNK_HOUR_CAP)
    {
      chunks.push(take(&mut cur_chunk));
      cur_rows = 0;
    }
    cur_rows = cur_rows.saturating_add(cnt);
    cur_chunk.push(batch);
  }

  if !cur_chunk.is_empty() {
    chunks.push(cur_chunk);
  }
  chunks
}

async fn flush_org_hours<B: KvStore + 'static>(
  ctx: &FoldCtx<'_, B>,
  org_id: u64,
  org_map: BTreeMap<u64, HourBatch>,
) -> Result<usize> {
  let store = ctx.store;
  let backend = ctx.backend;
  let engine = ctx.engine;
  let budget = ctx.budget;
  let abort = ctx.abort;
  let ancestor_ids = store.load_ancestor_ids(org_id, budget, abort).await?;
  let mut queue: Vec<Vec<HourBatch>> = chunk_org_hours(org_map);
  queue.reverse();
  let mut removed = 0_usize;
  let ancestor_ref = &ancestor_ids;

  while let Some(chunk) = queue.pop() {
    ensure_live(budget, abort)?;
    let chunk_ref = &chunk;
    let outcome = retry_cas(budget, |_round| async move {
      ensure_live(budget, abort)?;
      let deadline = budget.effective_deadline_checked()?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;

      let mut delta_keys = Vec::new();
      for b in chunk_ref {
        for r in &b.raw_li {
          delta_keys.push(r.key.clone());
        }
        for m in &b.meta_li {
          delta_keys.push(m.key.clone());
        }
      }
      let present = read_many_txn(&txn, &delta_keys, budget).await?;
      let mut live_chunk = Vec::new();
      let mut live_cnt = 0_usize;
      for b in chunk_ref {
        let raw_li: Vec<RawRow> = b
          .raw_li
          .iter()
          .filter(|r| present.get(&r.key).is_some_and(Option::is_some))
          .cloned()
          .collect();
        let meta_li: Vec<MetaRow> = b
          .meta_li
          .iter()
          .filter(|m| present.get(&m.key).is_some_and(Option::is_some))
          .cloned()
          .collect();
        let cnt = raw_li.len().saturating_add(meta_li.len());
        if cnt > 0 {
          live_cnt = live_cnt.saturating_add(cnt);
          live_chunk.push(HourBatch {
            hour: b.hour,
            raw_li,
            meta_li,
          });
        }
      }
      if live_chunk.is_empty() {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done((0_usize, None)));
      }
      let Some(mutation_li) =
        fold_org_hours_mutations(&txn, org_id, ancestor_ref, engine, &live_chunk, budget).await?
      else {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done((0_usize, None)));
      };
      let (keys, bytes) = mutation_usage(&mutation_li);
      if (keys > BATCH_KEY_MAX || bytes > BATCH_BYTE_MAX) && live_cnt > 1 {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done((0_usize, Some(split_half(live_chunk)))));
      }
      let result = commit_txn_mutations(backend, txn, mutation_li, budget).await;
      cas_commit_result(result, (live_cnt, None))
    })
    .await?;

    if let Some((left, right)) = outcome.1 {
      queue.push(right);
      queue.push(left);
    } else {
      removed = removed.saturating_add(outcome.0);
    }
    yield_now().await;
  }
  Ok(removed)
}

fn split_half(mut batches: Vec<HourBatch>) -> (Vec<HourBatch>, Vec<HourBatch>) {
  if batches.len() > 1 {
    let mid = batches.len() / 2;
    let right = batches.split_off(mid);
    return (batches, right);
  }
  let Some(mut single) = batches.pop() else {
    return (Vec::new(), Vec::new());
  };
  if single.raw_li.len() > 1 {
    let mid = single.raw_li.len() / 2;
    let right_raw = single.raw_li.split_off(mid);
    let right_meta = take(&mut single.meta_li);
    let h = single.hour;
    return (
      vec![single],
      vec![HourBatch {
        hour: h,
        raw_li: right_raw,
        meta_li: right_meta,
      }],
    );
  }
  if single.meta_li.len() > 1 {
    let mid = single.meta_li.len() / 2;
    let right_meta = single.meta_li.split_off(mid);
    let h = single.hour;
    return (
      vec![single],
      vec![HourBatch {
        hour: h,
        raw_li: Vec::new(),
        meta_li: right_meta,
      }],
    );
  }
  let right = if !single.raw_li.is_empty() && !single.meta_li.is_empty() {
    let h = single.hour;
    vec![HourBatch {
      hour: h,
      raw_li: Vec::new(),
      meta_li: take(&mut single.meta_li),
    }]
  } else {
    Vec::new()
  };
  (vec![single], right)
}

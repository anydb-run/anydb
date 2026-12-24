//! Time-first sealed-hour folder for R03 `usage_delta` (6) and `usage_meta_delta` (23).

use anydb_base::{KeyRange, MetaUsageDelta, RawUsageDelta, TimeoutBudget};
use anydb_rel_sys::{UsageDeltaRow, UsageMetaDeltaRow};
use anydb_spi_kv::{KeyRange as SpiKeyRange, KvPair as SpiKvPair, KvStore, KvTxn};
use anydb_spi_rel::RelRow;
use anydb_spi_type::EngineId;
use hio_exec::yield_now;
use hio_sync::AbortToken;
use hlc_clock::HlcTs;
use ihash::HashSet;
use ordkey::next_key;

use crate::{
  KvUsageStore, Result, UsageTarget,
  bucket::{meta_delta_from_row, raw_delta_from_row},
  cancel::ensure_live,
  key::{all_colocated_range, decode_usage_delta_row, decode_usage_meta_delta_row, split_row_key},
  kv::{
    CasAttempt, TxnMutation, budget_deadline, cas_commit_result, commit_txn_mutations, map_kv_err,
    retry_cas, snapshot_ts,
  },
  ops::target_engine_id,
  summary::MonthSummary,
};

const FOLD_SCAN_LIMIT: usize = 1_024;
const BATCH_KEY_MAX: usize = 1_024;
const BATCH_BYTE_MAX: usize = 1_024 * 1_024;
const TOMBSTONE_RETENTION_HOURS: u64 = 90 * 24;

mod mutations;
use mutations::{fold_batch_mutations, mutation_usage};

#[derive(Debug, Clone, Copy, Default)]
struct Traffic {
  read_row_cnt: u64,
  write_row_cnt: u64,
  read_byte: u64,
  write_byte: u64,
}

impl Traffic {
  fn add(&mut self, delta: RawUsageDelta) {
    self.read_row_cnt = self.read_row_cnt.saturating_add(delta.read_row_cnt);
    self.write_row_cnt = self.write_row_cnt.saturating_add(delta.write_row_cnt);
    self.read_byte = self.read_byte.saturating_add(delta.read_byte);
    self.write_byte = self.write_byte.saturating_add(delta.write_byte);
  }

  fn apply(self, summary: &mut MonthSummary) {
    summary.read_row_cnt = summary.read_row_cnt.saturating_add(self.read_row_cnt);
    summary.write_row_cnt = summary.write_row_cnt.saturating_add(self.write_row_cnt);
    summary.read_byte = summary.read_byte.saturating_add(self.read_byte);
    summary.write_byte = summary.write_byte.saturating_add(self.write_byte);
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

pub(super) struct RawRow {
  key: Vec<u8>,
  org_id: u64,
  subject_kind: u8,
  subject_id: u64,
  hour: u64,
  delta: RawUsageDelta,
}

pub(super) struct MetaRow {
  key: Vec<u8>,
  org_id: u64,
  db_id: u64,
  delta: MetaUsageDelta,
}

impl<B: KvStore + 'static> KvUsageStore<B> {
  /// Folds every sealed hour in `[0, sealed_hour)` into materialized R03 `usage_rollup`
  /// and `usage_pub` tables, deleting folded `usage_delta`/`usage_meta_delta` rows atomically.
  pub async fn fold_sealed_hours<I: IntoIterator<Item = UsageTarget>>(
    &self,
    target_li: I,
    sealed_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    if sealed_hour == 0 {
      return Ok(0);
    }
    let mut removed = 0_usize;
    for target in target_li {
      if matches!(target, UsageTarget::Sys) {
        continue;
      }
      let engine = target_engine_id(target);
      let backend = self.client(target)?;
      let discover_ts = snapshot_ts(backend, budget).await?;
      let hour_li = collect_hours(backend, &all_colocated_range(), sealed_hour, discover_ts, budget).await?;
      for hour in hour_li {
        ensure_live(budget, abort)?;
        removed = removed.saturating_add(fold_hour(backend, engine, hour, budget, abort).await?);
      }
      self.advance_folded_hour(target, sealed_hour);
    }
    Ok(removed)
  }
}

async fn collect_hours<B: KvStore + 'static>(
  backend: &B,
  range: &KeyRange,
  sealed_hour: u64,
  ts: HlcTs,
  budget: TimeoutBudget,
) -> Result<Vec<u64>> {
  let Some((mut cursor, end)) = range.try_to_kv_bounds() else {
    return Ok(Vec::new());
  };
  let mut hour_set: HashSet<u64> = HashSet::default();
  loop {
    if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
      break;
    }
    let deadline = budget_deadline(budget)?;
    let pair_li = backend
      .scan(
        &SpiKeyRange::forward(cursor.clone(), end.clone(), FOLD_SCAN_LIMIT),
        Some(ts),
        deadline,
      )
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    if pair_li.is_empty() {
      break;
    }
    let next = pair_li
      .last()
      .filter(|_| pair_li.len() == FOLD_SCAN_LIMIT)
      .map(|pair| next_key(&pair.key));
    for pair in &pair_li {
      let Some((_, table_id, _)) = split_row_key(&pair.key) else {
        continue;
      };
      if table_id == UsageDeltaRow::TABLE
        && let Ok(row) = decode_usage_delta_row(&pair.val)
        && !row.sealed
        && row.hour_ts < sealed_hour
      {
        hour_set.insert(row.hour_ts);
      } else if table_id == UsageMetaDeltaRow::TABLE
        && let Ok(row) = decode_usage_meta_delta_row(&pair.val)
        && !row.sealed
        && row.hour_ts < sealed_hour
      {
        hour_set.insert(row.hour_ts);
      }
    }
    let Some(next) = next else {
      break;
    };
    cursor = next;
  }
  let mut out: Vec<u64> = hour_set.into_iter().collect();
  out.sort_unstable();
  Ok(out)
}

enum PendingHourRow {
  Raw(RawRow),
  Meta(MetaRow),
}

impl PendingHourRow {
  fn key(&self) -> &[u8] {
    match self {
      Self::Raw(row) => &row.key,
      Self::Meta(row) => &row.key,
    }
  }
}

async fn scan_hour_rows<T: KvTxn>(
  txn: &T,
  start: &[u8],
  end: &[u8],
  hour: u64,
  budget: TimeoutBudget,
) -> Result<(Vec<PendingHourRow>, bool, Option<Vec<u8>>)> {
  let mut cursor = start.to_vec();
  let mut pending_li = Vec::new();
  let mut last_scanned_key = None;
  let mut scan_truncated = false;
  loop {
    if !end.is_empty() && cursor.as_slice() >= end {
      break;
    }
    let deadline = budget_deadline(budget)?;
    let pair_li: Vec<SpiKvPair> = txn
      .scan(
        &SpiKeyRange::forward(cursor.clone(), end.to_vec(), FOLD_SCAN_LIMIT),
        deadline,
      )
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    if pair_li.is_empty() {
      break;
    }
    let has_page_more = pair_li.len() == FOLD_SCAN_LIMIT;
    let next = has_page_more
      .then(|| pair_li.last().map(|pair| next_key(&pair.key)))
      .flatten();
    for pair in pair_li {
      last_scanned_key = Some(pair.key.clone());
      let Some((_, table_id, _)) = split_row_key(&pair.key) else {
        continue;
      };
      if table_id == UsageDeltaRow::TABLE {
        let row = decode_usage_delta_row(&pair.val)?;
        if !row.sealed && row.hour_ts == hour {
          pending_li.push(PendingHourRow::Raw(RawRow {
            key: pair.key,
            org_id: row.tenant_id,
            subject_kind: row.subject_kind,
            subject_id: row.subject_id,
            hour: row.hour_ts,
            delta: raw_delta_from_row(&row),
          }));
        }
      } else if table_id == UsageMetaDeltaRow::TABLE {
        let row = decode_usage_meta_delta_row(&pair.val)?;
        if !row.sealed && row.hour_ts == hour {
          pending_li.push(PendingHourRow::Meta(MetaRow {
            key: pair.key,
            org_id: row.tenant_id,
            db_id: row.resource_id,
            delta: meta_delta_from_row(&row),
          }));
        }
      }
      if pending_li.len() >= BATCH_KEY_MAX {
        scan_truncated = true;
        break;
      }
    }
    if scan_truncated {
      break;
    }
    let Some(next) = next else {
      break;
    };
    cursor = next;
  }
  Ok((pending_li, scan_truncated, last_scanned_key))
}

async fn fold_hour<B: KvStore + 'static>(
  backend: &B,
  engine: EngineId,
  hour: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<usize> {
  let Some((mut cursor, end)) = all_colocated_range().try_to_kv_bounds() else {
    return Ok(0);
  };
  let mut removed = 0_usize;
  loop {
    if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
      break;
    }
    ensure_live(budget, abort)?;
    let cursor_ref = &cursor;
    let end_ref = &end;
    let step = retry_cas(budget, |_round| async move {
      ensure_live(budget, abort)?;
      let deadline = budget_deadline(budget)?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let (pending_all, scan_truncated, last_scanned) =
        scan_hour_rows(&txn, cursor_ref.as_slice(), end_ref.as_slice(), hour, budget).await?;
      if pending_all.is_empty() {
        let _ = txn.rollback().await;
        let next_cursor = scan_truncated
          .then(|| last_scanned.map(|key| next_key(&key)))
          .flatten();
        return Ok(CasAttempt::Done((0_usize, next_cursor)));
      }
      let (mutation_li, batch_removed, batch_last_key) =
        select_bounded_batch(&txn, hour, engine, &pending_all, budget).await?;
      let Some(mutation_li) = mutation_li else {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done((0_usize, None)));
      };
      let has_more = scan_truncated || batch_removed < pending_all.len();
      let next_cursor = has_more.then(|| next_key(&batch_last_key));
      let result = commit_txn_mutations(backend, txn, mutation_li, budget).await;
      cas_commit_result(result, (batch_removed, next_cursor))
    })
    .await?;
    removed = removed.saturating_add(step.0);
    let Some(next_cursor) = step.1 else {
      break;
    };
    cursor = next_cursor;
    yield_now().await;
  }
  Ok(removed)
}

async fn select_bounded_batch<T: KvTxn>(
  txn: &T,
  hour: u64,
  engine: EngineId,
  pending_li: &[PendingHourRow],
  budget: TimeoutBudget,
) -> Result<(Option<Vec<TxnMutation>>, usize, Vec<u8>)> {
  let total = pending_li.len();
  let mut end = total.clamp(1, BATCH_KEY_MAX / 4);
  let mut raw_buf = Vec::new();
  let mut meta_buf = Vec::new();
  loop {
    raw_buf.clear();
    meta_buf.clear();
    for item in &pending_li[..end] {
      match item {
        PendingHourRow::Raw(row) => raw_buf.push(RawRow {
          key: row.key.clone(),
          org_id: row.org_id,
          subject_kind: row.subject_kind,
          subject_id: row.subject_id,
          hour: row.hour,
          delta: row.delta,
        }),
        PendingHourRow::Meta(row) => meta_buf.push(MetaRow {
          key: row.key.clone(),
          org_id: row.org_id,
          db_id: row.db_id,
          delta: row.delta,
        }),
      }
    }
    let Some(mutation_li) =
      fold_batch_mutations(txn, hour, engine, &raw_buf, &meta_buf, budget).await?
    else {
      return Ok((None, 0, Vec::new()));
    };
    let (keys, bytes) = mutation_usage(&mutation_li);
    if (keys <= BATCH_KEY_MAX && bytes <= BATCH_BYTE_MAX) || end <= 1 {
      let last_key = pending_li[end - 1].key().to_vec();
      return Ok((Some(mutation_li), end, last_key));
    }
    end = (end / 2).max(1);
  }
}

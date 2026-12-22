//! Time-first sealed-hour folder for business and metadata ledgers.

use anydb_base::{KeyRange, MetaUsageDelta, RawUsageDelta, TimeoutBudget};
use anydb_catalog::commit_txn_mutations;
use anydb_spi_kv::{KeyRange as SpiKeyRange, KvPair as SpiKvPair, KvStore, KvTxn};
use hio_sync::AbortToken;
use hlc_clock::HlcTs;
use ihash::HashSet;
use ordkey::next_key;

use crate::{
  Error, KvUsageStore, Result, UsageTarget,
  bucket::{decode_meta_delta, decode_raw_delta},
  cancel::ensure_live,
  key::{
    decode_meta_hour, decode_meta_ledger_key, decode_raw_hour, decode_raw_hourly_key,
    meta_hour_range, raw_hour_range,
  },
  kv::{CasAttempt, budget_deadline, cas_commit_result, map_kv_err, retry_cas, snapshot_ts},
  summary::MonthSummary,
};

const FOLD_SCAN_LIMIT: usize = 1_024;
/// Maximum mutation keys committed by one fold transaction.
const BATCH_KEY_MAX: usize = 1_024;
/// Maximum encoded mutation bytes committed by one fold transaction.
const BATCH_BYTE_MAX: usize = 1_024 * 1_024;
/// Hours a retired database tombstone is kept before opportunistic cleanup.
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

  fn is_zero(self) -> bool {
    self.read_row_cnt == 0 && self.write_row_cnt == 0 && self.read_byte == 0 && self.write_byte == 0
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

impl<B: KvStore + 'static> KvUsageStore<B> {
  /// Folds every sealed hour in `[0, sealed_hour)` into materialized summaries.
  ///
  /// Raw hourly rows and metadata ledger rows are removed only after the
  /// corresponding database, user and organization summaries commit in the
  /// same transaction. Idle entities require no writes and are settled lazily
  /// by multiplication on read or at their next change.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout, backend, corruption or conflict failures.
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
      let backend = self.client(target)?;
      let discover_ts = snapshot_ts(backend, budget).await?;
      let mut hour_set = HashSet::default();
      for hour in collect_hours(
        backend,
        &raw_hour_range(0, sealed_hour),
        discover_ts,
        budget,
      )
      .await?
      {
        hour_set.insert(hour);
      }
      for hour in collect_hours(
        backend,
        &meta_hour_range(0, sealed_hour),
        discover_ts,
        budget,
      )
      .await?
      {
        hour_set.insert(hour);
      }
      let mut hour_li: Vec<u64> = hour_set.into_iter().collect();
      hour_li.sort_unstable();
      for hour in hour_li {
        ensure_live(budget, abort)?;
        removed = removed.saturating_add(fold_hour(backend, hour, budget, abort).await?);
      }
      self.advance_folded_hour(target, sealed_hour);
    }
    Ok(removed)
  }
}

async fn collect_hours<B: KvStore + 'static>(
  backend: &B,
  range: &KeyRange,
  ts: HlcTs,
  budget: TimeoutBudget,
) -> Result<Vec<u64>> {
  let Some((mut cursor, end)) = range.try_to_kv_bounds() else {
    return Ok(Vec::new());
  };
  let mut out = Vec::new();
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
    let full = pair_li.len() == FOLD_SCAN_LIMIT;
    let Some(last_pair) = pair_li.last() else {
      break;
    };
    for pair in &pair_li {
      let hour = decode_raw_hour(&pair.key)
        .or_else(|| decode_meta_hour(&pair.key))
        .ok_or(Error::CorruptValue)?;
      out.push(hour);
    }
    cursor = next_key(&last_pair.key);
    if !full {
      break;
    }
  }
  Ok(out)
}

type KvPair = (Vec<u8>, Vec<u8>);

#[derive(Clone)]
struct RawRow {
  key: Vec<u8>,
  hour: u64,
  org_id: u64,
  db_id: u64,
  user_id: u64,
  delta: RawUsageDelta,
  byte: usize,
}

#[derive(Clone)]
struct MetaRow {
  key: Vec<u8>,
  hour: u64,
  org_id: u64,
  db_id: u64,
  delta: MetaUsageDelta,
  byte: usize,
}

fn decode_raw_row(key: Vec<u8>, value: &[u8]) -> Result<RawRow> {
  let parsed = decode_raw_hourly_key(&key).ok_or(Error::CorruptValue)?;
  let byte = key.len().saturating_add(value.len());
  Ok(RawRow {
    key,
    hour: parsed.hour,
    org_id: parsed.org_id,
    db_id: parsed.db_id,
    user_id: parsed.user_id,
    delta: decode_raw_delta(value)?,
    byte,
  })
}

fn decode_meta_row(key: Vec<u8>, value: &[u8]) -> Result<MetaRow> {
  let parsed = decode_meta_ledger_key(&key).ok_or(Error::CorruptValue)?;
  let byte = key.len().saturating_add(value.len());
  Ok(MetaRow {
    key,
    hour: parsed.hour,
    org_id: parsed.org_id,
    db_id: parsed.db_id,
    delta: decode_meta_delta(value)?,
    byte,
  })
}

async fn fold_hour<B: KvStore + 'static>(
  backend: &B,
  hour: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<usize> {
  enum FoldStep {
    Done,
    Added(usize),
  }
  let mut removed = 0_usize;
  loop {
    let step = retry_cas(budget, |_round| async move {
      ensure_live(budget, abort)?;
      let deadline = budget_deadline(budget)?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let mut groups = scan_fold_groups(&txn, hour, budget).await?;
      if groups.is_empty() {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(FoldStep::Done));
      }
      let (removed_cnt, mutation_li) = loop {
        let raw_li: Vec<RawRow> = groups
          .iter()
          .flat_map(|group| group.raw_li.iter().cloned())
          .collect();
        let meta_li: Vec<MetaRow> = groups
          .iter()
          .flat_map(|group| group.meta_li.iter().cloned())
          .collect();
        let mutation_li = fold_batch_mutations(&txn, hour, &raw_li, &meta_li, budget)
          .await?
          .unwrap_or_default();
        let (key_cnt, byte_cnt) = mutation_usage(&mutation_li);
        if groups.len() > 1 && (key_cnt > BATCH_KEY_MAX || byte_cnt > BATCH_BYTE_MAX) {
          let mut keep = groups.len();
          if key_cnt > BATCH_KEY_MAX {
            keep = keep.min(groups.len().saturating_mul(BATCH_KEY_MAX) / key_cnt);
          }
          if byte_cnt > BATCH_BYTE_MAX {
            keep = keep.min(groups.len().saturating_mul(BATCH_BYTE_MAX) / byte_cnt);
          }
          groups.truncate(keep.max(1));
          continue;
        }
        let removed_cnt = groups
          .iter()
          .map(|group| group.raw_li.len().saturating_add(group.meta_li.len()))
          .sum::<usize>();
        break (removed_cnt, mutation_li);
      };
      if mutation_li.is_empty() {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(FoldStep::Done));
      }
      let result = commit_txn_mutations(backend, txn, mutation_li, budget).await;
      cas_commit_result(result, FoldStep::Added(removed_cnt))
    })
    .await?;
    match step {
      FoldStep::Done => return Ok(removed),
      FoldStep::Added(cnt) => removed = removed.saturating_add(cnt),
    }
  }
}

struct FoldOrgGroup {
  raw_li: Vec<RawRow>,
  meta_li: Vec<MetaRow>,
}

struct PairScanner<'a, T: KvTxn> {
  txn: &'a T,
  cursor: Vec<u8>,
  end: Vec<u8>,
  buffer: Vec<SpiKvPair>,
  pos: usize,
  exhausted: bool,
  budget: TimeoutBudget,
}

impl<'a, T: KvTxn> PairScanner<'a, T> {
  fn new(txn: &'a T, range: &KeyRange, budget: TimeoutBudget) -> Self {
    let Some((cursor, end)) = range.try_to_kv_bounds() else {
      return Self {
        txn,
        cursor: Vec::new(),
        end: Vec::new(),
        buffer: Vec::new(),
        pos: 0,
        exhausted: true,
        budget,
      };
    };
    let exhausted = !end.is_empty() && cursor.as_slice() >= end.as_slice();
    Self {
      txn,
      cursor,
      end,
      buffer: Vec::new(),
      pos: 0,
      exhausted,
      budget,
    }
  }

  async fn next(&mut self) -> Result<Option<KvPair>> {
    if self.pos < self.buffer.len() {
      let pair = &self.buffer[self.pos];
      self.pos += 1;
      return Ok(Some((pair.key.clone(), pair.val.clone())));
    }
    if self.exhausted {
      return Ok(None);
    }
    if !self.end.is_empty() && self.cursor.as_slice() >= self.end.as_slice() {
      self.exhausted = true;
      return Ok(None);
    }
    let deadline = budget_deadline(self.budget)?;
    let pair_li = self
      .txn
      .scan(
        &SpiKeyRange::forward(self.cursor.clone(), self.end.clone(), FOLD_SCAN_LIMIT),
        deadline,
      )
      .await
      .map_err(|err| map_kv_err(err, self.budget))?;
    if pair_li.is_empty() {
      self.exhausted = true;
      return Ok(None);
    }
    let full = pair_li.len() == FOLD_SCAN_LIMIT;
    let Some(last) = pair_li.last() else {
      self.exhausted = true;
      return Ok(None);
    };
    self.cursor = next_key(&last.key);
    if !full {
      self.exhausted = true;
    }
    self.buffer = pair_li;
    self.pos = 1;
    let first = &self.buffer[0];
    Ok(Some((first.key.clone(), first.val.clone())))
  }
}

async fn next_raw_row<T: KvTxn>(
  scanner: &mut PairScanner<'_, T>,
  hour: u64,
) -> Result<Option<RawRow>> {
  let Some((key, value)) = scanner.next().await? else {
    return Ok(None);
  };
  let row = decode_raw_row(key, &value)?;
  if row.hour != hour {
    return Err(Error::CorruptValue);
  }
  Ok(Some(row))
}

async fn next_meta_row<T: KvTxn>(
  scanner: &mut PairScanner<'_, T>,
  hour: u64,
) -> Result<Option<MetaRow>> {
  let Some((key, value)) = scanner.next().await? else {
    return Ok(None);
  };
  let row = decode_meta_row(key, &value)?;
  if row.hour != hour {
    return Err(Error::CorruptValue);
  }
  Ok(Some(row))
}

async fn scan_fold_groups<T: KvTxn>(
  txn: &T,
  hour: u64,
  budget: TimeoutBudget,
) -> Result<Vec<FoldOrgGroup>> {
  let mut raw_scanner = PairScanner::new(
    txn,
    &raw_hour_range(hour, hour.saturating_add(1)),
    budget,
  );
  let mut meta_scanner = PairScanner::new(
    txn,
    &meta_hour_range(hour, hour.saturating_add(1)),
    budget,
  );
  let mut pending_raw = next_raw_row(&mut raw_scanner, hour).await?;
  let mut pending_meta = next_meta_row(&mut meta_scanner, hour).await?;
  let mut groups = Vec::new();
  let mut batch_cnt = 0_usize;
  let mut batch_byte = 0_usize;
  loop {
    let next_org = match (
      pending_raw.as_ref().map(|row| row.org_id),
      pending_meta.as_ref().map(|row| row.org_id),
    ) {
      (Some(raw_org), Some(meta_org)) => raw_org.min(meta_org),
      (Some(raw_org), None) => raw_org,
      (None, Some(meta_org)) => meta_org,
      (None, None) => break,
    };
    let mut group = FoldOrgGroup {
      raw_li: Vec::new(),
      meta_li: Vec::new(),
    };
    let mut group_cnt = 0_usize;
    let mut group_byte = 0_usize;
    while pending_raw
      .as_ref()
      .is_some_and(|row| row.org_id == next_org)
    {
      if let Some(row) = pending_raw.take() {
        group_cnt = group_cnt.saturating_add(1);
        group_byte = group_byte.saturating_add(row.byte);
        group.raw_li.push(row);
      }
      pending_raw = next_raw_row(&mut raw_scanner, hour).await?;
    }
    while pending_meta
      .as_ref()
      .is_some_and(|row| row.org_id == next_org)
    {
      if let Some(row) = pending_meta.take() {
        group_cnt = group_cnt.saturating_add(1);
        group_byte = group_byte.saturating_add(row.byte);
        group.meta_li.push(row);
      }
      pending_meta = next_meta_row(&mut meta_scanner, hour).await?;
    }
    if !groups.is_empty()
      && (batch_cnt.saturating_add(group_cnt) > BATCH_KEY_MAX
        || batch_byte.saturating_add(group_byte) > BATCH_BYTE_MAX)
    {
      break;
    }
    batch_cnt = batch_cnt.saturating_add(group_cnt);
    batch_byte = batch_byte.saturating_add(group_byte);
    groups.push(group);
    if batch_cnt >= BATCH_KEY_MAX || batch_byte >= BATCH_BYTE_MAX {
      break;
    }
  }
  Ok(groups)
}

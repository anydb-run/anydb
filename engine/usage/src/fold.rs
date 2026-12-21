//! Time-first sealed-hour folder for business and metadata ledgers.

use std::time::Instant;

use anydb_base::{KeyRange, MetaUsageDelta, RawUsageDelta, TimeoutBudget, next_key};
use anydb_catalog::commit_mutation_li_at;
use anydb_kv::{KvClient, ReadMode, ScanReq};
use hio_sync::AbortToken;
use ihash::HashSet;

use crate::{
  Error, Result, TiKvUsageStore, UsageTarget,
  bucket::{decode_meta_delta, decode_raw_delta},
  cancel::ensure_live,
  key::{
    decode_meta_hour, decode_meta_ledger_key, decode_raw_hour, decode_raw_hourly_key,
    meta_hour_range, raw_hour_range,
  },
  summary::MonthSummary,
  tikv::{CasAttempt, REQUEST_SOURCE, cas_commit_result, retry_cas},
};

const FOLD_SCAN_LIMIT: u32 = 1_024;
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

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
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
      let discover_ts = backend.tso().await?;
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

async fn collect_hours<B: KvClient + Clone + 'static>(
  backend: &B,
  range: &KeyRange,
  ts: u64,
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
    let pair_li = backend
      .scan(ScanReq {
        begin: cursor.clone(),
        end: end.clone(),
        limit: FOLD_SCAN_LIMIT,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
      .await?;
    if pair_li.is_empty() {
      break;
    }
    let full = pair_li.len() == FOLD_SCAN_LIMIT as usize;
    let Some((last_key, _)) = pair_li.last() else {
      break;
    };
    for (key, _) in &pair_li {
      let hour = decode_raw_hour(key)
        .or_else(|| decode_meta_hour(key))
        .ok_or(Error::CorruptValue)?;
      out.push(hour);
    }
    cursor = next_key(last_key);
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

async fn fold_hour<B: KvClient + Clone + 'static>(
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
      let start_ts = backend.tso().await?;
      let mut groups = scan_fold_groups(backend, hour, start_ts, budget).await?;
      if groups.is_empty() {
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
        let mutation_li = fold_batch_mutations(backend, hour, &raw_li, &meta_li, start_ts, budget)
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
        return Ok(CasAttempt::Done(FoldStep::Done));
      }
      let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
        return Ok(CasAttempt::Done(FoldStep::Done));
      };
      let result = commit_mutation_li_at(
        backend,
        start_ts,
        mutation_li,
        primary.as_slice(),
        budget,
        REQUEST_SOURCE,
      )
      .await;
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

struct PairScanner<'a, B: KvClient + Clone + 'static> {
  backend: &'a B,
  cursor: Vec<u8>,
  end: Vec<u8>,
  buffer: Vec<KvPair>,
  pos: usize,
  exhausted: bool,
  ts: u64,
  budget: TimeoutBudget,
}

impl<'a, B: KvClient + Clone + 'static> PairScanner<'a, B> {
  fn new(backend: &'a B, range: &KeyRange, ts: u64, budget: TimeoutBudget) -> Self {
    let Some((cursor, end)) = range.try_to_kv_bounds() else {
      return Self {
        backend,
        cursor: Vec::new(),
        end: Vec::new(),
        buffer: Vec::new(),
        pos: 0,
        exhausted: true,
        ts,
        budget,
      };
    };
    let exhausted = !end.is_empty() && cursor.as_slice() >= end.as_slice();
    Self {
      backend,
      cursor,
      end,
      buffer: Vec::new(),
      pos: 0,
      exhausted,
      ts,
      budget,
    }
  }

  async fn next(&mut self) -> Result<Option<KvPair>> {
    if self.pos < self.buffer.len() {
      let pair = self.buffer[self.pos].clone();
      self.pos += 1;
      return Ok(Some(pair));
    }
    if self.exhausted {
      return Ok(None);
    }
    if !self.end.is_empty() && self.cursor.as_slice() >= self.end.as_slice() {
      self.exhausted = true;
      return Ok(None);
    }
    let pair_li = self
      .backend
      .scan(ScanReq {
        begin: self.cursor.clone(),
        end: self.end.clone(),
        limit: FOLD_SCAN_LIMIT,
        ts: self.ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget: self.budget,
        now: Instant::now(),
      })
      .await?;
    if pair_li.is_empty() {
      self.exhausted = true;
      return Ok(None);
    }
    let full = pair_li.len() == FOLD_SCAN_LIMIT as usize;
    let Some(last) = pair_li.last() else {
      self.exhausted = true;
      return Ok(None);
    };
    self.cursor = next_key(&last.0);
    if !full {
      self.exhausted = true;
    }
    self.buffer = pair_li;
    self.pos = 1;
    Ok(Some(self.buffer[0].clone()))
  }
}

async fn next_raw_row<B: KvClient + Clone + 'static>(
  scanner: &mut PairScanner<'_, B>,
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

async fn next_meta_row<B: KvClient + Clone + 'static>(
  scanner: &mut PairScanner<'_, B>,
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

async fn scan_fold_groups<B: KvClient + Clone + 'static>(
  backend: &B,
  hour: u64,
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Vec<FoldOrgGroup>> {
  let mut raw_scanner = PairScanner::new(
    backend,
    &raw_hour_range(hour, hour.saturating_add(1)),
    ts,
    budget,
  );
  let mut meta_scanner = PairScanner::new(
    backend,
    &meta_hour_range(hour, hour.saturating_add(1)),
    ts,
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

//! Time-first sealed-hour folder for business and metadata ledgers.

use std::time::Instant;

use anydb_base::{
  KeyRange, MetaUsageDelta, RawUsageDelta, TimeoutBudget, cas_backoff_wait, next_key,
};
use anydb_catalog::{commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use hio_sync::AbortToken;
use ihash::{HashMap, HashSet};

use crate::{
  Error, Result, TiKvUsageStore, UsageTarget,
  bucket::{decode_meta_delta, decode_raw_delta},
  cancel::ensure_live,
  key::{
    db_summary_key, decode_db_summary_key, decode_meta_hour, decode_meta_ledger_key,
    decode_raw_hour, decode_raw_hourly_key, meta_hour_range, month_end_hour, month_of_hour,
    org_summary_key, raw_hour_range, user_summary_key,
  },
  summary::{
    DbSummary, MonthSummary, OrgSpaceSummary, UserSpaceSummary, apply_signed_count, month_chain,
    settle_idle_month,
  },
  tikv::{MAX_CAS_ROUND, REQUEST_SOURCE},
};

const FOLD_SCAN_LIMIT: u32 = 1_024;
/// Maximum mutation keys committed by one fold transaction.
const BATCH_KEY_MAX: usize = 1_024;
/// Maximum encoded mutation bytes committed by one fold transaction.
const BATCH_BYTE_MAX: usize = 1_024 * 1_024;
/// Hours a retired database tombstone is kept before opportunistic cleanup.
const TOMBSTONE_RETENTION_HOURS: u64 = 90 * 24;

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
  let mut removed = 0_usize;
  let mut round = 0_u32;
  loop {
    ensure_live(budget, abort)?;
    let start_ts = backend.tso().await?;
    let mut groups = scan_fold_groups(backend, hour, start_ts, budget).await?;
    if groups.is_empty() {
      return Ok(removed);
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
      return Ok(removed);
    }
    let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
      return Ok(removed);
    };
    match commit_mutation_li_at(
      backend,
      start_ts,
      mutation_li,
      primary.as_slice(),
      budget,
      REQUEST_SOURCE,
    )
    .await
    {
      Ok(_) => {
        removed = removed.saturating_add(removed_cnt);
        round = 0;
      }
      Err(err) if is_cas_conflict(&err) && round.saturating_add(1) < MAX_CAS_ROUND => {
        cas_backoff_wait(round.saturating_add(1), budget).await?;
        round = round.saturating_add(1);
      }
      Err(err) if is_cas_conflict(&err) => {
        return Err(Error::Conflict {
          attempt: MAX_CAS_ROUND,
        });
      }
      Err(err) => return Err(Error::Kv(err)),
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

fn mutation_usage(mutation_li: &[MutationEntry]) -> (usize, usize) {
  let mut keys = 0_usize;
  let mut bytes = 0_usize;
  for entry in mutation_li {
    keys = keys.saturating_add(1);
    bytes = bytes
      .saturating_add(entry.key.len())
      .saturating_add(entry.value.len());
  }
  (keys, bytes)
}

async fn fold_batch_mutations<B: KvClient + Clone + 'static>(
  backend: &B,
  hour: u64,
  raw_li: &[RawRow],
  meta_li: &[MetaRow],
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Option<Vec<MutationEntry>>> {
  let mut raw_by_db_user: HashMap<(u64, u64, u64), RawUsageDelta> = HashMap::default();
  let mut raw_by_db: HashMap<(u64, u64), i64> = HashMap::default();
  let mut traffic_by_user: HashMap<(u64, u64), Traffic> = HashMap::default();
  let mut traffic_by_org: HashMap<u64, Traffic> = HashMap::default();
  for row in raw_li {
    if row.hour != hour {
      return Err(Error::CorruptValue);
    }
    raw_by_db_user
      .entry((row.org_id, row.db_id, row.user_id))
      .or_default()
      .add(row.delta);
    let entry = raw_by_db.entry((row.org_id, row.db_id)).or_insert(0);
    *entry = entry.saturating_add(row.delta.storage_byte_delta);
    traffic_by_user
      .entry((row.org_id, row.user_id))
      .or_default()
      .add(row.delta);
    traffic_by_org.entry(row.org_id).or_default().add(row.delta);
  }
  let mut meta_by_db: HashMap<(u64, u64), MetaUsageDelta> = HashMap::default();
  for row in meta_li {
    let entry = meta_by_db.entry((row.org_id, row.db_id)).or_default();
    entry.add(row.delta);
  }
  fold_hour_once(FoldHourCtx {
    backend,
    hour,
    raw_li,
    meta_li,
    raw_by_db_user: &raw_by_db_user,
    raw_by_db: &raw_by_db,
    meta_by_db: &meta_by_db,
    traffic_by_user: &traffic_by_user,
    traffic_by_org: &traffic_by_org,
    ts,
    budget,
  })
  .await
}

struct FoldHourCtx<'a, B: KvClient + Clone + 'static> {
  backend: &'a B,
  hour: u64,
  raw_li: &'a [RawRow],
  meta_li: &'a [MetaRow],
  raw_by_db_user: &'a HashMap<(u64, u64, u64), RawUsageDelta>,
  raw_by_db: &'a HashMap<(u64, u64), i64>,
  meta_by_db: &'a HashMap<(u64, u64), MetaUsageDelta>,
  traffic_by_user: &'a HashMap<(u64, u64), Traffic>,
  traffic_by_org: &'a HashMap<u64, Traffic>,
  ts: u64,
  budget: TimeoutBudget,
}

async fn fold_hour_once<B: KvClient + Clone + 'static>(
  ctx: FoldHourCtx<'_, B>,
) -> Result<Option<Vec<MutationEntry>>> {
  let FoldHourCtx {
    backend,
    hour,
    raw_li,
    meta_li,
    raw_by_db_user,
    raw_by_db,
    meta_by_db,
    traffic_by_user,
    traffic_by_org,
    ts,
    budget,
  } = ctx;
  let mut db_keys = Vec::new();
  let mut db_key_set: HashSet<(u64, u64)> = HashSet::default();
  for &(org_id, db_id, _) in raw_by_db_user.keys() {
    if db_id != 0 && db_key_set.insert((org_id, db_id)) {
      db_keys.push(db_summary_key(org_id, db_id).to_vec());
    }
  }
  for &(org_id, db_id) in meta_by_db.keys() {
    if db_id != 0 && db_key_set.insert((org_id, db_id)) {
      db_keys.push(db_summary_key(org_id, db_id).to_vec());
    }
  }
  let db_value_li = get_values(backend, &db_keys, ts, budget).await?;
  let mut db_old_map: HashMap<(u64, u64), DbSummary> = HashMap::default();
  for (key, raw) in db_keys.iter().zip(db_value_li.iter()) {
    let Some(value) = raw.as_deref() else {
      continue;
    };
    let (org_id, db_id) = decode_db_summary_key(key).ok_or(Error::CorruptValue)?;
    db_old_map.insert((org_id, db_id), DbSummary::decode(value)?);
  }

  let mut user_delta_map: HashMap<(u64, u64), SpaceDelta> = HashMap::default();
  let mut org_delta_map: HashMap<u64, SpaceDelta> = HashMap::default();
  let mut db_delta_map: HashMap<(u64, u64), SpaceDelta> = HashMap::default();
  for (&(org_id, db_id), &data_delta) in raw_by_db {
    let entry = db_delta_map.entry((org_id, db_id)).or_default();
    entry.data_byte = entry.data_byte.saturating_add(data_delta);
  }
  for (&(org_id, db_id), delta) in meta_by_db {
    let entry = db_delta_map.entry((org_id, db_id)).or_default();
    if db_id == 0 {
      entry.org_meta_byte = entry.org_meta_byte.saturating_add(delta.meta_byte_delta);
      entry.table_cnt = entry.table_cnt.saturating_add(delta.table_cnt_delta);
      entry.obj_cnt = entry.obj_cnt.saturating_add(delta.obj_cnt_delta);
    } else {
      entry.meta_byte = entry.meta_byte.saturating_add(delta.meta_byte_delta);
      entry.table_cnt = entry.table_cnt.saturating_add(delta.table_cnt_delta);
      entry.obj_cnt = entry.obj_cnt.saturating_add(delta.obj_cnt_delta);
    }
  }

  let mut puts: HashMap<Vec<u8>, Vec<u8>> = HashMap::default();
  let mut delete_db_key_li: Vec<Vec<u8>> = Vec::new();
  let mut sorted_db_key_li: Vec<(u64, u64)> = db_delta_map.keys().copied().collect();
  sorted_db_key_li.sort_unstable();
  for (org_id, db_id) in sorted_db_key_li {
    let delta = db_delta_map
      .get(&(org_id, db_id))
      .copied()
      .unwrap_or_default();
    if delta.is_zero() {
      continue;
    }
    if db_id == 0 {
      org_delta_map.entry(org_id).or_default().add(delta);
      continue;
    }
    let old_opt = db_old_map.get(&(org_id, db_id)).copied();
    if let Some(old) = old_opt
      && old.retired_at_hour.is_some()
    {
      if old
        .retired_at_hour
        .is_some_and(|retired| hour.saturating_sub(retired) >= TOMBSTONE_RETENTION_HOURS)
      {
        delete_db_key_li.push(db_summary_key(org_id, db_id).to_vec());
      }
      continue;
    }
    if old_opt.is_none()
      && (delta.data_byte < 0 || delta.meta_byte < 0 || delta.table_cnt < 0 || delta.obj_cnt < 0)
    {
      // A stale negative delta can only target a database whose summary was
      // already retired; recreating it would introduce negative counters.
      continue;
    }
    let old = old_opt.unwrap_or_default();
    let next = DbSummary {
      owner_user_id: old.owner_user_id,
      as_of_hour: old.as_of_hour.max(hour.saturating_add(1)),
      data_byte: apply_signed_count(old.data_byte, delta.data_byte)?,
      meta_byte: apply_signed_count(old.meta_byte, delta.meta_byte)?,
      table_cnt: apply_signed_count(old.table_cnt, delta.table_cnt)?,
      obj_cnt: apply_signed_count(old.obj_cnt, delta.obj_cnt)?,
      retired_at_hour: old.retired_at_hour,
    };
    puts.insert(
      db_summary_key(org_id, db_id).to_vec(),
      next.encode().to_vec(),
    );
    let db_delta = SpaceDelta {
      data_byte: delta.data_byte,
      meta_byte: delta.meta_byte,
      db_cnt: delta.db_cnt,
      table_cnt: delta.table_cnt,
      obj_cnt: delta.obj_cnt,
      org_meta_byte: 0,
    };
    user_delta_map
      .entry((org_id, old.owner_user_id))
      .or_default()
      .add(db_delta);
    org_delta_map.entry(org_id).or_default().add(db_delta);
  }

  let mut affected_user_set: HashSet<(u64, u64)> = HashSet::default();
  for &key in user_delta_map.keys() {
    affected_user_set.insert(key);
  }
  for &key in traffic_by_user.keys() {
    affected_user_set.insert(key);
  }
  let mut affected_users: Vec<(u64, u64)> = affected_user_set.iter().copied().collect();
  affected_users.sort_unstable();
  let mut affected_org_set: HashSet<u64> = HashSet::default();
  for &key in org_delta_map.keys() {
    affected_org_set.insert(key);
  }
  for &key in traffic_by_org.keys() {
    affected_org_set.insert(key);
  }
  let mut affected_orgs: Vec<u64> = affected_org_set.iter().copied().collect();
  affected_orgs.sort_unstable();

  let mut space_key_li = Vec::new();
  for &(org_id, user_id) in &affected_users {
    space_key_li.push(user_summary_key(org_id, user_id, 0).to_vec());
  }
  for &org_id in &affected_orgs {
    space_key_li.push(org_summary_key(org_id, 0).to_vec());
  }
  let space_value_li = get_values(backend, &space_key_li, ts, budget).await?;
  let mut fetched: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::default();
  for (key, value) in space_key_li.into_iter().zip(space_value_li) {
    fetched.insert(key, value);
  }

  let mut month_key_set: HashSet<Vec<u8>> = HashSet::default();
  for &(org_id, user_id) in &affected_users {
    let old = decode_opt(
      fetched.get(&user_summary_key(org_id, user_id, 0).to_vec()),
      UserSpaceSummary::decode,
    )?;
    let start_hour = old.as_of_hour.min(hour);
    for month in month_chain(start_hour, hour) {
      month_key_set.insert(user_summary_key(org_id, user_id, month).to_vec());
    }
  }
  for &org_id in &affected_orgs {
    let old = decode_opt(
      fetched.get(&org_summary_key(org_id, 0).to_vec()),
      OrgSpaceSummary::decode,
    )?;
    let start_hour = old.as_of_hour.min(hour);
    for month in month_chain(start_hour, hour) {
      month_key_set.insert(org_summary_key(org_id, month).to_vec());
    }
  }
  let mut month_key_li: Vec<Vec<u8>> = month_key_set.into_iter().collect();
  month_key_li.sort_unstable();
  let month_value_li = get_values(backend, &month_key_li, ts, budget).await?;
  for (key, value) in month_key_li.into_iter().zip(month_value_li) {
    fetched.insert(key, value);
  }

  let mut new_user_space: HashMap<(u64, u64), UserSpaceSummary> = HashMap::default();
  for &(org_id, user_id) in &affected_users {
    let space_key = user_summary_key(org_id, user_id, 0).to_vec();
    let space_exists = fetched.get(&space_key).and_then(Option::as_ref).is_some();
    let old = decode_opt(fetched.get(&space_key), UserSpaceSummary::decode)?;
    let delta = user_delta_map
      .get(&(org_id, user_id))
      .copied()
      .unwrap_or_default();
    let next = UserSpaceSummary {
      as_of_hour: if delta.is_zero() && space_exists {
        old.as_of_hour
      } else {
        old.as_of_hour.max(hour.saturating_add(1))
      },
      db_cnt: apply_signed_count(old.db_cnt, delta.db_cnt)?,
      table_cnt: apply_signed_count(old.table_cnt, delta.table_cnt)?,
      obj_cnt: apply_signed_count(old.obj_cnt, delta.obj_cnt)?,
      data_byte: apply_signed_count(old.data_byte, delta.data_byte)?,
      meta_byte: apply_signed_count(old.meta_byte, delta.meta_byte)?,
    };
    if !delta.is_zero() || !space_exists {
      puts.insert(space_key, next.encode().to_vec());
    }
    new_user_space.insert((org_id, user_id), next);
  }

  let mut new_org_space: HashMap<u64, OrgSpaceSummary> = HashMap::default();
  for &org_id in &affected_orgs {
    let space_key = org_summary_key(org_id, 0).to_vec();
    let space_exists = fetched.get(&space_key).and_then(Option::as_ref).is_some();
    let old = decode_opt(fetched.get(&space_key), OrgSpaceSummary::decode)?;
    let delta = org_delta_map.get(&org_id).copied().unwrap_or_default();
    let next = OrgSpaceSummary {
      as_of_hour: if delta.is_zero() && space_exists {
        old.as_of_hour
      } else {
        old.as_of_hour.max(hour.saturating_add(1))
      },
      db_cnt: apply_signed_count(old.db_cnt, delta.db_cnt)?,
      table_cnt: apply_signed_count(old.table_cnt, delta.table_cnt)?,
      obj_cnt: apply_signed_count(old.obj_cnt, delta.obj_cnt)?,
      data_byte: apply_signed_count(old.data_byte, delta.data_byte)?,
      meta_byte: apply_signed_count(old.meta_byte, delta.meta_byte)?,
      org_meta_byte: apply_signed_count(old.org_meta_byte, delta.org_meta_byte)?,
    };
    if !delta.is_zero() || !space_exists {
      puts.insert(space_key, next.encode().to_vec());
    }
    new_org_space.insert(org_id, next);
  }

  let current_month = month_of_hour(hour);
  for &(org_id, user_id) in &affected_users {
    let traffic = traffic_by_user
      .get(&(org_id, user_id))
      .copied()
      .unwrap_or_default();
    let old_space_key = user_summary_key(org_id, user_id, 0).to_vec();
    let old_space = decode_opt(fetched.get(&old_space_key), UserSpaceSummary::decode)?;
    let new_space = new_user_space
      .get(&(org_id, user_id))
      .copied()
      .unwrap_or(old_space);
    let total_before = old_space.total_byte();
    let total_after = new_space.total_byte();
    let floor = old_space.as_of_hour.min(hour);
    for month in month_chain(floor, hour) {
      let key = user_summary_key(org_id, user_id, month);
      let existing = decode_opt_owned(fetched.get(key.as_slice()), MonthSummary::decode)?;
      if month == current_month {
        let mut summary = settle_idle_month(existing, month, floor, hour, total_before)?;
        traffic.apply(&mut summary);
        summary.settle_hour(total_before, total_after, hour)?;
        if !traffic.is_zero()
          || total_before != total_after
          || existing.is_some()
          || total_before != 0
        {
          puts.insert(key.to_vec(), summary.encode().to_vec());
        }
      } else {
        let until_hour = month_end_hour(month);
        let summary = settle_idle_month(existing, month, floor, until_hour, total_before)?;
        if existing.is_some() || total_before != 0 {
          puts.insert(key.to_vec(), summary.encode().to_vec());
        }
      }
    }
  }

  for &org_id in &affected_orgs {
    let traffic = traffic_by_org.get(&org_id).copied().unwrap_or_default();
    let old_space_key = org_summary_key(org_id, 0).to_vec();
    let old_space = decode_opt(fetched.get(&old_space_key), OrgSpaceSummary::decode)?;
    let new_space = new_org_space.get(&org_id).copied().unwrap_or(old_space);
    let total_before = old_space.total_byte();
    let total_after = new_space.total_byte();
    let floor = old_space.as_of_hour.min(hour);
    for month in month_chain(floor, hour) {
      let key = org_summary_key(org_id, month);
      let existing = decode_opt_owned(fetched.get(key.as_slice()), MonthSummary::decode)?;
      if month == current_month {
        let mut summary = settle_idle_month(existing, month, floor, hour, total_before)?;
        traffic.apply(&mut summary);
        summary.settle_hour(total_before, total_after, hour)?;
        if !traffic.is_zero()
          || total_before != total_after
          || existing.is_some()
          || total_before != 0
        {
          puts.insert(key.to_vec(), summary.encode().to_vec());
        }
      } else {
        let until_hour = month_end_hour(month);
        let summary = settle_idle_month(existing, month, floor, until_hour, total_before)?;
        if existing.is_some() || total_before != 0 {
          puts.insert(key.to_vec(), summary.encode().to_vec());
        }
      }
    }
  }

  let mut mutation_li = Vec::with_capacity(
    puts
      .len()
      .saturating_add(raw_li.len())
      .saturating_add(meta_li.len()),
  );
  let mut put_li: Vec<KvPair> = puts.into_iter().collect();
  put_li.sort_unstable_by(|left, right| left.0.cmp(&right.0));
  for (key, value) in put_li {
    mutation_li.push(MutationEntry::put(&key, &value));
  }
  for key in delete_db_key_li {
    mutation_li.push(MutationEntry::delete(&key));
  }
  for row in raw_li {
    mutation_li.push(MutationEntry::delete(&row.key).with_assertion(Assertion::Exist));
  }
  for row in meta_li {
    mutation_li.push(MutationEntry::delete(&row.key).with_assertion(Assertion::Exist));
  }
  if mutation_li.is_empty() {
    return Ok(None);
  }
  Ok(Some(mutation_li))
}

fn decode_opt<T>(
  value: Option<&Option<Vec<u8>>>,
  decode: impl FnOnce(&[u8]) -> Result<T>,
) -> Result<T>
where
  T: Default,
{
  match value {
    Some(Some(raw)) => decode(raw),
    _ => Ok(T::default()),
  }
}

fn decode_opt_owned<T>(
  value: Option<&Option<Vec<u8>>>,
  decode: impl FnOnce(&[u8]) -> Result<T>,
) -> Result<Option<T>> {
  match value {
    Some(Some(raw)) => Ok(Some(decode(raw)?)),
    _ => Ok(None),
  }
}

async fn get_values<B: KvClient + Clone + 'static>(
  backend: &B,
  key_li: &[Vec<u8>],
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Vec<Option<Vec<u8>>>> {
  if key_li.is_empty() {
    return Ok(Vec::new());
  }
  Ok(
    backend
      .get(GetReq {
        key_li: key_li.to_vec(),
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await?,
  )
}

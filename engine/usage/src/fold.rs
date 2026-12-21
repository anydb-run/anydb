//! Time-first sealed-hour folder for business and metadata ledgers.

use std::time::Instant;

use anydb_base::{
  KeyRange, MetaUsageDelta, RawUsageDelta, TimeoutBudget, cas_backoff_wait, next_key,
};
use anydb_catalog::{commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_tuple::KeyBuf;
use hio_sync::AbortToken;
use ihash::{HashMap, HashSet};

use crate::{
  Error, Result, TiKvUsageStore, UsageTarget,
  bucket::{decode_meta_delta, decode_raw_delta},
  cancel::ensure_live,
  key::{
    db_summary_key, decode_db_summary_key, decode_meta_hour, decode_meta_ledger_key,
    decode_raw_hour, decode_raw_hourly_key, meta_hour_range, month_of_hour, month_start_hour,
    org_summary_key, prev_month, raw_hour_range, user_summary_key,
  },
  summary::{DbSummary, MonthSummary, OrgSpaceSummary, UserSpaceSummary, apply_signed_count},
  tikv::{MAX_CAS_ROUND, REQUEST_SOURCE},
};

const FOLD_SCAN_LIMIT: u32 = 1_024;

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
      for hour in
        collect_hours(backend, &raw_hour_range(0, sealed_hour), discover_ts, budget).await?
      {
        hour_set.insert(hour);
      }
      for hour in
        collect_hours(backend, &meta_hour_range(0, sealed_hour), discover_ts, budget).await?
      {
        hour_set.insert(hour);
      }
      let mut hour_li: Vec<u64> = hour_set.into_iter().collect();
      hour_li.sort_unstable();
      for hour in hour_li {
        ensure_live(budget, abort)?;
        let ts = backend.tso().await?;
        let raw_pair_li = scan_pairs(
          backend,
          &raw_hour_range(hour, hour.saturating_add(1)),
          ts,
          budget,
        )
        .await?;
        let meta_pair_li = scan_pairs(
          backend,
          &meta_hour_range(hour, hour.saturating_add(1)),
          ts,
          budget,
        )
        .await?;
        if raw_pair_li.is_empty() && meta_pair_li.is_empty() {
          continue;
        }
        let raw_li = decode_raw_pairs(&raw_pair_li)?;
        let meta_li = decode_meta_pairs(&meta_pair_li)?;
        fold_hour(backend, hour, raw_li, meta_li, ts, budget).await?;
        removed = removed
          .saturating_add(raw_pair_li.len())
          .saturating_add(meta_pair_li.len());
      }
    }
    Ok(removed)
  }

  /// Alias of [`Self::fold_sealed_hours`].
  ///
  /// # Errors
  ///
  /// Forwards folding failures.
  pub async fn fold_sealed<I: IntoIterator<Item = UsageTarget>>(
    &self,
    target_li: I,
    sealed_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    self
      .fold_sealed_hours(target_li, sealed_hour, budget, abort)
      .await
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

struct RawRow {
  key: Vec<u8>,
  hour: u64,
  org_id: u64,
  db_id: u64,
  user_id: u64,
  delta: RawUsageDelta,
}

struct MetaRow {
  key: Vec<u8>,
  org_id: u64,
  db_id: u64,
  delta: MetaUsageDelta,
}

async fn scan_pairs<B: KvClient + Clone + 'static>(
  backend: &B,
  range: &KeyRange,
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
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
    cursor = next_key(last_key);
    out.extend(pair_li);
    if !full {
      break;
    }
  }
  Ok(out)
}

type KvPair = (Vec<u8>, Vec<u8>);

fn decode_raw_pairs(pair_li: &[KvPair]) -> Result<Vec<RawRow>> {
  let mut out = Vec::with_capacity(pair_li.len());
  for (key, value) in pair_li {
    let parsed = decode_raw_hourly_key(key).ok_or(Error::CorruptValue)?;
    out.push(RawRow {
      key: key.clone(),
      hour: parsed.hour,
      org_id: parsed.org_id,
      db_id: parsed.db_id,
      user_id: parsed.user_id,
      delta: decode_raw_delta(value)?,
    });
  }
  Ok(out)
}

fn decode_meta_pairs(pair_li: &[KvPair]) -> Result<Vec<MetaRow>> {
  let mut out = Vec::with_capacity(pair_li.len());
  for (key, value) in pair_li {
    let parsed = decode_meta_ledger_key(key).ok_or(Error::CorruptValue)?;
    out.push(MetaRow {
      key: key.clone(),
      org_id: parsed.org_id,
      db_id: parsed.db_id,
      delta: decode_meta_delta(value)?,
    });
  }
  Ok(out)
}

async fn fold_hour<B: KvClient + Clone + 'static>(
  backend: &B,
  hour: u64,
  raw_li: Vec<RawRow>,
  meta_li: Vec<MetaRow>,
  initial_ts: u64,
  budget: TimeoutBudget,
) -> Result<()> {
  let mut raw_by_db_user: HashMap<(u64, u64, u64), RawUsageDelta> = HashMap::default();
  let mut raw_by_db: HashMap<(u64, u64), i64> = HashMap::default();
  let mut traffic_by_user: HashMap<(u64, u64), Traffic> = HashMap::default();
  let mut traffic_by_org: HashMap<u64, Traffic> = HashMap::default();
  for row in &raw_li {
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
  for row in &meta_li {
    let entry = meta_by_db.entry((row.org_id, row.db_id)).or_default();
    entry.add(row.delta);
  }
  let mut start_ts = initial_ts;
  for round in 0..MAX_CAS_ROUND {
    let result = fold_hour_once(
      backend,
      hour,
      &raw_li,
      &meta_li,
      &raw_by_db_user,
      &raw_by_db,
      &meta_by_db,
      &traffic_by_user,
      &traffic_by_org,
      start_ts,
      budget,
    )
    .await;
    match result {
      Ok(Some(mutation_li)) => {
        let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
          return Ok(());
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
          Ok(_) => return Ok(()),
          Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
            cas_backoff_wait(round.saturating_add(1), budget).await?;
            start_ts = backend.tso().await?;
          }
          Err(err) if is_cas_conflict(&err) => {
            return Err(Error::Conflict {
              attempt: MAX_CAS_ROUND,
            });
          }
          Err(err) => return Err(Error::Kv(err)),
        }
      }
      Ok(None) => return Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
        cas_backoff_wait(round.saturating_add(1), budget).await?;
        start_ts = backend.tso().await?;
      }
      Err(err) => return Err(err),
    }
  }
  Err(Error::Conflict {
    attempt: MAX_CAS_ROUND,
  })
}

#[allow(clippy::too_many_arguments)]
async fn fold_hour_once<B: KvClient + Clone + 'static>(
  backend: &B,
  hour: u64,
  raw_li: &[RawRow],
  meta_li: &[MetaRow],
  raw_by_db_user: &HashMap<(u64, u64, u64), RawUsageDelta>,
  raw_by_db: &HashMap<(u64, u64), i64>,
  meta_by_db: &HashMap<(u64, u64), MetaUsageDelta>,
  traffic_by_user: &HashMap<(u64, u64), Traffic>,
  traffic_by_org: &HashMap<u64, Traffic>,
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Option<Vec<MutationEntry>>> {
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

  let month = month_of_hour(hour);
  let month_start = month_start_hour(month);
  let previous_month = prev_month(month);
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
      entry.db_cnt = entry.db_cnt.saturating_add(delta.db_cnt_delta);
      entry.table_cnt = entry.table_cnt.saturating_add(delta.table_cnt_delta);
      entry.obj_cnt = entry.obj_cnt.saturating_add(delta.obj_cnt_delta);
    } else {
      entry.meta_byte = entry.meta_byte.saturating_add(delta.meta_byte_delta);
      entry.db_cnt = entry.db_cnt.saturating_add(delta.db_cnt_delta);
      entry.table_cnt = entry.table_cnt.saturating_add(delta.table_cnt_delta);
      entry.obj_cnt = entry.obj_cnt.saturating_add(delta.obj_cnt_delta);
    }
  }

  let mut puts: HashMap<Vec<u8>, Vec<u8>> = HashMap::default();
  let mut sorted_db_key_li: Vec<(u64, u64)> = db_delta_map.keys().copied().collect();
  sorted_db_key_li.sort_unstable();
  for (org_id, db_id) in sorted_db_key_li {
    let delta = db_delta_map
      .get(&(org_id, db_id))
      .copied()
      .unwrap_or_default();
    if delta.is_zero() && (db_id == 0 || db_old_map.contains_key(&(org_id, db_id))) {
      continue;
    }
    if db_id == 0 {
      org_delta_map.entry(org_id).or_default().add(delta);
      continue;
    }
    let old = db_old_map
      .get(&(org_id, db_id))
      .copied()
      .unwrap_or_default();
    let next = DbSummary {
      owner_user_id: old.owner_user_id,
      as_of_hour: if delta.is_zero() {
        hour.saturating_add(1)
      } else {
        old.as_of_hour.max(hour.saturating_add(1))
      },
      data_byte: apply_signed_count(old.data_byte, delta.data_byte)?,
      meta_byte: apply_signed_count(old.meta_byte, delta.meta_byte)?,
      table_cnt: apply_signed_count(old.table_cnt, delta.table_cnt)?,
      obj_cnt: apply_signed_count(old.obj_cnt, delta.obj_cnt)?,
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

  let mut key_li = Vec::new();
  for &(org_id, user_id) in &affected_users {
    key_li.push(user_summary_key(org_id, user_id, 0).to_vec());
    key_li.push(user_summary_key(org_id, user_id, month).to_vec());
    if month_start > 0 {
      key_li.push(user_summary_key(org_id, user_id, previous_month).to_vec());
    }
  }
  for &org_id in &affected_orgs {
    key_li.push(org_summary_key(org_id, 0).to_vec());
    key_li.push(org_summary_key(org_id, month).to_vec());
    if month_start > 0 {
      key_li.push(org_summary_key(org_id, previous_month).to_vec());
    }
  }
  let value_li = get_values(backend, &key_li, ts, budget).await?;
  let mut fetched: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::default();
  for (key, value) in key_li.into_iter().zip(value_li) {
    fetched.insert(key, value);
  }

  let mut new_user_space: HashMap<(u64, u64), UserSpaceSummary> = HashMap::default();
  for &(org_id, user_id) in &affected_users {
    let space_key = user_summary_key(org_id, user_id, 0).to_vec();
    let space_exists = fetched
      .get(&space_key)
      .and_then(Option::as_ref)
      .is_some();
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
    let space_exists = fetched
      .get(&space_key)
      .and_then(Option::as_ref)
      .is_some();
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
    if month_start > 0 {
      settle_previous_month(
        fetched.get(&user_summary_key(org_id, user_id, previous_month).to_vec()),
        user_summary_key(org_id, user_id, previous_month),
        month_start,
        total_before,
        &mut puts,
      )?;
    }
    let current_key = user_summary_key(org_id, user_id, month);
    let existing = decode_opt_owned(fetched.get(current_key.as_slice()), MonthSummary::decode)?;
    let mut summary = existing.unwrap_or(MonthSummary {
      settled_until_hour: month_start,
      ..MonthSummary::default()
    });
    if summary.settled_until_hour < month_start {
      summary.accrue_until(total_before, month_start)?;
    }
    traffic.apply(&mut summary);
    summary.settle_hour(total_before, total_after, hour)?;
    if !traffic.is_zero() || total_before != total_after || existing.is_some() {
      puts.insert(current_key.to_vec(), summary.encode().to_vec());
    }
  }

  for &org_id in &affected_orgs {
    let traffic = traffic_by_org.get(&org_id).copied().unwrap_or_default();
    let old_space_key = org_summary_key(org_id, 0).to_vec();
    let old_space = decode_opt(fetched.get(&old_space_key), OrgSpaceSummary::decode)?;
    let new_space = new_org_space.get(&org_id).copied().unwrap_or(old_space);
    let total_before = old_space.total_byte();
    let total_after = new_space.total_byte();
    if month_start > 0 {
      settle_previous_month(
        fetched.get(&org_summary_key(org_id, previous_month).to_vec()),
        org_summary_key(org_id, previous_month),
        month_start,
        total_before,
        &mut puts,
      )?;
    }
    let current_key = org_summary_key(org_id, month);
    let existing = decode_opt_owned(fetched.get(current_key.as_slice()), MonthSummary::decode)?;
    let mut summary = existing.unwrap_or(MonthSummary {
      settled_until_hour: month_start,
      ..MonthSummary::default()
    });
    if summary.settled_until_hour < month_start {
      summary.accrue_until(total_before, month_start)?;
    }
    traffic.apply(&mut summary);
    summary.settle_hour(total_before, total_after, hour)?;
    if !traffic.is_zero() || total_before != total_after || existing.is_some() {
      puts.insert(current_key.to_vec(), summary.encode().to_vec());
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
  for row in raw_li {
    mutation_li.push(MutationEntry::delete(&row.key));
  }
  for row in meta_li {
    mutation_li.push(MutationEntry::delete(&row.key));
  }
  if mutation_li.is_empty() {
    return Ok(None);
  }
  Ok(Some(mutation_li))
}

fn settle_previous_month(
  existing: Option<&Option<Vec<u8>>>,
  key: KeyBuf,
  month_start: u64,
  total_before: u64,
  puts: &mut HashMap<Vec<u8>, Vec<u8>>,
) -> Result<()> {
  let Some(Some(value)) = existing else {
    return Ok(());
  };
  let mut summary = MonthSummary::decode(value)?;
  if summary.settled_until_hour < month_start {
    summary.accrue_until(total_before, month_start)?;
    puts.insert(key.to_vec(), summary.encode().to_vec());
  }
  Ok(())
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

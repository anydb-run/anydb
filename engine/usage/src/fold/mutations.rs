//! One-hour summary mutation builder for sealed usage rows.

use anydb_base::{MetaUsageDelta, RawUsageDelta, TimeoutBudget};
use anydb_catalog::{CatalogMutation, CatalogOp};
use anydb_spi_kv::{KvTxn, WriteCond};
use ihash::{HashMap, HashSet};

use super::{KvPair, MetaRow, RawRow, SpaceDelta, TOMBSTONE_RETENTION_HOURS, Traffic};
use crate::{
  Error, Result,
  key::{
    db_summary_key, decode_db_summary_key, month_end_hour, month_of_hour, org_summary_key,
    user_summary_key,
  },
  ops::{decode_opt, read_many_txn},
  summary::{
    DbSummary, MonthSummary, OrgSpaceSummary, UserSpaceSummary, apply_signed_count, month_chain,
    settle_idle_month,
  },
};

pub(super) fn mutation_usage(mutation_li: &[CatalogMutation]) -> (usize, usize) {
  let mut keys = 0_usize;
  let mut bytes = 0_usize;
  for entry in mutation_li {
    keys = keys.saturating_add(1);
    let val_len = match &entry.op {
      CatalogOp::Put(val) => val.len(),
      CatalogOp::Delete | CatalogOp::Lock | CatalogOp::SharedLock => 0,
    };
    bytes = bytes
      .saturating_add(entry.key.len())
      .saturating_add(val_len);
  }
  (keys, bytes)
}

pub(super) async fn fold_batch_mutations<T: KvTxn>(
  txn: &T,
  hour: u64,
  raw_li: &[RawRow],
  meta_li: &[MetaRow],
  budget: TimeoutBudget,
) -> Result<Option<Vec<CatalogMutation>>> {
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
    txn,
    hour,
    raw_li,
    meta_li,
    raw_by_db_user: &raw_by_db_user,
    raw_by_db: &raw_by_db,
    meta_by_db: &meta_by_db,
    traffic_by_user: &traffic_by_user,
    traffic_by_org: &traffic_by_org,
    budget,
  })
  .await
}

struct FoldHourCtx<'a, T: KvTxn> {
  txn: &'a T,
  hour: u64,
  raw_li: &'a [RawRow],
  meta_li: &'a [MetaRow],
  raw_by_db_user: &'a HashMap<(u64, u64, u64), RawUsageDelta>,
  raw_by_db: &'a HashMap<(u64, u64), i64>,
  meta_by_db: &'a HashMap<(u64, u64), MetaUsageDelta>,
  traffic_by_user: &'a HashMap<(u64, u64), Traffic>,
  traffic_by_org: &'a HashMap<u64, Traffic>,
  budget: TimeoutBudget,
}

async fn fold_hour_once<T: KvTxn>(
  ctx: FoldHourCtx<'_, T>,
) -> Result<Option<Vec<CatalogMutation>>> {
  let FoldHourCtx {
    txn,
    hour,
    raw_li,
    meta_li,
    raw_by_db_user,
    raw_by_db,
    meta_by_db,
    traffic_by_user,
    traffic_by_org,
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
  let db_fetched = read_many_txn(txn, &db_keys, budget).await?;
  let mut db_old_map: HashMap<(u64, u64), DbSummary> = HashMap::default();
  for key in &db_keys {
    let Some(value) = db_fetched.get(key.as_slice()).and_then(Option::as_deref) else {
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
  let mut fetched = read_many_txn(txn, &space_key_li, budget).await?;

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
  let month_fetched = read_many_txn(txn, &month_key_li, budget).await?;
  fetched.extend(month_fetched);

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
    mutation_li.push(CatalogMutation::put(&key, &value));
  }
  for key in delete_db_key_li {
    mutation_li.push(CatalogMutation::delete(&key));
  }
  for row in raw_li {
    mutation_li.push(CatalogMutation::delete(&row.key).with_cond(WriteCond::IfPresent));
  }
  for row in meta_li {
    mutation_li.push(CatalogMutation::delete(&row.key).with_cond(WriteCond::IfPresent));
  }
  if mutation_li.is_empty() {
    return Ok(None);
  }
  Ok(Some(mutation_li))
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

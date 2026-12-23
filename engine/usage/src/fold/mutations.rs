//! One-hour summary mutation builder for sealed R03 `usage_delta` (6) and
//! `usage_meta_delta` (23) rows folding into `usage_rollup` (12) and `usage_pub` (13).

use core::iter::once;

use anydb_base::{MetaUsageDelta, TimeoutBudget, now_ms};
use anydb_rel_sys::UsagePubRow;
use anydb_spi_kv::KvTxn;
use anydb_spi_type::EngineId;
use ihash::{HashMap, HashSet};

use super::{MetaRow, RawRow, SpaceDelta, TOMBSTONE_RETENTION_HOURS, Traffic};
use crate::{
  Error, Result,
  key::{
    GRANULARITY_LIFETIME, GRANULARITY_MONTH, SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER,
    encode_usage_pub_row, month_of_hour, month_start_hour, usage_pub_key, usage_rollup_key,
  },
  kv::{TxnMutation, TxnOp},
  ops::{
    GRANULARITY_META_EXTRA, SubjectScope, db_summary_from_rollups, decode_opt_rollup,
    month_summary_from_rollups, org_space_from_rollups, push_db_summary_mutations,
    push_month_summary_mutations, push_org_space_mutations, push_user_space_mutations,
    read_many_txn, user_space_from_rollups,
  },
  summary::{
    DbSummary, MonthSummary, OrgSpaceSummary, UserSpaceSummary, apply_signed_count, month_chain,
    settle_idle_month,
  },
};

type UserSpaceEntry = (UserSpaceSummary, u64, u64);

pub(super) fn mutation_usage(mutation_li: &[TxnMutation]) -> (usize, usize) {
  let mut keys = 0_usize;
  let mut bytes = 0_usize;
  for entry in mutation_li {
    keys = keys.saturating_add(1);
    let val_len = match &entry.op {
      TxnOp::Put(val) => val.len(),
      TxnOp::Delete => 0,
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
  engine: EngineId,
  raw_li: &[RawRow],
  meta_li: &[MetaRow],
  budget: TimeoutBudget,
) -> Result<Option<Vec<TxnMutation>>> {
  let mut raw_by_db: HashMap<(u64, u64), i64> = HashMap::default();
  let mut traffic_by_user: HashMap<(u64, u64), Traffic> = HashMap::default();
  let mut traffic_by_org: HashMap<u64, Traffic> = HashMap::default();

  for row in raw_li {
    if row.hour != hour {
      return Err(Error::CorruptValue);
    }
    if row.subject_kind == SUBJECT_DB {
      let entry = raw_by_db.entry((row.org_id, row.subject_id)).or_insert(0);
      *entry = entry.saturating_add(row.delta.storage_byte_delta);
      traffic_by_org.entry(row.org_id).or_default().add(row.delta);
    } else if row.subject_kind == SUBJECT_USER {
      traffic_by_user
        .entry((row.org_id, row.subject_id))
        .or_default()
        .add(row.delta);
    }
  }

  let mut meta_by_db: HashMap<(u64, u64), MetaUsageDelta> = HashMap::default();
  for row in meta_li {
    let entry = meta_by_db.entry((row.org_id, row.db_id)).or_default();
    entry.add(row.delta);
  }

  fold_hour_once(FoldHourCtx {
    txn,
    hour,
    engine,
    raw_li,
    meta_li,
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
  engine: EngineId,
  raw_li: &'a [RawRow],
  meta_li: &'a [MetaRow],
  raw_by_db: &'a HashMap<(u64, u64), i64>,
  meta_by_db: &'a HashMap<(u64, u64), MetaUsageDelta>,
  traffic_by_user: &'a HashMap<(u64, u64), Traffic>,
  traffic_by_org: &'a HashMap<u64, Traffic>,
  budget: TimeoutBudget,
}

async fn fold_hour_once<T: KvTxn>(ctx: FoldHourCtx<'_, T>) -> Result<Option<Vec<TxnMutation>>> {
  let FoldHourCtx {
    txn,
    hour,
    engine,
    raw_li,
    meta_li,
    raw_by_db,
    meta_by_db,
    traffic_by_user,
    traffic_by_org,
    budget,
  } = ctx;

  let mut db_set: HashSet<(u64, u64)> = HashSet::default();
  for &(org_id, db_id) in raw_by_db.keys() {
    if db_id != 0 {
      db_set.insert((org_id, db_id));
    }
  }
  for &(org_id, db_id) in meta_by_db.keys() {
    if db_id != 0 {
      db_set.insert((org_id, db_id));
    }
  }

  let mut db_keys = Vec::with_capacity(db_set.len() * 2);
  for &(org_id, db_id) in &db_set {
    db_keys.push(
      usage_rollup_key(org_id, SUBJECT_DB, db_id, engine.get(), GRANULARITY_LIFETIME, 0).into_vec(),
    );
    db_keys.push(
      usage_rollup_key(org_id, SUBJECT_DB, db_id, engine.get(), GRANULARITY_META_EXTRA, 0)
        .into_vec(),
    );
  }
  let db_fetched = read_many_txn(txn, &db_keys, budget).await?;
  let mut db_old_map: HashMap<(u64, u64), DbSummary> = HashMap::default();
  for &(org_id, db_id) in &db_set {
    let base_k = usage_rollup_key(org_id, SUBJECT_DB, db_id, engine.get(), GRANULARITY_LIFETIME, 0);
    let extra_k = usage_rollup_key(org_id, SUBJECT_DB, db_id, engine.get(), GRANULARITY_META_EXTRA, 0);
    if let Some(base) = decode_opt_rollup(
      db_fetched
        .get(base_k.as_slice())
        .and_then(Option::as_deref),
    )? {
      let extra = decode_opt_rollup(
        db_fetched
          .get(extra_k.as_slice())
          .and_then(Option::as_deref),
      )?;
      db_old_map.insert((org_id, db_id), db_summary_from_rollups(&base, extra.as_ref()));
    }
  }

  let mut user_delta_map: HashMap<(u64, u64), SpaceDelta> = HashMap::default();
  let mut org_delta_map: HashMap<u64, SpaceDelta> = HashMap::default();
  let mut db_delta_map: HashMap<(u64, u64), SpaceDelta> = HashMap::default();

  for (&(org_id, db_id), &data_delta) in raw_by_db {
    let entry = db_delta_map.entry((org_id, db_id)).or_default();
    entry.data_byte = entry.data_byte.saturating_add(data_delta);
  }
  for (&(org_id, db_id), &delta) in meta_by_db {
    let entry = db_delta_map.entry((org_id, db_id)).or_default();
    if db_id == 0 {
      entry.org_meta_byte = entry.org_meta_byte.saturating_add(delta.meta_byte_delta);
    } else {
      entry.meta_byte = entry.meta_byte.saturating_add(delta.meta_byte_delta);
    }
    entry.db_cnt = entry.db_cnt.saturating_add(delta.db_cnt_delta);
    entry.table_cnt = entry.table_cnt.saturating_add(delta.table_cnt_delta);
    entry.obj_cnt = entry.obj_cnt.saturating_add(delta.obj_cnt_delta);
  }

  let mut db_new_map: HashMap<(u64, u64), DbSummary> = HashMap::default();
  let mut retired_cleanup: Vec<(u64, u64)> = Vec::new();
  for (&(org_id, db_id), &delta) in &db_delta_map {
    let existing = db_old_map.get(&(org_id, db_id)).copied();
    let owner_user_id = existing.map_or(0, |s| s.owner_user_id);
    if existing.is_some_and(DbSummary::is_retired) {
      let retired_at = existing.and_then(|s| s.retired_at_hour).unwrap_or(0);
      if hour >= retired_at.saturating_add(TOMBSTONE_RETENTION_HOURS) {
        retired_cleanup.push((org_id, db_id));
      }
      continue;
    }
    if db_id != 0 {
      let mut next = existing.unwrap_or_default();
      if hour < next.as_of_hour {
        continue;
      }
      next.data_byte = apply_signed_count(next.data_byte, delta.data_byte)?;
      next.meta_byte = apply_signed_count(next.meta_byte, delta.meta_byte)?;
      next.table_cnt = apply_signed_count(next.table_cnt, delta.table_cnt)?;
      next.obj_cnt = apply_signed_count(next.obj_cnt, delta.obj_cnt)?;
      next.as_of_hour = hour.saturating_add(1);
      db_new_map.insert((org_id, db_id), next);
    }
    if delta.is_zero() {
      continue;
    }
    if owner_user_id != 0 {
      user_delta_map
        .entry((org_id, owner_user_id))
        .or_default()
        .add(delta);
    }
    org_delta_map.entry(org_id).or_default().add(delta);
  }

  let mut user_keys: HashSet<(u64, u64)> = HashSet::default();
  for key in user_delta_map.keys() {
    user_keys.insert(*key);
  }
  for key in traffic_by_user.keys() {
    user_keys.insert(*key);
  }
  let mut org_keys: HashSet<u64> = HashSet::default();
  for org in org_delta_map.keys() {
    org_keys.insert(*org);
  }
  for org in traffic_by_org.keys() {
    org_keys.insert(*org);
  }

  let mut read_keys = Vec::with_capacity(user_keys.len() * 2 + org_keys.len() * 2);
  for &(org_id, user_id) in &user_keys {
    read_keys.push(
      usage_rollup_key(org_id, SUBJECT_USER, user_id, engine.get(), GRANULARITY_LIFETIME, 0)
        .into_vec(),
    );
    read_keys.push(
      usage_rollup_key(org_id, SUBJECT_USER, user_id, engine.get(), GRANULARITY_META_EXTRA, 0)
        .into_vec(),
    );
  }
  for &org_id in &org_keys {
    read_keys.push(
      usage_rollup_key(org_id, SUBJECT_TENANT, org_id, engine.get(), GRANULARITY_LIFETIME, 0)
        .into_vec(),
    );
    read_keys.push(
      usage_rollup_key(org_id, SUBJECT_TENANT, org_id, engine.get(), GRANULARITY_META_EXTRA, 0)
        .into_vec(),
    );
  }
  let space_fetched = read_many_txn(txn, &read_keys, budget).await?;

  let hour_month = month_of_hour(hour);
  let next_hour = hour.saturating_add(1);
  let mut user_space_map: HashMap<(u64, u64), UserSpaceEntry> = HashMap::default();
  let mut month_read_keys: HashSet<Vec<u8>> = HashSet::default();

  for &(org_id, user_id) in &user_keys {
    let base_k = usage_rollup_key(org_id, SUBJECT_USER, user_id, engine.get(), GRANULARITY_LIFETIME, 0);
    let extra_k = usage_rollup_key(org_id, SUBJECT_USER, user_id, engine.get(), GRANULARITY_META_EXTRA, 0);
    let mut space = match decode_opt_rollup(
      space_fetched
        .get(base_k.as_slice())
        .and_then(Option::as_deref),
    )? {
      Some(b) => user_space_from_rollups(
        &b,
        decode_opt_rollup(
          space_fetched
            .get(extra_k.as_slice())
            .and_then(Option::as_deref),
        )?
        .as_ref(),
      ),
      None => UserSpaceSummary::default(),
    };
    let prev_total = space.total_byte();
    let from = space.as_of_hour;
    if let Some(delta) = user_delta_map.get(&(org_id, user_id))
      && hour >= from
    {
      space.data_byte = apply_signed_count(space.data_byte, delta.data_byte)?;
      space.meta_byte = apply_signed_count(space.meta_byte, delta.meta_byte)?;
      space.db_cnt = apply_signed_count(space.db_cnt, delta.db_cnt)?;
      space.table_cnt = apply_signed_count(space.table_cnt, delta.table_cnt)?;
      space.obj_cnt = apply_signed_count(space.obj_cnt, delta.obj_cnt)?;
    }
    space.as_of_hour = space.as_of_hour.max(next_hour);
    user_space_map.insert((org_id, user_id), (space, prev_total, from));
    for m in month_chain(from, next_hour).into_iter().chain(once(hour_month)) {
      month_read_keys.insert(
        usage_rollup_key(org_id, SUBJECT_USER, user_id, engine.get(), GRANULARITY_MONTH, u64::from(m))
          .into_vec(),
      );
      month_read_keys.insert(
        usage_rollup_key(org_id, SUBJECT_USER, user_id, engine.get(), GRANULARITY_MONTH + 1, u64::from(m))
          .into_vec(),
      );
    }
  }

  let mut org_space_map: HashMap<u64, (OrgSpaceSummary, u64, u64)> = HashMap::default();
  for &org_id in &org_keys {
    let base_k = usage_rollup_key(org_id, SUBJECT_TENANT, org_id, engine.get(), GRANULARITY_LIFETIME, 0);
    let extra_k = usage_rollup_key(org_id, SUBJECT_TENANT, org_id, engine.get(), GRANULARITY_META_EXTRA, 0);
    let mut space = match decode_opt_rollup(
      space_fetched
        .get(base_k.as_slice())
        .and_then(Option::as_deref),
    )? {
      Some(b) => org_space_from_rollups(
        &b,
        decode_opt_rollup(
          space_fetched
            .get(extra_k.as_slice())
            .and_then(Option::as_deref),
        )?
        .as_ref(),
      ),
      None => OrgSpaceSummary::default(),
    };
    let prev_total = space.total_byte();
    let from = space.as_of_hour;
    if let Some(delta) = org_delta_map.get(&org_id)
      && hour >= from
    {
      space.data_byte = apply_signed_count(space.data_byte, delta.data_byte)?;
      space.meta_byte = apply_signed_count(space.meta_byte, delta.meta_byte)?;
      space.org_meta_byte = apply_signed_count(space.org_meta_byte, delta.org_meta_byte)?;
      space.db_cnt = apply_signed_count(space.db_cnt, delta.db_cnt)?;
      space.table_cnt = apply_signed_count(space.table_cnt, delta.table_cnt)?;
      space.obj_cnt = apply_signed_count(space.obj_cnt, delta.obj_cnt)?;
    }
    space.as_of_hour = space.as_of_hour.max(next_hour);
    org_space_map.insert(org_id, (space, prev_total, from));
    for m in month_chain(from, next_hour).into_iter().chain(once(hour_month)) {
      month_read_keys.insert(
        usage_rollup_key(org_id, SUBJECT_TENANT, org_id, engine.get(), GRANULARITY_MONTH, u64::from(m))
          .into_vec(),
      );
      month_read_keys.insert(
        usage_rollup_key(org_id, SUBJECT_TENANT, org_id, engine.get(), GRANULARITY_MONTH + 1, u64::from(m))
          .into_vec(),
      );
    }
  }

  let month_key_li: Vec<Vec<u8>> = month_read_keys.into_iter().collect();
  let month_fetched = read_many_txn(txn, &month_key_li, budget).await?;

  let mut mutation_li = Vec::new();
  for (&(org_id, db_id), &summary) in &db_new_map {
    push_db_summary_mutations(org_id, db_id, engine, summary, &mut mutation_li);
  }
  for (org_id, db_id) in retired_cleanup {
    mutation_li.push(TxnMutation::delete(
      usage_rollup_key(org_id, SUBJECT_DB, db_id, engine.get(), GRANULARITY_LIFETIME, 0).as_slice(),
    ));
    mutation_li.push(TxnMutation::delete(
      usage_rollup_key(org_id, SUBJECT_DB, db_id, engine.get(), GRANULARITY_META_EXTRA, 0).as_slice(),
    ));
  }

  let pub_ts = now_ms();
  let cur_month_start = month_start_hour(hour_month);
  for (&(org_id, user_id), &(space, prev_total, from_hour)) in &user_space_map {
    push_user_space_mutations(org_id, user_id, engine, space, &mut mutation_li);
    let mut months: HashMap<u32, MonthSummary> = HashMap::default();
    let cur_month_key =
      usage_rollup_key(org_id, SUBJECT_USER, user_id, engine.get(), GRANULARITY_MONTH, u64::from(hour_month));
    let cur_extra_key = usage_rollup_key(
      org_id,
      SUBJECT_USER,
      user_id,
      engine.get(),
      GRANULARITY_MONTH + 1,
      u64::from(hour_month),
    );
    if let Some(base) = decode_opt_rollup(
      month_fetched
        .get(cur_month_key.as_slice())
        .and_then(Option::as_deref),
    )? {
      let extra = decode_opt_rollup(
        month_fetched
          .get(cur_extra_key.as_slice())
          .and_then(Option::as_deref),
      )?;
      months.insert(hour_month, month_summary_from_rollups(&base, extra.as_ref()));
    }
    if prev_total > 0 && from_hour < next_hour {
      for m in month_chain(from_hour, next_hour) {
        if m == hour_month {
          continue;
        }
        let mk = usage_rollup_key(org_id, SUBJECT_USER, user_id, engine.get(), GRANULARITY_MONTH, u64::from(m));
        let ek = usage_rollup_key(org_id, SUBJECT_USER, user_id, engine.get(), GRANULARITY_MONTH + 1, u64::from(m));
        let existing = decode_opt_rollup(month_fetched.get(mk.as_slice()).and_then(Option::as_deref))?
          .map(|base| {
            decode_opt_rollup(month_fetched.get(ek.as_slice()).and_then(Option::as_deref))
              .map(|extra| month_summary_from_rollups(&base, extra.as_ref()))
          })
          .transpose()?;
        let ms = settle_idle_month(existing, m, from_hour, next_hour, prev_total)?;
        months.insert(m, ms);
      }
    }
    let init_until = if prev_total == 0 || from_hour == 0 {
      hour
    } else {
      from_hour.max(cur_month_start).min(hour)
    };
    let cur = months.entry(hour_month).or_insert_with(|| MonthSummary {
      settled_until_hour: init_until,
      ..MonthSummary::default()
    });
    cur.settle_hour(prev_total, space.total_byte(), hour)?;
    if let Some(traffic) = traffic_by_user.get(&(org_id, user_id)) {
      traffic.apply(cur);
    }
    for (m, summary) in months {
      push_month_summary_mutations(
        SubjectScope {
          tenant_id: org_id,
          subject_kind: SUBJECT_USER,
          subject_id: user_id,
          engine,
        },
        m,
        summary,
        &mut mutation_li,
      );
      let pub_row = UsagePubRow {
        tenant_id: org_id,
        period_ts: u64::from(m),
        engine_id: engine.get(),
        subject_kind: SUBJECT_USER,
        subject_id: user_id,
        manifest: summary.encode().to_vec(),
        detail: Vec::new(),
        published_ms: pub_ts,
      };
      mutation_li.push(TxnMutation::put(
        usage_pub_key(org_id, u64::from(m), engine.get(), SUBJECT_USER, user_id).as_slice(),
        encode_usage_pub_row(&pub_row).as_slice(),
      ));
    }
  }

  for (&org_id, &(space, prev_total, from_hour)) in &org_space_map {
    push_org_space_mutations(org_id, engine, space, &mut mutation_li);
    let mut months: HashMap<u32, MonthSummary> = HashMap::default();
    let cur_month_key =
      usage_rollup_key(org_id, SUBJECT_TENANT, org_id, engine.get(), GRANULARITY_MONTH, u64::from(hour_month));
    let cur_extra_key = usage_rollup_key(
      org_id,
      SUBJECT_TENANT,
      org_id,
      engine.get(),
      GRANULARITY_MONTH + 1,
      u64::from(hour_month),
    );
    if let Some(base) = decode_opt_rollup(
      month_fetched
        .get(cur_month_key.as_slice())
        .and_then(Option::as_deref),
    )? {
      let extra = decode_opt_rollup(
        month_fetched
          .get(cur_extra_key.as_slice())
          .and_then(Option::as_deref),
      )?;
      months.insert(hour_month, month_summary_from_rollups(&base, extra.as_ref()));
    }
    if prev_total > 0 && from_hour < next_hour {
      for m in month_chain(from_hour, next_hour) {
        if m == hour_month {
          continue;
        }
        let mk = usage_rollup_key(org_id, SUBJECT_TENANT, org_id, engine.get(), GRANULARITY_MONTH, u64::from(m));
        let ek = usage_rollup_key(org_id, SUBJECT_TENANT, org_id, engine.get(), GRANULARITY_MONTH + 1, u64::from(m));
        let existing = decode_opt_rollup(month_fetched.get(mk.as_slice()).and_then(Option::as_deref))?
          .map(|base| {
            decode_opt_rollup(month_fetched.get(ek.as_slice()).and_then(Option::as_deref))
              .map(|extra| month_summary_from_rollups(&base, extra.as_ref()))
          })
          .transpose()?;
        let ms = settle_idle_month(existing, m, from_hour, next_hour, prev_total)?;
        months.insert(m, ms);
      }
    }
    let init_until = if prev_total == 0 || from_hour == 0 {
      hour
    } else {
      from_hour.max(cur_month_start).min(hour)
    };
    let cur = months.entry(hour_month).or_insert_with(|| MonthSummary {
      settled_until_hour: init_until,
      ..MonthSummary::default()
    });
    cur.settle_hour(prev_total, space.total_byte(), hour)?;
    if let Some(traffic) = traffic_by_org.get(&org_id) {
      traffic.apply(cur);
    }
    for (m, summary) in months {
      push_month_summary_mutations(
        SubjectScope {
          tenant_id: org_id,
          subject_kind: SUBJECT_TENANT,
          subject_id: org_id,
          engine,
        },
        m,
        summary,
        &mut mutation_li,
      );
      let pub_row = UsagePubRow {
        tenant_id: org_id,
        period_ts: u64::from(m),
        engine_id: engine.get(),
        subject_kind: SUBJECT_TENANT,
        subject_id: org_id,
        manifest: summary.encode().to_vec(),
        detail: Vec::new(),
        published_ms: pub_ts,
      };
      mutation_li.push(TxnMutation::put(
        usage_pub_key(org_id, u64::from(m), engine.get(), SUBJECT_TENANT, org_id).as_slice(),
        encode_usage_pub_row(&pub_row).as_slice(),
      ));
    }
  }

  for row in raw_li {
    mutation_li.push(TxnMutation::delete(&row.key));
  }
  for row in meta_li {
    mutation_li.push(TxnMutation::delete(&row.key));
  }

  if mutation_li.is_empty() {
    return Ok(None);
  }
  Ok(Some(mutation_li))
}

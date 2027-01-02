//! Multi-hour summary mutation builder for sealed R03 `usage_delta` (6) and
//! `usage_meta_delta` (23) rows folding into `usage_rollup` (12) and `usage_pub` (13).

use anydb_base::{MetaUsageDelta, TimeoutBudget, now_ms};
use anydb_rel_sys::UsagePubRow;
use anydb_spi_kv::KvTxn;
use anydb_spi_type::EngineId;
use ihash::{HashMap, HashSet};

use super::{
  HourBatch, SpaceDelta, TOMBSTONE_RETENTION_HOURS, Traffic,
  ancestors::{OrgRollupReq, load_month_if_absent, load_or_take_month, prepare_org_rollups},
};
use crate::{
  Error, Result,
  key::{
    GRANULARITY_LIFETIME, GRANULARITY_META_EXTRA, GRANULARITY_MONTH, GRANULARITY_MONTH_WRITE,
    SUBJECT_DB, SUBJECT_USER, UsageSubjectKind, encode_usage_pub_row, month_of_hour,
    month_start_hour, usage_pub_key, usage_rollup_key,
  },
  kv::{TxnMutation, TxnOp},
  ops::{
    SubjectScope, db_summary_with_incarnation, decode_opt_rollup, push_db_summary_with_incarnation,
    push_month_summary_mutations, push_user_space_mutations, read_many_txn,
    try_user_space_from_rollups,
  },
  summary::{
    DbSummary, MonthSummary, UserSpaceSummary, apply_signed_count, month_chain, settle_idle_month,
  },
};

pub(super) fn mutation_usage(mutation_li: &[TxnMutation]) -> (usize, usize) {
  let mut keys = 0_usize;
  let mut bytes = 0_usize;
  for entry in mutation_li {
    keys = keys.saturating_add(1);
    let val_len = match &entry.op {
      TxnOp::Put(val) | TxnOp::PutCond(val, _) => val.len(),
      TxnOp::Delete => 0,
    };
    bytes = bytes
      .saturating_add(entry.key.len())
      .saturating_add(val_len);
  }
  (keys, bytes)
}

struct HourAgg {
  hour: u64,
  raw_by_db: HashMap<u64, i64>,
  meta_by_db: HashMap<u64, MetaUsageDelta>,
  traffic_by_user: HashMap<u64, Traffic>,
  traffic_org: Traffic,
}

/// Folds a non-empty ascending sequence of `(hour, raw_rows, meta_rows)` belonging
/// to one `org_id` using a single baseline read pass inside `txn`.
pub(super) async fn fold_org_hours_mutations<T: KvTxn>(
  txn: &T,
  org_id: u64,
  ancestor_ids: &[u64],
  engine: EngineId,
  batch_li: &[HourBatch],
  budget: TimeoutBudget,
) -> Result<Option<Vec<TxnMutation>>> {
  if batch_li.is_empty() {
    return Ok(None);
  }

  let mut agg_li = Vec::with_capacity(batch_li.len());
  let mut db_set: HashSet<u64> = HashSet::default();
  let mut user_set: HashSet<u64> = HashSet::default();

  for batch in batch_li {
    let mut raw_by_db: HashMap<u64, i64> = HashMap::default();
    let mut meta_by_db: HashMap<u64, MetaUsageDelta> = HashMap::default();
    let mut traffic_by_user: HashMap<u64, Traffic> = HashMap::default();
    let mut traffic_org = Traffic::default();

    for row in &batch.raw_li {
      if row.hour != batch.hour || row.engine_id != engine.get() {
        return Err(Error::CorruptValue);
      }
      match UsageSubjectKind::from_u8(row.subject_kind) {
        Some(UsageSubjectKind::Db) => {
          let entry = raw_by_db.entry(row.subject_id).or_insert(0);
          *entry = entry.saturating_add(row.delta.storage_byte_delta);
          if row.subject_id != 0 {
            db_set.insert(row.subject_id);
          }
          traffic_org.add(row.delta);
        }
        Some(UsageSubjectKind::User) => {
          traffic_by_user
            .entry(row.subject_id)
            .or_default()
            .add(row.delta);
          user_set.insert(row.subject_id);
        }
        Some(UsageSubjectKind::Tenant) | None => {
          return Err(Error::CorruptValue);
        }
      }
    }
    for row in &batch.meta_li {
      let entry = meta_by_db.entry(row.db_id).or_default();
      entry.add(row.delta);
      if row.db_id != 0 {
        db_set.insert(row.db_id);
      }
    }
    agg_li.push(HourAgg {
      hour: batch.hour,
      raw_by_db,
      meta_by_db,
      traffic_by_user,
      traffic_org,
    });
  }

  let mut db_keys = Vec::with_capacity(db_set.len() * 2);
  for &db_id in &db_set {
    db_keys.push(
      usage_rollup_key(
        org_id,
        SUBJECT_DB,
        db_id,
        engine.get(),
        GRANULARITY_LIFETIME,
        0,
      )
      .into_vec(),
    );
    db_keys.push(
      usage_rollup_key(
        org_id,
        SUBJECT_DB,
        db_id,
        engine.get(),
        GRANULARITY_META_EXTRA,
        0,
      )
      .into_vec(),
    );
  }
  let db_fetched = read_many_txn(txn, &db_keys, budget).await?;
  let mut db_map: HashMap<u64, (DbSummary, u64)> = HashMap::default();
  for &db_id in &db_set {
    let base_k = usage_rollup_key(
      org_id,
      SUBJECT_DB,
      db_id,
      engine.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let extra_k = usage_rollup_key(
      org_id,
      SUBJECT_DB,
      db_id,
      engine.get(),
      GRANULARITY_META_EXTRA,
      0,
    );
    if let Some(base) = decode_opt_rollup(
      base_k.as_slice(),
      db_fetched.get(base_k.as_slice()).and_then(Option::as_deref),
    )? {
      let extra = decode_opt_rollup(
        extra_k.as_slice(),
        db_fetched
          .get(extra_k.as_slice())
          .and_then(Option::as_deref),
      )?;
      db_map.insert(db_id, db_summary_with_incarnation(&base, extra.as_ref())?);
    }
  }

  let mut db_dirty: HashSet<u64> = HashSet::default();
  let mut retired_cleanup: HashSet<u64> = HashSet::default();
  let mut per_hour_user_delta: Vec<HashMap<u64, SpaceDelta>> = Vec::with_capacity(agg_li.len());
  let mut per_hour_org_delta: Vec<(SpaceDelta, bool)> = Vec::with_capacity(agg_li.len());

  for agg in &agg_li {
    let mut db_delta_map: HashMap<u64, SpaceDelta> = HashMap::default();
    for (&db_id, &data_delta) in &agg.raw_by_db {
      let entry = db_delta_map.entry(db_id).or_default();
      entry.data_byte = entry.data_byte.saturating_add(data_delta);
    }
    for (&db_id, &delta) in &agg.meta_by_db {
      let entry = db_delta_map.entry(db_id).or_default();
      if db_id == 0 {
        entry.org_meta_byte = entry.org_meta_byte.saturating_add(delta.meta_byte_delta);
      } else {
        entry.meta_byte = entry.meta_byte.saturating_add(delta.meta_byte_delta);
      }
      entry.db_cnt = entry.db_cnt.saturating_add(delta.db_cnt_delta);
      entry.table_cnt = entry.table_cnt.saturating_add(delta.table_cnt_delta);
      entry.obj_cnt = entry.obj_cnt.saturating_add(delta.obj_cnt_delta);
    }

    let mut user_delta_map: HashMap<u64, SpaceDelta> = HashMap::default();
    let mut org_delta = SpaceDelta::default();
    let mut org_touched = !agg.traffic_org.is_zero();

    for (&db_id, &delta) in &db_delta_map {
      let existing = db_map.get(&db_id).copied();
      let owner_user_id = existing.map_or(0, |(summary, _)| summary.owner_user_id);
      if existing.is_some_and(|(summary, _)| summary.is_retired()) {
        let retired_at = existing
          .and_then(|(summary, _)| summary.retired_at_hour)
          .unwrap_or(0);
        if agg.hour >= retired_at.saturating_add(TOMBSTONE_RETENTION_HOURS) {
          retired_cleanup.insert(db_id);
          db_dirty.remove(&db_id);
          db_map.remove(&db_id);
        }
        continue;
      }
      if db_id != 0 {
        let (mut next, incarnation) = existing.unwrap_or_default();
        if agg.hour < next.as_of_hour {
          continue;
        }
        next.data_byte = apply_signed_count(next.data_byte, delta.data_byte)?;
        next.meta_byte = apply_signed_count(next.meta_byte, delta.meta_byte)?;
        next.table_cnt = apply_signed_count(next.table_cnt, delta.table_cnt)?;
        next.obj_cnt = apply_signed_count(next.obj_cnt, delta.obj_cnt)?;
        next.as_of_hour = agg.hour.saturating_add(1);
        db_map.insert(db_id, (next, incarnation));
        db_dirty.insert(db_id);
      }
      if delta.is_zero() {
        continue;
      }
      if owner_user_id != 0 {
        user_delta_map.entry(owner_user_id).or_default().add(delta);
        user_set.insert(owner_user_id);
      }
      org_delta.add(delta);
      org_touched = true;
    }
    per_hour_user_delta.push(user_delta_map);
    per_hour_org_delta.push((org_delta, org_touched));
  }

  let need_org = per_hour_org_delta.iter().any(|(_, touched)| *touched);
  let mut read_keys = Vec::with_capacity(user_set.len() * 2);
  for &user_id in &user_set {
    read_keys.push(
      usage_rollup_key(
        org_id,
        SUBJECT_USER,
        user_id,
        engine.get(),
        GRANULARITY_LIFETIME,
        0,
      )
      .into_vec(),
    );
    read_keys.push(
      usage_rollup_key(
        org_id,
        SUBJECT_USER,
        user_id,
        engine.get(),
        GRANULARITY_META_EXTRA,
        0,
      )
      .into_vec(),
    );
  }
  let space_fetched = read_many_txn(txn, &read_keys, budget).await?;

  let mut user_space_map: HashMap<u64, UserSpaceSummary> = HashMap::default();
  let mut month_read_keys: HashSet<Vec<u8>> = HashSet::default();
  let last_next_hour = agg_li.last().map_or(0, |a| a.hour.saturating_add(1));

  for &user_id in &user_set {
    let base_k = usage_rollup_key(
      org_id,
      SUBJECT_USER,
      user_id,
      engine.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let extra_k = usage_rollup_key(
      org_id,
      SUBJECT_USER,
      user_id,
      engine.get(),
      GRANULARITY_META_EXTRA,
      0,
    );
    let space = match decode_opt_rollup(
      base_k.as_slice(),
      space_fetched
        .get(base_k.as_slice())
        .and_then(Option::as_deref),
    )? {
      Some(b) => try_user_space_from_rollups(
        &b,
        decode_opt_rollup(
          extra_k.as_slice(),
          space_fetched
            .get(extra_k.as_slice())
            .and_then(Option::as_deref),
        )?
        .as_ref(),
      )?,
      None => UserSpaceSummary::default(),
    };
    let init_from = space.as_of_hour;
    user_space_map.insert(user_id, space);
    for m in month_chain(init_from, last_next_hour)
      .into_iter()
      .chain(agg_li.iter().map(|a| month_of_hour(a.hour)))
    {
      month_read_keys.insert(
        usage_rollup_key(
          org_id,
          SUBJECT_USER,
          user_id,
          engine.get(),
          GRANULARITY_MONTH,
          u64::from(m),
        )
        .into_vec(),
      );
      month_read_keys.insert(
        usage_rollup_key(
          org_id,
          SUBJECT_USER,
          user_id,
          engine.get(),
          GRANULARITY_MONTH_WRITE,
          u64::from(m),
        )
        .into_vec(),
      );
    }
  }

  let month_key_li: Vec<Vec<u8>> = month_read_keys.into_iter().collect();
  let month_fetched = read_many_txn(txn, &month_key_li, budget).await?;
  let hour_li: Vec<u64> = agg_li.iter().map(|agg| agg.hour).collect();
  let mut org_state = if need_org {
    Some(
      prepare_org_rollups(
        txn,
        OrgRollupReq {
          org_id,
          ancestor_ids,
          engine,
          hours: &hour_li,
          last_next_hour,
          budget,
        },
      )
      .await?,
    )
  } else {
    None
  };

  let mut user_months: HashMap<u64, HashMap<u32, MonthSummary>> = HashMap::default();
  let mut user_dirty: HashSet<u64> = HashSet::default();

  for (idx, agg) in agg_li.iter().enumerate() {
    let hour = agg.hour;
    let next_hour = hour.saturating_add(1);
    let hour_month = month_of_hour(hour);
    let cur_month_start = month_start_hour(hour_month);
    let user_deltas = &per_hour_user_delta[idx];

    let mut hour_users: HashSet<u64> = HashSet::default();
    for &uid in user_deltas.keys() {
      hour_users.insert(uid);
    }
    for &uid in agg.traffic_by_user.keys() {
      hour_users.insert(uid);
    }

    for uid in hour_users {
      user_dirty.insert(uid);
      let space = user_space_map.entry(uid).or_default();
      let prev_total = space.total_byte();
      let from_hour = space.as_of_hour;
      if let Some(delta) = user_deltas.get(&uid)
        && hour >= from_hour
      {
        space.data_byte = apply_signed_count(space.data_byte, delta.data_byte)?;
        space.meta_byte = apply_signed_count(space.meta_byte, delta.meta_byte)?;
        space.db_cnt = apply_signed_count(space.db_cnt, delta.db_cnt)?;
        space.table_cnt = apply_signed_count(space.table_cnt, delta.table_cnt)?;
        space.obj_cnt = apply_signed_count(space.obj_cnt, delta.obj_cnt)?;
      }
      space.as_of_hour = space.as_of_hour.max(next_hour);

      let months = user_months.entry(uid).or_default();
      load_month_if_absent(
        months,
        &month_fetched,
        SubjectScope {
          tenant_id: org_id,
          subject_kind: SUBJECT_USER,
          subject_id: uid,
          engine,
        },
        hour_month,
      )?;
      if prev_total > 0 && from_hour < next_hour {
        for m in month_chain(from_hour, next_hour) {
          if m == hour_month {
            continue;
          }
          let existing = load_or_take_month(
            months,
            &month_fetched,
            SubjectScope {
              tenant_id: org_id,
              subject_kind: SUBJECT_USER,
              subject_id: uid,
              engine,
            },
            m,
          )?;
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
      if let Some(traffic) = agg.traffic_by_user.get(&uid) {
        traffic.apply(cur);
      }
    }

    let (org_delta, touched) = per_hour_org_delta[idx];
    if touched && let Some(state) = org_state.as_mut() {
      state.apply_hour(hour, org_delta, agg.traffic_org)?;
    }
  }

  let mut mutation_li = Vec::new();
  for db_id in db_dirty {
    if let Some(&(summary, incarnation)) = db_map.get(&db_id) {
      push_db_summary_with_incarnation(
        org_id,
        db_id,
        engine,
        summary,
        incarnation,
        &mut mutation_li,
      )?;
    }
  }
  for db_id in retired_cleanup {
    mutation_li.push(TxnMutation::delete(
      usage_rollup_key(
        org_id,
        SUBJECT_DB,
        db_id,
        engine.get(),
        GRANULARITY_LIFETIME,
        0,
      )
      .as_slice(),
    ));
    mutation_li.push(TxnMutation::delete(
      usage_rollup_key(
        org_id,
        SUBJECT_DB,
        db_id,
        engine.get(),
        GRANULARITY_META_EXTRA,
        0,
      )
      .as_slice(),
    ));
  }

  let pub_ts = now_ms();
  for uid in user_dirty {
    if let Some(&space) = user_space_map.get(&uid) {
      push_user_space_mutations(org_id, uid, engine, space, &mut mutation_li)?;
    }
    if let Some(months) = user_months.remove(&uid) {
      for (m, summary) in months {
        push_month_summary_mutations(
          SubjectScope {
            tenant_id: org_id,
            subject_kind: SUBJECT_USER,
            subject_id: uid,
            engine,
          },
          m,
          summary,
          &mut mutation_li,
        )?;
        let pub_row = UsagePubRow {
          tenant_id: org_id,
          period_ts: u64::from(m),
          engine_id: engine.get(),
          subject_kind: SUBJECT_USER,
          subject_id: uid,
          manifest: summary.encode().to_vec(),
          detail: Vec::new(),
          published_ms: pub_ts,
        };
        let pub_val = encode_usage_pub_row(&pub_row)?;
        mutation_li.push(TxnMutation::put(
          usage_pub_key(org_id, u64::from(m), engine.get(), SUBJECT_USER, uid).as_slice(),
          pub_val.as_slice(),
        ));
      }
    }
  }

  if let Some(state) = org_state {
    state.emit_mutations(pub_ts, &mut mutation_li)?;
  }

  for batch in batch_li {
    for row in &batch.raw_li {
      mutation_li.push(TxnMutation::delete(&row.key));
    }
    for row in &batch.meta_li {
      mutation_li.push(TxnMutation::delete(&row.key));
    }
  }

  if mutation_li.is_empty() {
    return Ok(None);
  }
  Ok(Some(mutation_li))
}
